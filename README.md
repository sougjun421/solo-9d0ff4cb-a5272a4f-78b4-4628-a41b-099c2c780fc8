# 转码分片临时 DEBUG 配额服务

值班员在转码分片卡住时，通过 FastAPI 接口按**作业号（job_id）**临时开启 DEBUG：
设置**截止时间**和**条数上限（共享配额）**。两个本地样例进程给同一作业写带
**分片号（shard_id）**的日志，共用配额。

同时支持对反复出现的 ERROR 按**可选错误码（error_code）**归并为**故障段
（incident segment）**：判断同码报错是一次故障波及多个分片，还是间隔后复发。

## 故障段归段规则（ERROR + error_code）

| 需求 | 实现方式 |
| --- | --- |
| ERROR 增加可选错误码 | `POST /api/v1/logs` 的每条日志新增可选 `error_code`（仅 ERROR 允许携带，非 ERROR 携带返回 422；服务端统一大写）；不带码的 ERROR 照常入库、不参与归段 |
| 同作业同码按生成时刻、30 秒相邻间隔归段 | 归段键为 `(job_id, error_code)`，按 `generated_at` 排序，相邻两条间隔 ≤ 30s 同段，> 30s 另起一段（边界 30s 算同段） |
| 列出每段编号、起止时刻、涉及分片 | `GET /api/v1/error-segments/{job_id}`：段号、started_at/ended_at、shards、log_count，可按 error_code 过滤 |
| 凭段号查所含日志 | `GET /api/v1/error-segments/detail/{segment_id}/logs`：只按 `segment_id` 索引查询（合并段自动带上被吸收段 id），**不遍历该作业全部日志** |
| 迟到报错连起两段 | 桥接型迟到 ERROR 触发合并：后继段 `merged_into` 指向幸存段，列表只显示合并后的一段；两个旧段号查详情/日志都重定向到整段（重定向链恒为一层） |
| 并发录入按同一套规则归段 | 每个 `(job_id, error_code)` 有一把键锁行：PostgreSQL `SELECT … FOR UPDATE`，SQLite 由 `BEGIN IMMEDIATE` 写锁串行化；归段判断与日志插入在同一事务内 |
| 日志和故障段一起生效，写失败保留原结果 | 段的创建/追加/合并、分片关联、日志插入同事务提交；任何异常统一回滚。`FAIL_EVERY_NTH_ERROR` 故障注入可验证回滚后段与日志均不变 |

## 核心规则与实现保证

| 需求 | 实现方式 |
| --- | --- |
| 按作业临时开 DEBUG，带截止时间和条数上限 | `POST /api/v1/debug/sessions`，支持绝对 `expires_at` 或相对 `ttl_seconds`；每作业至多一个 ACTIVE 会话（应用检查 + 数据库部分唯一索引双重保证，并发双开必有一个 409） |
| 两个样例进程、带分片号、共用额度 | `POST /api/v1/sample-runs` 拉起 N 个独立 OS 进程（`sample/worker.py`），每行日志带 `shard_id`，配额按 job 维度共享 |
| 并发写入不超额 | DEBUG 入库在**单事务**内完成：`SELECT ... FOR UPDATE`（PostgreSQL 行锁；SQLite 用 `BEGIN IMMEDIATE` 写锁 + `busy_timeout` 等效串行化）→ 校验配额 → 插入日志 → `quota_used += 1` → 提交 |
| 入库失败不扣额 | 插入与扣额同事务，任何异常统一 `rollback()`，`quota_used` 不变；测试用 `FAIL_EVERY_NTH_DEBUG` 故障注入验证 |
| 撤销/到期后排队 DEBUG 作废 | 撤销置 `REVOKED`；到期惰性扫描置 `EXPIRED`。之后到达的 DEBUG 一律拒绝 |
| 重开不能补收 | 新会话有新的 `created_at`；`generated_at` 早于新会话开启时间的迟到日志直接拒绝（旧窗口期间产生、窗口结束后才送达的行无法回填） |
| 已存日志可查；未开调试过滤 DEBUG，INFO 照常 | `GET /api/v1/logs/{job_id}`：无 ACTIVE 会话时自动过滤 DEBUG（数据不删除，`include_debug=true` 可显式查看），INFO/WARNING/ERROR 始终返回 |
| 样例可延后送达已产生的日志 | worker 先按生产时间打 `generated_at`，再按随机延迟投递；服务以**到达时刻**判定会话有效性，以 `generated_at` 判定是否落在窗口内 |

## 启动方式

### Docker Compose（PostgreSQL + API）

```bash
docker compose up --build
# API: http://localhost:8000  交互式文档: http://localhost:8000/docs
```

### 本地无 Docker（SQLite，自测用）

```bash
python3 -m venv --without-pip .venv   # 若 ensurepip 缺失
python3 get-pip.py                    # 在 venv 内引导 pip
.venv/bin/pip install -r requirements.txt
bash scripts/run_local.sh
```

## /docs 操作流程（Swagger UI）

1. `POST /api/v1/debug/sessions`：body 示例
   `{"job_id":"job-1001","quota_limit":20,"ttl_seconds":600}`
2. `POST /api/v1/sample-runs`：触发两个样例分片进程，示例
   `{"job_id":"job-1001","processes":2,"lines_per_process":20,"debug_ratio":0.7,"max_delay_seconds":2}`
3. `GET /api/v1/sample-runs?job_id=...`：查看进程执行结果（含每进程 accepted/rejected）
4. `GET /api/v1/logs/job-1001`：查日志（会话 ACTIVE 时含 DEBUG，撤销/过期后自动过滤）
5. `POST /api/v1/debug/sessions/job-1001/revoke`：提前撤销
6. `GET /api/v1/debug/sessions?job_id=...`：查看会话状态与配额用量

### 报错归段流程（详见 [docs/incident-segments.md](docs/incident-segments.md)）

1. `POST /api/v1/logs`：录入带 `error_code` 的 ERROR（响应回带 `segment_id`）
2. `GET /api/v1/error-segments/job-1001`：查看故障段列表（编号、起止时刻、涉及分片）
3. `GET /api/v1/error-segments/detail/{segment_id}/logs`：凭段号查段内日志
4. 或直接 `POST /api/v1/sample-runs`，body 带
   `"error_ratio":0.5,"error_code":"E_TRANSCODE_FAILED"` 由样例进程并发造数

## 接口一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/v1/debug/sessions` | 开 DEBUG（409=已有 ACTIVE，422=参数/时间非法） |
| POST | `/api/v1/debug/sessions/{job_id}/revoke` | 撤销 |
| GET | `/api/v1/debug/sessions` | 会话列表（可按 job 过滤，惰性过期） |
| GET | `/api/v1/debug/sessions/{job_id}/active` | 当前 ACTIVE 会话 |
| POST | `/api/v1/logs` | 日志入库（批量，逐条返回 accepted/reason；ERROR 可带 error_code 并回带 segment_id） |
| GET | `/api/v1/logs/{job_id}` | 查日志（DEBUG 自动过滤，支持 level/error_code/limit/offset） |
| GET | `/api/v1/error-segments/{job_id}` | 故障段列表（合并后只显示一段，支持 error_code 过滤） |
| GET | `/api/v1/error-segments/detail/{segment_id}` | 单段详情（旧段号自动重定向到合并后的整段） |
| GET | `/api/v1/error-segments/detail/{segment_id}/logs` | 凭段号查段内日志（索引查询，不遍历作业全量日志） |
| POST | `/api/v1/sample-runs` | 拉起本地样例分片进程（支持 error_ratio/error_code） |
| GET | `/api/v1/sample-runs` | 样例运行记录 |

## 测试

```bash
.venv/bin/python -m pytest tests/ -q          # 22 项：含真实 uvicorn + 120 并发打 10 配额、故障段并发归段与并发合并
.venv/bin/python -I scripts/smoke_test.py http://127.0.0.1:8000   # 端到端冒烟（需先起服务）
```

关键测试：
- `test_concurrent_debug_writers_never_exceed_quota`：24 线程 × 5 次并发，配额 10，恰好 10 条入库
- `test_two_sample_processes_share_one_quota`：两个真实 OS 进程共享配额不超额
- `test_revoke_under_concurrent_traffic`：撤销后并发流量全部被拒
- `test_insert_failure_does_not_charge_quota`：故障注入下入库失败配额不变
- `test_revoke_voids_queued_debug_and_reopen_cannot_backfill`：撤销作废 + 重开不可补收
- `test_concurrent_open_only_one_active`：并发双开唯一索引兜底
- `test_late_error_merges_two_segments_and_old_ids_keep_working`：迟到桥接合并，两个旧段号都能查到整段
- `test_concurrent_coded_errors_keep_segments_consistent`：12 线程并发同码 ERROR 恰好归为一段且无悬挂重定向
- `test_concurrent_late_bridges_merge_once`（真实 uvicorn）：多个桥接并发时只合并一次
- `test_failed_write_preserves_previous_segments`：故障注入下写失败，段与日志均回滚到写入前
- `test_segment_log_lookup_does_not_scan_job_logs`：SQL 捕获证明查段内日志只按 segment_id 索引过滤

## 数据模型

- `debug_sessions`：job_id、status(ACTIVE/REVOKED/EXPIRED)、quota_limit、quota_used、expires_at；部分唯一索引保证每 job 仅一个 ACTIVE
- `log_entries`：job_id、shard_id、level、message、error_code（可选，仅 ERROR）、segment_id（所属故障段）、generated_at（生产时间）、stored_at（入库时间）、session_id（DEBUG 配额溯源）
- `error_segments`：job_id、error_code、started_at/ended_at、log_count、merged_into（被合并时指向幸存段，NULL 表示在列表中可见）
- `error_segment_shards`：每段涉及的去重分片（合并时迁移到幸存段，列表无需扫描日志表）
- `segmentation_locks`：每 `(job_id, error_code)` 一行的归段串行化键锁
- `sample_runs`：样例进程组的运行状态与输出

## 已知余项

- 本环境无 Docker daemon，Compose 文件未实际 `up` 验证；已用 SQLite 全量自测（22 项 pytest + 端到端冒烟 + 80 并发实时压测 + 故障注入回滚实测），PostgreSQL 方言（`FOR UPDATE`、部分索引、`ON CONFLICT`、psycopg 驱动）按标准用法编写，建议有 Docker 时执行一次 `docker compose up --build` 复验。
- 样例进程在 API 容器内以子进程方式运行（loopback 回调），未做跨主机调度。
- 无鉴权层，定位为内网值班工具；如需暴露外网应加认证。
- 故障段归段以入库时的 30 秒规则实时维护，不提供对历史已入库数据的离线重算；错误码一旦随日志写入不可修改。
