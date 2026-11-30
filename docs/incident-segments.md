# 故障段（incident segments）值班操作手册

适用场景：转码作业反复报同一个错，值班员需要判断这是**一次故障波及多个分片**，
还是间隔一段时间后**又复发**。服务按「作业 + 错误码」把 ERROR 自动归段，
本手册给出在 Swagger UI（`http://localhost:8000/docs`）上的完整操作路径。

## 归段规则

- 仅对带 `error_code` 的 `ERROR` 生效；同作业、同错误码的 ERROR 按
  `generated_at`（日志生成时刻，不是入库时刻）排序。
- 相邻两条间隔 **≤ 30 秒**归为同一段；间隔 > 30 秒另起一段。
- 一条迟到的 ERROR 若同时落在前后两段的 30 秒容差内，会把两段**合并**：
  列表里只剩合并后的一段；被吸收段的旧段号仍然可查，返回整段内容。
- 归段与日志写入在**同一个事务**内完成，并发录入按 `(job_id, error_code)`
  串行化；写入失败整体回滚，旧结果原样保留。

## 在 /docs 上的操作步骤

### 1. 录入带错误码的 ERROR

在 `POST /api/v1/logs` 里填（`error_code` 为可选字段，仅 ERROR 允许携带）：

```json
{
  "logs": [
    {
      "job_id": "job-1001",
      "shard_id": "shard-0",
      "level": "ERROR",
      "message": "transcode frame failed",
      "error_code": "E_TRANSCODE_42",
      "generated_at": "2026-11-30T01:00:00+00:00"
    }
  ]
}
```

响应里每条结果带 `segment_id`，即该条 ERROR 所属的故障段编号：

```json
{
  "accepted": true,
  "level": "ERROR",
  "reason": "ERROR stored in segment 1 (code E_TRANSCODE_42)",
  "session_id": null,
  "segment_id": 1
}
```

模拟「一次故障波及多分片」：对同一 `job_id` + `error_code`，用不同
`shard_id`、相邻 30 秒内的时间戳连续录入，它们会落在同一个段里。

### 2. 查看作业的故障段列表

`GET /api/v1/error-segments/{job_id}`（可选 `error_code` 过滤）。每段给出
**段编号、起止时刻、涉及分片、日志条数**，合并发生时还带 `merged_from`：

```json
{
  "job_id": "job-1001",
  "total": 1,
  "items": [
    {
      "id": 1,
      "error_code": "E_TRANSCODE_42",
      "started_at": "2026-11-30T01:00:00+00:00",
      "ended_at": "2026-11-30T01:00:20+00:00",
      "log_count": 2,
      "shards": ["shard-0", "shard-1"],
      "merged_from": []
    }
  ]
}
```

判断口径：

- 列表里只有 1 段、`shards` 含多个分片 → 一次故障波及多个分片。
- 列表里出现 2 段且起止时刻明显错开 → 故障复发（两段间隔 > 30 秒）。

### 3. 凭段号查所含日志

- 段详情：`GET /api/v1/error-segments/detail/{segment_id}`
- 段内日志：`GET /api/v1/error-segments/detail/{segment_id}/logs`

查段内日志只走 `segment_id` 索引（合并段会自动带上被吸收段的 id），
**不扫描该作业的全部日志**。

### 4. 迟到报错合并后的查法

先有两段（示例：段 1 覆盖 `01:00:00–01:00:20`，段 2 覆盖 `01:01:05` 起），
再录入一条 `01:00:50` 的迟到 ERROR（距两段都恰为 30 秒）：

- 列表 `GET /api/v1/error-segments/job-1001` 只显示合并后的 1 段，
  `merged_from: [2]`，起止时间横跨两个窗口。
- `GET /api/v1/error-segments/detail/1` 和
  `GET /api/v1/error-segments/detail/2` 都返回合并后的整段
  （后者 `was_merged=true`、`canonical_segment_id=1`）。
- 两个旧段号的 `/logs` 都能查到整段全部日志。

### 5. 用样例进程一键制造数据

`POST /api/v1/sample-runs` 支持 `error_ratio` 与 `error_code`，会拉起多个
分片进程并发写带码 ERROR（进程内自带随机延迟，天然覆盖迟到/乱序场景）：

```json
{
  "job_id": "job-demo",
  "processes": 3,
  "lines_per_process": 12,
  "debug_ratio": 0.2,
  "error_ratio": 0.5,
  "error_code": "E_TRANSCODE_FAILED",
  "max_delay_seconds": 1.0,
  "seed": 7
}
```

完成后用第 2、3 步的接口查看归段结果。

## 接口一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/v1/logs` | 日志入库；ERROR 可带可选 `error_code`，响应回带 `segment_id` |
| GET | `/api/v1/logs/{job_id}` | 查日志，支持 `level` / `error_code` 过滤 |
| GET | `/api/v1/error-segments/{job_id}` | 故障段列表（合并段只显示一次），可按 `error_code` 过滤 |
| GET | `/api/v1/error-segments/detail/{segment_id}` | 单段详情；旧段号自动重定向到合并后的整段 |
| GET | `/api/v1/error-segments/detail/{segment_id}/logs` | 凭段号查段内日志（索引查询，不遍历作业全量日志） |

## 备注

- 不带 `error_code` 的 ERROR（以及 INFO/WARNING）照常入库，但不参与归段。
- 非 ERROR 级别携带 `error_code` 会被 422 拒绝。
- 错误码大小写不敏感，服务端统一转大写存储。
