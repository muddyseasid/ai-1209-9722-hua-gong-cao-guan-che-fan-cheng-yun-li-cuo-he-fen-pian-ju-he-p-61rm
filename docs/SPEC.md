# 接口与数据契约规范 (`tanker_backhaul`)

## 1. 槽位输入契约 (`TankerBidSlot`)

| 字段 | 类型 | 说明 |
|---|---|---|
| `slot_id` | `str` | 槽位唯一标识，用于规范键排序 |
| `corridor_id` | `str` | 运输走廊分片标识（如 `east-corridor`） |
| `tanker_id` | `str` | 槽罐车牌/资产编号 |
| `prev_medium` | `str` | 前序装载危化介质（如 `methanol`） |
| `target_medium` | `str` | 返程目标装载介质 |
| `wash_cert_level` | `str` | 洗罐认证等级：`STEAM_FLUSH` / `SOLVENT_PURGE` / `NITROGEN_BLANKET` / `UNWASHED` / `PAD_FILL` |
| `slot_kind` | `str` | 槽位类型：`CANDIDATE` / `PADDING` / `EMPTY_TANK` |
| `event_epoch_ms` | `int` | 运力报价事件时间戳（毫秒） |
| `deadhead_km` | `float` | 空驶调车距离（公里） |
| `payload_ton` | `float` | 可用净载重（吨） |
| `freight_rate_cny` | `float` | 返程运价（元/吨） |
| `purity_ppm` | `float` | 残余杂质指标（ppm） |
| `relevance_label` | `float` | 历史撮合成功标签（`0.0` ~ `1.0`） |
| `hazard_class` | `str` | 危化类别：`FLAMMABLE` / `CORROSIVE` / `CRYOGENIC` / `INERT` |
| `policy_version` | `int` | 提交批次所绑定的兼容策略版本号 |

## 2. HTTP API 契约

- `GET /healthz`：返回服务健康状态、当前生效 `policy_version` 与账本 `revision`。
- `GET /routes`：返回已注册端点目录。
- `GET /api/v1/tanker/state`：返回当前生效兼容策略、权重向量、偏置、累计步数、累计损失、冻结批次数与最近预警。
- `POST /api/v1/tanker/batches`：提交一批运力槽位执行清洗掩码、归约、累积与安全门控提交；支持 `batch_id`、`expected_revision`、`policy_version`、`window_start_ms`、`window_end_ms` 与 `slots`。已撤回（`RETRACTED`）批次的 `batch_id` 重投一律返回 `409 {"error":"batch_withdrawn"}`。
- `POST /api/v1/tanker/batches/retract`：撤回洗舱误判批次（`batch_id`、`reason`、可选 `auto_recover`、`batches`），单事务级联冻结后续批次与检查点，写入 `BATCH_WITHDRAWN` 预警并回退到撤回前有效检查点。
- `POST /api/v1/tanker/recovery/run`（别名 `/api/v1/tanker/recovery`、`/api/v1/tanker/recover`、`/api/v1/tanker/batches/recover`）：由恢复决策系统对撤回级联冻结的批次逐批裁决。请求体 `trigger_batch_id`（或 `batch_id`）、`reason`、`commit` 与 `batches` 清单；清单条目可用 `group_id`/`logical_batch_id`/`parent_batch_id` 将乱序拆分件归并为同一逻辑批。响应包含 `restored_batches`、`kept_frozen_batches`、逐批 `decisions`（`RESTORE`/`KEEP_FROZEN` 与 `reason_code`）、重建后的 `weights`/`bias` 与 `alerts`。
- `POST /api/v1/tanker/policies/rollback`：回滚至目标 `target_version` 并冻结旧版批次与检查点，恢复最近有效权重；恢复裁决对 `policy_version` 与当前生效版本不一致的批次一律 `KEEP_FROZEN/POLICY_VERSION_INVALID`，回滚后不得恢复失效批次。
- `GET /api/v1/tanker/alerts`：返回撤回/恢复/拒收预警流（支持 `limit`、`severity` 过滤）。
- `GET /api/v1/tanker/audit`：返回近期批次提交记录与策略变更审计日志。
- 未注册路径统一返回 HTTP `404` 及 JSON 错误载荷。

## 2.1 撤回恢复裁决与数值等价契约

- **裁决权在系统**：恢复服务按账本 `revision` 规范顺序（而非到达顺序）遍历 `FROZEN` 批次，逐批执行策略版本校验、撤回墓碑校验、载荷可得性校验与安全门控重放；通过者以撤回前最近有效检查点为起点精确重放，产出新的 `ACTIVE` 恢复检查点并把批次从 `FROZEN` 解除冻结、恢复为 `COMMITTED`；不通过者保持 `FROZEN` 并写入带原因的 `WARNING` 预警。
- **乱序拆批等价**：同一逻辑批的多个拆分件（可乱序到达）按 `group_id` 归并，跨片合并通道矩后只做一次优化步进；其恢复权重与整批一次提交在 `1e-12` 容差内一致（种子场景下为逐位相等）。
- **性能预算**：恢复 1000 单的耗时与 `tracemalloc` 峰值内存均不得超过 `corridor_parity_bench` 现有 1000 单线性基准的 5 倍；`recover-bench` 输出 `elapsed_ratio`、`memory_ratio` 与 `within_budget`。

## 3. CLI 子命令契约

- `python3 -m tanker_backhaul.cli demo`：运行多批次混合场景演示并打印结构化 JSON 诊断摘要。
- `python3 -m tanker_backhaul.cli recover`（别名 `recovery` / `recover-batches`）：运行撤回级联恢复全链路演示（级联恢复权重对齐、乱序拆批等价、回滚守卫、撤回重投拒收）并打印 JSON。
- `python3 -m tanker_backhaul.cli bench --items 1500 --batch-size 50`：执行可配置规模的吞吐、P95 延迟与 `tracemalloc` 峰值内存基准测试。
- `python3 -m tanker_backhaul.cli recover-bench --items 1000 --batch-size 50`（别名 `recovery-bench`）：执行 1000 单撤回恢复基准，输出相对现有线性基准的耗时/内存倍数与 `within_budget`（阈值 5 倍）。
- `python3 -m tanker_backhaul.cli fault-replay`（别名 `fuzz`）：执行五态等价验证与多类边界故障回放测试（含撤回恢复、重投拒收、回滚守卫用例）。
- `python3 -m tanker_backhaul.cli serve --host 0.0.0.0 --port 8000`：启动标准库 `ThreadingHTTPServer`。
