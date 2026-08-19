# 佳木斯邮政无人设备批量检修与故障闭环服务

面向无人车停靠传感器、无人驿站柜门等无人设备的批量检修与故障闭环后端。把“登记→审核→派发→检修→验收→销项”拆成显式多阶段管道，每阶段有输入校验、可重入执行、阶段产物与从失败环节续跑的能力。

## 系统结构

```
cmd/
  apiserver/   HTTP + SSE + 内嵌后台调度
  worker/      独立后台执行器（与 apiserver 共享 SQLite，任务幂等）
internal/
  domain/      领域模型：实体、状态机、错误链、时钟
  pipeline/    多阶段管道决策引擎：显式阶段图、阶段入口校验、续跑结论
  service/     业务编排：故障/批次/派发/检修/验收/值班/死信
  store/       持久化接口（端口）
  sqlite/      SQLite 实现 + 迁移
  httpapi/     对外接入：路由、处理器、SSE、中间件
  config/      配置加载与校验
  scheduler/   后台周期任务（Ticker、重试、退避、死信）
  audit/       审计记录器
  logging/     结构化日志
  eventhub/    SSE 变更分发（订阅位置、重放窗口、慢消费者）
migrations/    0001_init.sql 建表脚本（仓库根，随二进制内嵌）
```

依赖方向单向：对外接入层不直接拼 SQL，领域层不依赖 HTTP 或存储实现。

## 数据模型（8 张关联表）

- `faults` 故障登记（检修员登记，按设备/严重程度归类）
- `repair_teams` 检修队（当日可承接量、队列上限）
- `repair_batches` 检修批次/方案（主管审核，状态机）
- `repair_items` 检修项目（外键关联 batch/fault/team，状态机）
- `dispatches` 派发记录（外键关联 item/team/batch，可撤销）
- `audit_logs` 审计（谁在何时对何实体做了何事）
- `stream_events` 流事件（自增 seq，SSE 位置回放）
- `permanent_failures` 死信（重试用尽，可人工重投）

外键约束在建表语句中显式声明。所有写入走显式事务（`BeginTx`/`ExecContext`/`QueryContext`），乐观锁用 `version` 列（`WHERE id=? AND version=?`），冲突返回可重试语义。

## 关键业务能力

- 状态机：批次（草案→审核→派发→检修→验收→销项，可暂停/撤销）与项目（待派发→排队→派发→检修→通过/失败→验收→通过/驳回→销项）均有显式跃迁表，非法跃迁被拒绝。
- 多阶段管道：`internal/pipeline` 把闭环拆成显式阶段（register→review→dispatch→repair→accept→close），每阶段有入口前置校验、可重入执行与从失败阶段续跑的结论（proceed/complete/blocked/terminated），阶段跃迁表拒绝跨阶段跳转；`GET /api/v1/batches/{id}/pipeline` 返回当前阶段、下一可执行阶段与续跑结论。
- 额度与背压：按检修队当日可承接量限额派发，超出按影响运营轻重（severity）排队，队列满则当场告知“不予受理”。
- 部分失败补偿：一批多项目逐项检修，任一失败时已通过项目维持结论、不重复检修，失败项退回待检修；补偿动作幂等可重复。
- 重启恢复：进程重启后从磁盘恢复未完成进度，已销项不重复；流式客户端断开重连从上次位置补齐。
- 后台任务：派发队列排空、超时检测、容量日重置、事件窗口回收，均有最大重试、指数退避、死信落盘与人工重投。
- 流式推送：SSE 端点带订阅位置、重放窗口、慢消费者丢弃；另有按位置回放端点。

## 配置项

通过 `config.yaml` 或环境变量覆盖（环境变量优先）：

| 配置 | 环境变量 | 默认 |
| --- | --- | --- |
| 监听地址 | `EQMS_HTTP_ADDR` / `EQMS_PORT` | `:59937` |
| 数据目录 | `EQMS_DATA_DIR` | `./data` |
| 库文件 | `EQMS_DB_FILE` | `eqms.db` |
| 读超时(秒) | `EQMS_READ_TIMEOUT` | `15` |
| 写超时(秒) | `EQMS_WRITE_TIMEOUT` | `60` |
| 关停超时(秒) | `EQMS_SHUTDOWN_TIMEOUT` | `15` |
| 重放窗口 | `EQMS_REPLAY_WINDOW` | `10000` |
| 最大重试 | `EQMS_MAX_RETRIES` | `5` |
| 后台执行器 | `EQMS_WORKER_ENABLED` | `true` |
| 配置文件 | `EQMS_CONFIG` | `config.yaml` |

## 迁移方式

建表脚本位于 `migrations/0001_init.sql`，由 `internal/sqlite` 通过 `go:embed` 内嵌并随二进制分发。启动时自动应用并记录 `schema_version`；已应用则跳过，未完成进度从库文件恢复。

## 主要 API（端口 59937）

- `POST /api/v1/faults` 登记故障
- `PATCH /api/v1/faults/{id}` 修改故障
- `GET /api/v1/faults` 故障分页
- `POST /api/v1/teams` 登记检修队
- `POST /api/v1/batches` 创建检修方案
- `POST /api/v1/batches/{id}/review` 审核方案
- `POST /api/v1/batches/{id}/dispatch` 额度派发
- `POST /api/v1/batches/{id}/repair` 执行检修
- `POST /api/v1/items/{id}/accept` 验收
- `GET /api/v1/batches/{id}/pipeline` 批次多阶段管道进度与续跑结论（当前阶段、下一可执行阶段、proceed/complete/blocked/terminated）
- `POST /api/v1/batches/{id}/pause|resume|revoke` 暂停/恢复/撤销
- `GET /api/v1/duty/backlog|overdue|ledger|trace` 值班室查询
- `GET /api/v1/audit` 审计分页
- `GET /api/v1/permanent-failures` 死信查询
- `POST /api/v1/permanent-failures/{id}/requeue` 死信重投
- `GET /api/v1/events/stream` SSE 流（支持 Last-Event-ID / ?pos= 回放）
- `GET /api/v1/events/replay` 按位置回放
- `GET /healthz` `GET /readyz` 存活与就绪

## 构建与检查命令

```bash
go build ./...            # 编译全部包（含 cmd/apiserver、cmd/worker）
go vet ./...             # 静态检查
go test -timeout=300s -count=1 ./...
go test -race -timeout=420s -count=1 ./...
```

## 测试命令

确保 `go build ./...` 与 `go vet ./...` 通过后再运行测试：

```bash
go test -timeout=300s -count=1 ./...
go test -race -timeout=420s -count=1 ./...
```

## 端口 59937 运行示例

```bash
EQMS_DATA_DIR=./data go run ./cmd/apiserver   # 监听 :59937
curl http://localhost:59937/healthz           # {"status":"ok"}
# 登记故障
curl -X POST http://localhost:59937/api/v1/faults -H 'Content-Type: application/json' \
  -d '{"device_id":"agv-007","device_name":"无人车007","device_type":"agv","severity":"critical","description":"停靠传感器偏移","reporter_id":"insp-1"}'
# SSE 订阅（从位置 0 起）
curl -N http://localhost:59937/api/v1/events/stream?pos=0
```

## 统一错误格式

```json
{"error":{"code":"invalid_transition","message":"..."}}
```

状态码：400 校验、404 不存在、409 状态冲突/已销项/乐观锁冲突、410 回放位置失效、429 容量超限、503 队列满/超时、500 内部错误。
