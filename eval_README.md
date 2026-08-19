# 佳木斯邮政无人设备批量检修与故障闭环服务

## 项目用途

本服务为佳木斯邮政无人设备（无人车停靠传感器、无人驿站柜门等）提供批量检修与故障闭环后端。覆盖故障登记、方案审核、额度派发、检修执行、验收销项的完整多阶段管道，配套值班室的流式进度推送、积压超时监控与台账对账回溯。

## 技术栈

- 语言：Go 1.26
- 存储：modernc.org/sqlite（纯 Go SQLite，WAL 模式，本地事务表 + 乐观锁）
- 路由：github.com/go-chi/chi/v5
- 日志：github.com/rs/zerolog
- 进程：`cmd/apiserver`（HTTP + SSE + 后台调度）、`cmd/worker`（独立后台执行器）

## 数据目录

默认 `./data`，库文件 `eqms.db`。可通过 `EQMS_DATA_DIR` / `EQMS_DB_FILE` 或 `config.yaml` 覆盖。进程重启后从库文件恢复未完成进度。

## 标准命令

```bash
go build ./...
go vet ./...
go test -timeout=300s -count=1 ./...
go test -race -timeout=420s -count=1 ./...
go run ./cmd/apiserver      # 启动 API 服务（端口 59937）
go run ./cmd/worker        # 启动后台执行器
```

## 服务端口 59937 运行示例

```bash
# 使用默认配置启动
EQMS_DATA_DIR=./data go run ./cmd/apiserver
# 服务监听 :59937
curl http://localhost:59937/healthz
curl http://localhost:59937/readyz
```

## 多架构构建

```bash
./build_eval_docker.sh eqms-eval linux/amd64
./build_eval_docker.sh eqms-eval linux/arm64
```

## 镜像说明

`eval.Dockerfile` 为评测镜像：单阶段 `FROM golang:1.26`，保留完整 Go 工具链，离线可编译，`GOTOOLCHAIN=local`，`CMD ["bash"]`。不写死 CPU 架构、不 COPY 预编译二进制。
