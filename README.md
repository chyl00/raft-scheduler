<div align="center">

# Raft Scheduler

**轻量级 · 强一致 · 可观测的分布式任务调度中心**

A lightweight, Raft-backed distributed task scheduler written in Go.

[![Go 1.26+](https://img.shields.io/badge/Go-1.26+-00ADD8?style=flat-square&logo=go&logoColor=white)](https://go.dev/)
[![License](https://img.shields.io/badge/License-Apache_2.0-3DA639?style=flat-square)](LICENSE)
[![Raft](https://img.shields.io/badge/Raft-Single_Group-FF6F00?style=flat-square)](#架构设计)
[![gRPC](https://img.shields.io/badge/gRPC-Protobuf-244C5A?style=flat-square&logo=grpc&logoColor=white)](api/proto/raft.proto)
[![BadgerDB](https://img.shields.io/badge/BadgerDB-v4-7C3AED?style=flat-square)](#核心特性)
[![Prometheus](https://img.shields.io/badge/Prometheus-Metrics-E6522C?style=flat-square&logo=prometheus&logoColor=white)](#可观测性)
[![PRs Welcome](https://img.shields.io/badge/PRs-Welcome-brightgreen?style=flat-square)](CONTRIBUTING.md)

[核心特性](#核心特性) · [架构设计](#架构设计) · [快速启动](#快速启动) · [任务生命周期](#任务生命周期) · [HTTP JSON API](#http-json-api) · [可观测性](#可观测性) · [测试与基准](#测试与基准) · [参与贡献](#参与贡献)

</div>

---

> 用**自研单 Raft Group 共识核心**保证调度状态机线性一致，用 **BadgerDB v4** 实现零外部服务依赖的嵌入式持久化，并通过**租约 + Fencing Token**为任务抢占与结果提交提供可靠保护。

## 核心特性

| 能力 | 实现 |
| :--- | :--- |
| **强一致共识** | 自研单 Raft Group 核心，抽象 `Storage` / `Transport` 接口；节点间通过 gRPC + Protobuf 二进制线协议通信（`RequestVote` / `AppendEntries` / `InstallSnapshot`），支持日志复制、快照与故障切换 |
| **嵌入式持久化** | BadgerDB v4 原子持久化 Raft 状态、日志、快照与调度状态机数据，无需外部数据库，进程重启零丢失 |
| **拆分式 O(1) 队列** | 以 `task/`、`q/pending/{queue}/{invPriority}/{seq}`、`q/delayed/`、`q/running/`、`q/dlq/`、`q/done/`、`dedup/`、`worker/` 前缀拆分索引，抢占与到期扫描直接利用键序，无需全表排序 |
| **完整调度语义** | 幂等入队、优先级、延迟任务、原子抢占、租约续期、Fencing Token、ACK、指数退避重试、DLQ 与取消 |
| **Leader 自动巡检** | 仅 Leader 执行过期租约回收（Reap）、延迟/重试到期搬运（PromoteDelayed）与完成/取消任务 TTL 清理（GC） |
| **云原生可观测** | `log/slog` 结构化 JSON 日志，`/healthz`、`/readyz`、`/metrics`（Prometheus 文本格式）及 Docker Compose 3 节点集群编排 |

## 架构设计

```mermaid
flowchart LR
    subgraph Clients["客户端与 Worker"]
        API["HTTP Client / raftctl"]
        WK["Worker"]
    end

    subgraph Cluster["raft-scheduler 集群"]
        GW["任意节点 HTTP Gateway<br/>JSON API · /healthz · /metrics"]
        L["Leader"]
        F1["Follower"]
        F2["Follower"]
        GW -->|"写请求"| L
        GW -.->|"Follower 自动转发"| L
        L <-->|"gRPC + Protobuf"| F1
        L <-->|"gRPC + Protobuf"| F2
    end

    subgraph Storage["BadgerDB v4"]
        LOG[("Raft 日志与快照")]
        SM[("任务状态机<br/>拆分队列索引")]
    end

    API -->|"JSON over HTTP"| GW
    WK -->|"Claim · Heartbeat · Ack · Fail"| GW
    L --> LOG
    L --> SM
    F1 --> LOG
    F2 --> LOG
    L -->|"Leader Reaper<br/>租约回收 · 延迟搬运 · TTL GC"| SM
    GW -.->|"读请求：本节点已 Apply 状态"| SM
```

**一次写请求的完整路径：**

1. 请求进入任意节点的 HTTP Gateway；若当前节点不是 Leader，Gateway 自动将请求代理转发至 Leader。
2. Leader 将操作封装为确定性 `Command` 写入 Raft 日志，并通过 gRPC 复制到多数派节点。
3. 日志提交后，状态机按日志索引顺序 Apply，在单个 BadgerDB 事务中更新任务记录与队列索引，并唤醒等待中的 HTTP 调用。
4. Follower 同样按序 Apply 并维护本地状态；读请求直接读取本节点已 Apply 的状态（可能略滞后于 Leader）。
5. Leader 后台 Reaper 周期性执行租约回收、延迟任务提升与 TTL 清理。

## 快速启动

### 方式一：Docker Compose 一键启动 3 节点集群

```bash
cd deployments
docker compose up --build
```

启动后即可访问：

| 服务 | 地址 |
| :--- | :--- |
| 节点 0 / 1 / 2 HTTP API | `http://127.0.0.1:18080` / `18081` / `18082` |
| Prometheus | `http://127.0.0.1:19090` |
| 示例 Worker | `worker1`、`worker2` 自动注册并消费 `default` 队列 |

30 秒冒烟测试：

```bash
# 查看集群状态
curl -s http://127.0.0.1:18080/v1/cluster/status

# 提交一个任务
curl -s -X POST http://127.0.0.1:18080/v1/tasks \
  -H 'Content-Type: application/json' \
  -d '{"queue":"default","type":"demo","payload":"{\"msg\":\"hello\"}","priority":10}'

# 查看队列统计
curl -s http://127.0.0.1:18080/v1/queues/stats
```

### 方式二：本地构建与单节点运行

```bash
# 编译全部二进制到 bin/
go build -o bin/scheduler ./cmd/scheduler
go build -o bin/worker ./cmd/worker
go build -o bin/raftctl ./cmd/raftctl

# 启动单节点（示例）
./bin/scheduler -id=0 -raft-addr=:9000 -http-addr=:8080 \
  -peers=127.0.0.1:9000 -http-peers=http://127.0.0.1:8080 -data-dir=./data/node-0

# 另开终端启动 Worker
./bin/worker -id=worker-1 -endpoints=http://127.0.0.1:8080 -queue=default

# 使用 raftctl 操作
./bin/raftctl -endpoint=http://127.0.0.1:8080 status
./bin/raftctl -endpoint=http://127.0.0.1:8080 -queue=default -type=demo -payload='{"msg":"hello"}' enqueue
./bin/raftctl -endpoint=http://127.0.0.1:8080 stats
```

## 任务生命周期

```mermaid
stateDiagram-v2
    [*] --> pending: Enqueue
    [*] --> delayed: Enqueue + delay_seconds
    delayed --> pending: PromoteDelayed 到期
    pending --> running: Claim 颁发租约与 Fencing Token
    running --> succeeded: Ack
    running --> delayed: Fail 指数退避
    running --> pending: 租约过期 Reap
    running --> dead: Fail 或 Reap 耗尽重试
    pending --> canceled: Cancel
    delayed --> canceled: Cancel
    running --> canceled: Cancel
    succeeded --> [*]: 24h TTL GC
    canceled --> [*]: 24h TTL GC
```

| 语义 | 行为 |
| :--- | :--- |
| **幂等入队** | 相同 `idempotency_key` 返回已有任务，不重复入队 |
| **优先级** | 范围 `0–9999`，数值越大越优先；键中使用反向优先级保证高优先级任务先被抢占 |
| **延迟任务** | `delay_seconds > 0` 进入 `delayed`，到期后由 Leader 搬回 `pending` |
| **租约与续期** | Claim 返回 `attempt_token` 与租约截止时间；Worker 通过 Heartbeat 延长租约 |
| **Fencing Token** | Heartbeat / Ack / Fail 必须匹配 `worker_id + attempt_token`，过期 Worker 返回 `409` |
| **指数退避重试** | 失败后按 `2s × 2^(attempt-1)` 延迟重试（上限 `300s`） |
| **死信队列** | 尝试次数达到 `max_retries` 后标记 `dead` 并写入 `q/dlq/` |
| **租约回收** | Leader 默认每秒巡检过期 `running` 任务：未耗尽重试则重新入队并递增 `attempt_token`，否则转入 DLQ |
| **保留策略** | 成功 / 取消任务默认 24h 后由 GC 清理（由 `Config.RetentionTTL` 控制） |

## HTTP JSON API

| 方法与路径 | 说明 |
| :--- | :--- |
| `GET /healthz` / `GET /readyz` | 存活与就绪探针（无 Leader 时 `/readyz` 返回 `503`） |
| `GET /metrics` | Prometheus 指标抓取端点 |
| `GET /v1/cluster/status` | 节点 Raft 状态、Leader ID 与集群地址 |
| `POST /v1/tasks` | 提交任务（支持 `priority`、`delay_seconds`、`max_retries`、`lease_seconds`、`idempotency_key`） |
| `GET /v1/tasks` / `GET /v1/tasks/{id}` | 查询任务列表（按 `queue` / `status` / `limit` 过滤）与任务详情 |
| `POST /v1/queues/{queue}/claim` | 原子抢占最高优先级待调度任务，颁发租约与 `attempt_token` |
| `POST /v1/tasks/{id}/heartbeat` | 校验 Fencing Token 并延长任务租约 |
| `POST /v1/tasks/{id}/ack` | 校验 Fencing Token 并标记任务完成 |
| `POST /v1/tasks/{id}/fail` | 校验 Fencing Token，按指数退避重试或转入 DLQ |
| `POST /v1/tasks/{id}/cancel` | 取消 `pending` / `delayed` / `running` 任务 |
| `GET /v1/queues/stats` | 按队列与状态聚合统计 |
| `POST /v1/workers/register` / `GET /v1/workers` | Worker 注册心跳与列表查询 |

完整调用示例：

```bash
# 1. 提交任务（幂等键防止重复入队）
curl -s -X POST http://127.0.0.1:18080/v1/tasks \
  -H 'Content-Type: application/json' \
  -d '{
    "queue": "default",
    "type": "send-email",
    "payload": "{\"to\":\"dev@example.com\"}",
    "priority": 10,
    "max_retries": 3,
    "lease_seconds": 30,
    "idempotency_key": "welcome-mail-42"
  }'

# 2. Worker 原子抢占（返回 task.id 与 attempt_token）
curl -s -X POST http://127.0.0.1:18080/v1/queues/default/claim \
  -H 'Content-Type: application/json' \
  -d '{"worker_id":"worker-1","lease_seconds":15}'

# 3. 长任务续约
curl -s -X POST http://127.0.0.1:18080/v1/tasks/task-1/heartbeat \
  -H 'Content-Type: application/json' \
  -d '{"worker_id":"worker-1","attempt_token":1,"lease_seconds":15}'

# 4. 成功确认
curl -s -X POST http://127.0.0.1:18080/v1/tasks/task-1/ack \
  -H 'Content-Type: application/json' \
  -d '{"worker_id":"worker-1","attempt_token":1,"result":"sent"}'

# 5. 失败上报（未耗尽重试则退避重试，耗尽后进入 DLQ）
curl -s -X POST http://127.0.0.1:18080/v1/tasks/task-1/fail \
  -H 'Content-Type: application/json' \
  -d '{"worker_id":"worker-1","attempt_token":1,"error":"smtp timeout"}'
```

> 写请求可由任意节点接收，Follower 会自动代理转发至 Leader；转发失败时返回 `421` 与当前 Leader 信息。常见错误码：`404` 任务不存在或队列为空，`409` Fencing Token 不匹配或非法状态转换，`504` Raft 提交超时。

## 可观测性

- **日志**：`log/slog` 输出结构化 JSON 日志，携带 `node_id` / `worker_id` 等上下文字段。
- **探针**：`/healthz` 用于存活检查，`/readyz` 反映集群是否已有 Leader。
- **指标**：`/metrics` 以 Prometheus `0.0.4` 文本格式导出，零额外依赖。

| 指标 | 说明 |
| :--- | :--- |
| `raft_node_is_leader` / `raft_node_term` | 当前节点是否 Leader、当前任期 |
| `raft_node_commit_index` / `raft_node_last_applied` | 已提交与已应用日志索引 |
| `raft_node_last_log_index` / `raft_node_last_included_index` | 最新日志索引与快照索引 |
| `raft_scheduler_enqueue_total{status="ok\|err"}` | 入队成功 / 失败计数 |
| `raft_scheduler_claim_total{status="ok\|empty"}` | 抢占成功 / 队列为空计数 |
| `raft_scheduler_ack_total` / `fail_total` / `cancel_total` / `heartbeat_total` | 任务生命周期操作计数 |
| `raft_scheduler_forwarded_requests_total` | Follower 转发至 Leader 的请求数 |
| `raft_scheduler_queue_tasks{queue,status}` | 各队列不同状态的任务数量 |

## 测试与基准

```bash
# 静态检查与竞态测试
go vet ./...
go test -race ./...

# 运行基准
go test -bench=. -benchmem -benchtime=50x -run=^$ ./internal/scheduler

# 或使用 Makefile
make all      # vet + test + build
make race     # go test -race ./...
make bench    # 全部基准
```

实测数据（`linux/amd64`，`Intel(R) Xeon(R) Gold 5218R @ 2.10GHz`，单节点 BadgerDB 持久化 + gRPC Raft 栈，单 goroutine 串行基准）：

| 基准项 | 单次耗时 | 约合吞吐 | 内存分配 |
| :--- | :--- | :--- | :--- |
| `BenchmarkEnqueueSingleNode` | `243,646 ns/op` | ~4,104 ops/s | 176 KB/op，238 allocs/op |
| `BenchmarkFullLifecycleSingleNode`（Enqueue + Claim + Ack） | `553,500 ns/op` | ~1,807 完整周期/s（~5,420 Raft ops/s） | 506 KB/op，1,028 allocs/op |

> 以上为单 goroutine 串行基准，用于反映当前单条 BadgerDB 事务 + Raft 日志路径的真实开销，数值会随机器与磁盘性能波动。后续若需更高并发吞吐，可继续演进批量日志 Apply（group commit）与多 Raft 分片。

## 项目结构

```text
raft-scheduler/
├── api/proto/
│   └── raft.proto           # Raft 内部 gRPC / Protobuf 契约
├── cmd/
│   ├── scheduler/           # 调度节点主程序（gRPC Raft + HTTP JSON + BadgerDB）
│   ├── worker/              # 示例无状态 Worker（注册、抢占、心跳、执行、ACK）
│   └── raftctl/             # CLI 管理工具
├── internal/
│   ├── consensus/           # Raft 核心、Storage/Transport 抽象、Protobuf 编解码与 gRPC 传输层
│   ├── storage/             # BadgerDB v4 持久化封装与前缀/范围扫描
│   ├── scheduler/           # 任务状态机、拆分式队列键设计、Apply 原子事务、Leader Reaper
│   ├── server/              # 对外 HTTP JSON 网关与 Follower → Leader 透明转发
│   └── metrics/             # 零额外依赖 Prometheus 文本格式指标导出
├── deployments/
│   ├── Dockerfile           # 多阶段构建镜像
│   ├── docker-compose.yml   # 3 节点集群 + 2 Worker + Prometheus
│   └── prometheus.yml       # Prometheus 抓取配置
├── Makefile
├── CONTRIBUTING.md
└── LICENSE
```

## Roadmap

- [x] 单 Raft Group 共识核心与 BadgerDB v4 持久化
- [x] gRPC + Protobuf 节点通信、快照与故障切换
- [x] HTTP JSON 网关、Follower 转发与 Prometheus 指标
- [x] 幂等、优先级、延迟、租约、Fencing Token、重试 / DLQ
- [ ] 批量日志 Apply（group commit）提升并发吞吐
- [ ] 多 Raft 分片与动态扩缩容
- [ ] Web 控制台与任务查询索引优化
- [ ] OpenTelemetry 链路追踪

## 参与贡献

欢迎提交 Issue 与 PR，流程见 [CONTRIBUTING.md](CONTRIBUTING.md)。提交前请确保：

```bash
gofmt -w .
go vet ./...
go test -race ./...
```

如果你正在寻找切入点，可以从 Roadmap 中的 group commit、多 Raft 分片或 Web 控制台开始。

## License

[Apache License 2.0](LICENSE)
