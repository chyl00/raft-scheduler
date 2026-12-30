# Raft Scheduler - 云原生分布式任务调度中心

[![Go Version](https://img.shields.io/badge/Go-1.26+-00ADD8?style=flat-square&logo=go)](https://golang.org/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg?style=flat-square)](LICENSE)
[![PRs Welcome](https://img.shields.io/badge/PRs-welcome-brightgreen.svg?style=flat-square)](CONTRIBUTING.md)
[![Raft](https://img.shields.io/badge/Raft-Single%20Group-FF6F00?style=flat-square)](api/proto/raft.proto)
[![BadgerDB](https://img.shields.io/badge/BadgerDB-v4%20Embedded-FFD700?style=flat-square)](https://github.com/dgraph-io/badger)

基于自研单 Raft Group 共识核心与 BadgerDB v4 嵌入式存储构建的轻量级分布式任务调度中心。**节点内部使用 gRPC + Protobuf（`api/proto/raft.proto`），外部提供 HTTP JSON API，并支持 Follower → Leader 透明转发与 Prometheus 指标导出。**

---

## 核心特性

| 特性 | 实现说明 |
| :--- | :--- |
| **强一致共识** | 自研单 Group Raft 核心（抽象 `Storage` / `Transport` 接口），节点间通过 gRPC + Protobuf 二进制线协议通信（`RequestVote` / `AppendEntries` / `InstallSnapshot`） |
| **嵌入式持久化** | 基于 BadgerDB v4 原子持久化 Raft 状态、快照与调度状态机数据，进程重启零丢失 |
| **拆分式 O(1) 队列** | 按 `task/`、`q/pending/{queue}/{invPriority}/{seq}`、`q/delayed/`、`q/running/`、`q/dlq/`、`q/done/`、`dedup/`、`worker/` 前缀拆分索引 |
| **主流调度语义** | 支持原子入队（幂等键 + 优先级 + 延迟）、原子抢占（租约 + `AttemptToken` Fencing Token）、心跳续期、ACK、失败指数退避重试 / DLQ 死信队列、取消 |
| **Leader 后台巡检** | 仅 Leader 执行超时租约回收（Reaper）、延迟/重试到期搬运（PromoteDelayed）与终态 TTL 清理（GC） |
| **云原生可观测** | 结构化 JSON 日志（`log/slog`）、`/healthz`、`/readyz`、`/metrics`（Prometheus `0.0.4` 文本格式）及 Docker Compose 3 节点集群编排 |

---

## 架构与目录结构

```text
raft-scheduler/
├── api/proto/
│   └── raft.proto           # Raft 内部 gRPC/Protobuf 契约
├── cmd/
│   ├── scheduler/           # 调度节点主程序（gRPC Raft + HTTP JSON + BadgerDB）
│   ├── worker/              # 示例无状态 Worker（注册、抢占、心跳、执行、ACK）
│   └── raftctl/             # CLI 管理工具
├── internal/
│   ├── consensus/           # 自研 Raft 核心、Storage/Transport 接口、Protobuf 编解码与 gRPC 传输层
│   ├── storage/             # BadgerDB v4 持久化封装与前缀/范围扫描
│   ├── scheduler/           # 任务状态机、拆分式队列键设计、Apply 原子事务、Leader Reaper
│   ├── server/              # 对外 HTTP JSON 网关与 Follower → Leader 透明转发
│   └── metrics/             # 零额外依赖 Prometheus 文本格式指标导出
├── deployments/
│   ├── Dockerfile           # 多阶段构建镜像
│   ├── docker-compose.yml   # 3 节点集群 + 2 Worker + Prometheus
│   └── prometheus.yml       # Prometheus 抓取配置
├── LICENSE
├── CONTRIBUTING.md
└── Makefile
```

---

## 快速启动

### 方式一：Docker Compose 一键拉起 3 节点集群 + 2 Worker + Prometheus

```bash
cd deployments
docker compose up --build
```

- 节点 HTTP API：`http://127.0.0.1:18080` / `18081` / `18082`
- Prometheus：`http://127.0.0.1:19090`

### 方式二：本地构建与运行

```bash
# 编译全部二进制到 bin/
go build -o bin/scheduler ./cmd/scheduler
go build -o bin/worker ./cmd/worker
go build -o bin/raftctl ./cmd/raftctl

# 启动单节点（示例）
./bin/scheduler -id=0 -raft-addr=:9000 -http-addr=:8080 \
  -peers=127.0.0.1:9000 -http-peers=http://127.0.0.1:8080 -data-dir=./data/node-0

# 启动 Worker
./bin/worker -id=worker-1 -endpoints=http://127.0.0.1:8080 -queue=default

# 使用 raftctl 操作
./bin/raftctl -endpoint=http://127.0.0.1:8080 status
./bin/raftctl -endpoint=http://127.0.0.1:8080 -queue=default -type=demo -payload='{"msg":"hello"}' enqueue
./bin/raftctl -endpoint=http://127.0.0.1:8080 stats
```

---

## HTTP JSON API 概览

| 方法与路径 | 说明 |
| :--- | :--- |
| `GET /healthz` / `GET /readyz` | 存活与就绪探针 |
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

---

## 测试与实测基准

```bash
go vet ./...
go test -race -v ./...
go test -bench=. -benchmem -benchtime=50x -run=^$ ./internal/scheduler
```

实测数据（`linux/amd64`，`Intel(R) Xeon(R) Gold 5218R @ 2.10GHz`，单节点 BadgerDB 持久化 + gRPC Raft 栈，串行基准）：

| 基准项 | 单次耗时 | 约合吞吐 |
| :--- | :--- | :--- |
| `BenchmarkEnqueueSingleNode` | `205,157 ns/op` | ~4,874 ops/s |
| `BenchmarkFullLifecycleSingleNode`（`Enqueue + Claim + Ack`） | `557,883 ns/op` | ~1,792 完整周期/s（~5,377 Raft ops/s） |

> 注：以上为单 goroutine 串行基准，用于反映当前单条 BadgerDB 事务 + Raft 日志路径的真实开销。后续若需更高并发吞吐，可继续演进批量日志 Apply（group commit）与多 Raft 分片。
