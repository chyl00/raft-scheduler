# 🚀 Raft Scheduler - 云原生分布式任务调度中心

[![Go Version](https://img.shields.io/badge/Go-1.25.2+-00ADD8?style=for-the-badge&logo=go)](https://golang.org/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg?style=for-the-badge)](LICENSE)
[![PRs Welcome](https://img.shields.io/badge/PRs-welcome-brightgreen.svg?style=for-the-badge)](CONTRIBUTING.md)
[![Raft](https://img.shields.io/badge/Raft-Consensus-FF6F00?style=for-the-badge)](https://raft.github.io/)
[![BadgerDB](https://img.shields.io/badge/BadgerDB-Embedded-FFD700?style=for-the-badge)](https://github.com/dgraph-io/badger)


<p align="center">
  <b>基于 Raft 强一致 KV 引擎构建的轻量级、工业级分布式任务调度系统</b>
</p>

---

## ✨ 核心特性

| 特性 | 说明 |
|:---|:---|
| **🔐 强一致性** | 基于 Raft 共识算法，所有任务状态变更全局一致，杜绝脑裂与重复调度 |
| **⚡ 高性能** | 单集群支持万级 QPS 调度吞吐，拆分式队列存储保证 O(1) 操作复杂度 |
| **🛡️ 高可靠** | 任意少数节点宕机不中断服务，已提交任务零丢失，Worker 宕机自动自愈 |
| **📦 轻量级** | 纯 Go 嵌入式架构，零外部数据库依赖，容器化一键部署 |
| **🔧 云原生** | 原生适配 Prometheus 指标采集与结构化日志，开箱即用 |
| **🎯 调度语义** | 原子入队/出队、超时巡检、条件重置、过期清理，贴合业务场景 |

---
