# Enhanced Consistency Transaction API Gateway

基于 Go + Python 的增强一致性事务 API 网关系统。

## 架构概述

- **Go 数据平面** (`go-gateway/`): 高对称路由引擎 + 双向对称限流模块
- **Python 控制平面** (`py-control/`): Raft 共识轮锁管理 + 全局异常仓库 + 精准回滚引擎

## 核心特性

1. **高对称路由**: 请求/响应沿相同路径传输，通过 Path Affinity Table 保证路径对称性
2. **对称限流**: 双向（入站/出站）令牌桶限流，CRDT 计数器实现分区容错同步
3. **Raft 轮锁**: 基于 Raft 共识的公平轮转锁，防止脑裂冲突，fence token 阻止过期持锁
4. **全局异常仓库**: 调用链追踪 + 故障模式分析 + 拓扑排序精准回滚
5. **网络分区容错**: Gossip 故障检测 → 降级模式 → WAL 恢复 → 分区愈合重同步

## 极限边界处理

| 场景 | 机制 |
|------|------|
| 网络分区 | Gossip 检测 → 降级模式 → 本地配额限流 → WAL 重放恢复 |
| 脑裂 | Raft 多数派（锁操作需多数确认）+ Fence Token + 节点 Generation |
| 节点故障 | WAL 重放 + Raft 重新选举(300ms) + 路径表失效处理 |
| 级联故障 | 异常调用链追踪 → 拓扑排序 → 逆序补偿回滚 |

## 快速开始

```bash
# 构建
make all

# 运行测试
make test

# Docker 集群启动 (3 网关 + 3 控制节点)
docker-compose up --build
```

## 项目结构

```
├── proto/                   # gRPC Protobuf 定义
├── go-gateway/              # Go 数据平面
│   ├── cmd/gateway/         # 入口
│   ├── internal/router/     # 对称路由引擎
│   ├── internal/ratelimit/  # 双向限流器
│   ├── internal/partition/  # 分区检测 + Fence 管理
│   └── internal/txn/        # 事务追踪 + WAL
├── py-control/              # Python 控制平面
│   ├── src/lock_manager/    # Raft 引擎 + 轮锁
│   ├── src/exception_repo/  # 异常仓库 + 回滚引擎
│   ├── src/consensus/       # 共识组件
│   └── src/grpc_services/   # gRPC 服务层
├── deploy/                  # Docker 部署
└── integration-tests/       # 集成测试
```
