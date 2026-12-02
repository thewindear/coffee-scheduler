[简体中文](README.md) | [English](../en/README.md)

# Coffee Scheduler 官方教程手册

欢迎来到 **Coffee Scheduler** 文档中心！本手册面向初次接触的开发者、业务接入方与运维人员，循序渐进地介绍从本地启动到生产部署、从普通队列到多级结果派发链路的全部核心能力。

## 推荐学习路径

| 章节 | 标题 | 适合人群 | 核心内容 |
|---|---|---|---|
| **01** | [快速开始](./01-quickstart.md) | 所有用户 | 启动 Redis/MySQL、初始化服务与 Token、提交并消费第一个任务、打开 Web 管理后台 |
| **02** | [核心概念与架构](./02-architecture-and-concepts.md) | 所有用户 | Pull 模式架构、Redis 热路径与 MySQL 分区存储、统一 `Task + Event` 正交模型、生命周期状态机、租约/重试/死信 |
| **03** | [服务接入、凭证与权限模型](./03-auth-and-rbac.md) | 架构师 / 管理员 | Service/Credential/Grant 模型、12 种细粒度权限与作用域矩阵、CLI 与 API 管理、HTTPS 与代理配置 |
| **04** | [端到端实战：多层采集与 ETL 流水线](./04-tutorial-amazon-etl-pipeline.md) | 业务开发者 | 基于统一 `Task + Event` 模型实现自驱上报或任务触发、ACK `emit_event` 串联多层 DAG、`trace_id` 追踪与单步补跑 |
| **05** | [Python Worker SDK 与 REST API 指南](./05-sdk-and-api-guide.md) | 业务开发者 | `SchedulerClient`（含 `emit_event` / `get_trace`）与 `Worker`（`EmitEvent`）、自动续租、超时控制、回执 16KB 限制、完整 REST API 速查 |
| **06** | [Web 管理后台指南](./06-web-admin-ui.md) | 运维 / 管理员 | 总览、任务中心、事件中心与多跳 Trace 链路、单步补跑、死信批量重跑、队列暂停/纳管、Worker 监控、Cron 预览、事件类型与服务权限管理 |
| **07** | [生产部署与运维排障](./07-deployment-and-operations.md) | 运维 / SRE | API 与独立 Scheduler 分离部署、Docker 多阶段构建、全量环境变量表、压测、Prometheus 指标、结构化日志与 FAQ |

## 快速导航

- 仓库主页：[README.md](../../README.md)
- 一键全功能实测脚本：[scripts/test_amz_full_flow.py](../../scripts/test_amz_full_flow.py)
- 文档检查双订阅示例：[examples/README.md](../../examples/README.md)
