# Spec Delta

## ADDED Requirements

### Requirement: 运行中任务 Redis Payload 阈值自动压缩与向后兼容读取

服务端在将任务 `payload` 写入 Redis `cs:task:<task_id>` Hash 时，SHALL 支持基于可配置开关与字节阈值的自动透明压缩，并在所有从 Redis 读取 `payload` 的路径中透明还原为原始 JSON 对象。

- 当压缩开关启用（默认开启）且序列化后的 UTF-8 JSON 字节长度大于或等于阈值（默认 `512` 字节），并且压缩后（含 1 字节格式前缀 `b"\x01"`）体积严格小于原始字节长度时，服务端 SHALL 以 `b"\x01"` 前缀拼接压缩二进制写入 Redis `payload` 字段。
- 当压缩开关关闭、原始字节长度小于阈值、或压缩后体积不减反增时，服务端 SHALL 直接写入未压缩的 UTF-8 JSON 字节（不加前缀）。
- 服务端从 Redis 读取 `payload` 时（包括任务拉取 `pull`、`ack` 数据库兜底回填、终态刷盘快照与任务详情查询），SHALL 自动识别首字节是否为压缩前缀 `b"\x01"`：命中则解压后解析 JSON，未命中则按未压缩明文 JSON 解析。
- 压缩与解压 MUST 完全封闭在服务端与 Redis 之间，HTTP API 协议、Python SDK、Worker 接入方式、MySQL `task_records.payload` 存储格式与 Redis Lua 脚本行为 SHALL 保持完全不变。

#### Scenario: 大 Payload 自动压缩写入并透明还原
- **WHEN** 压缩开关开启且阈值设置为 `512` 字节，调用方提交、批量提交、重试或事件投递一个序列化后大于 `512` 字节且可压缩的任务 `payload`
- **THEN** Redis `cs:task:<task_id>` 的 `payload` 字段以单字节 `b"\x01"` 开头且总字节长度严格小于原始 JSON 字节长度；后续通过 `pull` 拉取、`GET /api/v1/tasks/{task_id}` 查询、终态刷盘及死信重试时均能透明还原为与原始提交完全一致的 JSON 对象。

#### Scenario: 小 Payload、关闭开关或不可压缩数据回退明文存储
- **WHEN** 任务 `payload` 序列化长度小于阈值，或压缩开关被设为关闭，或压缩后体积（含前缀）不小于原始字节长度
- **THEN** Redis `cs:task:<task_id>` 的 `payload` 字段直接保存未压缩的 UTF-8 JSON 字节（不带 `b"\x01"` 前缀），所有读取路径仍可正常解析。

#### Scenario: 存量未压缩明文任务无缝向后兼容
- **WHEN** Redis 中存在升级前写入的未压缩明文 JSON `payload` 任务 Hash
- **THEN** 升级后的服务端无需执行数据迁移，即可通过 `pull`、`ack` 兜底回填、终态刷盘快照与详情查询正常读取并处理该任务。

#### Scenario: SDK、HTTP API 与 Lua 脚本无感知
- **WHEN** 调用方与 Worker 使用现有未升级的 SDK 和 HTTP 接口提交与消费任务
- **THEN** 请求/响应 JSON 结构与字段保持不变，所有 Lua 脚本无需修改即可正常执行。
