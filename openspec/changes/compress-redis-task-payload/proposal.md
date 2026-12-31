# Proposal: Redis 任务 Payload 自动压缩

## Why

当前 `redis-task-storage` 已对终态任务（`SUCCEEDED` / `DEAD`）清理大字段并设置短 TTL，但处于 `READY` / `DELAYED` 积压状态的任务仍将未压缩的完整 JSON `payload` 常驻在 `cs:task:<task_id>` Hash 中且无 TTL。当队列出现任务积压时，Redis 内存会随积压任务数量与单条 `payload` 体积线性暴涨。在服务端 ↔ Redis 层对超过阈值的 `payload` 进行自动透明压缩，可在不改动 SDK、HTTP API 与 Lua 脚本的前提下大幅降低积压期的 Redis 内存占用（JSON 通常可压缩 60%–85%）。

## What Changes

- **新增服务端 Redis Payload 编解码模块**（`app/core/payload_codec.py`）：
  - 基于 Python 标准库 `zlib`（零新增依赖）提供 `encode_redis_payload` 与 `decode_redis_payload`。
  - 使用 1 字节二进制魔数前缀 `b"\x01"` 标识压缩后的 `payload`（合法 RFC 8259 JSON 字节流永远不会以 `\x01` 开头），未压缩场景直接存原始 UTF-8 JSON 字节。
  - 当压缩关闭、原始字节长度未达到阈值、或压缩后体积（`1 + len(compressed)`）不小于原始字节长度时，回退为未压缩明文存储。
- **新增压缩配置项**（`app/core/config.py`、`.env.example`、`.env.prod.example`）：
  - `redis_payload_compression_enabled: bool = True`
  - `redis_payload_compression_threshold_bytes: int = Field(default=512, ge=0)`
  - `redis_payload_compression_level: int = Field(default=1, ge=1, le=9)`
- **写入路径统一编码**（`app/services/dispatcher.py`、`app/services/delivery_dispatcher.py`）：
  - 更新 `build_task_hash_fields()` 以接受编码后的 `bytes | str` `payload` 值。
  - 在 `submit_task`、`submit_batch`、任务重试（`retry_task`）以及事件投递投影（`delivery_dispatcher.py`）写入 Redis 前统一调用编码函数。
- **读取路径透明解码与安全 Hash 解码**（`app/services/dispatcher.py`）：
  - 覆盖所有从 Redis 读取 `payload` 的位置：`pull_tasks`（`row[3]`）、`ack` 数据库兜底回填（`HGETALL`）、`_enqueue_terminal_flush`（终态刷盘快照）以及 `_get_task`（详情查询 `HGETALL`）。
  - 对 `HGETALL` 结果解码时保留 `payload` 字段为原始 `bytes` 再交给 `decode_redis_payload()`，避免对二进制压缩数据执行 UTF-8 解码引发 `UnicodeDecodeError`。
- **完全向后兼容**：
  - 升级前已存在于 Redis 中的未压缩明文 JSON 任务无需迁移即可正常读取、拉取、刷盘与查询；HTTP API、SDK、Worker 均无需更新。

## Capabilities

### Modified Capabilities
- `redis-task-storage`: 新增运行中任务 Redis `payload` 阈值自动压缩与向后兼容读取要求（压缩写入规则、未达阈值/无收益/关闭时明文回退、存量未压缩数据无缝兼容、SDK/HTTP API/Lua 不变）。

## 不包含 / Non-goals

- 不改动 HTTP API 协议、Python SDK、Worker 接入方式、MySQL `task_records.payload` 存储格式或 Web 管理后台。
- 不修改任何 Redis Lua 脚本（`enqueue.lua`、`pull.lua`、`ack.lua`、`nack.lua`、`reap_lease.lua`、`expire_task.lua` 等）。
- 不涉及队列深度限流（`max_depth`）、远期延迟任务滞留 MySQL 按窗口加载、或有界热窗口溢写（Bounded Hot Window）等架构级内存封顶方案（后续作为独立 change 处理）。
- 不引入第三方压缩库依赖（如 `zstandard`、`lz4`），首期使用 Python 标准库 `zlib`。

## Impact

- **Backend**:
  - `app/core/payload_codec.py`（新增）
  - `app/core/config.py`
  - `app/services/dispatcher.py`
  - `app/services/delivery_dispatcher.py`
- **Config / Docs**:
  - `.env.example`
  - `.env.prod.example`
- **Tests**:
  - `tests/test_payload_codec.py`（新增单元测试）
  - 相关集成测试（压缩写入验证、全链路透明读写、存量明文兼容）
