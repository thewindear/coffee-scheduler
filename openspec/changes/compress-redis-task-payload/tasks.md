# Tasks

## 1. 配置与编解码模块

- [x] 1.1 在 `app/core/config.py` 新增 `redis_payload_compression_enabled`（默认 `True`）、`redis_payload_compression_threshold_bytes`（默认 `512`，`ge=0`）、`redis_payload_compression_level`（默认 `1`，`ge=1, le=9`），并在 `.env.example` 与 `.env.prod.example` 中补充对应环境变量说明；验证 `Settings()` 默认值与边界校验正常通过。
- [x] 1.2 新增 `app/core/payload_codec.py`，实现 `encode_redis_payload`（`b"\x01"` + `zlib.compress`，处理关闭开关、低于阈值与无收益明文回退）和 `decode_redis_payload`（按首字节自动识别压缩与明文 JSON，异常数据直接抛错）。
- [x] 1.3 新增 `tests/test_payload_codec.py`，覆盖大 JSON 压缩与还原、阈值边界、关闭压缩、不可压缩数据回退、存量明文 JSON 解码及损坏数据抛错等场景，验证 `uv run pytest tests/test_payload_codec.py` 通过。

## 2. Redis 读写路径接入

- [x] 2.1 更新 `app/services/dispatcher.py` 中的 `build_task_hash_fields()` 以接收 `payload_value: str | bytes`，并在 `submit_task`、`submit_batch`、`retry_task` 写入 Redis 前统一调用 `encode_redis_payload()`；验证相关调用点不再直接向 Hash 传入未编码的 `payload_json`。
- [x] 2.2 更新 `app/services/delivery_dispatcher.py` 的事件投递投影写入路径，使用 `self.settings` 中的压缩配置调用 `encode_redis_payload()`；验证投影写入的 `cs:task:<task_id>` Hash 遵循同一压缩规则。
- [x] 2.3 在 `app/services/dispatcher.py` 新增安全的 Hash 解码辅助函数（保留 `payload` 为原始 `bytes`），并更新 `pull_tasks`（`row[3]`）、`ack` 数据库兜底回填（`HGETALL`）、`_enqueue_terminal_flush` 快照及 `_get_task`（`HGETALL`）四处读取路径统一使用 `decode_redis_payload()`；验证二进制 `payload` 不会触发 `UnicodeDecodeError`。

## 3. 集成验证与质量检查

- [x] 3.1 新增/补充集成测试，验证超过阈值的任务写入 Redis 后以 `b"\x01"` 开头且体积明显小于原始 JSON，并覆盖 `submit`/`batch`/`pull`/`ack` 兜底/`nack`/`_get_task`/`retry`/事件投递全链路以及存量未压缩明文 Hash 的向后兼容性；验证对应测试全部通过。
- [x] 3.2 运行 `uv run pytest` 和 `uv run ruff check .`，验证全量测试通过且代码风格检查无报错。
