# Design: Redis 任务 Payload 自动压缩

## Context

详见 `proposal.md` 的 **Why** 部分。从代码现状来看：
- Redis 客户端在 `app/main.py`、`app/worker_scheduler.py`、`app/admin.py` 中均已配置 `decode_responses=False`，原生支持写入与读取二进制 `bytes`。
- 全仓库 Redis Lua 脚本（`enqueue.lua`、`pull.lua`、`ack.lua`、`nack.lua`、`reap_lease.lua`、`expire_task.lua`）均不解析 `payload` 字段内容，只做二进制安全透传或清理。
- 写入入口集中于 `app/services/dispatcher.py` 的 `build_task_hash_fields()`（覆盖 `submit_task`、`submit_batch`、`retry_task`）以及 `app/services/delivery_dispatcher.py`（约第 161 行）的事件投递投影。
- 读取入口集中于 `app/services/dispatcher.py` 的 4 处：`pull_tasks`（`row[3]`，约第 999 行）、`ack` 数据库兜底回填（`HGETALL`，约第 1320 行）、`_enqueue_terminal_flush`（约第 1765 行）和 `_get_task`（`HGETALL`，约第 1832 行）。

## Goals / Non-Goals

**Goals:**
- 在不新增第三方依赖的前提下，显著降低积压任务在 Redis 中的 `payload` 内存占用。
- 实现写入自动压缩/回退与读取自动识别，做到零停机滚动升级与存量数据无迁移兼容。
- 将编码/解码逻辑内聚到单一模块与辅助函数，避免在业务路径散落压缩代码。

**Non-Goals:**
- 不改变对外 HTTP API、SDK、MySQL 表结构与 Redis Lua 脚本。
- 不实现跨任务字典压缩（如 zstd dictionary）或对象存储外置（Claim-Check）。

## Decisions

### 1. 编码格式与魔数前缀
- **决定**：压缩后格式为 `b"\x01" + zlib.compress(raw_json_bytes, level)`；未压缩时直接存 `raw_json_bytes`（UTF-8 编码的紧凑 JSON）。
- **理由**：
  - 合法 RFC 8259 JSON 字节流的首字节只能是空白符、`{`、`[`、`"`、数字、`t`、`f`、`n` 或 `-`，绝不可能出现 `0x01`，因此 1 字节魔数零歧义且开销极小。
  - 直接存二进制 `bytes` 而非 Base64，避免 Base64 带来的 33% 额外体积膨胀。
- **备选方案**：在 Redis Hash 中额外存一个 `payload_enc: "zlib"` 字段。未采用原因：每个任务会多出一个 Hash field 的键名与元数据内存开销，与减重目标相悖。

### 2. 压缩算法、默认级别与阈值
- **决定**：使用 Python 标准库 `zlib`，默认 `level=1`（最快压缩级别），默认阈值 `512` 字节，默认开启，并均可通过环境变量配置：
  - `REDIS_PAYLOAD_COMPRESSION_ENABLED=true`
  - `REDIS_PAYLOAD_COMPRESSION_THRESHOLD_BYTES=512`
  - `REDIS_PAYLOAD_COMPRESSION_LEVEL=1`
- **理由**：
  - `zlib` 为 Python 标准库，零新增依赖、部署无 C 扩展兼容风险。
  - `level=1` 在 JSON 文本上通常能以最低 CPU 消耗拿到 60%–80% 的压缩率；`512` 字节阈值可跳过极小 `payload` 以避免无谓 CPU 消耗。
  - 当 `1 + len(compressed) >= len(raw)` 时自动回退为明文，保证压缩不会产生负收益。
- **备选方案**：`lz4` 或 `zstandard`。虽然速度/压缩率可能更优，但需引入第三方依赖；未来若有更高性能诉求，可通过新增前缀字节（如 `b"\x02"`）平滑扩展。

### 3. 写入与读取收口点（规避 UTF-8 解码陷阱）
- **写入收口**：
  - 将 `build_task_hash_fields()` 的 `payload_json: str` 参数扩展为 `payload_value: str | bytes`（返回类型 `dict[str, str | bytes]`），由调用方或辅助函数传入 `encode_redis_payload(...)` 的结果。
  - `dispatcher.py` 的 `submit_task`、`submit_batch`、`retry_task` 以及 `delivery_dispatcher.py` 的投影路径统一使用 `self.settings` 中的压缩配置进行编码。
- **读取收口与关键避坑点**：
  - 当前 `dispatcher.py` 中的 `ack` 兜底（~L1320）、`_enqueue_terminal_flush`（~L1765）、`_get_task`（~L1832）均使用 `{_decode(k): _decode(v) for k, v in raw.items()}` 对整个 Hash 做 UTF-8 解码。如果 `payload` 是 `zlib` 压缩二进制，直接调用 `_decode(v)` 会抛出 `UnicodeDecodeError`。
  - **决定**：新增辅助函数（例如 `_decode_task_hash(raw: dict[Any, Any]) -> tuple[dict[str, str], bytes | str | None]` 或在 `_decode_task_hash` 中保留 `payload` 字段为原始 `bytes`），然后统一将原始 `payload` 交给 `decode_redis_payload(raw_payload)` 解析。`pull_tasks` 直接将 `row[3]`（原始 `bytes`）交给 `decode_redis_payload()`，不先经过 `_decode()`。
- **异常边界**：若压缩数据损坏（`zlib.error`）或 JSON 非法（`json.JSONDecodeError`），直接向上抛出明确异常而非静默返回空对象 `{}`，避免掩盖数据损坏问题。

## Risks / Trade-offs

- **[CPU 开销增加]** → 默认采用 `zlib level=1` 与 `512` 字节阈值，并在无收益时跳过压缩；若高并发下 CPU 成为瓶颈，可通过 `REDIS_PAYLOAD_COMPRESSION_ENABLED=false` 或调高阈值在线关闭/收紧。
- **[HGETALL 遗漏 raw bytes 处理导致线上报错]** → 统一收敛到安全解码辅助函数，并在集成测试中覆盖 `pull`、`ack` 兜底、`_enqueue_terminal_flush`、`_get_task` 四条读取路径。
- **[回滚时旧版本无法识别 `b"\x01"` 前缀]** → 按下方 Migration Plan 先关开关排空再回滚代码。

## Migration Plan

1. **上线（零停机滚动升级）**：新版本同时兼容明文 JSON 与 `b"\x01"` 压缩格式，直接滚动发布即可。存量未压缩任务无需迁移。
2. **回滚策略**：
   - 若仅需停用压缩：设置 `REDIS_PAYLOAD_COMPRESSION_ENABLED=false` 并重启，新任务立即恢复明文写入，已压缩任务仍可由当前版本正常消费。
   - 若需降级回不含解码逻辑的旧版本代码：必须先将 `REDIS_PAYLOAD_COMPRESSION_ENABLED=false`，等待 Redis 中存量以 `b"\x01"` 开头的 `payload` 任务全部消费或过期后，再执行代码回滚。
