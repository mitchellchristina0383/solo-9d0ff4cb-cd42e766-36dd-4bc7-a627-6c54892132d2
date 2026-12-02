# 交付核对与实测记录

日期：2026-12-02　工作区：`/workspace`

## 1. 本次改动清单

| 路径 | 说明 |
| --- | --- |
| `app/engine.py` | 新增 `ReadGroup`（一次读盘）与每块 `Entry`：相邻两块合成一次文件读取、窗口仍按两块计；`BlockReadError`；闸门感知的合并决策；短读/失败尾部处理；`file_reads`/`block_reads` 双计数；读点仅在成功交付后前进 |
| `app/blocks.py` | `FileSource.read_range`（一次 `pread`，按镜像原长度截断，末块不补到 4 KiB 由上层处理）、`PatternSource.read_range`；`InstrumentedBackend.read_blocks`（相邻合并、逐块 `on_block` 交付、短读补读、失败拆单读）、日志新增 `file_read`/`blocks`/`count`/`delivered_bytes`/`failed_blocks` |
| `app/gate.py` | 新增只读 `is_armed()` / `would_hold()`，供“闸门挂一块时不合并”的决策 |
| `app/main.py` | `next` 响应新增 `coalesced_read`、`file_reads`；`/v1/read-log` 同时返回 `file_reads` 与 `block_reads`/`disk_reads`；读失败 502 `BLOCK_READ_FAILED`（读点不动）；seek/release/reset 带双计数 |
| `app/static/index.html` | 主计数改为“文件读取调用数”，保留按块计数；新增合读次数/失败块；日志表新增覆盖块与交付字节 |
| `tests/` | 24 个 pytest（新增 9 个：相邻合读、闸门拆分、短读、合读失败、跳读交错不补读、末块补零、API 双计数、HTTP 短读、HTTP 502） |
| `scripts/e2e_demo.py` | 场景 A 按 `blocks` 统计并断言双计数；新增场景 C（合读短读 + 跳读交错，受控后端进程内） |
| `README.md` / `docs/*.txt` | 同步说明与原始实测输出 |

## 2. 核对命令与结果

| 核对项 | 命令 | 结果 |
| --- | --- | --- |
| 语法编译 | `python -m compileall -q app scripts tests` | 通过 |
| 单元/集成测试 | `python -m pytest -q` | **24 passed**（`docs/pytest-run.txt`） |
| Compose 配置 | `docker compose config`（v2.32.4 静态二进制） | 解析通过：服务 `prefetch-api`，端口 `8000:8000`，只读挂载 `./sample-images:/data/images:ro`，healthcheck 完整 |
| Docker 实跑 | `dockerd`（静态二进制 27.5.1） | **无法执行**：非 root、无 unprivileged userns，`dockerd needs to be started with root privileges` |
| 活体服务 | `IMAGE_PATH=.../sample-disk.img uvicorn app.main:app --port 8010` | `/healthz` 200；`/docs`、`/openapi.json`、`/` 200；日志无异常栈 |
| 端到端实测 | `python scripts/e2e_demo.py http://127.0.0.1:8010` | **ALL 58 CHECKS PASSED**（`docs/e2e-run.txt`，退出码 0） |

## 3. 关键语义的实测证据

1. **合读一次文件读取**：取块 0 后 settle，`ready=[1,2]` 且日志中
   `file_read=N, blocks=[1,2], delivered_bytes=8192, kind=coalesced`；
   `file_reads=2, block_reads=3`（`test_adjacent_window_blocks_share_one_file_read_but_two_entries`、
   E2E 场景 A）。窗口 `active_count==2`，合读按两块计。
2. **逐块交付 4 KiB**：上述 `next` 两次分别返回块 1、块 2，`block_size=4096`，
   `coalesced_read=true`，内容解码回块号正确。
3. **闸门挂一块、另一块先读**：`PrefetchGate.arm(2)` 后第二窗口块被 hold，块 1 已
   ready 并可取出，块 2 仍 `paused_block=2`；日志显示相邻对**未合并**为两次单块读
   （`test_gate_hold_on_one_block_does_not_block_its_neighbour`）。
4. **短读先交付完整块**：合读 `(1,2)` 只返回 4096 字节时块 1 立即 ready，块 2 被单独
   补读一次（reads=`[0,1,2,2]`）；块 1 不再重读（`test_short_merged_read_...`、
   E2E 场景 C）。
5. **跳读交错**：短读尾部仍被 hold 时 `seek(8)` → `discarded=[1,2]`；新窗口首块可取；
   旧尾部放行后只计一次 `late_discarded`，且**没有为被弃置块发起补读**
   （reads=`[0,1,2,2,8,9]`，场景 C）。
6. **失败只在单读失败时报**：整个合读抛错 → 拆单块读；块 1 成功 ready、块 2 失败进入
   `failed_blocks`；`next` 块 2 抛 `BlockReadError`，`pointer` 保持 2；HTTP 层为 502
   `BLOCK_READ_FAILED`，连续两次失败后读点仍为 0，恢复后重试同块成功
   （`test_failed_merged_call_...`、`test_block_read_failure_...`）。
7. **末块按原长度**：`FileSource.read_range` 对 2 块 + 1000 字节的镜像只请求实际长度；
   末块 `len==4096` 且 1000 字节之后全为 0（`test_last_partial_block_...`）。
8. **双计数**：`GET /v1/read-log` 返回 `file_reads=2, block_reads=3, disk_reads=3,
   coalesced_file_reads=1`，并与日志逐条 `blocks` 一致（`test_read_log_reports_...`）。
9. **原有语义不回归**：顺序复用、占用 ≤ 2、部分重叠跳读、跳后首块秒回（E2E 实测
   2.1 ms，旧块仍 paused）、晚到丢弃计数均保持通过。

## 4. 已知余项

- **未真正执行 `docker compose up --build`**：本沙箱无 root、无 user namespace，
  dockerd 无法启动；`docker compose config` 已校验。请在有 Docker 的环境做最终验收，
  并在 `/docs` 按 README §5 走一遍。
- 短读/失败/跳读交错用受控测试后端（可截短、可失败、可 hold）验证；真实文件后端
  不会按需短读，只有末块可用非整块镜像触发短读。
- 合读上限为相邻两块（窗口本身最多两块），不跨窗口合并。
- 单进程单会话、无鉴权；控制台未做浏览器点击自动化。
