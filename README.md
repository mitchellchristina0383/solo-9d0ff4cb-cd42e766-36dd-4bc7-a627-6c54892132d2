# 盘镜像顺序校验 · 4 KiB 块预读 API（FastAPI + Docker Compose）

为“本地只读盘镜像的顺序校验器”提供预读服务。校验器每次取 **4 KiB** 并推进读点，
也可以把读点移到任意块（跳读）。服务维护**从读点起的两块**预读窗口：

- 有空位就预读读点起的两块；
- 两块相邻且**都需要新读**时合成**一次文件读取**；窗口仍按两块计，
  `next` 仍逐块交付 4 KiB；
- 已预读好 / 正在预读的块按块号合并，**绝不重复读盘**；
- 在途 + 已读好的预读合计**最多 2 块**；
- 跳读后保留仍落在新窗口 `[block, block+1]` 内的预读；范围外的结果晚到即丢弃，
  被丢弃的块既不接收结果也**不发起补读**；
- 跳到旧范围外时，新读点的首块由独立读路径/新窗口提供，**不必等旧合读结束**；
- 闸门挂住合读中的一块时**不合并**，另一块可以先读；
- 合读**短读**时已读齐的块先交付，只补读缺失的尾部；单块读失败才报该块失败，
  读点停在原处；
- 末块按**镜像原长度**判断是否读齐并补零；
- 内置可暂停/放行**一笔预读**的样例闸门，并提供**实际文件读取调用数**、
  **原有按块计数**与读盘日志。

启动后在 <http://localhost:8000/docs> 用 Swagger 试用；另有一个中文控制台
<http://localhost:8000/> 可点按钮完成全部演示。

---

## 1. 需求 → 实现对照

| 需求 | 实现 | 实测证据 |
| --- | --- | --- |
| 每次取 4 KiB 并推进读点 | `POST /v1/blocks/next` → `PrefetchEngine.next_block()`，固定 `BLOCK_SIZE=4096`，返回 `pointer` 处块并 `pointer += 1` | `tests/test_engine.py::test_sequential_reads_reuse...`；E2E 场景 A |
| 读点可移到指定块 | `POST /v1/seek {"block": n}` → `PrefetchEngine.seek()` | E2E 场景 B（seek→16/20）；API 校验越界 400、负数 422 |
| 有空位预读从读点起两块 | `_schedule_locked()` 覆盖 `[p, p+1]`，按容量补位 | 状态 `prefetch.active_blocks` 始终为窗口块 |
| **两块都需新读时合成一次文件读取** | 调度把 `[p, p+1]` 作为一个 `ReadGroup` 提交，后端 `read_range` 一次 `pread` 读 8 KiB，再拆成两个每块 `Entry`；`next` 仍逐块返回 4 KiB | `test_adjacent_window_blocks_share_one_file_read_but_two_entries`；E2E 场景 A：`file_reads=5, block_reads=6`，日志中 `blocks=[1,2]` 一笔 |
| 已预读/在途块不再读盘 | 每块一个 `Entry`+`Future`，按块号合并；同一块的计算只提交一次 | E2E 每块读计数 `{0:1,1:1,2:1,16:1,17:1,18:1}`；引擎测试全镜像 16 块各读 1 次 |
| 在途+已读好 ≤ 2 块 | 调度前检查 `_prefetch_occupancy_locked() >= window(=2)` 即停；峰值占用指标 | 慢盘采样测试 `max_observed <= 2`，`max_occupancy_observed == 2` |
| 跳读保留新范围内预读 | seek 时 `new_targets={b,b+1}`，命中条目保留 | `test_seek_partial_overlap...`（seek 2 保留块 2 并复用） |
| 范围外晚到结果丢掉且不补读 | 弃置条目转 orphan；结果晚到时计数 `late_discarded_results` 且不进入窗口；已就绪的计 `dropped_ready_blocks`；`should_continue()` 阻止对已弃置尾部补读 | `test_seek_away_discards_late_merged_result_without_backfill`；E2E 场景 C |
| 跳到旧范围外首块先于旧合读结束可取 | seek 立即放弃旧条目并启动新窗口；`next` 对未覆盖块走独立 demand/新预读 future，锁不跨 I/O 等待 | 引擎受控慢盘测试 + E2E 场景 C：旧尾部仍被 hold 时新窗口首块可取 |
| 闸门挂住一块时另一块先读 | `PrefetchGate.would_hold()` 在调度/读前检查；会命中的相邻对不合并，拆成两次单块读 | `test_gate_hold_on_one_block_does_not_block_its_neighbour` |
| 合读短读：读齐块先交付、尾部补读 | `_split_delivered()` 逐块完成即 `on_block` 交付；仅对缺失尾部重读一次（可再合并） | `test_short_merged_read_delivers_complete_block_and_backfills_tail`；E2E 场景 C |
| 单读仍失败才报该块失败、读点不动 | 失败合读拆成单块读；`BlockReadError` → HTTP 502 `BLOCK_READ_FAILED`，`pointer` 不变，可重试 | `test_failed_merged_call_splits_and_only_failing_block_is_reported`、`test_block_read_failure_keeps_pointer...` |
| 末块按原长度读齐并补零 | `FileSource.read_range` 以 `size_bytes` 截断请求；`_expected_bytes()` 判断末块是否完整并零填充 | `test_last_partial_block_is_read_to_image_length_and_zero_padded` |
| 内置样例可暂停/放行一笔预读、查看读盘次数 | `app/gate.py` 一次性闸门 + `POST /v1/control/pause|release|status`；`InstrumentedBackend` 双计数与日志 | E2E 58 项断言；`docs/e2e-run.txt` |
| Docker Compose 启动、/docs 试用 | `Dockerfile` + `docker-compose.yml`（挂载 `./sample-images:/data/images:ro`） | 见 §7 实测与 §8 余项 |

## 2. 目录结构

```
/workspace
├── app/
│   ├── main.py              # FastAPI 路由、异常处理、静态控制台、lifespan
│   ├── engine.py            # PrefetchEngine：读点、两块窗口、相邻合读、跳读调和、计数
│   ├── blocks.py            # FileSource(O_RDONLY+pread) / PatternSource /
│   │                        # InstrumentedBackend（文件读取/按块双计数、日志、闸门）
│   ├── gate.py              # PrefetchGate：一次性暂停/放行一笔预读
│   ├── schemas.py           # 请求模型
│   └── static/index.html    # 中文单页控制台（无外部依赖）
├── sample-images/
│   └── sample-disk.img      # 内置确定性样例镜像：32 × 4096 = 128 KiB（可由脚本再生成）
├── scripts/
│   ├── make_sample_image.py # 用同一 block_pattern 重新生成样例镜像
│   └── e2e_demo.py          # 对活体服务跑 58 项断言的端到端实测脚本
├── tests/                   # 24 个 pytest（引擎语义 + HTTP API + 合读/短读/失败）
├── docs/
│   ├── e2e-run.txt          # 最近一次 E2E 完整实测输出（58 PASS）
│   ├── pytest-run.txt       # 最近一次 pytest 输出（24 passed）
│   └── VERIFICATION.md     # 交付核对单与实测记录
├── Dockerfile
├── docker-compose.yml
├── requirements.txt         # 运行时锁定版本（fastapi 0.165.0 / uvicorn 0.55.0）
├── requirements-dev.txt     # + httpx / pytest（测试与 e2e 脚本）
├── pyproject.toml
└── README.md
```

## 3. 用 Docker Compose 启动（交付方式）

```bash
cd /workspace
docker compose up --build
# 首次构建约 1–3 分钟；健康检查通过后：
#   Swagger 文档 : http://localhost:8000/docs
#   中文控制台   : http://localhost:8000/
#   健康检查     : http://localhost:8000/healthz
docker compose logs -f      # 看访问日志
docker compose down         # 停止
```

Compose 把仓库内 `sample-images/` **只读**挂载到容器 `/data/images`，并设置
`IMAGE_PATH=/data/images/sample-disk.img`，因此服务直接对真实文件做 `pread` 读盘
（`file_reads` 是实际文件读取调用次数，`block_reads`/`disk_reads` 是按 4 KiB 块
计数；相邻两块的合读只算一次调用）。容器以非 root 用户（uid 10001）运行，
带 `healthcheck`。

想换成自己的只读镜像：把镜像放到 `sample-images/`（或改 compose 挂载），
修改 `IMAGE_PATH` 即可；镜像大小非 4096 整数倍时，最后一个不足块会零填充到 4 KiB，
`block_count = ceil(size/4096)`。

环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `IMAGE_PATH` | 空（用内置内存样例） | 本地只读镜像文件路径；不存在则启动失败（fail fast） |
| `SAMPLE_BLOCKS` | `32` | 无 `IMAGE_PATH` 时内置 PatternSource 的块数 |
| `SAMPLE_DELAY_MS` | `0` | 给每次后端读加固定延迟（压测/观察用） |
| `GATE_HOLD_TIMEOUT_SECONDS` | `60` | 闸门暂停的安全超时；忘记放行时自动继续，避免线程永久挂起 |

## 4. 不用 Docker 时本地运行（本仓库实测方式）

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt          # 测试另需：pip install -r requirements-dev.txt
python scripts/make_sample_image.py      # 已随仓库提供 sample-images/sample-disk.img
IMAGE_PATH=$PWD/sample-images/sample-disk.img \
  uvicorn app.main:app --host 0.0.0.0 --port 8000
```

测试与实测：

```bash
pytest -q                                # 24 passed
# 另开一个终端（服务在 8000）：
python scripts/e2e_demo.py http://127.0.0.1:8000
```

## 5. 在 /docs 的推荐试用脚本

Swagger 里每个接口都有中文摘要；也可以直接用 curl：

```bash
B=http://localhost:8000
curl -s -X POST $B/v1/reset
curl -s $B/v1/image                     # 镜像信息
curl -s -X POST $B/v1/blocks/next        # 取块 0（demand），读点→1，后台预读 1、2
curl -s -X POST $B/v1/blocks/next       # 取块 1：served_from=prefetch-ready，不增加重复读
curl -s $B/v1/status                     # 读点/窗口/计数/闸门/读盘日志

# —— 暂停一笔预读，演示跳读与晚到丢弃 ——
curl -s -X POST $B/v1/control/pause -H 'Content-Type: application/json' -d '{"block":1}'
curl -s -X POST $B/v1/blocks/next       # 取块 0；块 1 的预读被闸门按住，块 2 正常读好
curl -s $B/v1/control/status             # paused=true, paused_block=1
curl -s -X POST $B/v1/seek -H 'Content-Type: application/json' -d '{"block":16}'
#   → discarded_blocks=[1,2]，started_prefetch=[16,17]，retained=[]
curl -s -X POST $B/v1/blocks/next        # 块 16：旧预读仍暂停时约 2 ms 返回
curl -s $B/v1/control/status             # 旧块 1 仍 paused=true
curl -s -X POST $B/v1/control/release    # 放行块 1
curl -s $B/v1/status                     # late_discarded_results=1, dropped_ready_blocks=1

# —— 核对合读：窗口两块都需新读时只发一次文件读取 ——
curl -s -X POST $B/v1/reset
curl -s -X POST $B/v1/blocks/next        # 块 0 demand；块 1+2 一次合读
curl -s $B/v1/read-log                   # file_reads=2, block_reads=3，日志含 blocks=[1,2]
curl -s -X POST $B/v1/blocks/next        # 块 1：逐块交付 4 KiB，coalesced_read=true
curl -s -X POST $B/v1/blocks/next        # 块 2：同一合读的第二块
```

每个 `next` 响应包含：`block_index`、`sha256`、`data_b64`（4 KiB）、
`served_from`（`demand` / `prefetch-ready` / `prefetch-inflight`）、
`reused_prefetch`、`coalesced_read`（本块是否来自相邻合读）、
`pointer_before/after`、`disk_reads`（按块计数）、`file_reads`（实际文件读取调用数）
与最新 `status`。

## 6. API 一览

| 方法与路径 | 作用 |
| --- | --- |
| `GET /healthz` | 健康检查 |
| `GET /` | 中文控制台（原生 JS，每秒自动刷新状态/日志） |
| `GET /docs` / `/redoc` / `/openapi.json` | Swagger / ReDoc / OpenAPI |
| `GET /v1/image` | 镜像来源、只读标志、块大小、块数、`size_bytes`（镜像原始字节数）、`padded_bytes`（按块补齐后的窗口长度）、当前读盘次数 |
| `GET /v1/status?log_limit=20` | 读点、EOF、预读窗口（ready/in-flight/active/峰值）、计数、闸门、读盘日志 |
| `GET /v1/read-log?limit=50` | 同时返回 `file_reads`（实际读取调用数）与 `block_reads`/`disk_reads`（原有按块计数）；记录含 `file_read` 序号、`blocks`、`count`、`delivered_bytes`、是否合读/被闸门暂停/耗时 |
| `POST /v1/blocks/next` | 取读点处 4 KiB 并推进 1 块；EOF 返回 409 `END_OF_IMAGE` |
| `POST /v1/seek` | `{"block": n}` 移动读点并调和预读；越界 400，负数 422 |
| `POST /v1/control/pause` | `{"block": n?}` 武装一次性闸门：暂停下一笔（或指定块的）预读；已有暂停时 409 |
| `POST /v1/control/release` | 放行被暂停的预读并取消未触发的武装 |
| `GET /v1/control/status` | 闸门状态（armed/target/paused/paused_block/年龄） |
| `POST /v1/control/wait-idle` | `{"timeout":5,"include_orphans":false}` 等在途读结束（测试/脚本同步用） |
| `POST /v1/reset` | 读点归 0、清空窗口/孤儿/计数/日志并放行闸门 |

## 7. 实现要点

### 7.1 并发模型与不变量

- 路由为同步 `def`，由 FastAPI/Starlette 的线程池执行；阻塞读在引擎自己的
  `ThreadPoolExecutor`（8 worker）里跑，请求线程在 `Future.result()` 上等待，
  不阻塞事件循环。
- `_op_lock` 串行化 `next / seek / reset`（校验器本身顺序执行，也保证并发 HTTP
  请求不会让读点跳号）；`_lock`（RLock）只保护条目表与计数器，**等待 I/O 时不持有**，
  因此旧预读卡在闸门/磁盘上不会挡住 seek 后的新读。
- 每个块号在 `_entries` 中至多有一个 `Entry`（含 `Future`），任何后端读都经
  `_start_locked()` 创建，天然完成“已预读/在途不重复读盘”的合并。
- **一次读盘**用一个 `ReadGroup` 表示，组内每个块各有一个 `Entry`/`Future`。
  合读时后端按块顺序解析字节，每凑满 4 KiB 就立即 `on_block` 交付对应
  `Future`，所以“一次文件读取”可以按块逐个完成，`next` 仍逐块返回 4 KiB。
- 调度伪代码：

  ```text
  schedule():
      for i in (pointer, pointer+1) 且 i < block_count:
          if i 已在 _entries: continue
          if 预读条目数 >= 2: break
          indices = [i]
          if i+1 也在窗口、未在 _entries、容量够、闸门不会挂住二者之一:
              indices.append(i+1)      # 相邻两块合成一次文件读取
          start_prefetch(indices)      # 一个 ReadGroup，两个 Entry
  ```

  占用计数只统计 `kind=="prefetch"` 的活跃条目（在途 + 已就绪，合读按两块计）；
  `next` 为未覆盖块创建的 `demand` 条目是瞬时的、不占预读槽。消费后条目移出表并
  再次调度，窗口滑动。若相邻对中有一块已被覆盖（例如另一块仍在途），只读缺的那块。

### 7.2 跳读调和与“晚到丢弃”

`seek(b)` 在同一把状态锁内：

1. 新窗口目标集合 `T = {b, b+1} ∩ [0, n)`；
2. 遍历现有预读条目：索引 ∈ T → 保留；否则标记 `stale`、移出活跃表：
   - future 已完成 → 立即计入 `dropped_ready_blocks`（结果不用）；
   - 仍在途 → 放入 `_orphans`；其字节若真的到达，`_deliver` 只计数
     `late_discarded_results` 并丢弃，**绝不进入缓存/返回**；若合读被提前截断
     （短读/失败），`_group_should_continue()` 发现剩余块已全部 `stale` 就停止补读，
     被弃置的块既不接收结果也不发起补读；
3. `pointer=b`，重新调度新窗口（此时旧条目已不计入容量，新两块可立即启动）。

`reset()` 递增 `generation` 并清空表；旧 epoch 的完成回调直接忽略，避免复位后的
在途读污染新计数。

### 7.3 后端、计数与闸门语义

- `FileSource`：`os.open(O_RDONLY)` + 位置读 `os.pread`，无共享偏移、线程安全；
  Compose 再以 `:ro` 挂载。单块走 `read_raw`（4 KiB），相邻合读走
  `read_range(start, count)`（一次 `pread` 最多 8 KiB）。`read_range` 的请求长度
  取 `min(count*4096, size_bytes - offset)`，即**按镜像原长度**截断，末块不足 4 KiB 时
  返回的字节更少，由后端判定该块是否读齐并补零。
- `PatternSource` / `block_pattern()`：每块前 32 字节写入 magic、uint64 块号、
  uint64 块大小，其余为确定性填充，因此“返回的是不是正确块/是不是复用块”可直接校验
  （E2E 用 base64 解码后读回块号断言）。`scripts/make_sample_image.py` 用同一函数
  生成随仓库的 `sample-disk.img`，两种来源内容一致。
- `InstrumentedBackend` 维护两个计数：
  - `file_reads`：**实际文件读取调用数**，每次进入 `_issue_file_read` 加 1；
    相邻两块合读只算 1 次；
  - `block_reads`：**原有按块计数**，一次调用覆盖几块就加几块（兼容字段
    `disk_reads` 与它同值）。`/v1/read-log` 与 `/v1/status` 同时给出两者。
  每次调用写一条环形日志（最多 200 条），含 `file_read` 序号、`blocks` 覆盖块、
  `count`、`kind`（`demand`/`prefetch`/`coalesced`）、`delivered_bytes`（该次调用
  实际返回的字节，短读时小于请求量）、`failed_blocks`、`held` 与 `duration_ms`。
  被闸门暂停的读在**发出时**即计数（读请求已到达模拟设备、处于在途）。
- **短读与失败处理**：一次调用返回后按块切分，凑满 `expected_bytes` 的块立即交付；
  缺失尾部先校验是否仍被需要（`should_continue`），需要才重读一次（连续多块仍会合并）。
  整次调用报错时才拆成单块读；只有该块自己的单读也失败才记为该块失败
  （`failed_blocks`、HTTP 502 `BLOCK_READ_FAILED`），读点停在原处可重试。
- `PrefetchGate` 是演示/可观测性插桩：一次性、可指定块号，**只拦截 `kind="prefetch"`
  的读**；校验器的 demand 读和新窗口预读不受旧闸门影响。真实文件模式下没有人为延迟，
  闸门用于把毫秒级竞态变成可手动暂停/放行的确定性场景。
- **闸门与合读**：调度前用 `would_hold()` 判断相邻对是否会被挂住；会则**不合并**，
  两块各发一次单块读，于是挂住一块时另一块仍能先读好（引擎的 `_schedule_locked`
  和后端的 `_read_run` 都做这层检查，覆盖闸门在提交后才武装的竞态）。

### 7.4 实测结果（本机 Python 3.11.2 + 锁定依赖，uvicorn 实跑）

- **自动化测试：`24 passed`**（输出存 `docs/pytest-run.txt`）。覆盖原有 15 项
  （顺序复用与全镜像每块只读一次、慢盘占用恒 ≤ 2、部分重叠跳读保留、同窗口 seek
  幂等、旧预读被按住时跳走后首块秒回、并发 next 不跳块、复位世代清理、真实文件镜像、
  HTTP 复用计数、HTTP 暂停/跳读/晚到丢弃、无目标暂停、EOF 409 与参数校验、/docs 与
  控制台可达），以及新增 9 项：相邻合读仍两块计数、闸门挂一块时另一块先读、合读短读
  先交付完整块再补尾部、整次合读失败拆单读且只报失败块、跳走后旧合读尾部不补读、
  末块按原长度补零、`/v1/read-log` 双计数、HTTP 短读流程、HTTP 502 读点不动。
- **活体 E2E：`58 CHECKS PASSED`**（完整输出 `docs/e2e-run.txt`，服务以
  `IMAGE_PATH=.../sample-disk.img` 启动，即真实 `pread` 文件后端）。关键数字：
  - 合读：`next#0=demand`；settle 后 `reads=3, ready=[1,2]`，其中预读是一次
    `file_reads` 覆盖 `blocks=[1,2]`（`delivered_bytes=8192`）；消费 0..3 后按块日志
    `[0,1,2,3,4,5]` 每块一次，而 `file_reads=5, block_reads=6` —— 合读只发了一次
    文件读取，窗口仍按两块计。
  - 暂停/跳读：武装 `block=1` → 取块 0 → 因闸门可能挂住而**拆分**为两次单块读，
    `paused_block=1, inflight=[1], ready=[2]`；重复武装 409；`seek 16` 返回
    `discarded=[1,2], started=[16,17]`；跳后 `next` 块 16 在 **2.1 ms** 内返回且
    闸门仍 `paused_block=1`；放行后 `late_discarded=1, dropped_ready=1`；
    最终每块读计数 `{0:1,1:1,2:1,16:1,17:1,18:1}`。
  - 场景 C（进程内受控后端）：合读 `(1,2)` 被截短为 4 KiB → 块 1 立即交付、只补读块 2；
    此时 seek 8 弃置块 1/2，块 2 的晚到结果只计一次 `late_discarded` 且**没有补读**；
    旧尾部仍被 hold 时新窗口首块可取出 4 KiB。另测 seek 回旧范围：块 2 被保留复用，
    不发生重复读。
- Compose 文件已用 `docker compose config` 解析校验（服务 `prefetch-api`、端口
  `8000:8000`、只读挂载 `./sample-images:/data/images:ro`、healthcheck 完整）；
  容器启动命令与本机实测的 uvicorn 命令一致。

复现实验：

```bash
pytest -q                                   # 24 passed
IMAGE_PATH=$PWD/sample-images/sample-disk.img \
  python -m uvicorn app.main:app --port 8000 &      # 或任意已装依赖的 python 环境
python scripts/e2e_demo.py                  # 58 checks passed
```

## 8. 交付核对与余项

**改动核对**：本仓库原有一个平台归档初始提交，工作区内容此前已作为未提交的新文件
存在（`git status` 中显示为删除 + 未跟踪）。本次在该工作区基础上只做了增量修改：

- `app/engine.py`：新增 `ReadGroup` / 每块 `Entry` 的合读模型、`BlockReadError`、
  闸门感知的相邻对合并、短读/失败尾部处理、`file_reads`/`block_reads` 双计数。
- `app/blocks.py`：`FileSource.read_range`（一次 `pread`，按镜像原长度截断）、
  `PatternSource.read_range`、`InstrumentedBackend.read_blocks`（相邻合并、逐块回调、
  短读补读、失败拆分）、日志新增 `file_read`/`blocks`/`count`/`delivered_bytes`。
- `app/gate.py`：新增只读的 `is_armed()` / `would_hold()` 供合读决策。
- `app/main.py`：`/v1/blocks/next` 新增 `coalesced_read` 与 `file_reads`；
  `/v1/read-log` 同时返回 `file_reads` 与 `block_reads`/`disk_reads`；读失败 502
  `BLOCK_READ_FAILED`；seek/release/reset 响应带双计数。
- `app/static/index.html`：主计数改为文件读取调用数，保留按块计数，日志表新增覆盖块列。
- `tests/`：新增 9 个用例（合读、闸门拆分、短读、失败、跳读交错、末块补零、API 双计数）。
- `scripts/e2e_demo.py`：场景 A 改为按 `blocks` 统计并断言双计数，新增场景 C
  （合读短读 + 跳读交错，进程内受控后端）。
- `README.md` / `docs/`：同步说明与实测输出。

交付前已执行：`python -m compileall -q app scripts tests` 通过、
`python -m pytest -q` **24 passed**、对活体服务（真实 `pread` 文件后端）
`python scripts/e2e_demo.py` **58 checks passed**、`docker compose config` 解析通过、
服务访问日志无异常栈（仅预期的 409/502 测试流量）。

**余项 / 限制（如实说明）**：

1. **本沙箱没有 Docker 守护进程，且无 root / 无 unprivileged user namespace**：
   已下载 docker CLI 与 compose 静态二进制，`docker compose config` 校验通过；但
   `dockerd` 无法在此启动（`dockerd needs to be started with root privileges`），因此
   **没有真正执行 `docker compose up --build`**。已用相同 Python 3.11 与
   `requirements.txt` 锁定版本直接运行容器同款 uvicorn 命令完成全部实测。
   请在有 Docker 的环境执行 `docker compose up --build`，然后在 `/docs` 走一遍
   §5 的 curl 流程做最终确认。
2. **短读/失败路径用受控测试后端验证**：真实本地文件后端不会按需短读或报错，因此
   合读短读、尾部补读、单块失败、跳读交错是用 `tests/` 与 E2E 场景 C 的
   `ScriptedBackend`（可截短、可失败、可 hold）验证的；文件后端的末块短读用临时
   非整块镜像验证。
3. **合读仅限相邻两块**：窗口最多两块，因此合并上限就是 8 KiB；不跨窗口合并、
   不改块大小，`next` 始终逐块交付 4 KiB。
4. 闸门/暂停是**样例可观测性插桩**，用于确定性复现“在途旧预读 + 跳读”竞态；它只暂停
   预读路径，不模拟真实磁盘故障。
5. 计数语义：`file_reads` 是到达后端的文件读取调用数（短读补读会额外计一次）；
   `block_reads`/`disk_reads` 仍是原有按 4 KiB 块计数。二者都在 `/v1/read-log` 与
   `/v1/status.counters` 中给出。
6. 服务为**单进程单会话**内存状态（一个镜像、一个读点），`/v1/reset` 可复位；
   未加鉴权与多租户，定位是本地只读镜像的校验辅助 API。
7. 浏览器控制台只做了“页面与所调接口均 200”的验证，未在无头浏览器中做点击自动化；
   其逻辑与已通过的 HTTP/E2E 用例调用的是同一组接口。
8. 非 4096 整数倍镜像的末块按零填充处理；随仓库样例镜像为精确 128 KiB。
