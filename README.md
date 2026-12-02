# 盘镜像顺序校验 · 4 KiB 块预读 API（FastAPI + Docker Compose）

为“本地只读盘镜像的顺序校验器”提供预读服务。校验器每次取 **4 KiB** 并推进读点，
也可以把读点移到任意块（跳读）。服务维护**从读点起的两块**预读窗口：

- 有空位就预读读点起的两块；
- 已预读好 / 正在预读的块按块号合并，**绝不重复读盘**；
- 在途 + 已读好的预读合计**最多 2 块**；
- 跳读后保留仍落在新窗口 `[block, block+1]` 内的预读；范围外的结果晚到即丢弃；
- 跳到旧范围外时，新读点的首块由独立读路径/新窗口提供，**不必等旧预读结束**；
- 内置可暂停/放行**一笔预读**的样例闸门，并提供精确的**实际读盘次数**与读盘日志。

启动后在 <http://localhost:8000/docs> 用 Swagger 试用；另有一个中文控制台
<http://localhost:8000/> 可点按钮完成全部演示。

---

## 1. 需求 → 实现对照

| 需求 | 实现 | 实测证据 |
| --- | --- | --- |
| 每次取 4 KiB 并推进读点 | `POST /v1/blocks/next` → `PrefetchEngine.next_block()`，固定 `BLOCK_SIZE=4096`，返回 `pointer` 处块并 `pointer += 1` | `tests/test_engine.py::test_sequential_reads_reuse...`；E2E 场景 A |
| 读点可移到指定块 | `POST /v1/seek {"block": n}` → `PrefetchEngine.seek()` | E2E 场景 B（seek→16/20）；API 校验越界 400、负数 422 |
| 有空位预读从读点起两块 | `_schedule_locked()` 覆盖 `[p, p+1]`，按容量补位 | 状态 `prefetch.active_blocks` 始终为窗口块 |
| 已预读/在途块不再读盘 | 每块一个 `Entry`+`Future`，按块号合并；后端每块只被调用一次 | E2E 每块读计数 `{0:1,1:1,2:1,16:1,17:1,18:1}`；引擎测试全镜像 16 块各读 1 次 |
| 在途+已读好 ≤ 2 块 | 调度前检查 `_prefetch_occupancy_locked() >= window(=2)` 即停；峰值占用指标 | 慢盘采样测试 `max_observed <= 2`，`max_occupancy_observed == 2` |
| 跳读保留新范围内预读 | seek 时 `new_targets={b,b+1}`，命中条目保留 | `test_seek_partial_overlap...`（seek 2 保留块 2 并复用） |
| 范围外晚到结果丢掉 | 弃置条目转 orphan，完成回调计数 `late_discarded_results`；已就绪的计 `dropped_ready_blocks` | E2E：暂停块 1 跳走后放行 → `late_discarded=1`、块 2 `dropped_ready=1` |
| 跳到旧范围外首块先于旧预读结束可取 | seek 立即放弃旧条目并启动新窗口；`next` 对未覆盖块走独立 demand/新预读 future，锁不跨 I/O 等待 | 引擎受控慢盘测试：旧两块被事件按住时 `next(16)` 秒回；E2E 实测 2 ms 返回时旧块 1 仍 `paused=true` |
| 内置样例可暂停/放行一笔预读、查看读盘次数 | `app/gate.py` 一次性闸门 + `POST /v1/control/pause|release|status`；`InstrumentedBackend` 计数与日志 | E2E 45 项断言；`docs/e2e-run.txt` |
| Docker Compose 启动、/docs 试用 | `Dockerfile` + `docker-compose.yml`（挂载 `./sample-images:/data/images:ro`） | 见 §7 实测与 §8 余项 |

## 2. 目录结构

```
/workspace
├── app/
│   ├── main.py              # FastAPI 路由、异常处理、静态控制台、lifespan
│   ├── engine.py            # PrefetchEngine：读点、两块窗口、合并、跳读调和、计数
│   ├── blocks.py            # FileSource(O_RDONLY+pread) / PatternSource /
│   │                        # InstrumentedBackend（读盘计数、日志、闸门挂钩）
│   ├── gate.py              # PrefetchGate：一次性暂停/放行一笔预读
│   ├── schemas.py           # 请求模型
│   └── static/index.html    # 中文单页控制台（无外部依赖）
├── sample-images/
│   └── sample-disk.img      # 内置确定性样例镜像：32 × 4096 = 128 KiB（可由脚本再生成）
├── scripts/
│   ├── make_sample_image.py # 用同一 block_pattern 重新生成样例镜像
│   └── e2e_demo.py          # 对活体服务跑 45 项断言的端到端实测脚本
├── tests/                   # 15 个 pytest（引擎语义 + HTTP API）
├── docs/
│   ├── e2e-run.txt          # 最近一次 E2E 完整实测输出（45 PASS）
│   ├── pytest-run.txt       # 最近一次 pytest 输出（15 passed）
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
（计数就是实际的 4 KiB 块读操作次数）。容器以非 root 用户（uid 10001）运行，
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
pytest -q                                # 15 passed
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
```

每个 `next` 响应包含：`block_index`、`sha256`、`data_b64`（4 KiB）、
`served_from`（`demand` / `prefetch-ready` / `prefetch-inflight`）、
`reused_prefetch`、`pointer_before/after`、`disk_reads` 与最新 `status`。

## 6. API 一览

| 方法与路径 | 作用 |
| --- | --- |
| `GET /healthz` | 健康检查 |
| `GET /` | 中文控制台（原生 JS，每秒自动刷新状态/日志） |
| `GET /docs` / `/redoc` / `/openapi.json` | Swagger / ReDoc / OpenAPI |
| `GET /v1/image` | 镜像来源、只读标志、块大小、块数、字节数、当前读盘次数 |
| `GET /v1/status?log_limit=20` | 读点、EOF、预读窗口（ready/in-flight/active/峰值）、计数、闸门、读盘日志 |
| `GET /v1/read-log?limit=50` | 最近实际读盘记录（seq/块/类型/状态/是否被闸门暂停/耗时 ms） |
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
- 调度伪代码：

  ```text
  schedule():
      for i in (pointer, pointer+1) 且 i < block_count:
          if i 已在 _entries: continue
          if 预读条目数 >= 2: break
          启动 kind="prefetch" 的后端读，登记 Entry
  ```

  占用计数只统计 `kind=="prefetch"` 的活跃条目（在途 + 已就绪）；`next` 为未覆盖块
  创建的 `demand` 条目是瞬时的、不占预读槽。消费后条目移出表并再次调度，窗口滑动。

### 7.2 跳读调和与“晚到丢弃”

`seek(b)` 在同一把状态锁内：

1. 新窗口目标集合 `T = {b, b+1} ∩ [0, n)`；
2. 遍历现有预读条目：索引 ∈ T → 保留；否则标记 `stale`、移出活跃表：
   - future 已完成 → 立即计入 `dropped_ready_blocks`（结果不用）；
   - 仍在途 → 放入 `_orphans`，完成回调里确认成功后计入 `late_discarded_results`
     （结果丢弃，绝不进入缓存/返回）；
3. `pointer=b`，重新调度新窗口（此时旧条目已不计入容量，新两块可立即启动）。

`reset()` 递增 `generation` 并清空表；旧 epoch 的完成回调直接忽略，避免复位后的
在途读污染新计数。

### 7.3 后端、计数与闸门语义

- `FileSource`：`os.open(O_RDONLY)` + 每块 `os.pread(fd, 4096, offset)`，
  位置读无共享偏移、线程安全；Compose 再以 `:ro` 挂载。
- `PatternSource` / `block_pattern()`：每块前 32 字节写入 magic、uint64 块号、
  uint64 块大小，其余为确定性填充，因此“返回的是不是正确块/是不是复用块”可直接校验
  （E2E 用 base64 解码后读回块号断言）。`scripts/make_sample_image.py` 用同一函数
  生成随仓库的 `sample-disk.img`，两种来源内容一致。
- `InstrumentedBackend`：每次进入 `read_block` 原子自增 `disk_reads` 并写一条
  环形日志（最多 200 条）；这是“实际发出的 4 KiB 块读次数”，引擎保证同块合并，
  所以它等于真正到达后端的块读操作数。被闸门暂停的读在**发出时**即计数（读请求已
  到达模拟设备、处于在途），日志记录 `held=true` 与含等待时间的 `duration_ms`。
- `PrefetchGate` 是演示/可观测性插桩：一次性、可指定块号，**只拦截 `kind="prefetch"`
  的读**；校验器的 demand 读和新窗口预读不受旧闸门影响。真实文件模式下没有人为延迟，
  闸门用于把毫秒级竞态变成可手动暂停/放行的确定性场景。

### 7.4 实测结果（本机 Python 3.11.2 + 锁定依赖，uvicorn 实跑）

- **自动化测试：`15 passed`**（输出存 `docs/pytest-run.txt`）。覆盖：
  顺序复用与全镜像每块只读一次、慢盘下占用恒 ≤ 2、部分重叠跳读保留、同窗口 seek
  幂等、**旧预读被事件按住时跳走后首块秒回且旧读仍未完成**、并发 next 不跳块、
  复位世代清理、真实文件镜像、HTTP 复用计数、HTTP 暂停/跳读/晚到丢弃全链路、
  无目标暂停、EOF 409 与参数校验、/docs 与控制台可达。
- **活体 E2E：`45 CHECKS PASSED`**（完整输出 `docs/e2e-run.txt`，服务以
  `IMAGE_PATH=.../sample-disk.img` 启动，即真实 `pread` 文件后端）。关键数字：
  - 复用：`next#0=demand`；settle 后 `reads=3, ready=[1,2]`；`next#1=prefetch-ready`
    后 `reads=4`（仅新增块 3）；`next#2=prefetch-ready` 后 `reads=5`；`next#3` 后
    读盘日志块序列恰为 `[0,1,2,3,4,5]`，每块一次。
  - 暂停/跳读：武装 `block=1` → 取块 0 → `paused_block=1, inflight=[1], ready=[2]`；
    重复武装返回 409；`seek 16` 返回 `discarded=[1,2], started=[16,17]`；
    跳后 `next` 块 16 在 **2.0 ms** 内返回且 `served_from=prefetch-ready`，此时
    闸门仍 `paused_block=1`；放行后 `late_discarded=1, dropped_ready=1`；
    最终 `pointer=17, window=[17,18]`，每块读计数
    `{0:1,1:1,2:1,16:1,17:1,18:1}`。
  - 另用 curl 手工复现了空 body 武装（闸门落在首个预读块 1）、seek 20 后取块 20、
    放行与计数，行为一致。
- Compose 文件已用 YAML 解析校验、确认挂载源文件存在、`requirements.txt` 依赖解析
  通过；容器启动命令与本机实测的 uvicorn 命令一致。

复现实验：

```bash
pytest -q                                   # 15 passed
IMAGE_PATH=$PWD/sample-images/sample-disk.img \
  /tmp/venv/bin/python -m uvicorn app.main:app --port 8000 &   # 或任意 python 环境
python scripts/e2e_demo.py                  # 45 checks passed
```

## 8. 交付核对与余项

**改动核对**：本次为全新项目（初始仓库只有一个空的 platform archive 提交），
新增 `app/`、`tests/`、`scripts/`、`docs/`、`sample-images/sample-disk.img`、
`Dockerfile`、`docker-compose.yml`、`requirements*.txt`、`pyproject.toml`、
`.dockerignore`、`.gitignore` 与本 README；未改动 git 历史，按约定未自动提交。
交付前已执行：`compileall` 通过、`pytest` 15 passed、对活体服务 E2E 45 passed、
`docker-compose.yml` 语法/挂载/健康检查核对、服务访问日志无异常栈（仅预期的 409）。

**余项 / 限制（如实说明）**：

1. **本沙箱没有 Docker 二进制与 daemon、当前用户无 root**，因此未能在本机真正执行
   `docker compose up --build`；已用相同 Python 3.11 与锁定依赖直接运行容器同款
   uvicorn 命令完成全部实测，并校验了 Compose/Dockerfile。请在有 Docker 的环境执行
   `docker compose up --build` 做最终确认（预期 `/docs` 与控制台立即可用）。
2. 闸门/暂停是**样例可观测性插桩**，用于确定性复现“在途旧预读 + 跳读”竞态；它只暂停
   预读路径，不模拟真实磁盘故障。生产使用直接挂 `IMAGE_PATH` 即可，无需操作闸门。
3. `disk_reads` 统计的是引擎发出的 **4 KiB 块读次数**（合并后每块至多一次），不是
   底层 syscall/字节数；暂停中的读在发出时即计数。
4. 服务为**单进程单会话**内存状态（一个镜像、一个读点），`/v1/reset` 可复位；
   未加鉴权与多租户，定位是本地只读镜像的校验辅助 API。
5. 浏览器控制台只做了“页面与所调接口均 200”的验证，未在无头浏览器中做点击自动化；
   其逻辑与已通过的 HTTP/E2E 用例调用的是同一组接口。
6. 非 4096 整数倍镜像的末块按零填充处理；随仓库样例镜像为精确 128 KiB。
