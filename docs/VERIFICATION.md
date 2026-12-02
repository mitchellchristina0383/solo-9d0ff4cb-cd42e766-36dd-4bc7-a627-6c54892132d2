# 交付核对与实测记录

日期：2026-12-01　工作区：`/workspace`（git 初始提交为空树 `a897b10`，本次全部为新增文件）

## 1. 交付物清单

| 路径 | 说明 |
| --- | --- |
| `app/engine.py` | 预读引擎：读点推进、两块窗口、块号合并、跳读保留/丢弃、容量不变量、世代复位 |
| `app/blocks.py` | `FileSource`（O_RDONLY + pread）、`PatternSource`、`InstrumentedBackend`（计数/日志/闸门挂钩） |
| `app/gate.py` | 一次性闸门：暂停/放行一笔（可指定块）预读 |
| `app/main.py` | FastAPI 路由、错误形态、lifespan、控制台挂载 |
| `app/schemas.py` | 请求模型与校验 |
| `app/static/index.html` | 中文浏览器控制台（暂停/放行/取块/跳读/计数/日志） |
| `sample-images/sample-disk.img` | 确定性样例镜像 32×4096=131072 B（`scripts/make_sample_image.py` 生成） |
| `scripts/e2e_demo.py` | 对活体服务的 45 项断言实测脚本 |
| `scripts/make_sample_image.py` | 样例镜像生成器（与 `block_pattern` 单一事实源） |
| `tests/` | 15 个 pytest（引擎 8 + API 7） |
| `Dockerfile` / `docker-compose.yml` / `.dockerignore` | 容器化交付（非 root、只读挂载、healthcheck） |
| `requirements.txt` / `requirements-dev.txt` / `pyproject.toml` | 依赖与 pytest 配置 |
| `README.md` | 实现说明、API、试用步骤、结果与余项 |
| `docs/e2e-run.txt` / `docs/pytest-run.txt` | 原始实测输出 |

## 2. 核对命令与结果

| 核对项 | 命令 | 结果 |
| --- | --- | --- |
| 语法编译 | `python -m compileall -q app scripts tests` | `compileall OK` |
| 单元/集成测试 | `python -m pytest -q` | **15 passed**（`docs/pytest-run.txt`） |
| Compose 配置 | PyYAML 解析 `docker-compose.yml` + 挂载源存在性检查 | `docker-compose.yml: OK`，服务 `prefetch-api`，端口 `8000:8000`，挂载 `./sample-images:/data/images:ro`，源文件存在 |
| 依赖锁定解析 | `pip install --dry-run -r requirements.txt` | 解析通过（fastapi 0.165.0 / uvicorn 0.55.0 及依赖齐备） |
| 活体服务 | `IMAGE_PATH=$PWD/sample-images/sample-disk.img uvicorn app.main:app --host 127.0.0.1 --port 8000` | `/healthz` 200；`/docs` 200（标题“盘镜像顺序校验预读 API - Swagger UI”）；OpenAPI 列出 11 个路径；日志无异常栈 |
| 端到端实测 | `python scripts/e2e_demo.py http://127.0.0.1:8000` | **ALL 45 CHECKS PASSED**（`docs/e2e-run.txt`，退出码 0） |
| 手工 curl 流程 | reset / pause(空 body) / next / status / seek 20 / next / release / status | 全部符合预期（见 README §7.4） |

> 说明：本沙箱无 Docker 二进制/daemon 且无 root，未能执行 `docker compose up --build`；
> 已用 Python 3.11.2 + 与 `requirements.txt` 相同版本的依赖运行 Dockerfile 中同款
> uvicorn 命令完成全部实测。Docker 路径为交付方在有 Docker 的环境执行
> `docker compose up --build` 做最终验收。

## 3. 关键语义的实测证据

1. **顺序取块并推进**：连续 `POST /v1/blocks/next` 返回块号 0,1,2,3…，
   `pointer_before→pointer_after` 正确；耗尽 2 块的小镜像时第三次返回
   `409 {"detail":{"code":"END_OF_IMAGE",...}}`（`test_seek_validation_and_eof`）。
2. **预读复用、不重复读盘**：取块 0 后 settle，`disk_reads=3`（块 0 demand +
   预读 1、2）；取块 1/2 均为 `prefetch-ready`；消费 0..3 后读盘日志块序列
   `[0,1,2,3,4,5]` 且每块恰好 1 次。引擎级测试对 16 块镜像顺序取完，
   `sorted(read_indices)==list(range(16))`、`read_count==16`。
3. **容量 ≤ 2**：64 块慢盘（每读 2 ms）+ 后台 0.5 ms 采样，采样最大值 ≤ 2，
   引擎记录 `max_occupancy_observed==2`；HTTP 全流程各时刻 `active_count<=2`。
4. **跳读保留新范围内预读**：窗口 {1,2} 就绪后 `seek(2)` →
   `retained_blocks=[2]`、`discarded_blocks=[1]`、`started_prefetch=[3]`；
   随后取块 2 仍为 `prefetch` 且块 2 读盘计数仍为 1。
5. **范围外晚到丢弃**：HTTP 场景武装 `block=1`，块 1 被闸门暂停（
   `paused_block=1, inflight=[1]`）、块 2 已 `ready`；`seek(16)` →
   `discarded=[1,2]`；放行块 1 后 `late_discarded_results=1`，块 2 计
   `dropped_ready_blocks=1`。引擎级脚本后端把块 1、2 的读事件按住，
   seek(16) 后 `next(16)` 在旧 hold 未释放时返回（断言 <3 s，实测毫秒级），
   释放后 `late_discarded==2`。
6. **旧预读未结束不挡新首块**：E2E 中跳后取块 16 耗时 **2.0 ms**，返回时
   闸门状态仍为 `paused_block=1`；响应 `served_from=prefetch-ready`、
   内容解出块号 16。
7. **暂停/放行控制面**：指定块武装、空 body 武装（落在首个预读块）、
   暂停中重复武装 → 409、无暂停时 release → `released=false`、reset 清零
   并放行闸门，均有测试/实测覆盖。
8. **只读镜像**：默认 Compose 与实测均使用 `sample-disk.img`，以
   `O_RDONLY`/`pread` 打开，API 报告 `read_only=true`，Compose 挂载 `:ro`，
   容器非 root 运行。

## 4. 已知余项

- Docker Compose 实机启动未在本沙箱执行（无 Docker/root）；文件与配置已静态核对，
  应用已按容器同款命令实测。
- 闸门为演示插桩，只作用于预读路径；不模拟真实介质错误/延迟（另有
  `SAMPLE_DELAY_MS` 可加延迟）。
- 单进程单会话、无鉴权；面向本地可信环境。
- 控制台页面未做浏览器自动化点击，但其调用的接口全部经 HTTP/E2E 验证。
