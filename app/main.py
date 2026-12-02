"""FastAPI application: local read-only disk-image pre-read API.

Run locally:

    IMAGE_PATH=./sample-images/sample-disk.img \\
        uvicorn app.main:app --host 0.0.0.0 --port 8000

Then open http://127.0.0.1:8000/docs (Swagger) or the console at /.
"""

from __future__ import annotations

import base64
import hashlib
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, Optional

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from .blocks import build_backend
from .engine import BlockReadError, ImageEOFError, PrefetchEngine
from .gate import GateBusyError
from .schemas import PauseRequest, SeekRequest, WaitIdleRequest

STATIC_DIR = Path(__file__).resolve().parent / "static"

API_TITLE = "盘镜像顺序校验预读 API"
API_DESCRIPTION = """
为本地**只读**盘镜像的顺序校验提供 4 KiB 块预读服务。

核心约定：

- `POST /v1/blocks/next`：校验器取一块 4 KiB，读点前进 1 块。
- `POST /v1/seek`：把读点移到指定块（跳读）。
- 读点附近始终维护**从读点起的两块**预读窗口；在途 + 已读好的预读
  合计不超过 2 块；已预读/在途的块按块号合并，不重复读盘。
- 跳读后保留仍落在新窗口 `[block, block+1]` 内的预读；范围外的结果
  晚到即丢弃。
- 内置样例后端带闸门：`POST /v1/control/pause` 暂停一笔预读，
  `POST /v1/control/release` 放行；`GET /v1/status` 查看实际读盘次数。
"""


@asynccontextmanager
async def lifespan(app: FastAPI):
    engine: PrefetchEngine = app.state.engine
    try:
        yield
    finally:
        engine.shutdown()


def create_app(engine: Optional[PrefetchEngine] = None) -> FastAPI:
    app = FastAPI(
        title=API_TITLE,
        description=API_DESCRIPTION,
        version="1.0.0",
        lifespan=lifespan,
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
    )

    if engine is None:
        backend = build_backend()
        engine = PrefetchEngine(backend)
    app.state.engine = engine
    app.state.backend = engine.backend

    if STATIC_DIR.is_dir():
        app.mount(
            "/static",
            StaticFiles(directory=str(STATIC_DIR)),
            name="static",
        )

    def get_engine(request: Request) -> PrefetchEngine:
        return request.app.state.engine

    def gate_of(backend: Any):
        return getattr(backend, "gate", None)

    def image_info(backend: Any) -> Dict[str, Any]:
        stats = backend.stats() if callable(getattr(backend, "stats", None)) else {}
        source = getattr(backend, "source", None)
        return {
            "backend": backend.__class__.__name__,
            "source": backend.label,
            "path": getattr(backend, "path", None),
            "read_only": bool(getattr(backend, "read_only", True)),
            "block_size": backend.block_size,
            "block_count": backend.block_count,
            # Original image length: the final block may be shorter and is
            # only zero-padded when delivered.
            "size_bytes": getattr(
                source, "size_bytes", backend.block_count * backend.block_size
            ),
            "padded_bytes": backend.block_count * backend.block_size,
            "disk_reads": backend.read_count(),
            "file_reads": stats.get("file_reads", backend.read_count()),
            "image_path_env": os.environ.get("IMAGE_PATH", "").strip() or None,
        }

    def counters(backend: Any) -> Dict[str, int]:
        stats = backend.stats() if callable(getattr(backend, "stats", None)) else {}
        return {
            "disk_reads": backend.read_count(),
            "block_reads": backend.read_count(),
            "file_reads": stats.get("file_reads", backend.read_count()),
            "coalesced_file_reads": stats.get("coalesced_file_reads", 0),
        }

    def block_envelope(engine: PrefetchEngine, result: Dict[str, Any]) -> Dict[str, Any]:
        data: bytes = result["data"]
        stats = (
            engine.backend.stats()
            if callable(getattr(engine.backend, "stats", None))
            else {}
        )
        return {
            "block_index": result["index"],
            "block_size": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
            "data_b64": base64.b64encode(data).decode("ascii"),
            "served_from": result["served_from"],
            "reused_prefetch": result["reused_prefetch"],
            "coalesced_read": result.get("coalesced_read", False),
            "pointer_before": result["pointer_before"],
            "pointer_after": result["pointer_after"],
            "schedule_started": result.get("schedule_started", []),
            "disk_reads": engine.backend.read_count(),
            "file_reads": stats.get("file_reads", engine.backend.read_count()),
            "status": result["status"],
        }

    # ------------------------------------------------------------------
    # HTML console
    # ------------------------------------------------------------------

    @app.get("/", include_in_schema=False)
    def console_page() -> FileResponse:
        index = STATIC_DIR / "index.html"
        if not index.is_file():
            raise HTTPException(404, "console not found")
        return FileResponse(str(index), media_type="text/html; charset=utf-8")

    @app.get("/healthz", tags=["meta"], summary="健康检查")
    def healthz() -> Dict[str, str]:
        return {"status": "ok"}

    @app.get("/v1/image", tags=["image"], summary="查看当前镜像信息")
    def get_image(request: Request) -> Dict[str, Any]:
        return image_info(request.app.state.backend)

    @app.get("/v1/status", tags=["engine"], summary="查看读点、预读窗口、计数与闸门状态")
    def get_status(
        request: Request,
        log_limit: int = Query(default=20, ge=0, le=200),
    ) -> Dict[str, Any]:
        engine = get_engine(request)
        snap = engine.snapshot()
        snap["image"] = image_info(request.app.state.backend)
        gate = gate_of(request.app.state.backend)
        snap["gate"] = gate.status() if gate is not None else None
        snap["read_log"] = request.app.state.backend.read_log(log_limit)
        return snap

    @app.get(
        "/v1/read-log",
        tags=["engine"],
        summary="读盘调用与按块计数：实际文件读取次数 + 原有按块计数",
    )
    def get_read_log(
        request: Request,
        limit: int = Query(default=50, ge=0, le=200),
    ) -> Dict[str, Any]:
        backend = request.app.state.backend
        stats = (
            backend.stats()
            if callable(getattr(backend, "stats", None))
            else {"file_reads": backend.read_count(), "block_reads": backend.read_count()}
        )
        log = backend.read_log(limit)
        coalesced = sum(
            1
            for record in log
            if record.get("merged") and record.get("status") == "done"
        )
        return {
            # The two counters side by side: actual file read calls versus
            # the original per-4 KiB-block count.
            "file_reads": stats["file_reads"],
            "block_reads": stats["block_reads"],
            "disk_reads": stats["block_reads"],  # compatibility alias
            "coalesced_file_reads": stats.get("coalesced_file_reads", 0),
            "log_coalesced_reads": coalesced,
            "log": log,
        }

    @app.post(
        "/v1/blocks/next",
        tags=["verifier"],
        summary="校验器取一块 4 KiB：返回读点处块并推进读点",
    )
    def next_block(request: Request) -> Dict[str, Any]:
        engine = get_engine(request)
        try:
            result = engine.next_block()
        except ImageEOFError as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "END_OF_IMAGE",
                    "message": "read pointer is at/after the last block",
                    "pointer": exc.pointer,
                    "block_count": exc.block_count,
                },
            ) from exc
        except BlockReadError as exc:
            # The read point is unchanged: the verifier can retry this block.
            raise HTTPException(
                status_code=502,
                detail={
                    "code": "BLOCK_READ_FAILED",
                    "message": str(exc),
                    "block": exc.index,
                    "pointer": engine.snapshot()["pointer"],
                },
            ) from exc
        return block_envelope(engine, result)

    @app.post("/v1/seek", tags=["verifier"], summary="把读点移到指定块（跳读并调和预读）")
    def seek_block(request: Request, body: SeekRequest) -> Dict[str, Any]:
        engine = get_engine(request)
        try:
            info = engine.seek(body.block)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {
            "seek": {
                "pointer_before": info["pointer_before"],
                "pointer_after": info["pointer_after"],
                "retained_blocks": info["retained_blocks"],
                "discarded_blocks": info["discarded_blocks"],
                "started_prefetch": info["started_prefetch"],
            },
            "counters": counters(request.app.state.backend),
            "gate": (gate_of(request.app.state.backend).status()
                     if gate_of(request.app.state.backend) is not None else None),
            "status": info["snapshot"],
        }

    # ------------------------------------------------------------------
    # Demo controls for the pausable sample prefetch
    # ------------------------------------------------------------------

    @app.post(
        "/v1/control/pause",
        tags=["demo-control"],
        summary="武装一次性闸门：暂停下一笔（或指定块的）预读",
    )
    def pause_prefetch(request: Request, body: Optional[PauseRequest] = None) -> Dict[str, Any]:
        gate = gate_of(request.app.state.backend)
        if gate is None:
            raise HTTPException(status_code=501, detail="this backend has no pause gate")
        block = body.block if body is not None else None
        try:
            gate_state = gate.arm(block)
        except GateBusyError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {
            "armed": True,
            "note": "下一笔预读块进入后端时会被暂停；用 /v1/control/release 放行。",
            "gate": gate_state,
        }

    @app.post(
        "/v1/control/release",
        tags=["demo-control"],
        summary="放行被暂停的那笔预读（并取消尚未触发的武装）",
    )
    def release_prefetch(request: Request) -> Dict[str, Any]:
        gate = gate_of(request.app.state.backend)
        if gate is None:
            raise HTTPException(status_code=501, detail="this backend has no pause gate")
        gate_state = gate.release()
        released_block = gate_state.get("last_released_block")
        return {
            "released": released_block is not None,
            "released_block": released_block,
            "counters": counters(request.app.state.backend),
            "gate": gate_state,
        }

    @app.get("/v1/control/status", tags=["demo-control"], summary="查看闸门状态")
    def control_status(request: Request) -> Dict[str, Any]:
        gate = gate_of(request.app.state.backend)
        if gate is None:
            return {"available": False}
        return {"available": True, **gate.status()}

    @app.post("/v1/control/wait-idle", tags=["demo-control"], summary="等待预读在途结束")
    def wait_idle(request: Request, body: WaitIdleRequest = WaitIdleRequest()) -> Dict[str, Any]:
        engine = get_engine(request)
        try:
            snap = engine.wait_idle(
                timeout=body.timeout, include_orphans=body.include_orphans
            )
        except TimeoutError as exc:
            raise HTTPException(status_code=408, detail=str(exc)) from exc
        gate = gate_of(request.app.state.backend)
        snap["gate"] = gate.status() if gate is not None else None
        return snap

    @app.post("/v1/reset", tags=["demo-control"], summary="重置会话：读点归 0、清空预读与计数")
    def reset_session(request: Request) -> Dict[str, Any]:
        backend = request.app.state.backend
        gate = gate_of(backend)
        if gate is not None:
            gate.reset()  # release any paused read first
        engine = get_engine(request)
        engine.reset()
        return {
            "reset": True,
            "disk_reads": backend.read_count(),
            "file_reads": counters(backend)["file_reads"],
            "gate": gate.status() if gate is not None else None,
            "status": engine.snapshot(),
        }

    return app


# Module-level ASGI app used by `uvicorn app.main:app`.
app = create_app()
