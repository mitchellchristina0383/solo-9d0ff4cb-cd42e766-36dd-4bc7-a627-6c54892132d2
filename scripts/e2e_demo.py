#!/usr/bin/env python3
"""End-to-end verification against a running uvicorn/FastAPI server.

Usage:
    python scripts/e2e_demo.py [BASE_URL]

Defaults to http://127.0.0.1:8000.  Exits non-zero if any assertion fails.
The script is intentionally a readable transcript: every step prints the
actual API values so the run can be pasted into the delivery report.
"""

from __future__ import annotations

import base64
import sys
import time

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"

CHECKS: list[tuple[str, bool, str]] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    CHECKS.append((name, bool(condition), detail))
    print(f"  [{'PASS' if condition else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    if not condition:
        raise AssertionError(f"check failed: {name} {detail}")


def wait_for(client: httpx.Client, fn, timeout: float = 8.0, interval: float = 0.05):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = fn()
        if last:
            return last
        time.sleep(interval)
    return last


def block_index_from_b64(b64: str) -> int:
    raw = base64.b64decode(b64)
    import struct

    return struct.unpack_from("<Q", raw, 16)[0]


def run_coalesce_short_read_checks() -> None:
    """In-process checks for merged short reads interleaved with seeks.

    This exercises the engine directly (the live server's file backend
    cannot be made to short-read on demand): a merged two-block read is
    truncated to exactly one block, its missing tail is held, then a seek
    abandons both blocks and the late tail result is discarded.
    """
    from app.blocks import BLOCK_SIZE

    engine, backend = _in_process_pair()
    backend.hold(2)  # hold the single-block backfill of the short-read tail
    try:
        engine.next_block()  # block 0 demand; merged (1,2) returns only block 1
        _wait(lambda: engine.snapshot()["prefetch"]["ready_blocks"] == [1])
        snap = engine.snapshot()
        check("short merged call delivers the complete first block",
              snap["prefetch"]["ready_blocks"] == [1]
              and snap["prefetch"]["in_flight_blocks"] == [2],
              str(snap["prefetch"]))
        check("only the missing tail is re-read",
              backend.read_indices().count(1) == 1
              and backend.read_indices().count(2) == 2,
              f"reads={backend.read_indices()}")

        # Jump away while the tail backfill is still held.
        info = engine.seek(8)
        check("seek abandons the short-read tail", info["discarded_blocks"] == [1, 2],
              str(info["discarded_blocks"]))
        check("seek backfills nothing for the abandoned tail",
              backend.read_indices().count(2) == 2,
              f"reads={backend.read_indices()}")

        # The new window's first block must be available while the old
        # abandoned backfill is still held.
        r8 = engine.next_block()
        check("new window first block served while old tail is held",
              r8["index"] == 8)
        check("consumption still returns exactly 4 KiB",
              len(r8["data"]) == BLOCK_SIZE)

        backend.release(2)
        _wait(lambda: engine.snapshot()["counters"]["late_discarded_results"] == 1)
        counters = engine.snapshot()["counters"]
        check("late short-read tail discarded exactly once",
              counters["late_discarded_results"] == 1, str(counters))
        check("abandoned block never triggers a补读",
              backend.read_indices().count(2) == 2,
              f"reads={backend.read_indices()}")
    finally:
        backend.release_all()
        engine.shutdown()

    # Jump into the old range after the short read: the completed block is
    # retained/reused and is not read a second time.
    engine2, backend2 = _in_process_pair()
    try:
        engine2.next_block()
        _wait(lambda: engine2.snapshot()["prefetch"]["ready_blocks"] == [1, 2])
        info = engine2.seek(2)
        check("seek back retains the just-read block",
              info["retained_blocks"] == [2], str(info["retained_blocks"]))
        engine2.wait_idle(2)
        check("interleaved seek did not duplicate a completed block",
              backend2.read_indices().count(2) == 2, str(backend2.calls))
        r2 = engine2.next_block()
        check("retained block delivered without a new read",
              r2["index"] == 2 and r2["reused_prefetch"] is True)
    finally:
        engine2.shutdown()


def _in_process_pair(block_count: int = 32):
    from app.blocks import BLOCK_SIZE
    from app.engine import PrefetchEngine
    from tests.helpers import ScriptedBackend

    backend = ScriptedBackend(block_count=block_count)
    backend.short_reads[1] = BLOCK_SIZE  # the merged (1,2) call returns block 1 only
    return PrefetchEngine(backend), backend


def _wait(predicate, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def main() -> int:
    print(f"=== E2E prefetch verification against {BASE} ===")
    with httpx.Client(base_url=BASE, timeout=15.0) as cli:
        health = cli.get("/healthz")
        check("GET /healthz 200", health.status_code == 200, health.text.strip())

        image = cli.get("/v1/image").json()
        print(f"  image: {image}")
        check("block size 4096", image["block_size"] == 4096)
        check("32 blocks", image["block_count"] == 32)
        check("read-only reported", image["read_only"] is True)

        # ----------------------------------------------------------------
        print("\n--- 场景 A：顺序取块 + 预读复用（不重复读盘） ---")
        cli.post("/v1/reset")

        r0 = cli.post("/v1/blocks/next").json()
        print(f"  next#0 -> index={r0['block_index']} served_from={r0['served_from']} "
              f"reads={r0['disk_reads']}")
        check("first block is demand read", r0["served_from"] == "demand")
        check("content encodes block 0", block_index_from_b64(r0["data_b64"]) == 0)

        cli.post("/v1/control/wait-idle", json={"timeout": 5})
        st = cli.get("/v1/status").json()
        print(f"  after settle: pointer={st['pointer']} reads={st['counters']['disk_reads']} "
              f"ready={st['prefetch']['ready_blocks']} inflight={st['prefetch']['in_flight_blocks']}")
        check("prefetch 1,2 issued after block 0",
              st["counters"]["disk_reads"] == 3, f"reads={st['counters']['disk_reads']}")
        check("window occupancy == 2", st["prefetch"]["active_count"] == 2)

        r1 = cli.post("/v1/blocks/next").json()
        print(f"  next#1 -> index={r1['block_index']} served_from={r1['served_from']} "
              f"reused={r1['reused_prefetch']} reads={r1['disk_reads']}")
        check("block 1 served from prefetch", r1["reused_prefetch"] is True)
        check("block 1 content correct", block_index_from_b64(r1["data_b64"]) == 1)
        cli.post("/v1/control/wait-idle", json={"timeout": 5})
        st = cli.get("/v1/status").json()
        check("only one new read (block 3) after consuming 1",
              st["counters"]["disk_reads"] == 4, f"reads={st['counters']['disk_reads']}")

        r2 = cli.post("/v1/blocks/next").json()
        print(f"  next#2 -> index={r2['block_index']} served_from={r2['served_from']} "
              f"reused={r2['reused_prefetch']}")
        check("block 2 served ready from prefetch",
              r2["served_from"] == "prefetch-ready", r2["served_from"])
        check("block 2 content correct", block_index_from_b64(r2["data_b64"]) == 2)
        cli.post("/v1/control/wait-idle", json={"timeout": 5})
        st = cli.get("/v1/status").json()
        check("reads reached exactly 5 (blocks 0..4 once)",
              st["counters"]["disk_reads"] == 5, f"reads={st['counters']['disk_reads']}")

        r3 = cli.post("/v1/blocks/next").json()
        print(f"  next#3 -> index={r3['block_index']} served_from={r3['served_from']} "
              f"reused={r3['reused_prefetch']}")
        check("block 3 content correct", block_index_from_b64(r3["data_b64"]) == 3)
        check("block 3 reused from prefetch", r3["reused_prefetch"] is True)
        cli.post("/v1/control/wait-idle", json={"timeout": 5})

        log = cli.get("/v1/read-log?limit=200").json()
        seen = sorted(b for r in log["log"] for b in r["blocks"])
        print(f"  read-log blocks: {seen}")
        check("each block read at most once so far",
              len(seen) == len(set(seen)) and seen == [0, 1, 2, 3, 4, 5], str(seen))
        check("merged pair read counted as one file read",
              log["file_reads"] == 5 and log["block_reads"] == 6,
              f"file_reads={log['file_reads']} block_reads={log['block_reads']}")
        check("adjacent blocks 1+2 shared one file read",
              any(r["blocks"] == [1, 2] for r in log["log"]), str(log["log"]))

        # ----------------------------------------------------------------
        print("\n--- 场景 B：暂停一笔预读 -> 跳到旧范围外 -> 首块先于旧预读完成取到 ---")
        cli.post("/v1/reset")
        arm = cli.post("/v1/control/pause", json={"block": 1}).json()
        print(f"  arm pause target=1: {arm['gate']}")
        check("gate armed", arm["gate"]["armed"] is True)

        r0 = cli.post("/v1/blocks/next").json()
        check("block 0 consumed", r0["block_index"] == 0)

        gate = wait_for(cli, lambda: cli.get("/v1/control/status").json())
        check("block 1 prefetch is paused", gate and gate.get("paused_block") == 1,
              str(gate))
        st = cli.get("/v1/status").json()
        print(f"  paused state: inflight={st['prefetch']['in_flight_blocks']} "
              f"ready={st['prefetch']['ready_blocks']} reads={st['counters']['disk_reads']}")
        check("block 1 in flight", 1 in st["prefetch"]["in_flight_blocks"])
        check("block 2 completed ready", 2 in st["prefetch"]["ready_blocks"])

        busy = cli.post("/v1/control/pause", json={"block": 3})
        check("re-arm while paused -> 409", busy.status_code == 409, str(busy.status_code))

        seek = cli.post("/v1/seek", json={"block": 16}).json()
        print(f"  seek ->16: retained={seek['seek']['retained_blocks']} "
              f"discarded={seek['seek']['discarded_blocks']} "
              f"started={seek['seek']['started_prefetch']}")
        check("old window blocks discarded",
              seek["seek"]["discarded_blocks"] == [1, 2], str(seek["seek"]))
        check("no retention outside new window", seek["seek"]["retained_blocks"] == [])
        check("new window prefetches started",
              seek["seek"]["started_prefetch"] == [16, 17], str(seek["seek"]))

        g_before = cli.get("/v1/control/status").json()
        check("old prefetch still paused before new fetch", g_before["paused_block"] == 1)

        t0 = time.monotonic()
        r16 = cli.post("/v1/blocks/next").json()
        dt = time.monotonic() - t0
        print(f"  next after jump -> index={r16['block_index']} "
              f"served_from={r16['served_from']} in {dt*1000:.1f} ms reads={r16['disk_reads']}")
        check("new first block is 16", r16["block_index"] == 16)
        check("block 16 content correct",
              block_index_from_b64(r16["data_b64"]) == 16)
        check("new first block reused/coalesced", r16["reused_prefetch"] is True)
        check("served within 5s while old hold alive", dt < 5.0, f"{dt:.3f}s")

        g_during = cli.get("/v1/control/status").json()
        check("old prefetch still paused when new block returned",
              g_during["paused_block"] == 1, str(g_during))

        rel = cli.post("/v1/control/release").json()
        print(f"  release: {rel}")
        check("release returned block 1", rel["released"] is True and rel["released_block"] == 1)

        settled = wait_for(
            cli,
            lambda: cli.get("/v1/status").json()["counters"]["late_discarded_results"] == 1,
            timeout=5,
        )
        check("late result of block 1 discarded once", bool(settled))
        st = cli.get("/v1/status").json()
        print(f"  final: pointer={st['pointer']} reads={st['counters']['disk_reads']} "
              f"late_discarded={st['counters']['late_discarded_results']} "
              f"dropped_ready={st['counters']['dropped_ready_blocks']} "
              f"window={st['prefetch']['active_blocks']}")
        check("block 2 ready-result dropped at seek",
              st["counters"]["dropped_ready_blocks"] == 1)
        check("window occupancy <= 2", st["prefetch"]["active_count"] <= 2)
        check("pointer advanced to 17", st["pointer"] == 17)

        log = cli.get("/v1/read-log?limit=200").json()
        counts: dict[int, int] = {}
        for rec in log["log"]:
            for block in rec["blocks"]:
                counts[block] = counts.get(block, 0) + 1
        print(f"  per-block read counts: {dict(sorted(counts.items()))}")
        for index in (0, 1, 2, 16, 17):
            check(f"block {index} read exactly once", counts.get(index) == 1,
                  f"count={counts.get(index)}")

        # ----------------------------------------------------------------
        print("\n--- 场景 C：合读短读与跳读交错（本地受控后端，进程内） ---")
        run_coalesce_short_read_checks()

        # ----------------------------------------------------------------
        print("\n--- 场景 D：控制台与文档可访问 ---")
        check("GET / (console) 200", cli.get("/").status_code == 200)
        check("GET /docs 200", cli.get("/docs").status_code == 200)
        check("GET /openapi.json 200", cli.get("/openapi.json").status_code == 200)

    print(f"\n=== ALL {len(CHECKS)} CHECKS PASSED ===")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except AssertionError as exc:
        print(f"\nE2E FAILED: {exc}", file=sys.stderr)
        raise SystemExit(1)
