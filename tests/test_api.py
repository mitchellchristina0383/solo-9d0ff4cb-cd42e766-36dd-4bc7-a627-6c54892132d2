"""HTTP API tests via FastAPI TestClient, including the pausable
prefetch / jump / late-discard demo scenario."""

from __future__ import annotations

import base64
import time

import pytest
from fastapi.testclient import TestClient

from app.blocks import FileSource, InstrumentedBackend, decode_block_index
from app.engine import PrefetchEngine
from app.main import create_app

from tests.helpers import ScriptedBackend, wait_until


@pytest.fixture
def client():
    app = create_app()  # default built-in deterministic sample backend
    with TestClient(app) as c:
        yield c


def test_docs_openapi_and_console(client):
    assert client.get("/healthz").json() == {"status": "ok"}
    docs = client.get("/docs")
    assert docs.status_code == 200
    assert "swagger" in docs.text.lower()
    assert client.get("/openapi.json").status_code == 200
    console = client.get("/")
    assert console.status_code == 200
    assert "预读" in console.text


def test_image_info_reports_fixed_block_size(client):
    info = client.get("/v1/image").json()
    assert info["block_size"] == 4096
    assert info["block_count"] == 32
    assert info["size_bytes"] == 32 * 4096
    assert info["padded_bytes"] == 32 * 4096
    assert info["read_only"] is True


def test_http_sequential_reuse_never_rereads_blocks(client):
    assert client.post("/v1/reset").status_code == 200

    r0 = client.post("/v1/blocks/next").json()
    assert r0["block_index"] == 0
    assert r0["served_from"] == "demand"
    assert decode_block_index(base64.b64decode(r0["data_b64"])) == 0
    client.post("/v1/control/wait-idle", json={"timeout": 5})
    assert client.get("/v1/status").json()["counters"]["disk_reads"] == 3

    r1 = client.post("/v1/blocks/next").json()
    assert r1["block_index"] == 1
    assert r1["reused_prefetch"] is True
    assert r1["served_from"].startswith("prefetch")
    client.post("/v1/control/wait-idle", json={"timeout": 5})
    assert client.get("/v1/status").json()["counters"]["disk_reads"] == 4

    r2 = client.post("/v1/blocks/next").json()
    assert r2["block_index"] == 2
    assert r2["reused_prefetch"] is True
    assert r2["served_from"] == "prefetch-ready"
    client.post("/v1/control/wait-idle", json={"timeout": 5})
    assert client.get("/v1/status").json()["counters"]["disk_reads"] == 5

    r3 = client.post("/v1/blocks/next").json()
    assert r3["block_index"] == 3
    assert r3["reused_prefetch"] is True
    client.post("/v1/control/wait-idle", json={"timeout": 5})

    log = client.get("/v1/read-log?limit=200").json()["log"]
    blocks = sorted(index for record in log for index in record["blocks"])
    # Sliding window has issued blocks 0..5, each exactly once.  Adjacent
    # blocks 1+2 may share one merged file read; ``blocks`` lists every
    # block covered by each call.
    assert blocks == [0, 1, 2, 3, 4, 5]
    assert all(record["kind"] in ("prefetch", "demand", "coalesced") for record in log)


def test_http_pause_jump_and_late_discard_scenario(client):
    client.post("/v1/reset")

    # Arm the gate for the exact first old-window prefetch block (block 1).
    armed = client.post("/v1/control/pause", json={"block": 1})
    assert armed.status_code == 200
    assert armed.json()["gate"]["armed"] is True

    r0 = client.post("/v1/blocks/next").json()
    assert r0["block_index"] == 0

    # Wait until block 1 is actually paused and block 2 has settled ready.
    assert wait_until(
        lambda: client.get("/v1/control/status").json().get("paused_block") == 1,
        timeout=5,
    )
    status = client.get("/v1/status").json()
    assert 1 in status["prefetch"]["in_flight_blocks"]
    assert 2 in status["prefetch"]["ready_blocks"]

    # Arming again while a hold is active must be rejected.
    busy = client.post("/v1/control/pause", json={"block": 3})
    assert busy.status_code == 409

    # Jump outside the old range while the old prefetch is still paused.
    seek = client.post("/v1/seek", json={"block": 16}).json()
    assert seek["seek"]["discarded_blocks"] == [1, 2]
    assert seek["seek"]["retained_blocks"] == []
    assert seek["seek"]["started_prefetch"] == [16, 17]

    # The new first block must come back promptly despite the old hold.
    assert client.get("/v1/control/status").json()["paused_block"] == 1
    t0 = time.monotonic()
    r16 = client.post("/v1/blocks/next").json()
    assert time.monotonic() - t0 < 5.0
    assert r16["block_index"] == 16
    assert decode_block_index(base64.b64decode(r16["data_b64"])) == 16
    assert r16["reused_prefetch"] is True
    assert client.get("/v1/control/status").json()["paused_block"] == 1

    # Release the old prefetch -> its late result is discarded.
    released = client.post("/v1/control/release").json()
    assert released["released"] is True
    assert released["released_block"] == 1

    assert wait_until(
        lambda: client.get("/v1/status").json()["counters"]["late_discarded_results"] == 1,
        timeout=5,
    )
    status = client.get("/v1/status").json()
    assert status["counters"]["late_discarded_results"] == 1
    assert status["counters"]["dropped_ready_blocks"] == 1  # block 2 was ready
    assert status["pointer"] == 17
    assert status["prefetch"]["active_count"] <= 2

    log = client.get("/v1/read-log?limit=200").json()["log"]
    block_counts: dict[int, int] = {}
    for record in log:
        for block in record["blocks"]:
            block_counts[block] = block_counts.get(block, 0) + 1
    for index in (0, 1, 2, 16, 17):
        assert block_counts.get(index) == 1, (index, block_counts)

    # Reset clears the demo state.
    reset = client.post("/v1/reset").json()
    assert reset["status"]["pointer"] == 0
    assert reset["disk_reads"] == 0
    assert client.get("/v1/control/status").json()["paused"] is False


def test_seek_validation_and_eof():
    backend = ScriptedBackend(block_count=2)
    app = create_app(engine=PrefetchEngine(backend))
    with TestClient(app) as c:
        bad_high = c.post("/v1/seek", json={"block": 99})
        assert bad_high.status_code == 400
        bad_low = c.post("/v1/seek", json={"block": -1})
        assert bad_low.status_code == 422

        c.post("/v1/blocks/next")
        c.post("/v1/control/wait-idle", json={"timeout": 5})
        c.post("/v1/blocks/next")
        c.post("/v1/control/wait-idle", json={"timeout": 5})
        eof = c.post("/v1/blocks/next")
        assert eof.status_code == 409
        assert eof.json()["detail"]["code"] == "END_OF_IMAGE"


def test_release_without_hold_is_benign(client):
    client.post("/v1/reset")
    r = client.post("/v1/control/release").json()
    assert r["released"] is False


def test_pause_without_target_holds_the_next_prefetch(client):
    client.post("/v1/reset")
    # Empty body -> arm the one-shot gate for whichever prefetch enters first.
    armed = client.post("/v1/control/pause", json={})
    assert armed.status_code == 200
    assert armed.json()["gate"]["armed"] is True
    assert armed.json()["gate"]["target_block"] is None

    client.post("/v1/blocks/next")  # block 0 demand; prefetches 1,2 start
    assert wait_until(
        lambda: client.get("/v1/control/status").json().get("paused") is True,
        timeout=5,
    )
    status = client.get("/v1/control/status").json()
    assert status["paused_block"] in (1, 2)

    released = client.post("/v1/control/release").json()
    assert released["released"] is True
    client.post("/v1/reset")


def test_read_log_reports_file_reads_and_block_counts(client):
    client.post("/v1/reset")
    client.post("/v1/blocks/next")  # demand 0; merged prefetch 1+2
    client.post("/v1/control/wait-idle", json={"timeout": 5})

    body = client.get("/v1/read-log?limit=200").json()
    assert body["file_reads"] == 2  # demand 0 + merged (1,2)
    assert body["block_reads"] == 3  # blocks 0, 1, 2
    assert body["disk_reads"] == 3  # compatibility alias
    assert body["coalesced_file_reads"] == 1

    log = body["log"]
    merged = [r for r in log if r["kind"] == "coalesced"]
    assert len(merged) == 1
    assert merged[0]["blocks"] == [1, 2]
    assert merged[0]["count"] == 2
    assert merged[0]["delivered_bytes"] == 2 * 4096
    # Every record identifies its file-read ordinal and covered blocks.
    assert all("file_read" in r and "blocks" in r for r in log)


def test_short_merged_read_via_http_delivers_prefix_then_backfills(tmp_path):
    from app.blocks import BLOCK_SIZE, block_pattern

    path = tmp_path / "short.img"
    path.write_bytes(b"".join(block_pattern(i) for i in range(8)))
    backend = InstrumentedBackend(FileSource(path))
    # Truncate the very first merged pair read to one block's worth.
    original = backend.source.read_range

    calls = {"n": 0}

    def flaky(start, count):
        data = original(start, count)
        calls["n"] += 1
        if calls["n"] == 2 and count == 2:
            return data[:BLOCK_SIZE]
        return data

    backend.source.read_range = flaky
    app = create_app(engine=PrefetchEngine(backend))
    with TestClient(app) as c:
        r0 = c.post("/v1/blocks/next").json()
        assert r0["block_index"] == 0
        assert wait_until(
            lambda: c.get("/v1/status").json()["prefetch"]["ready_blocks"] == [1, 2]
        )
        assert c.post("/v1/blocks/next").json()["block_index"] == 1
        assert c.post("/v1/blocks/next").json()["block_index"] == 2
        log = c.get("/v1/read-log?limit=200").json()
        # The short merged call delivered block 1; block 2 was re-read alone.
        short = [r for r in log["log"] if r["count"] == 2][0]
        assert short["delivered_bytes"] == BLOCK_SIZE
        # demand 0, merged 1+2, backfill 2, then whichever window blocks the
        # two consumption steps scheduled (3 and 4, one file read each).
        assert log["file_reads"] == 5
        assert log["block_reads"] == 6


def test_block_read_failure_keeps_pointer_and_reports_502(tmp_path):
    from app.blocks import block_pattern

    path = tmp_path / "failing.img"
    path.write_bytes(b"".join(block_pattern(i) for i in range(8)))
    backend = InstrumentedBackend(FileSource(path))
    original = backend.source.read_range
    app = create_app(engine=PrefetchEngine(backend))
    with TestClient(app) as c:
        def always_failing(start, count):
            if start == 0:
                raise OSError("simulated device error")
            return original(start, count)

        backend.source.read_range = always_failing
        for _ in range(2):
            failed = c.post("/v1/blocks/next")
            assert failed.status_code == 502
            detail = failed.json()["detail"]
            assert detail["code"] == "BLOCK_READ_FAILED"
            assert detail["block"] == 0
            assert detail["pointer"] == 0
            status = c.get("/v1/status").json()
            # The read point stays put (no skip, no cached failure).
            assert status["pointer"] == 0

        # A failed read never poisons the pointer: a retry succeeds and
        # returns the same block.
        backend.source.read_range = original
        retry = c.post("/v1/blocks/next")
        assert retry.status_code == 200
        assert retry.json()["block_index"] == 0
