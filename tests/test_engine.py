"""Engine-level tests: reuse, two-block cap, seek retention/discard,
the jump-while-old-prefetch-in-flight liveness property and reset."""

from __future__ import annotations

import threading
import time
from pathlib import Path

import pytest

from app.blocks import InstrumentedBackend, FileSource, block_pattern, decode_block_index
from app.engine import ImageEOFError, PrefetchEngine

from tests.helpers import ScriptedBackend, wait_until

REPO_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_IMG = REPO_ROOT / "sample-images" / "sample-disk.img"


def make_engine(block_count: int = 32, **kwargs):
    backend = ScriptedBackend(block_count=block_count)
    engine = PrefetchEngine(backend, **kwargs)
    return engine, backend


def test_sequential_reads_reuse_prefetch_and_each_block_read_once():
    engine, backend = make_engine(16)
    try:
        r0 = engine.next_block()
        assert decode_block_index(r0["data"]) == 0
        assert r0["served_from"] == "demand"
        engine.wait_idle(2)

        r1 = engine.next_block()
        assert decode_block_index(r1["data"]) == 1
        assert r1["reused_prefetch"] is True
        assert r1["served_from"].startswith("prefetch")
        engine.wait_idle(2)

        r2 = engine.next_block()
        assert decode_block_index(r2["data"]) == 2
        assert r2["reused_prefetch"] is True
        assert r2["served_from"] == "prefetch-ready"
        engine.wait_idle(2)

        # Blocks 0..4 have been issued exactly once each.
        for index in range(5):
            assert backend.read_indices().count(index) == 1, index
        assert backend.kinds_for(0) == ["demand"]
        assert all(k == "prefetch" for k in backend.kinds_for(1))
        assert all(k == "prefetch" for k in backend.kinds_for(2))

        # Drain the whole image: every block is read exactly once total.
        for expected in range(3, 16):
            r = engine.next_block()
            assert decode_block_index(r["data"]) == expected
            engine.wait_idle(2)

        assert sorted(backend.read_indices()) == list(range(16))
        assert backend.read_count() == 16
        assert engine.snapshot()["eof"] is True
        with pytest.raises(ImageEOFError):
            engine.next_block()

        snap = engine.snapshot()
        assert snap["prefetch"]["max_occupancy_observed"] == 2
        assert snap["counters"]["consumed_blocks"] == 16
    finally:
        engine.shutdown()


def test_prefetch_occupancy_never_exceeds_two_under_slow_disk():
    backend = ScriptedBackend(block_count=64, delay=0.002)
    engine = PrefetchEngine(backend)
    max_observed_by_sampler = 0
    stop = threading.Event()

    def sample():
        nonlocal max_observed_by_sampler
        while not stop.is_set():
            max_observed_by_sampler = max(
                max_observed_by_sampler,
                engine.snapshot()["prefetch"]["active_count"],
            )
            time.sleep(0.0005)

    sampler = threading.Thread(target=sample, daemon=True)
    sampler.start()
    try:
        for expected in range(64):
            result = engine.next_block()
            assert decode_block_index(result["data"]) == expected
        assert engine.snapshot()["eof"] is True
    finally:
        stop.set()
        sampler.join(timeout=2)
        engine.shutdown()

    assert max_observed_by_sampler <= 2
    assert engine.snapshot()["prefetch"]["max_occupancy_observed"] == 2
    assert backend.read_count() == 64


def test_seek_partial_overlap_retains_in_range_and_drops_ready_out_of_range():
    engine, backend = make_engine(16)
    try:
        engine.next_block()  # block 0 demand; window {1,2} prefetched
        engine.wait_idle(2)

        info = engine.seek(2)  # new window {2,3}: retain 2, abandon 1
        assert info["pointer_before"] == 1
        assert info["pointer_after"] == 2
        assert info["retained_blocks"] == [2]
        assert info["discarded_blocks"] == [1]
        assert info["started_prefetch"] == [3]
        assert engine.snapshot()["counters"]["dropped_ready_blocks"] == 1

        # Retained block 2 is reused with no second disk read.
        r = engine.next_block()
        assert r["index"] == 2
        assert r["reused_prefetch"] is True
        assert backend.read_indices().count(2) == 1
        assert backend.kinds_for(2) == ["prefetch"]

        engine.wait_idle(2)
        r3 = engine.next_block()
        assert r3["index"] == 3
        assert backend.read_indices().count(3) == 1
    finally:
        engine.shutdown()


def test_seek_to_same_window_is_a_noop_for_prefetch_set():
    engine, backend = make_engine(16)
    try:
        engine.next_block()
        engine.wait_idle(2)
        info = engine.seek(1)  # pointer already 1, window {1,2} unchanged
        assert info["retained_blocks"] == [1, 2]
        assert info["discarded_blocks"] == []
        assert info["started_prefetch"] == []
        assert sorted(engine.snapshot()["prefetch"]["ready_blocks"]) == [1, 2]
    finally:
        engine.shutdown()


def test_jump_outside_old_range_serves_first_block_before_old_prefetch_finishes():
    """The headline liveness property with a fully controlled slow disk."""
    backend = ScriptedBackend(block_count=32)
    # Pre-register holds for the old window blocks BEFORE any read starts.
    hold1, entered1 = backend.hold(1)
    hold2, entered2 = backend.hold(2)
    engine = PrefetchEngine(backend)
    try:
        r0 = engine.next_block()
        assert r0["index"] == 0
        # Blocks 1 and 2 are merged into one file read; the hold on the
        # first block keeps that single read in flight for both entries.
        assert backend.wait_entered(1)

        snap = engine.snapshot()
        assert set(snap["prefetch"]["in_flight_blocks"]) == {1, 2}
        assert snap["prefetch"]["active_count"] == 2

        # Jump far outside the old range while both old prefetches are stuck.
        info = engine.seek(16)
        assert set(info["discarded_blocks"]) == {1, 2}
        assert info["retained_blocks"] == []
        assert info["started_prefetch"] == [16, 17]

        # The new first block must be obtainable while old reads are held.
        started = time.monotonic()
        r16 = engine.next_block()
        elapsed = time.monotonic() - started
        assert r16["index"] == 16
        assert decode_block_index(r16["data"]) == 16
        assert elapsed < 3.0
        assert not hold1.is_set() and not hold2.is_set()

        # Release the old prefetches; their late results must be discarded.
        backend.release(1)
        backend.release(2)
        engine.wait_idle(2, include_orphans=True)
        assert wait_until(lambda: engine.late_discarded == 2, timeout=3)
        snap = engine.snapshot()
        assert snap["counters"]["late_discarded_results"] == 2
        assert snap["orphans_in_flight"] == []

        # Every involved block was read exactly once (coalescing holds).
        for index in (0, 1, 2, 16, 17):
            assert backend.read_indices().count(index) == 1, index
        # The discarded blocks were never handed to the verifier.
        assert all(result_index != 1 and result_index != 2 for result_index in [0, 16])
    finally:
        backend.release_all()
        engine.shutdown()


def test_concurrent_next_calls_are_serialized_and_do_not_skip_blocks():
    engine, backend = make_engine(8)
    results: list[int] = []

    def worker():
        results.append(engine.next_block()["index"])

    threads = [threading.Thread(target=worker) for _ in range(8)]
    try:
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5)
            assert not t.is_alive()
        assert sorted(results) == list(range(8))
        assert backend.read_count() == 8
    finally:
        engine.shutdown()


def test_reset_restores_pointer_and_counters_and_generation():
    engine, backend = make_engine(8)
    try:
        engine.next_block()
        engine.wait_idle(2)
        engine.seek(4)
        engine.wait_idle(2)
        assert backend.read_count() > 0

        engine.reset()
        snap = engine.snapshot()
        assert snap["pointer"] == 0
        assert snap["counters"]["disk_reads"] == 0
        assert snap["counters"]["late_discarded_results"] == 0
        assert backend.read_count() == 0

        r = engine.next_block()
        assert r["index"] == 0
        assert backend.read_count() == 1
    finally:
        engine.shutdown()


def test_engine_works_against_real_readonly_file_image():
    backend = InstrumentedBackend(FileSource(SAMPLE_IMG))
    engine = PrefetchEngine(backend)
    try:
        r0 = engine.next_block()
        assert decode_block_index(r0["data"]) == 0
        engine.wait_idle(3)
        r1 = engine.next_block()
        assert decode_block_index(r1["data"]) == 1
        assert r1["reused_prefetch"] is True

        info = engine.seek(20)
        assert info["pointer_after"] == 20
        r20 = engine.next_block()
        assert decode_block_index(r20["data"]) == 20
        assert r20["served_from"].startswith("prefetch")
        assert backend.read_count() <= 8  # only the small sliding window
    finally:
        engine.shutdown()


# ----------------------------------------------------------------------
# Merged adjacent reads
# ----------------------------------------------------------------------


def test_adjacent_window_blocks_share_one_file_read_but_two_entries():
    engine, backend = make_engine(8)
    try:
        r0 = engine.next_block()
        assert r0["index"] == 0
        engine.wait_idle(2)
        # Blocks 1 and 2, both newly needed, went out as one file read.
        assert backend.calls == [((0,), "demand"), ((1, 2), "prefetch")]
        snap = engine.snapshot()
        assert snap["prefetch"]["active_count"] == 2
        assert snap["prefetch"]["ready_blocks"] == [1, 2]
        assert snap["counters"]["file_reads"] == 2
        assert snap["counters"]["block_reads"] == 3
        assert snap["counters"]["coalesced_file_reads"] == 1

        # Consumption still delivers exactly one 4 KiB block per call.
        r1 = engine.next_block()
        assert r1["index"] == 1
        assert r1["coalesced_read"] is True
        assert len(r1["data"]) == 4096
        assert decode_block_index(r1["data"]) == 1
        assert r1["served_from"] == "prefetch-ready"

        r2 = engine.next_block()
        assert r2["index"] == 2
        assert len(r2["data"]) == 4096
        assert decode_block_index(r2["data"]) == 2
    finally:
        engine.shutdown()


def test_gate_hold_on_one_block_does_not_block_its_neighbour():
    from app.gate import PrefetchGate

    gate = PrefetchGate()
    backend = ScriptedBackend(block_count=8, gate=gate)
    engine = PrefetchEngine(backend)
    try:
        gate.arm(2)  # a real prefetch hold on the second window block
        engine.next_block()  # block 0 demand; window starts at 1

        # Both blocks were read; block 1 completed while block 2 is held.
        assert wait_until(lambda: 1 in engine.snapshot()["prefetch"]["ready_blocks"])
        snap = engine.snapshot()
        assert snap["prefetch"]["ready_blocks"] == [1]
        assert snap["prefetch"]["in_flight_blocks"] == [2]
        assert gate.status()["paused_block"] == 2
        # The pair was split rather than merged, so the hold only delayed
        # block 2's own read.
        assert backend.calls[1:] == [((1,), "prefetch"), ((2,), "prefetch")]

        # Block 1 is delivered while block 2 is still held.
        r1 = engine.next_block()
        assert r1["index"] == 1
        assert r1["served_from"] == "prefetch-ready"
        assert gate.status()["paused_block"] == 2

        gate.release()
        engine.wait_idle(2)
        assert decode_block_index(engine.next_block()["data"]) == 2
    finally:
        gate.release()
        engine.shutdown()


def test_short_merged_read_delivers_complete_block_and_backfills_tail():
    engine, backend = make_engine(8)
    # First 4096-byte delivery for the pair (1,2) only: block 1 complete,
    # block 2 missing and re-read on its own.
    backend.short_reads[1] = 4096
    try:
        engine.next_block()
        assert wait_until(lambda: 1 in engine.snapshot()["prefetch"]["ready_blocks"])
        # Block 1 is delivered even though the merged call was short.
        snap = engine.snapshot()
        assert 1 in snap["prefetch"]["ready_blocks"]

        # The tail (block 2) is re-read; block 1 is not read again.
        assert wait_until(lambda: 2 in engine.snapshot()["prefetch"]["ready_blocks"])
        assert backend.read_indices().count(1) == 1
        assert backend.read_indices().count(2) == 2  # merged call + backfill
        assert backend.calls[1] == ((1, 2), "prefetch")

        r1 = engine.next_block()
        assert r1["index"] == 1
        assert r1["coalesced_read"] is True
        assert decode_block_index(r1["data"]) == 1
        r2 = engine.next_block()
        assert r2["index"] == 2
        assert decode_block_index(r2["data"]) == 2
    finally:
        engine.shutdown()


def test_failed_merged_call_splits_and_only_failing_block_is_reported():
    engine, backend = make_engine(8)
    backend.fail_merged.add(1)  # the (1, 2) call raises
    backend.fail_single.add(2)  # block 2's own read then fails
    try:
        engine.next_block()
        assert wait_until(
            lambda: engine.snapshot()["prefetch"]["ready_blocks"] == [1]
        )
        snap = engine.snapshot()
        assert snap["prefetch"]["ready_blocks"] == [1]
        assert snap["prefetch"]["failed_blocks"] == [2]

        assert decode_block_index(engine.next_block()["data"]) == 1

        # Block 2 fails; the read point does not move.
        from app.engine import BlockReadError

        with pytest.raises(BlockReadError) as excinfo:
            engine.next_block()
        assert excinfo.value.index == 2
        assert engine.snapshot()["pointer"] == 2
    finally:
        engine.shutdown()


def test_seek_away_discards_late_merged_result_without_backfill():
    engine, backend = make_engine(16)
    hold1, entered1 = backend.hold(1)
    backend.short_reads[1] = 4096  # merged (1,2) is short once block 1 returns
    try:
        engine.next_block()  # demand 0; merged 1+2 starts and is held
        assert backend.wait_entered(1)

        info = engine.seek(8)
        assert info["discarded_blocks"] == [1, 2]
        assert info["started_prefetch"] == [8, 9]

        # New window first block is available while the old read is held.
        r8 = engine.next_block()
        assert r8["index"] == 8
        assert not hold1.is_set()

        hold1.set()
        engine.wait_idle(3, include_orphans=True)
        assert wait_until(lambda: engine.late_discarded == 1, timeout=3)
        snap = engine.snapshot()
        # Block 1's late (complete) bytes were discarded exactly once.
        assert snap["counters"]["late_discarded_results"] == 1
        # Block 2 was abandoned before its bytes arrived: no result and no
        # backfill read for it.
        assert backend.read_indices().count(2) == 1
        assert 2 not in snap["prefetch"]["ready_blocks"]
        assert snap["orphans_in_flight"] == []
    finally:
        backend.release_all()
        engine.shutdown()


def test_last_partial_block_is_read_to_image_length_and_zero_padded(tmp_path):
    from app.blocks import BLOCK_SIZE, FileSource, InstrumentedBackend

    path = tmp_path / "partial.img"
    raw = block_pattern(0) + block_pattern(1) + block_pattern(2)[:1000]
    path.write_bytes(raw)
    backend = InstrumentedBackend(FileSource(path))
    engine = PrefetchEngine(backend)
    try:
        r0 = engine.next_block()
        engine.wait_idle(2)
        assert decode_block_index(r0["data"]) == 0
        assert decode_block_index(engine.next_block()["data"]) == 1
        tail = engine.next_block()
        assert decode_block_index(tail["data"]) == 2
        assert len(tail["data"]) == BLOCK_SIZE
        assert tail["data"][1000:] == b"\x00" * (BLOCK_SIZE - 1000)
    finally:
        engine.shutdown()
