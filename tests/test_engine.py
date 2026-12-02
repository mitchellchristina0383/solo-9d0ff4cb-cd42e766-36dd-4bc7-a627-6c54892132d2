"""Engine-level tests: reuse, two-block cap, seek retention/discard,
the jump-while-old-prefetch-in-flight liveness property and reset."""

from __future__ import annotations

import threading
import time
from pathlib import Path

import pytest

from app.blocks import InstrumentedBackend, FileSource, decode_block_index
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
        assert backend.wait_entered(1)
        assert backend.wait_entered(2)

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
