"""Prefetch engine with a strict two-block look-ahead window.

Semantics (from the task):

* The verifier always consumes one 4 KiB block at a time; ``next_block``
  returns the block at ``pointer`` and advances the pointer by one.
* ``seek(block)`` moves the pointer to an arbitrary block.
* Whenever there is a free slot the scheduler prefetches the two blocks
  starting at the read pointer (``pointer`` and ``pointer + 1``).
* A block that is already prefetched (ready) or is currently being
  prefetched (in flight) is never read from disk a second time: reads are
  coalesced per block index through futures.
* Active prefetch entries (in-flight + ready) total at most
  ``PREFETCH_WINDOW`` (2) blocks.
* After a seek, entries inside the new window ``[p, p+1]`` are retained;
  entries outside it are abandoned.  Their results are dropped when they
  arrive (``late_discarded``) or immediately when already ready
  (``dropped_ready``).
* A block demanded by ``next_block`` that has no covering entry is read
  on demand.  Demand reads do not occupy prefetch slots and are executed
  independently of old prefetch work, so after a jump outside the old
  range the new first block is served even while the old prefetch has
  not finished.

The engine is thread-safe.  Pointer-mutating operations are serialized by
``_op_lock`` (the verifier is sequential); the short-lived state lock
``_lock`` protects the entry tables and counters and is never held while
waiting on a backend read.
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set

from .blocks import BLOCK_SIZE

PREFETCH_WINDOW = 2


class ImageEOFError(RuntimeError):
    """Raised when ``next_block`` is called past the last block."""

    def __init__(self, pointer: int, block_count: int):
        super().__init__(f"end of image: pointer={pointer}, block_count={block_count}")
        self.pointer = pointer
        self.block_count = block_count


@dataclass
class Entry:
    """One coalesced block read owned by the engine."""

    index: int
    future: Future
    kind: str  # "prefetch" or "demand"
    generation: int
    stale: bool = False
    was_ready_at_abandon: bool = False


class PrefetchEngine:
    def __init__(
        self,
        backend: Any,
        *,
        block_size: int = BLOCK_SIZE,
        window: int = PREFETCH_WINDOW,
        workers: int = 8,
    ) -> None:
        self.backend = backend
        self.block_size = block_size
        self.window = window
        self._pool = ThreadPoolExecutor(
            max_workers=workers, thread_name_prefix="block-read"
        )

        self._lock = threading.RLock()
        # Serializes consume/seek/reset so the sequential verifier's
        # pointer transitions are well-defined under concurrent HTTP calls.
        self._op_lock = threading.Lock()

        self._pointer = 0
        # Active entries only (retained / current).  Abandoned entries move
        # to ``_orphans`` (in flight) or are accounted as ready-dropped.
        self._entries: Dict[int, Entry] = {}
        self._orphans: List[Entry] = []

        self._generation = 0
        self.late_discarded = 0
        self.dropped_ready = 0
        self.consumed_blocks = 0
        self.max_prefetch_occupancy = 0

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------

    def shutdown(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)
        close = getattr(self.backend, "close", None)
        if callable(close):
            close()

    # ------------------------------------------------------------------
    # scheduling internals (caller holds ``_lock``)
    # ------------------------------------------------------------------

    def _targets_locked(self, pointer: int) -> List[int]:
        count = self.backend.block_count
        if pointer >= count:
            return []
        return [i for i in (pointer, pointer + 1) if i < count]

    def _prefetch_occupancy_locked(self) -> int:
        return sum(1 for e in self._entries.values() if e.kind == "prefetch")

    def _start_locked(self, index: int, kind: str) -> Entry:
        generation = self._generation
        future: Future = self._pool.submit(
            self.backend.read_block, index, kind=kind
        )
        entry = Entry(index=index, future=future, kind=kind, generation=generation)
        self._entries[index] = entry
        if kind == "prefetch":
            occupancy = self._prefetch_occupancy_locked()
            if occupancy > self.max_prefetch_occupancy:
                self.max_prefetch_occupancy = occupancy
        future.add_done_callback(lambda _f, e=entry: self._on_read_done(e))
        return entry

    def _schedule_locked(self) -> List[int]:
        """Fill the two-block window from the current pointer."""
        started: List[int] = []
        for index in self._targets_locked(self._pointer):
            if index in self._entries:
                # Already ready, in flight (prefetch or transient demand).
                continue
            if self._prefetch_occupancy_locked() >= self.window:
                break  # no free prefetch slot
            self._start_locked(index, "prefetch")
            started.append(index)
        return started

    def _on_read_done(self, entry: Entry) -> None:
        """Completion callback: account for abandoned (out-of-range) reads."""
        with self._lock:
            if entry.generation != self._generation:
                return  # belongs to a reset epoch; result is irrelevant
            if not entry.stale:
                return  # active entry; its future carries the result
            # Abandoned by a seek (or reset cleared us before marking).
            if not entry.was_ready_at_abandon and not entry.future.cancelled():
                exc = entry.future.exception()
                if exc is None:
                    self.late_discarded += 1
            try:
                self._orphans.remove(entry)
            except ValueError:
                pass

    # ------------------------------------------------------------------
    # public operations
    # ------------------------------------------------------------------

    def next_block(self) -> Dict[str, Any]:
        """Consume one 4 KiB block at the pointer and advance it."""
        with self._op_lock:
            with self._lock:
                pointer_before = self._pointer
                if pointer_before >= self.backend.block_count:
                    raise ImageEOFError(pointer_before, self.backend.block_count)

                entry = self._entries.get(pointer_before)
                if entry is None or entry.stale:
                    # No covering prefetch: demand read (does not use a slot).
                    entry = self._start_locked(pointer_before, "demand")
                    origin = "demand"
                else:
                    origin = entry.kind

                already_done = entry.future.done()

            # Wait outside the state lock so completion callbacks and other
            # state operations can proceed.
            data = entry.future.result()

            with self._lock:
                current = self._entries.get(pointer_before)
                if current is entry:
                    self._entries.pop(pointer_before, None)
                self._pointer = pointer_before + 1
                self.consumed_blocks += 1

                if origin == "prefetch":
                    served_from = (
                        "prefetch-ready" if already_done else "prefetch-inflight"
                    )
                    reused = True
                else:
                    served_from = "demand"
                    reused = False

                started = self._schedule_locked()
                snapshot = self._snapshot_locked()

        return {
            "index": pointer_before,
            "data": data,
            "served_from": served_from,
            "reused_prefetch": reused,
            "pointer_before": pointer_before,
            "pointer_after": self._pointer,
            "schedule_started": started,
            "status": snapshot,
        }

    def seek(self, block: int) -> Dict[str, Any]:
        """Move the read pointer to ``block`` and reconcile prefetches."""
        if not isinstance(block, int) or isinstance(block, bool):
            raise ValueError("block must be an integer")
        if block < 0 or block > self.backend.block_count:
            raise ValueError(
                f"block {block} out of range [0, {self.backend.block_count}]"
            )

        with self._op_lock:
            with self._lock:
                pointer_before = self._pointer
                new_targets: Set[int] = set(self._targets_locked(block))

                retained: List[int] = []
                discarded: List[int] = []
                for index, entry in list(self._entries.items()):
                    if index in new_targets:
                        retained.append(index)
                        continue
                    # Out of the new window: abandon this prefetch.
                    entry.stale = True
                    self._entries.pop(index, None)
                    discarded.append(index)
                    if entry.future.done():
                        # Result already arrived and is simply not used.
                        entry.was_ready_at_abandon = True
                        self.dropped_ready += 1
                    else:
                        # Still in flight; its late result is dropped in
                        # ``_on_read_done``.
                        self._orphans.append(entry)

                self._pointer = block
                started = self._schedule_locked()
                snapshot = self._snapshot_locked()

        return {
            "pointer_before": pointer_before,
            "pointer_after": block,
            "retained_blocks": sorted(retained),
            "discarded_blocks": sorted(discarded),
            "started_prefetch": started,
            "snapshot": snapshot,
        }

    def reset(self) -> None:
        """Reset pointer, prefetch state and engine counters."""
        with self._op_lock:
            with self._lock:
                self._generation += 1
                for entry in list(self._entries.values()):
                    entry.stale = True
                    entry.future.cancel()
                for entry in self._orphans:
                    entry.stale = True
                self._entries.clear()
                self._orphans.clear()
                self._pointer = 0
                self.late_discarded = 0
                self.dropped_ready = 0
                self.consumed_blocks = 0
                self.max_prefetch_occupancy = 0
        reset_counts = getattr(self.backend, "reset_counts", None)
        if callable(reset_counts):
            reset_counts()

    # ------------------------------------------------------------------
    # observability
    # ------------------------------------------------------------------

    def wait_idle(
        self, timeout: float = 5.0, include_orphans: bool = False
    ) -> Dict[str, Any]:
        """Wait until all active prefetch/demand reads have completed."""
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            with self._lock:
                active_inflight = [
                    e for e in self._entries.values() if not e.future.done()
                ]
                orphan_inflight = [
                    e for e in self._orphans if not e.future.done()
                ]
                if not active_inflight and not (
                    include_orphans and orphan_inflight
                ):
                    return self._snapshot_locked()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(
                    f"engine did not settle within {timeout}s "
                    f"(active_inflight={len(active_inflight)}, "
                    f"orphan_inflight={len(orphan_inflight)})"
                )
            time.sleep(0.005)

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()

    def _snapshot_locked(self) -> Dict[str, Any]:
        prefetch_entries = [
            e for e in self._entries.values() if e.kind == "prefetch"
        ]
        ready: List[int] = []
        in_flight: List[int] = []
        failed: List[int] = []
        for e in sorted(prefetch_entries, key=lambda x: x.index):
            if e.future.done():
                if e.future.exception() is not None or e.future.cancelled():
                    failed.append(e.index)
                else:
                    ready.append(e.index)
            else:
                in_flight.append(e.index)

        active_blocks = sorted(e.index for e in prefetch_entries)
        return {
            "generation": self._generation,
            "pointer": self._pointer,
            "block_count": self.backend.block_count,
            "block_size": self.block_size,
            "eof": self._pointer >= self.backend.block_count,
            "window_blocks": self.window,
            "prefetch": {
                "active_count": len(prefetch_entries),
                "active_blocks": active_blocks,
                "ready_blocks": ready,
                "in_flight_blocks": in_flight,
                "failed_blocks": failed,
                "max_occupancy_observed": self.max_prefetch_occupancy,
                "capacity": self.window,
            },
            "counters": {
                "consumed_blocks": self.consumed_blocks,
                "disk_reads": self.backend.read_count(),
                "late_discarded_results": self.late_discarded,
                "dropped_ready_blocks": self.dropped_ready,
            },
            "orphans_in_flight": sorted(
                e.index for e in self._orphans if not e.future.done()
            ),
        }
