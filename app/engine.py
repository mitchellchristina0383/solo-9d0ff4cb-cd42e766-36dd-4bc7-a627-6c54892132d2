"""Prefetch engine with a strict two-block look-ahead window.

Semantics (from the task):

* The verifier always consumes one 4 KiB block at a time; ``next_block``
  returns the block at ``pointer`` and advances the pointer by one.
* ``seek(block)`` moves the pointer to an arbitrary block.
* Whenever there is a free slot the scheduler prefetches the two blocks
  starting at the read pointer (``pointer`` and ``pointer + 1``).
* When both adjacent blocks still need a read they are merged into **one**
  file read call.  The window still counts two blocks, and ``next_block``
  still delivers one 4 KiB block per call: a merged read is split into
  per-block entries whose futures resolve one by one.
* A block that is already prefetched (ready) or is currently being
  prefetched (in flight) is never read from disk a second time: reads are
  coalesced per block index through futures.
* Active prefetch entries (in-flight + ready) total at most
  ``PREFETCH_WINDOW`` (2) blocks.
* After a seek, entries inside the new window ``[p, p+1]`` are retained;
  entries outside it are abandoned.  Their results are dropped when they
  arrive (``late_discarded``) or immediately when already ready
  (``dropped_ready``).  An abandoned block never accepts a late result
  into the window and never triggers a backfill read.
* A block demanded by ``next_block`` that has no covering entry is read
  on demand.  Demand reads do not occupy prefetch slots and are executed
  independently of old prefetch work, so after a jump outside the old
  range the new first block is served even while the old prefetch has
  not finished.
* If one block of an adjacent pair is held by the demo gate, the pair is
  not merged, so the other block can be read and delivered first.
* If a merged read returns only part of its bytes, the blocks that came
  back complete are delivered immediately; only the missing tail is read
  again.  A block is reported failed only when its own (narrow) read
  fails; the read point then stays where it was.

The engine is thread-safe.  Pointer-mutating operations are serialized by
``_op_lock`` (the verifier is sequential); the short-lived state lock
``_lock`` protects the entry tables and counters and is never held while
waiting on a backend read.
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from .blocks import BLOCK_SIZE

PREFETCH_WINDOW = 2


class ImageEOFError(RuntimeError):
    """Raised when ``next_block`` is called past the last block."""

    def __init__(self, pointer: int, block_count: int):
        super().__init__(f"end of image: pointer={pointer}, block_count={block_count}")
        self.pointer = pointer
        self.block_count = block_count


class BlockReadError(RuntimeError):
    """Raised when the block at the read point could not be read."""

    def __init__(self, index: int, reason: str):
        super().__init__(f"block {index} read failed: {reason}")
        self.index = index
        self.reason = reason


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
        # Active per-block entries (retained / current).  Abandoned entries
        # move to ``_orphans``; their futures are never handed out.
        self._entries: Dict[int, Entry] = {}
        self._orphans: List[Entry] = []

        self._generation = 0
        self.late_discarded = 0
        self.dropped_ready = 0
        self.failed_blocks = 0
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

    def _pair_merge_allowed(self, index: int) -> bool:
        """Merge adjacent blocks unless the gate would hold one of them.

        Without this check a merged read would enter the gate on its first
        block and thereby delay the other, ungated block -- but the two
        blocks must each be able to proceed independently.
        """
        gate = getattr(self.backend, "gate", None)
        would_hold = getattr(gate, "would_hold", None)
        if not callable(would_hold):
            return True
        return not (would_hold(index) or would_hold(index + 1))

    def _start_locked(self, indices: Sequence[int], kind: str) -> "ReadGroup":
        """Register per-block entries and submit one backend read call."""
        generation = self._generation
        entries: Dict[int, Entry] = {}
        for index in indices:
            entry = Entry(
                index=index,
                future=Future(),
                kind=kind,
                generation=generation,
            )
            entries[index] = entry
            self._entries[index] = entry
        group = ReadGroup(
            indices=tuple(indices),
            entries=entries,
            kind=kind,
            generation=generation,
        )
        for entry in entries.values():
            entry.group = group
            entry.coalesced = group.coalesced
        if kind == "prefetch":
            occupancy = self._prefetch_occupancy_locked()
            if occupancy > self.max_prefetch_occupancy:
                self.max_prefetch_occupancy = occupancy
        self._pool.submit(self._run_group, group)
        return group

    def _run_group(self, group: "ReadGroup") -> None:
        error: Optional[BaseException] = None
        try:
            self.backend.read_blocks(
                list(group.indices),
                kind=group.kind,
                on_block=lambda index, data: self._deliver(group, index, data),
                should_continue=lambda: self._group_should_continue(group),
            )
        except BaseException as exc:  # noqa: BLE001 - surfaced per block
            error = exc
        self._finish_group(group, error)

    def _finish_group(self, group: "ReadGroup", error: Optional[BaseException]) -> None:
        """Resolve any block the backend did not deliver (as a failure)."""
        with self._lock:
            for entry in group.entries.values():
                if entry.future.done():
                    if entry.stale:
                        self._remove_orphan_locked(entry)
                    continue
                if entry.generation != self._generation:
                    continue
                if entry.stale:
                    # Abandoned block whose bytes never arrived (the read was
                    # stopped or failed): no result to accept and no backfill.
                    # Resolve it as failed only so waiters can settle.
                    entry.future.set_exception(
                        BlockReadError(entry.index, "abandoned before delivery")
                    )
                    self._remove_orphan_locked(entry)
                    continue
                reason = (
                    f"{type(error).__name__}: {error}"
                    if error is not None
                    else "backend did not return this block"
                )
                entry.future.set_exception(BlockReadError(entry.index, reason))
                self.failed_blocks += 1

    def _deliver(self, group: "ReadGroup", index: int, data: bytes) -> None:
        """Called by the backend once one block's full 4 KiB are complete."""
        with self._lock:
            entry = group.entries.get(index)
            if entry is None or entry.future.done():
                return
            if entry.generation != self._generation:
                return
            if entry.stale:
                # Out-of-window block: never accepted into the window, but
                # the late arrival is counted exactly once.
                entry.future.set_result(data)
                self.late_discarded += 1
                self._remove_orphan_locked(entry)
                return
            entry.future.set_result(data)

    def _group_should_continue(self, group: "ReadGroup") -> bool:
        """Whether a merged read should backfill its missing tail."""
        with self._lock:
            if group.generation != self._generation:
                return False
            return any(
                (not e.stale and not e.future.done())
                for e in group.entries.values()
            )

    def _remove_orphan_locked(self, entry: "Entry") -> None:
        try:
            self._orphans.remove(entry)
        except ValueError:
            pass

    def _schedule_locked(self) -> List[int]:
        """Fill the two-block window from the current pointer.

        If both window blocks still need a read they are merged into one
        backend call (one entry per block).  While a gate hold is pending
        the pair is split so the held block cannot delay the other one.
        """
        started: List[int] = []
        targets = self._targets_locked(self._pointer)
        for index in targets:
            if index in self._entries:
                continue
            if self._prefetch_occupancy_locked() >= self.window:
                break
            indices: List[int] = [index]
            if (
                index + 1 in targets
                and index + 1 not in self._entries
                and self._prefetch_occupancy_locked() + 2 <= self.window
                and self._pair_merge_allowed(index)
            ):
                indices.append(index + 1)
            self._start_locked(indices, "prefetch")
            started.extend(indices)
        return started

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
                if entry is not None and entry.future.done() and (
                    entry.future.cancelled()
                    or entry.future.exception() is not None
                ):
                    # A failed prefetch must not poison the read point: drop
                    # it so the verifier's demand read is attempted afresh.
                    self._entries.pop(pointer_before, None)
                    entry = None
                if entry is None:
                    # No covering prefetch: demand read (does not use a slot).
                    group = self._start_locked([pointer_before], "demand")
                    entry = group.entries[pointer_before]
                    origin = "demand"
                else:
                    origin = entry.kind

                already_done = entry.future.done()
                coalesced = entry.coalesced

            # Wait outside the state lock so completion callbacks and other
            # state operations can proceed.
            try:
                data = entry.future.result()
            except BaseException as exc:  # noqa: BLE001 - reported per block
                with self._lock:
                    current = self._entries.get(pointer_before)
                    if current is entry:
                        self._entries.pop(pointer_before, None)
                    if not entry.coalesced:
                        self._schedule_locked()
                # The read point stays exactly where it was on failure.
                reason = (
                    exc.reason
                    if isinstance(exc, BlockReadError)
                    else f"{type(exc).__name__}: {exc}"
                )
                raise BlockReadError(pointer_before, reason) from exc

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
            "coalesced_read": coalesced,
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
                    # Out of the new window: abandon this block's read.
                    entry.stale = True
                    self._entries.pop(index, None)
                    discarded.append(index)
                    if entry.future.done():
                        # Result already arrived and is simply not used.  A
                        # failed or cancelled entry has no result to drop.
                        if not entry.future.cancelled() and (
                            entry.future.exception() is None
                        ):
                            entry.was_ready_at_abandon = True
                            self.dropped_ready += 1
                    else:
                        # Still in flight; a late result is dropped in
                        # ``_deliver`` and no backfill is issued for it.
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
                self.failed_blocks = 0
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

    def _backend_stats_locked(self) -> Dict[str, int]:
        stats = getattr(self.backend, "stats", None)
        if callable(stats):
            return dict(stats())
        return {
            "file_reads": 0,
            "block_reads": self.backend.read_count(),
            "coalesced_file_reads": 0,
        }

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
        backend_stats = self._backend_stats_locked()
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
                # ``disk_reads`` keeps its per-4 KiB-block meaning; the new
                # ``file_reads`` counts actual file read calls (merged pair
                # reads count once).
                "disk_reads": backend_stats["block_reads"],
                "block_reads": backend_stats["block_reads"],
                "file_reads": backend_stats["file_reads"],
                "coalesced_file_reads": backend_stats["coalesced_file_reads"],
                "failed_blocks": self.failed_blocks,
                "late_discarded_results": self.late_discarded,
                "dropped_ready_blocks": self.dropped_ready,
            },
            "orphans_in_flight": sorted(
                e.index for e in self._orphans if not e.future.done()
            ),
        }


@dataclass
class ReadGroup:
    """One (possibly merged) backend read spanning one or more blocks."""

    indices: Tuple[int, ...]
    entries: Dict[int, "Entry"]
    kind: str
    generation: int
    coalesced: bool = False

    def __post_init__(self) -> None:
        self.coalesced = len(self.indices) > 1


@dataclass
class Entry:
    """One 4 KiB block owned by the engine (a member of one read group)."""

    index: int
    future: Future  # resolves to the block's bytes, or raises BlockReadError
    kind: str  # "prefetch" or "demand"
    generation: int
    group: Optional[ReadGroup] = None
    coalesced: bool = False  # belonged to a multi-block file read
    stale: bool = False
    was_ready_at_abandon: bool = False
