"""Shared test doubles and helpers."""

from __future__ import annotations

import threading
import time
from typing import Callable, Optional

from app.blocks import block_pattern


class ScriptedBackend:
    """Deterministic backend whose per-block reads can be held.

    ``hold(index)`` registers an unset release event and an entered event.
    A read of that block records entry (sets ``entered``) and blocks on the
    release event, giving tests deterministic control over in-flight reads.

    The backend implements the engine's coalesced ``read_blocks`` contract:
    adjacent requested indices become one "file read" entry in ``reads``
    (so ``read_count`` stays a per-block count while ``file_read_count``
    counts calls).  ``short_reads`` forces the first call covering a block
    to return fewer bytes; ``fail_merged`` makes a merged call raise.

    ``gate`` mimics the demo gate (``is_armed`` / ``would_hold``) so the
    engine can decide whether a pair may be merged.
    """

    def __init__(
        self,
        block_count: int = 32,
        block_size: int = 4096,
        delay: float = 0.0,
        gate: object | None = None,
    ):
        self.block_count = block_count
        self.block_size = block_size
        self.delay = delay
        self.label = "scripted-test-backend"
        self.path = None
        self.read_only = True
        self.gate = gate
        self._lock = threading.Lock()
        self.reads: list[tuple[int, str]] = []
        self.calls: list[tuple[tuple[int, ...], str]] = []
        self._count = 0
        self.holds: dict[int, threading.Event] = {}
        self.entered: dict[int, threading.Event] = {}
        self.short_reads: dict[int, int] = {}
        self.fail_merged: set[int] = set()
        self.fail_single: set[int] = set()
        self.merge_minus: object | None = None

    def is_armed(self) -> bool:
        return bool(getattr(self.gate, "is_armed", lambda: False)())

    def would_hold(self, index: int) -> bool:
        return bool(getattr(self.gate, "would_hold", lambda _i: False)(index))

    def hold(self, index: int) -> tuple[threading.Event, threading.Event]:
        release = threading.Event()
        entered = threading.Event()
        self.holds[index] = release
        self.entered[index] = entered
        return release, entered

    def release(self, index: int) -> None:
        ev = self.holds.get(index)
        if ev is not None:
            ev.set()

    def release_all(self) -> None:
        for ev in list(self.holds.values()):
            ev.set()

    def wait_entered(self, index: int, timeout: float = 2.0) -> bool:
        ev = self.entered.get(index)
        return ev.wait(timeout) if ev is not None else False

    def read_blocks(
        self,
        indices,
        *,
        kind="prefetch",
        on_block=None,
        should_continue=None,
    ) -> dict[int, bytes]:
        wanted = sorted(indices)
        runs: list[list[int]] = [[wanted[0]]]
        for index in wanted[1:]:
            if index == runs[-1][-1] + 1:
                runs[-1].append(index)
            else:
                runs.append([index])
        result: dict[int, bytes] = {}
        for run in runs:
            self._read_run(
                run, kind, on_block, should_continue, result
            )
        return result

    def _read_run(self, run, kind, on_block, should_continue, result) -> None:
        pending = list(run)
        while pending:
            if len(pending) == 1 and pending[0] in self.fail_single:
                with self._lock:
                    self.calls.append((tuple(pending), kind))
                raise OSError(f"simulated read failure on block {pending[0]}")
            self._record_call(pending, kind)
            if kind == "prefetch" and self.gate is not None:
                hook = getattr(self.gate, "before_prefetch_read", None)
                hold = hook(pending[0]) if callable(hook) else None
                if hold is not None and not hold.wait(10):
                    raise TimeoutError(
                        f"gate hold on block {pending[0]} was not released"
                    )
            entered = self.entered.get(pending[0])
            if entered is not None:
                entered.set()
            release = self.holds.get(pending[0])
            if release is not None:
                if not release.wait(10):
                    raise TimeoutError(
                        f"scripted hold on block {pending[0]} was not released"
                    )
            if self.delay:
                time.sleep(self.delay)

            if len(pending) > 1 and pending[0] in self.fail_merged:
                # Merged call failed: split into single-block reads.
                for index in pending:
                    try:
                        self._read_run([index], kind, on_block, should_continue, result)
                    except OSError:
                        pass
                return

            data = b"".join(
                block_pattern(i, self.block_size) for i in pending
            )
            if pending[0] in self.short_reads:
                # Return a truncated buffer: earlier blocks stay complete,
                # the tail is missing.
                data = data[: self.short_reads[pending[0]]]
            complete = len(data) // self.block_size
            for offset, index in enumerate(pending[:complete]):
                chunk = data[offset * self.block_size : (offset + 1) * self.block_size]
                result[index] = chunk
                if on_block is not None:
                    on_block(index, chunk)
            pending = pending[complete:]
            if pending and should_continue is not None and not should_continue():
                return
        return

    def _record_call(self, indices, kind) -> None:
        with self._lock:
            self._count += len(indices)
            self.calls.append((tuple(indices), kind))
            self.reads.extend((index, kind) for index in indices)

    def file_read_count(self) -> int:
        with self._lock:
            return len(self.calls)

    def read_count(self) -> int:
        with self._lock:
            return self._count

    def stats(self) -> dict[str, int]:
        with self._lock:
            coalesced = sum(
                1
                for indices, kind in self.calls
                if len(indices) > 1 and kind == "prefetch"
            )
            return {
                "file_reads": len(self.calls),
                "block_reads": self._count,
                "coalesced_file_reads": coalesced,
            }

    def reset_counts(self) -> None:
        with self._lock:
            self._count = 0
            self.reads.clear()
            self.calls.clear()

    def read_log(self, limit: int = 50):
        return []

    def close(self) -> None:
        self.release_all()

    def read_indices(self) -> list[int]:
        return [i for i, _ in self.reads]

    def kinds_for(self, index: int) -> list[str]:
        return [kind for i, kind in self.reads if i == index]


def wait_until(predicate: Callable[[], bool], timeout: float = 5.0, interval: float = 0.02) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if predicate():
                return True
        except Exception:
            pass
        time.sleep(interval)
    return predicate()
