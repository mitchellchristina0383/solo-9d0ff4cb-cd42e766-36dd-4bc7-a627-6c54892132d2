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
    """

    def __init__(self, block_count: int = 32, block_size: int = 4096, delay: float = 0.0):
        self.block_count = block_count
        self.block_size = block_size
        self.delay = delay
        self.label = "scripted-test-backend"
        self.path = None
        self.read_only = True
        self._lock = threading.Lock()
        self.reads: list[tuple[int, str]] = []
        self._count = 0
        self.holds: dict[int, threading.Event] = {}
        self.entered: dict[int, threading.Event] = {}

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

    def read_block(self, index: int, *, kind: str) -> bytes:
        with self._lock:
            self._count += 1
            self.reads.append((index, kind))
        entered = self.entered.get(index)
        if entered is not None:
            entered.set()
        release = self.holds.get(index)
        if release is not None:
            if not release.wait(10):
                raise TimeoutError(f"scripted hold on block {index} was not released")
        if self.delay:
            time.sleep(self.delay)
        return block_pattern(index, self.block_size)

    def read_count(self) -> int:
        return self._count

    def reset_counts(self) -> None:
        with self._lock:
            self._count = 0
            self.reads.clear()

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
