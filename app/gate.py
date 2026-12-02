"""One-shot pause/release gate used by the built-in sample.

The gate only ever holds *prefetch* reads (the demo's "pause one
prefetch").  Demand reads issued by the validator are never gated, so a
block demanded after a jump is always served even while an old prefetch
is still paused.

The gate is deliberately thread-based (``threading.Event``) because the
engine runs blocking backend reads on a small thread pool and FastAPI
routes are synchronous (Starlette runs them in its worker pool).
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Optional


class GateBusyError(RuntimeError):
    """Raised when arming the gate while a hold is already active."""


@dataclass
class Hold:
    """A single paused prefetch block read."""

    index: int
    seq: int
    started_at: float
    release_event: threading.Event

    def wait(self, timeout: Optional[float] = None) -> bool:
        """Block until released or timeout.  Returns True if released."""
        return self.release_event.wait(timeout)

    def release(self) -> None:
        self.release_event.set()

    @property
    def released(self) -> bool:
        return self.release_event.is_set()

    def age_ms(self) -> float:
        return (time.monotonic() - self.started_at) * 1000.0


class PrefetchGate:
    """One-shot gate that pauses the next matching prefetch read.

    ``arm(block=None)`` arms the gate.  When ``block`` is given the gate
    waits for that exact block; otherwise the first prefetch block read
    to enter is held.  Claiming a hold disarms the gate (one pause per
    arming), matching "pause and release one prefetch".
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._armed = False
        self._target: Optional[int] = None
        self._hold: Optional[Hold] = None
        self._seq = 0

    def arm(self, block: Optional[int] = None) -> dict:
        with self._lock:
            if self._hold is not None and not self._hold.released:
                raise GateBusyError(
                    f"prefetch of block {self._hold.index} is already paused; "
                    "release it before arming another pause"
                )
            self._armed = True
            self._target = block
            return self.status_locked()

    def before_prefetch_read(self, index: int) -> Optional[Hold]:
        """Called by the instrumented backend before a prefetch read.

        Returns a :class:`Hold` the backend must wait on, or ``None`` when
        the read should proceed immediately.
        """
        with self._lock:
            if not self._armed:
                return None
            if self._target is not None and self._target != index:
                # Waiting for the specifically targeted block.
                return None
            self._seq += 1
            hold = Hold(
                index=index,
                seq=self._seq,
                started_at=time.monotonic(),
                release_event=threading.Event(),
            )
            self._hold = hold
            self._armed = False
            self._target = None
            return hold

    def is_armed(self) -> bool:
        """True while an arming has not yet claimed its hold."""
        with self._lock:
            return self._armed

    def would_hold(self, index: int) -> bool:
        """Whether a prefetch read of ``index`` would be paused if issued now."""
        with self._lock:
            if not self._armed:
                return False
            return self._target is None or self._target == index

    def release(self) -> dict:
        """Release the paused read and cancel any pending arming."""
        with self._lock:
            hold = self._hold
            self._hold = None
            self._armed = False
            self._target = None
            released_block = hold.index if hold is not None else None
            state = self.status_locked()
            state["last_released_block"] = released_block
        if hold is not None:
            hold.release()
        return state

    def reset(self) -> dict:
        """Drop all gate state and release any blocked read."""
        return self.release()

    def status(self) -> dict:
        with self._lock:
            return self.status_locked()

    def status_locked(self) -> dict:
        hold = self._hold
        paused = hold is not None and not hold.released
        return {
            "armed": self._armed,
            "target_block": self._target,
            "paused": paused,
            "paused_block": hold.index if hold is not None else None,
            "hold_seq": hold.seq if hold is not None else None,
            "hold_age_ms": round(hold.age_ms(), 1) if paused else None,
        }
