"""Block sources and the instrumented read-only backend.

Two sources are supported behind one interface:

* :class:`FileSource` -- a local read-only disk image opened with
  ``O_RDONLY`` and read via ``os.pread`` (no shared offset, thread-safe).
* :class:`PatternSource` -- the built-in deterministic sample image used
  when ``IMAGE_PATH`` is unset.  Every block encodes its own index so
  reuse / jump correctness is directly observable.

:class:`InstrumentedBackend` wraps either source and adds:

* an exact ``file_reads`` counter (one increment per *file read call* --
  a coalesced adjacent-pair read counts once, not twice) together with a
  ``block_reads`` counter (one increment per 4 KiB block delivered),
* a bounded read log for the "view actual disk reads" requirement; its
  records carry ``file_read`` (the call ordinal), ``blocks`` (which blocks
  the call covered) and ``delivered_bytes`` (bytes returned by that call,
  which is less than the requested span on a short read),
* the :class:`~app.gate.PrefetchGate` hook that can pause one prefetch.
"""

from __future__ import annotations

import os
import struct
import threading
import time
from collections import deque
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional, Sequence

from .gate import PrefetchGate

BLOCK_SIZE = 4096
_MAGIC = b"GSBPFIMG01"  # 10 bytes
_HOLD_TIMEOUT_DEFAULT = 60.0


def block_pattern(index: int, block_size: int = BLOCK_SIZE) -> bytes:
    """Deterministic 4 KiB sample block whose header encodes ``index``."""
    if block_size < 32:
        raise ValueError("block_size must be at least 32")
    buf = bytearray(block_size)
    buf[0 : len(_MAGIC)] = _MAGIC
    struct.pack_into("<Q", buf, 16, index)
    struct.pack_into("<Q", buf, 24, block_size)
    fill = 0x41 + (index % 26)
    buf[32:block_size] = bytes([fill]) * (block_size - 32)
    return bytes(buf)


def decode_block_index(data: bytes) -> Optional[int]:
    """Return the encoded block index for a sample block, if present."""
    if len(data) >= 32 and data[: len(_MAGIC)] == _MAGIC:
        return struct.unpack_from("<Q", data, 16)[0]
    return None


class PatternSource:
    """In-memory deterministic sample disk (default built-in image)."""

    def __init__(self, block_count: int = 32, block_size: int = BLOCK_SIZE):
        if block_count < 1:
            raise ValueError("block_count must be >= 1")
        self.block_count = block_count
        self.block_size = block_size
        self.size_bytes = block_count * block_size
        self.label = f"pattern-sample:{block_count}blocks"
        self.path: Optional[str] = None
        self.read_only = True

    def read_raw(self, index: int) -> bytes:
        if not 0 <= index < self.block_count:
            raise IndexError(f"block {index} out of range 0..{self.block_count - 1}")
        return block_pattern(index, self.block_size)

    def read_range(self, start: int, count: int) -> bytes:
        """Read ``count`` adjacent blocks in one logical source call."""
        if count < 1:
            raise ValueError("count must be >= 1")
        if start < 0 or start + count > self.block_count:
            raise IndexError(
                f"blocks {start}..{start + count - 1} out of range "
                f"0..{self.block_count - 1}"
            )
        return b"".join(self.read_raw(i) for i in range(start, start + count))

    def close(self) -> None:  # pragma: no cover - nothing to release
        pass


class FileSource:
    """Read-only local image file accessed with positional ``pread``."""

    def __init__(self, path: str | os.PathLike[str], block_size: int = BLOCK_SIZE):
        self.path = Path(path)
        if not self.path.is_file():
            raise FileNotFoundError(f"disk image not found: {self.path}")
        self.block_size = block_size
        self.size_bytes = self.path.stat().st_size
        self.block_count = (self.size_bytes + block_size - 1) // block_size
        self.label = f"file:{self.path}"
        self.read_only = True
        # O_RDONLY is enforced by the open flag; compose also mounts :ro.
        self._fd = os.open(str(self.path), os.O_RDONLY)

    def read_raw(self, index: int) -> bytes:
        if not 0 <= index < self.block_count:
            raise IndexError(f"block {index} out of range 0..{self.block_count - 1}")
        offset = index * self.block_size
        wanted = min(self.block_size, self.size_bytes - offset)
        data = os.pread(self._fd, wanted, offset)
        if len(data) != wanted:  # pragma: no cover - defensive
            raise OSError(f"short read on block {index}: {len(data)}/{wanted}")
        if len(data) < self.block_size:
            # Zero-pad the final partial block to the fixed 4 KiB size.
            data = data + b"\x00" * (self.block_size - len(data))
        return data

    def read_range(self, start: int, count: int) -> bytes:
        """One positional read covering ``count`` adjacent blocks.

        The request is clipped to the original image length, so the final
        partial block yields fewer bytes; callers decide how to complete it.
        """
        if count < 1:
            raise ValueError("count must be >= 1")
        if start < 0 or start + count > self.block_count:
            raise IndexError(
                f"blocks {start}..{start + count - 1} out of range "
                f"0..{self.block_count - 1}"
            )
        offset = start * self.block_size
        limit = self.size_bytes - offset
        if limit <= 0:  # pragma: no cover - start < block_count guarantees > 0
            return b""
        wanted = min(count * self.block_size, limit)
        return os.pread(self._fd, wanted, offset)

    def close(self) -> None:
        try:
            os.close(self._fd)
        except OSError:
            pass


class InstrumentedBackend:
    """Counts and logs every file read and applies the prefetch gate."""

    def __init__(
        self,
        source: Any,
        gate: Optional[PrefetchGate] = None,
        delay_ms: float = 0.0,
        log_max: int = 200,
    ) -> None:
        self.source = source
        self.gate = gate or PrefetchGate()
        self.delay_seconds = max(0.0, delay_ms) / 1000.0
        self.block_size = getattr(source, "block_size", BLOCK_SIZE)
        self.block_count = source.block_count
        self.label = getattr(source, "label", source.__class__.__name__)
        self.path = getattr(source, "path", None)
        self.read_only = getattr(source, "read_only", True)
        self._lock = threading.Lock()
        self._file_reads = 0  # one per file read call
        self._block_reads = 0  # one per 4 KiB block delivered
        self._seq = 0
        self._log: Deque[Dict[str, Any]] = deque(maxlen=log_max)

    # -- counters / observability -------------------------------------

    def read_count(self) -> int:
        """Legacy per-block counter (``block_reads``)."""
        with self._lock:
            return self._block_reads

    def stats(self) -> Dict[str, int]:
        with self._lock:
            coalesced = sum(
                1
                for r in self._log
                if r["status"] == "done"
                and r.get("source_kind") == "prefetch"
                and r.get("merged", r["count"] > 1)
                and r.get("delivered_bytes") == r["count"] * self.block_size
            )
            return {
                "file_reads": self._file_reads,
                "block_reads": self._block_reads,
                "coalesced_file_reads": coalesced,
            }

    def reset_counts(self) -> None:
        with self._lock:
            self._file_reads = 0
            self._block_reads = 0
            self._seq = 0
            self._log.clear()

    def read_log(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self._lock:
            items = [dict(r) for r in self._log]
        items.reverse()  # newest first
        return items[: max(0, limit)]

    # -- the actual file read ----------------------------------------

    def read_blocks(
        self,
        indices: Sequence[int],
        *,
        kind: str = "prefetch",
        on_block: Optional[Any] = None,
        should_continue: Optional[Any] = None,
    ) -> Dict[int, bytes]:
        """Read one or more 4 KiB blocks, coalescing adjacent indices.

        ``indices`` are read left-to-right; every run of adjacent blocks
        is served by a single file read call.  The returned mapping holds
        the blocks that were obtained; a block whose own narrow read fails
        is absent (the caller reports it as failed).

        ``on_block(index, data)`` is invoked as soon as a block's full
        4 KiB are available (a merged read is thus split into per-block
        deliveries).  ``should_continue()`` is consulted before re-reading
        a missing tail; returning ``False`` stops the backfill (used when
        the remaining block was abandoned by a seek).

        A short read keeps the blocks that came back complete and re-reads
        only the tail that is still missing.  A block is considered
        complete when it reaches its expected length from the original
        image size; a final partial block is zero-padded to 4 KiB.
        """
        wanted = sorted({int(i) for i in indices})
        if not wanted:
            return {}
        for index in wanted:
            if not 0 <= index < self.block_count:
                raise IndexError(
                    f"block {index} out of range 0..{self.block_count - 1}"
                )

        # Split into runs of adjacent block numbers.
        runs: List[List[int]] = [[wanted[0]]]
        for index in wanted[1:]:
            if index == runs[-1][-1] + 1:
                runs[-1].append(index)
            else:
                runs.append([index])

        blocks: Dict[int, bytes] = {}
        # A single adjacent run is exactly "two adjacent blocks merged into
        # one file read".  Separate runs (non-adjacent indexes) are distinct
        # reads; the engine's scheduler never produces them for prefetch.
        for run in runs:
            merge = len(run) > 1
            self._read_run(
                run,
                kind=kind,
                blocks=blocks,
                on_block=on_block,
                should_continue=should_continue,
                merge=merge,
            )
        return blocks

    def _expected_bytes(self, index: int) -> int:
        """Bytes actually present in the image for ``index`` (<= 4 KiB)."""
        size = getattr(self.source, "size_bytes", None)
        if size is None:
            return self.block_size
        offset = index * self.block_size
        return max(0, min(self.block_size, size - offset))

    def _read_run(
        self,
        run: List[int],
        *,
        kind: str,
        blocks: Dict[int, bytes],
        on_block: Optional[Any],
        should_continue: Optional[Any],
        merge: bool = False,
    ) -> None:
        """Read one adjacent run, retrying only the short/failed tail.

        ``merge`` marks the run as a deliberate two-block merge, so its
        log record is reported as ``kind="coalesced"`` even when the
        caller only asked for one of the blocks.
        """
        pending = list(run)
        while pending:
            if (
                kind == "prefetch"
                and len(pending) > 1
                and self._gate_would_hold_any(pending)
            ):
                # The gate would pause one member of this pair; split so the
                # other adjacent block can be read (and delivered) first.
                self._read_individually(
                    pending, kind=kind, blocks=blocks, on_block=on_block,
                    should_continue=should_continue,
                )
                return
            data, record = self._issue_file_read(
                pending, kind=kind, coalesced=merge and len(pending) > 1
            )
            if data is not None:
                parsed, pending = self._split_delivered(
                    pending, data, blocks, on_block
                )
                if not pending:
                    return
                if parsed > 0:
                    # Short read: completed blocks are already delivered;
                    # re-read only the tail that is still missing.
                    if should_continue is not None and not should_continue():
                        return
                    continue
                # Nothing complete: treat the call as failed and split.

            if len(pending) == 1:
                reason = (
                    record["error"]
                    if data is None
                    else f"short read ({len(data)} bytes)"
                )
                blocks.pop(pending[0], None)
                record["failed_blocks"] = [pending[0]]
                return

            # Split the failed call into single-block reads so only the
            # block that really fails is reported, and a block held behind
            # a successful sibling does not get re-read from a merge.
            self._read_individually(
                pending, kind=kind, blocks=blocks, on_block=on_block,
                should_continue=should_continue,
            )
            return

    def _gate_would_hold_any(self, indices: List[int]) -> bool:
        gate = self.gate
        armed = getattr(gate, "is_armed", None)
        if not callable(armed) or not armed():
            return False
        would_hold = getattr(gate, "would_hold", None)
        if callable(would_hold):
            return any(would_hold(index) for index in indices)
        return True

    def _read_individually(
        self,
        pending: List[int],
        *,
        kind: str,
        blocks: Dict[int, bytes],
        on_block: Optional[Any],
        should_continue: Optional[Any],
    ) -> None:
        for block_index in pending:
            if should_continue is not None and not should_continue():
                return
            single, single_record = self._issue_file_read(
                [block_index], kind=kind
            )
            if single is not None:
                parsed, _ = self._split_delivered(
                    [block_index], single, blocks, on_block
                )
                if parsed == 1:
                    continue
            blocks.pop(block_index, None)
            single_record["failed_blocks"] = [block_index]

    def _issue_file_read(
        self,
        indices: List[int],
        *,
        kind: str,
        coalesced: bool = False,
    ) -> tuple[Optional[bytes], Dict[str, Any]]:
        """Issue exactly one source read covering ``indices`` and log it."""
        hold = None
        if kind == "prefetch":
            hold = self.gate.before_prefetch_read(indices[0])

        with self._lock:
            self._file_reads += 1
            self._block_reads += len(indices)
            self._seq += 1
            seq = self._seq
            is_merged = coalesced or len(indices) > 1
            record: Dict[str, Any] = {
                "seq": seq,
                "file_read": self._file_reads,
                "block": indices[0],
                "blocks": list(indices),
                "count": len(indices),
                "kind": "coalesced" if is_merged else kind,
                "merged": is_merged,
                "source_kind": kind,
                "status": "issued",
                "held": False,
                "hold_timeout": False,
                "delivered_bytes": None,
                "duration_ms": None,
                "ts": round(time.time(), 3),
            }
            self._log.append(record)

        started = time.perf_counter()

        if hold is not None:
            record["held"] = True
            timeout = float(
                os.environ.get("GATE_HOLD_TIMEOUT_SECONDS", str(_HOLD_TIMEOUT_DEFAULT))
            )
            if not hold.wait(timeout):
                # Safety valve so a forgotten pause cannot pin a worker forever.
                record["hold_timeout"] = True

        if self.delay_seconds:
            time.sleep(self.delay_seconds)

        try:
            data = self.source.read_range(indices[0], len(indices))
        except Exception as exc:  # noqa: BLE001 - reported as read failure
            record["status"] = "error"
            record["error"] = f"{type(exc).__name__}: {exc}"
            record["duration_ms"] = round((time.perf_counter() - started) * 1000.0, 3)
            return None, record

        record["status"] = "done"
        record["delivered_bytes"] = len(data)
        record["duration_ms"] = round((time.perf_counter() - started) * 1000.0, 3)
        return data, record

    def _split_delivered(
        self,
        pending: List[int],
        data: bytes,
        blocks: Dict[int, bytes],
        on_block: Optional[Any],
    ) -> tuple[int, List[int]]:
        """Split raw bytes into per-block 4 KiB deliveries.

        Returns ``(delivered_count, still_missing)``.  ``on_block`` gets
        each block as soon as it is complete, so an already-complete block
        is available before a later tail is re-read.
        """
        position = 0
        delivered = 0
        for block_index in pending:
            expected = self._expected_bytes(block_index)
            if expected <= 0 or position + expected > len(data):
                break
            chunk = data[position : position + expected]
            position += expected
            if len(chunk) < self.block_size:
                chunk += b"\x00" * (self.block_size - len(chunk))
            blocks[block_index] = chunk
            delivered += 1
            if on_block is not None:
                on_block(block_index, chunk)
        return delivered, pending[delivered:]

    def read_block(self, index: int, *, kind: str) -> bytes:
        """Read one 4 KiB block (single file read call)."""
        return self.read_blocks([index], kind=kind)[index]

    def read_range(self, start: int, count: int, *, kind: str = "prefetch") -> bytes:
        """Read ``count`` adjacent blocks, concatenated in block order."""
        blocks = self.read_blocks(list(range(start, start + count)), kind=kind)
        return b"".join(blocks[start + i] for i in range(count))

    def close(self) -> None:
        close = getattr(self.source, "close", None)
        if callable(close):
            close()


def build_backend() -> InstrumentedBackend:
    """Build the backend from environment configuration.

    ``IMAGE_PATH`` unset/empty -> built-in deterministic sample image.
    ``IMAGE_PATH`` set      -> that local file opened read-only.
    """
    image_path = os.environ.get("IMAGE_PATH", "").strip()
    if image_path:
        source: Any = FileSource(image_path)
    else:
        try:
            blocks = int(os.environ.get("SAMPLE_BLOCKS", "32"))
        except ValueError:
            blocks = 32
        source = PatternSource(blocks)
    delay_ms = float(os.environ.get("SAMPLE_DELAY_MS", "0") or 0)
    return InstrumentedBackend(source, gate=PrefetchGate(), delay_ms=delay_ms)
