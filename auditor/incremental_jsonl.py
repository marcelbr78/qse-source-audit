"""Bounded incremental reader for append-only JSONL source partitions."""
from __future__ import annotations

from collections import deque
import json
import os
from pathlib import Path
from threading import RLock


class IncrementalJsonlReader:
    """Keep a bounded decoded tail and advance file offsets as JSONL is appended.

    The source files are opened read-only. A rotation, truncation, or oversized
    unread interval causes a bounded rescan and an explicit incomplete flag.
    """

    def __init__(self, max_bytes: int, max_rows: int):
        self.max_bytes = max(1024, int(max_bytes))
        self.max_rows = max(1, int(max_rows))
        self._streams: dict[str, dict] = {}
        self._lock = RLock()

    def read(self, path: Path) -> tuple[list[dict], dict]:
        path = Path(path)
        try:
            stat = path.stat()
            if not path.is_file():
                raise FileNotFoundError
        except OSError:
            return [], {"available": False, "bytes_read": 0, "rows_read": 0,
                        "file_bytes": 0, "truncated": False, "reset": False,
                        "malformed_rows": 0}

        key = str(path.resolve())
        with self._lock:
            state = self._streams.get(key)
            reset = (state is None or state["inode"] != stat.st_ino
                     or stat.st_size < state["offset"])
            overflow = False
            bytes_read = 0
            malformed = 0

            if reset:
                start = max(0, stat.st_size - self.max_bytes)
                with path.open("rb") as stream:
                    if start:
                        stream.seek(start)
                        stream.readline()  # skip a partial first line in the tail
                    else:
                        stream.seek(0)
                    start = stream.tell()
                    raw = stream.read(self.max_bytes)
                    end = stream.tell()
                rows, partial, malformed = self._decode_complete(raw)
                state = {"inode": stat.st_ino, "offset": end,
                         "partial": partial, "rows": deque(maxlen=self.max_rows),
                         "truncated": start > 0 or len(rows) > self.max_rows,
                         "resets": 1 if self._streams.get(key) else 0}
                state["rows"].extend(rows[-self.max_rows:])
                bytes_read = len(raw)
                self._streams[key] = state
            else:
                unread = max(0, stat.st_size - state["offset"])
                if unread > self.max_bytes:
                    # The append outgrew the bounded reader; rescan a recent tail.
                    start = max(0, stat.st_size - self.max_bytes)
                    with path.open("rb") as stream:
                        stream.seek(start)
                        if start:
                            stream.readline()
                        start = stream.tell()
                        raw = stream.read(self.max_bytes)
                        end = stream.tell()
                    rows, partial, malformed = self._decode_complete(raw)
                    state["rows"].clear()
                    state["rows"].extend(rows[-self.max_rows:])
                    state["offset"], state["partial"] = end, partial
                    state["truncated"] = True
                    state["resets"] += 1
                    overflow = True
                    bytes_read = len(raw)
                elif unread:
                    with path.open("rb") as stream:
                        stream.seek(state["offset"])
                        raw = stream.read(unread)
                        end = stream.tell()
                    combined = state["partial"] + raw
                    rows, partial, malformed = self._decode_complete(combined)
                    if len(state["rows"]) + len(rows) > self.max_rows:
                        state["truncated"] = True
                    state["rows"].extend(rows)
                    state["offset"], state["partial"] = end, partial
                    bytes_read = len(raw)

            return list(state["rows"]), {
                "available": True, "bytes_read": bytes_read,
                "rows_read": len(state["rows"]), "file_bytes": stat.st_size,
                "truncated": bool(state["truncated"]), "reset": reset or overflow,
                "reset_count": state["resets"], "malformed_rows": malformed,
                "reader_offset": state["offset"], "uncommitted_partial_bytes": len(state["partial"]),
            }

    @staticmethod
    def _decode_complete(raw: bytes) -> tuple[list[dict], bytes, int]:
        last_newline = raw.rfind(b"\n")
        if last_newline < 0:
            return [], raw, 0
        complete, partial = raw[:last_newline + 1], raw[last_newline + 1:]
        rows, malformed = [], 0
        for line in complete.splitlines():
            try:
                value = json.loads(line)
                if isinstance(value, dict):
                    rows.append(value)
                else:
                    malformed += 1
            except (json.JSONDecodeError, UnicodeDecodeError):
                malformed += 1
        return rows, partial, malformed
