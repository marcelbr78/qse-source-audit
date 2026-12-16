"""Deterministic, read-only replay over immutable collector JSONL partitions."""
from __future__ import annotations

from collections import deque
from datetime import date, datetime, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import tempfile
import time
from contextlib import closing
from threading import RLock
from typing import Callable

from auditor.liquidity_engine import (
    SYMBOL_RE, _book_sides, _decimal, _fmt, _is_trade_tick, _positive_volume,
    _tick_direction,
)
from auditor.liquidity_metrics import (
    book_imbalance, concentration, microprice, order_flow_imbalance,
    persistence_metrics, size_change_proxies, spread, spread_dynamics,
)
from engine_interfaces import MarketEvent, normalize_market_event

VERSION = 2
EVENT_KINDS = ("tick", "tick_unavailable", "book_snapshot", "book_error",
               "collector_status", "recovery_result")
MAX_SOURCE_BYTES = 8 * 1024 * 1024 * 1024
MAX_EVENT_ROWS = 8_000_000
MAX_QUERY_PREFIX_EVENTS = MAX_EVENT_ROWS
MAX_SNAPSHOTS = 500
MAX_TRADES = 2_500
MAX_PROFILE_PRICES = 8_192
CHECKPOINT_EVERY = 50_000
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _hash(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _event_receive_ns(event: dict) -> int | None:
    stamp = event.get("bridge_received_utc_ns")
    if type(stamp) is int and stamp > 0:
        return stamp
    stamp = event.get("collector_received_utc")
    try:
        parsed = datetime.fromisoformat(str(stamp))
        if parsed.tzinfo is not None:
            return int(parsed.timestamp() * 1_000_000_000)
    except (TypeError, ValueError, OverflowError, OSError):
        pass
    return None


def _safe_int(value) -> int | None:
    return value if type(value) is int else None


def _new_state() -> dict:
    return {
        "cursor_order": -1, "event_count_applied": 0,
        "current_book": {"bids": [], "asks": [], "source_ref": None},
        "previous_book_state": None, "previous_book_session": None,
        "snapshots": [], "trades": [], "ticks": [], "gaps": [],
        "connectivity_events": [], "recovery_events": [],
        "profile": {}, "profile_truncated": False,
        "cvd": "0", "buy_volume": "0", "sell_volume": "0",
        "unclassified_trade_rows": 0, "latest_event": None,
        "last_virtual_ns": None, "last_receive_ns": None,
        "last_event_session": None,
    }


def _apply_event(state: dict, row: dict, order_index: int) -> None:
    event = row["payload"]
    kind = row["event_type"]
    session = row["collector_session"]
    stamp = row["receive_utc_ns"]
    ref = {
        "event_id": row["event_id"], "event_type": kind,
        "collector_session": session, "collector_seq": row["collector_seq"],
        "source_time_msc": event.get("source_time_msc"),
        "received_utc_ns": stamp, "collector_received_ns": event.get("collector_received_ns"),
        "collector_persisted_ns": event.get("collector_persisted_ns"),
        "bridge_processed_ns": event.get("bridge_processed_ns"),
        "source": event.get("source"), "producer_session": event.get("producer_session"),
        "producer_seq": event.get("producer_seq"),
        "source_ref": {"partition": row["source_path"], "byte_offset": row["source_offset"]},
        "virtual_elapsed_ns": row["virtual_elapsed_ns"],
    }
    state["cursor_order"] = order_index
    state["event_count_applied"] += 1
    if stamp is not None and state["last_receive_ns"] is not None:
        previous = state["last_receive_ns"]
        previous_session = state["last_event_session"]
        if session == previous_session and stamp - previous > 2_000_000_000:
            state["gaps"].append({
                "from_received_utc_ns": previous, "to_received_utc_ns": stamp,
                "duration_ms": round((stamp - previous) / 1_000_000, 3),
                "classification": "local_observation_gap_not_source_loss_proof",
            })
            state["gaps"] = state["gaps"][-100:]
    if stamp is not None:
        state["last_receive_ns"] = stamp
        state["last_event_session"] = session
    state["last_virtual_ns"] = row["virtual_elapsed_ns"]
    state["latest_event"] = ref

    if kind == "book_snapshot":
        bids, asks = _book_sides(event.get("levels") if isinstance(event.get("levels"), list) else [])
        previous = state["previous_book_state"] if state["previous_book_session"] == session else None
        imbalance = book_imbalance(bids, asks)
        spr = spread(bids, asks)
        state["current_book"] = {"bids": bids[:20], "asks": asks[:20], "source_ref": ref}
        snapshot = {
            **ref, "bids": bids, "asks": asks,
            "reported_levels": event.get("reported_levels"),
            "captured_levels": event.get("captured_levels"),
            "truncated": bool(event.get("truncated", False)),
            "book_changed": event.get("book_changed"),
            "spread": _fmt(spr), "microprice": microprice(bids, asks),
            "book_imbalance": imbalance["value"],
            "ofi_snapshot_proxy": _fmt(order_flow_imbalance(previous, bids, asks)),
            "spread_delta": spread_dynamics(previous, bids, asks)["delta"],
            "liquidity_size_change_proxies": size_change_proxies(previous, bids, asks),
            "liquidity_concentration": {"bid": concentration(bids), "ask": concentration(asks)},
        }
        state["snapshots"].append(snapshot)
        state["snapshots"] = state["snapshots"][-MAX_SNAPSHOTS:]
        state["previous_book_state"] = {"bids": bids, "asks": asks}
        state["previous_book_session"] = session
    elif kind == "tick":
        flags = event.get("flags") if isinstance(event.get("flags"), list) else []
        tick = {**ref, "flags": flags, "bid": event.get("bid"), "ask": event.get("ask"),
                "last": event.get("last"), "volume": event.get("volume"),
                "volume_real": event.get("volume_real")}
        state["ticks"].append(tick)
        state["ticks"] = state["ticks"][-MAX_TRADES:]
        if _is_trade_tick(event):
            price = _decimal(event.get("last"))
            volume = _positive_volume(event)
            if price is not None and price > 0 and volume is not None and volume > 0:
                direction = _tick_direction(event)
                signed = volume if direction == "buy" else -volume if direction == "sell" else Decimal(0)
                trade = {**ref, "price": _fmt(price), "volume": _fmt(volume),
                         "direction": direction, "flags": flags,
                         "signed_delta": _fmt(signed),
                         "classification": "explicit_mql_tick_flag" if direction else "unclassified_or_ambiguous"}
                state["trades"].append(trade)
                state["trades"] = state["trades"][-MAX_TRADES:]
                cvd = Decimal(state["cvd"]) + signed
                state["cvd"] = _fmt(cvd)
                if direction == "buy":
                    state["buy_volume"] = _fmt(Decimal(state["buy_volume"]) + volume)
                elif direction == "sell":
                    state["sell_volume"] = _fmt(Decimal(state["sell_volume"]) + volume)
                else:
                    state["unclassified_trade_rows"] += 1
                key = _fmt(price)
                profile = state["profile"]
                if key in profile:
                    profile[key] = _fmt(Decimal(profile[key]) + volume)
                elif len(profile) < MAX_PROFILE_PRICES:
                    profile[key] = _fmt(volume)
                else:
                    state["profile_truncated"] = True
    elif kind == "collector_status" and type(event.get("bridge_connected")) is bool:
        state["connectivity_events"].append({**ref, "bridge_connected": event["bridge_connected"],
                                              "dropped_events": event.get("dropped_events")})
        state["connectivity_events"] = state["connectivity_events"][-100:]
    elif kind == "recovery_result":
        state["recovery_events"].append({**ref, "from_msc": event.get("from_msc"),
                                         "to_msc": event.get("to_msc"),
                                         "ticks_returned": event.get("ticks_returned")})
        state["recovery_events"] = state["recovery_events"][-100:]


class MarketReplayEngine:
    """Builds private indexed views from raw JSONL without changing source files."""

    def __init__(self, data_dir: Path, state_dir: Path,
                 max_source_bytes: int = MAX_SOURCE_BYTES,
                 max_event_rows: int = MAX_EVENT_ROWS):
        self.data_dir = Path(data_dir).resolve()
        self.state_dir = Path(state_dir).resolve()
        self.max_source_bytes = int(max_source_bytes)
        self.max_event_rows = int(max_event_rows)
        self._lock = RLock()
        self._cursor_cache: dict[str, tuple[int, dict]] = {}
        self.state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(self.state_dir, 0o700)

    def _paths(self, symbol: str, from_ns: int, to_ns: int) -> list[Path]:
        first = datetime.fromtimestamp(from_ns / 1e9, timezone.utc).date()
        last = datetime.fromtimestamp(to_ns / 1e9, timezone.utc).date()
        days = []
        current = first
        while current <= last:
            days.append(current.isoformat())
            current = date.fromordinal(current.toordinal() + 1)
        paths = []
        for day in days:
            for kind in EVENT_KINDS:
                path = self.data_dir / f"event_type={kind}" / f"asset={symbol}" / f"date={day}" / "events.jsonl"
                if path.is_file() and not path.is_symlink() and path.resolve().is_relative_to(self.data_dir):
                    paths.append(path)
        return paths

    def catalog(self, symbol: str) -> dict:
        """Return available local replay partitions without reading their payloads."""
        if not SYMBOL_RE.fullmatch(symbol):
            raise ValueError("invalid_replay_symbol")
        by_day: dict[str, dict] = {}
        for kind in EVENT_KINDS:
            asset_root = self.data_dir / f"event_type={kind}" / f"asset={symbol}"
            if not asset_root.is_dir() or asset_root.is_symlink():
                continue
            for day_dir in sorted(asset_root.iterdir()):
                day = day_dir.name.split("=", 1)[-1] if day_dir.name.startswith("date=") else ""
                if (not day_dir.is_dir() or day_dir.is_symlink()
                        or not DATE_RE.fullmatch(day)):
                    continue
                path = day_dir / "events.jsonl"
                if not path.is_file() or path.is_symlink():
                    continue
                item = by_day.setdefault(day, {
                    "date": day, "source_kinds": [], "source_bytes": 0})
                item["source_kinds"].append(kind)
                item["source_bytes"] += path.stat().st_size
        for item in by_day.values():
            item["has_ticks"] = "tick" in item["source_kinds"]
            item["testable"] = item["has_ticks"]
            item["availability_reason"] = (
                "tick_and_book_data_available" if item["has_ticks"]
                else "no_tick_events_only_book_snapshots_or_status")
        days = sorted(by_day.values(), key=lambda item: item["date"])
        return {"symbol": symbol, "days": days,
                "first_available_day": days[0]["date"] if days else None,
                "last_available_day": days[-1]["date"] if days else None,
                "read_only": True}

    def _snapshot_sources(self, paths: list[Path], progress: Callable[[dict], None] | None = None,
                          source_bytes_total: int | None = None) -> tuple[dict[str, Path], list[dict]]:
        """Copy bounded source prefixes to private immutable files before parsing.

        The collector continues appending to the originals. A concurrent append
        is detected by comparing the opened inode metadata before and after the
        copy, and the resulting dataset remains explicitly incomplete.
        """
        root = self.state_dir / "source_snapshots"
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(root, 0o700)
        snapshot_paths: dict[str, Path] = {}
        sources: list[dict] = []
        bytes_done = 0
        total_bytes = source_bytes_total if source_bytes_total is not None else sum(p.stat().st_size for p in paths)
        def report(file_index: int, current_file: str, current_bytes: int = 0) -> None:
            if progress:
                progress({"phase": "snapshot", "bytes_done": min(total_bytes, bytes_done + current_bytes),
                          "bytes_total": total_bytes, "files_done": file_index - 1,
                          "files_total": len(paths), "current_file": current_file})
        for file_index, path in enumerate(paths, 1):
            rel = path.relative_to(self.data_dir).as_posix()
            flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
            try:
                fd = os.open(path, flags)
            except OSError as exc:
                raise ValueError("replay_source_open_failed") from exc
            tmp: Path | None = None
            try:
                before = os.fstat(fd)
                if not stat.S_ISREG(before.st_mode) or before.st_size < 0:
                    raise ValueError("replay_source_not_regular")
                signature = {"path": rel, "inode": before.st_ino, "size": before.st_size,
                             "mtime_ns": before.st_mtime_ns}
                signature_id = _hash(json.dumps(signature, sort_keys=True,
                    separators=(",", ":")).encode())
                target = root / f"{signature_id}.jsonl"
                meta_path = root / f"{signature_id}.json"
                cached = None
                if target.is_file() and not target.is_symlink() and meta_path.is_file() and not meta_path.is_symlink():
                    try:
                        cached = json.loads(meta_path.read_text(encoding="utf-8"))
                    except (OSError, json.JSONDecodeError):
                        cached = None
                if (cached and cached.get("source_signature") == signature
                        and cached.get("snapshot_bytes") == before.st_size
                        and target.stat().st_size == before.st_size):
                    snapshot_hash = cached["snapshot_sha256"]
                    changed = bool(cached.get("source_changed_during_snapshot"))
                    bytes_done += before.st_size
                    report(file_index + 1, path.name)
                else:
                    report(file_index, path.name)
                    fd_tmp, tmp_name = tempfile.mkstemp(prefix=".source-snapshot-", suffix=".tmp", dir=root)
                    tmp = Path(tmp_name)
                    digest = hashlib.sha256()
                    copied = 0
                    last_report = 0
                    with os.fdopen(fd_tmp, "wb") as output:
                        while copied < before.st_size:
                            block = os.read(fd, min(1024 * 1024, before.st_size - copied))
                            if not block:
                                break
                            output.write(block)
                            digest.update(block)
                            copied += len(block)
                            if copied - last_report >= 4 * 1024 * 1024:
                                report(file_index, path.name, copied)
                                last_report = copied
                        output.flush()
                        os.fsync(output.fileno())
                    if copied != before.st_size:
                        raise ValueError("replay_snapshot_copy_short")
                    after = os.fstat(fd)
                    changed = ((after.st_ino, after.st_size, after.st_mtime_ns) !=
                               (before.st_ino, before.st_size, before.st_mtime_ns))
                    snapshot_hash = digest.hexdigest()
                    if target.exists() or meta_path.exists():
                        # A stale cache entry is never overwritten in place.
                        suffix = _hash(f"{signature_id}:{snapshot_hash}".encode())[:16]
                        target = root / f"{signature_id}-{suffix}.jsonl"
                        meta_path = root / f"{signature_id}-{suffix}.json"
                    os.chmod(tmp, 0o400)
                    os.replace(tmp, target)
                    tmp = None
                    bytes_done += copied
                    report(file_index + 1, path.name)
                    metadata = {"source_signature": signature, "snapshot_sha256": snapshot_hash,
                                "snapshot_bytes": copied, "source_changed_during_snapshot": changed}
                    fd_meta, meta_tmp_name = tempfile.mkstemp(prefix=".snapshot-meta-", suffix=".tmp", dir=root)
                    with os.fdopen(fd_meta, "w", encoding="utf-8") as meta_stream:
                        os.fchmod(meta_stream.fileno(), 0o400)
                        json.dump(metadata, meta_stream, sort_keys=True, separators=(",", ":"))
                        meta_stream.write("\n")
                        meta_stream.flush()
                        os.fsync(meta_stream.fileno())
                    os.replace(meta_tmp_name, meta_path)
                snapshot_rel = target.relative_to(self.state_dir).as_posix()
                snapshot_paths[rel] = target
                sources.append({**signature, "snapshot_path": snapshot_rel,
                                "snapshot_sha256": snapshot_hash,
                                "snapshot_bytes": before.st_size,
                                "source_changed_during_snapshot": changed})
            finally:
                os.close(fd)
                if tmp is not None:
                    tmp.unlink(missing_ok=True)
        return snapshot_paths, sources

    def prepare(self, symbol: str, from_ns: int, to_ns: int,
                progress: Callable[[dict], None] | None = None) -> dict:
        if not SYMBOL_RE.fullmatch(symbol) or type(from_ns) is not int or type(to_ns) is not int or from_ns < 1 or to_ns < from_ns:
            raise ValueError("invalid_replay_request")
        paths = self._paths(symbol, from_ns, to_ns)
        source_bytes = 0
        for path in paths:
            st = path.stat()
            source_bytes += st.st_size
        if source_bytes > self.max_source_bytes:
            raise ValueError("replay_source_scan_limit_exceeded")
        if progress:
            progress({"phase": "snapshot", "bytes_done": 0, "bytes_total": source_bytes,
                      "files_done": 0, "files_total": len(paths), "current_file": None})
        snapshot_paths, metadata = self._snapshot_sources(paths, progress, source_bytes)
        config = {"version": VERSION, "symbol": symbol, "from_ns": from_ns, "to_ns": to_ns,
                  "sources": metadata, "order": "receive-UTC-then-session-sequence-tiebreak",
                  "clock": "local-receive-monotonic-with-receive-UTC-session-anchors"}
        config_bytes = json.dumps(config, sort_keys=True, separators=(",", ":")).encode()
        config_id = _hash(config_bytes)
        self.state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        target = self.state_dir / f"replay-{config_id}.sqlite3"
        if target.is_file():
            try:
                info = self.info(config_id)
                if info["manifest"].get("config_hash") == config_id:
                    if progress:
                        progress({"phase": "complete", "phase_percent": 100.0,
                                  "bytes_done": source_bytes, "bytes_total": source_bytes,
                                  "files_done": len(paths), "files_total": len(paths),
                                  "events_done": info["event_count"], "events_total": info["event_count"],
                                  "cached": True})
                    return info
            except (OSError, sqlite3.Error, ValueError, KeyError):
                # Never replace a derived index whose integrity is uncertain.
                raise ValueError("replay_index_exists_but_failed_validation")
        fd, tmp_name = tempfile.mkstemp(prefix=".replay-", suffix=".sqlite3", dir=self.state_dir)
        os.close(fd)
        tmp = Path(tmp_name)
        os.chmod(tmp, 0o600)
        try:
            conn = sqlite3.connect(tmp)
            try:
                self._build_db(conn, symbol, from_ns, to_ns, paths, snapshot_paths, config, config_id, progress)
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            finally:
                conn.close()
            if target.exists():
                raise ValueError("replay_index_created_concurrently")
            os.replace(tmp, target)
            os.chmod(target, 0o600)
            with self._lock:
                self._cursor_cache.pop(config_id, None)
            return self.info(config_id)
        finally:
            tmp.unlink(missing_ok=True)

    def _build_db(self, conn: sqlite3.Connection, symbol: str, from_ns: int, to_ns: int,
                  paths: list[Path], snapshot_paths: dict[str, Path], config: dict, config_id: str,
                  progress: Callable[[dict], None] | None = None) -> None:
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA temp_store=FILE")
        conn.execute("PRAGMA cache_size=-32768")
        conn.executescript("""
            CREATE TABLE manifest(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE sessions(session TEXT PRIMARY KEY, first_receive_ns INTEGER NOT NULL,
                                  last_receive_ns INTEGER NOT NULL, first_monotonic_ns INTEGER,
                                  last_monotonic_ns INTEGER);
            CREATE TABLE events(
                id INTEGER PRIMARY KEY, event_id TEXT UNIQUE NOT NULL,
                event_type TEXT NOT NULL, symbol TEXT NOT NULL,
                collector_session TEXT NOT NULL, collector_seq INTEGER,
                receive_utc_ns INTEGER NOT NULL, monotonic_ns INTEGER,
                source_time_msc INTEGER, source_path TEXT NOT NULL,
                source_offset INTEGER NOT NULL, payload_sha256 TEXT NOT NULL,
                payload_json TEXT NOT NULL, virtual_elapsed_ns INTEGER,
                order_index INTEGER UNIQUE);
            CREATE TABLE checkpoints(order_index INTEGER PRIMARY KEY, state_json TEXT NOT NULL);
        """)
        malformed = no_receive_time = uncommitted_tail = scanned_bytes = inserted = scanned_rows = 0
        source_changed = False
        source_bytes_total = sum(int(item.get("snapshot_bytes", 0)) for item in config["sources"])
        content_hashes = {}
        source_changed = any(bool(item.get("source_changed_during_snapshot")) for item in config["sources"])
        source_metadata = {item["path"]: item for item in config["sources"]}
        with conn:
            for file_index, path in enumerate(paths, 1):
                rel = path.relative_to(self.data_dir).as_posix()
                snapshot_path = snapshot_paths[rel]
                snapshot_meta = source_metadata[rel]
                before = snapshot_path.stat()
                limit = before.st_size
                kind = path.parts[-4].split("=", 1)[-1]
                digest = hashlib.sha256()
                last_progress_bytes = scanned_bytes
                if progress:
                    progress({"phase": "indexing", "bytes_done": scanned_bytes,
                              "bytes_total": source_bytes_total, "files_done": file_index - 1,
                              "files_total": len(paths), "rows_scanned": scanned_rows,
                              "events_done": inserted, "current_file": path.name})
                try:
                    with snapshot_path.open("rb") as stream:
                        offset = 0
                        while offset < limit:
                            line_offset = offset
                            line = stream.readline(min(1_048_577, limit - offset))
                            if not line:
                                break
                            offset += len(line)
                            digest.update(line)
                            scanned_bytes += len(line)
                            scanned_rows += 1
                            if progress and scanned_bytes - last_progress_bytes >= 4 * 1024 * 1024:
                                progress({"phase": "indexing", "bytes_done": scanned_bytes,
                                          "bytes_total": source_bytes_total, "files_done": file_index - 1,
                                          "files_total": len(paths), "rows_scanned": scanned_rows,
                                          "events_done": inserted, "current_file": path.name})
                                last_progress_bytes = scanned_bytes
                            if len(line) > 1_048_576:
                                malformed += 1
                                continue
                            if not line.endswith(b"\n"):
                                uncommitted_tail += 1
                                break
                            try:
                                event = json.loads(line)
                            except (json.JSONDecodeError, UnicodeDecodeError):
                                malformed += 1
                                continue
                            if not isinstance(event, dict) or event.get("symbol") != symbol:
                                continue
                            receive_ns = _event_receive_ns(event)
                            if receive_ns is None:
                                no_receive_time += 1
                                continue
                            if not from_ns <= receive_ns <= to_ns:
                                continue
                            session = str(event.get("collector_session") or "")
                            seq = _safe_int(event.get("collector_seq"))
                            mono = _safe_int(event.get("collector_received_ns"))
                            source_offset = line_offset
                            # IDs must not depend on inode: a byte-identical
                            # immutable snapshot copied to another directory is
                            # the same source dataset and must replay identically.
                            event_id = _hash(f"{rel}\0{snapshot_meta['snapshot_sha256']}\0{source_offset}".encode())
                            payload = json.dumps(event, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
                            payload_hash = _hash(payload.encode())
                            conn.execute("""INSERT INTO events(event_id,event_type,symbol,collector_session,
                                collector_seq,receive_utc_ns,monotonic_ns,source_time_msc,source_path,
                                source_offset,payload_sha256,payload_json)
                                VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                                (event_id, kind, symbol, session, seq, receive_ns, mono,
                                 _safe_int(event.get("source_time_msc")), rel, source_offset,
                                 payload_hash, payload))
                            inserted += 1
                            if inserted > self.max_event_rows:
                                raise ValueError("replay_event_count_limit_exceeded")
                except OSError:
                    raise ValueError("replay_source_unreadable")
                after = snapshot_path.stat()
                if (after.st_ino, after.st_size, after.st_mtime_ns) != (before.st_ino, before.st_size, before.st_mtime_ns):
                    source_changed = True
                if digest.hexdigest() != snapshot_meta["snapshot_sha256"]:
                    raise ValueError("replay_snapshot_hash_mismatch")
                content_hashes[rel] = digest.hexdigest()
                if progress:
                    progress({"phase": "indexing", "bytes_done": scanned_bytes,
                              "bytes_total": source_bytes_total, "files_done": file_index,
                              "files_total": len(paths), "rows_scanned": scanned_rows,
                              "events_done": inserted, "current_file": path.name})
        if inserted == 0:
            raise ValueError("no_replay_events_in_selected_receive_window")

        if progress:
            progress({"phase": "ordering", "events_done": 0, "events_total": inserted,
                      "bytes_done": scanned_bytes, "bytes_total": source_bytes_total})
        conn.execute("""INSERT INTO sessions(session,first_receive_ns,last_receive_ns,
            first_monotonic_ns,last_monotonic_ns)
            SELECT collector_session,MIN(receive_utc_ns),MAX(receive_utc_ns),
              MIN(monotonic_ns),MAX(monotonic_ns) FROM events GROUP BY collector_session""")
        ordered = conn.execute("""SELECT e.id,e.collector_session,e.collector_seq,e.receive_utc_ns,
            e.monotonic_ns,s.first_receive_ns,s.first_monotonic_ns
            FROM events e JOIN sessions s ON e.collector_session=s.session
            ORDER BY e.receive_utc_ns,e.collector_session,
             CASE WHEN e.collector_seq IS NULL THEN 1 ELSE 0 END,e.collector_seq,
             e.event_type,e.source_path,e.source_offset""")
        session_base: dict[str, int] = {}
        session_last_virtual: dict[str, int] = {}
        previous_global = None
        previous_receive_global = None
        monotonic_fallback_rows = monotonic_regressions = 0
        ordered_count = 0
        for index, row in enumerate(ordered):
            sid = row[1]
            if sid not in session_base:
                if previous_global is None or previous_receive_global is None:
                    base = 0
                else:
                    base = previous_global + max(1, int(row[3]) - previous_receive_global)
                session_base[sid] = base
            mono = row[4]
            first_mono = row[6]
            if type(mono) is int and type(first_mono) is int and mono >= first_mono:
                virtual = session_base[sid] + (mono - first_mono)
            else:
                monotonic_fallback_rows += 1
                virtual = session_last_virtual.get(sid, session_base[sid] - 1) + 1
            if previous_global is not None and virtual < previous_global:
                monotonic_regressions += 1
                virtual = previous_global + 1
            session_last_virtual[sid] = virtual
            previous_global = virtual
            conn.execute("UPDATE events SET order_index=?,virtual_elapsed_ns=? WHERE id=?",
                         (index, virtual, row[0]))
            ordered_count += 1
            if progress and ordered_count % 10_000 == 0:
                progress({"phase": "ordering", "events_done": ordered_count,
                          "events_total": inserted, "bytes_done": scanned_bytes,
                          "bytes_total": source_bytes_total})
            previous_receive_global = int(row[3])
        if progress:
            progress({"phase": "creating_indexes", "events_done": inserted,
                      "events_total": inserted, "bytes_done": scanned_bytes,
                      "bytes_total": source_bytes_total})
        conn.execute("CREATE INDEX events_order_idx ON events(order_index)")
        conn.execute("CREATE INDEX events_virtual_idx ON events(virtual_elapsed_ns,order_index)")
        conn.execute("CREATE INDEX events_receive_idx ON events(receive_utc_ns)")
        conn.execute("CREATE INDEX events_session_sequence_idx ON events(collector_session,collector_seq)")

        state = _new_state()
        rows = conn.execute("""SELECT order_index,event_id,event_type,collector_session,collector_seq,
            receive_utc_ns,virtual_elapsed_ns,source_path,source_offset,payload_json
            FROM events ORDER BY order_index""")
        applied_count = 0
        if progress:
            progress({"phase": "rebuilding_state", "events_done": 0,
                      "events_total": inserted, "bytes_done": scanned_bytes,
                      "bytes_total": source_bytes_total})
        for row in rows:
            order_index = row[0]
            _apply_event(state, {
                "event_id": row[1], "event_type": row[2], "collector_session": row[3],
                "collector_seq": row[4], "receive_utc_ns": row[5],
                "virtual_elapsed_ns": row[6], "source_path": row[7],
                "source_offset": row[8], "payload": json.loads(row[9]),
            }, order_index)
            if order_index % CHECKPOINT_EVERY == 0:
                conn.execute("INSERT INTO checkpoints(order_index,state_json) VALUES(?,?)",
                             (order_index, json.dumps(state, ensure_ascii=False, separators=(",", ":"))))
            applied_count += 1
            if progress and applied_count % 10_000 == 0:
                progress({"phase": "rebuilding_state", "events_done": applied_count,
                          "events_total": inserted, "bytes_done": scanned_bytes,
                          "bytes_total": source_bytes_total})

        duplicate_payload_excess = int(conn.execute("""SELECT COALESCE(SUM(n-1),0) FROM
            (SELECT COUNT(*) AS n FROM events GROUP BY payload_sha256 HAVING COUNT(*)>1)""").fetchone()[0])
        manifest = {
            "schema_version": VERSION, "config_hash": config_id,
            "symbol": config["symbol"], "from_receive_utc_ns": config["from_ns"],
            "to_receive_utc_ns": config["to_ns"], "timeline_basis": config["clock"],
            "ordering": config["order"], "event_count": inserted,
            "event_counts_by_type": {
                str(kind): int(count) for kind, count in conn.execute(
                    "SELECT event_type,COUNT(*) FROM events GROUP BY event_type").fetchall()
            },
            "first_event_receive_utc_ns": int(conn.execute(
                "SELECT MIN(receive_utc_ns) FROM events").fetchone()[0]),
            "last_event_receive_utc_ns": int(conn.execute(
                "SELECT MAX(receive_utc_ns) FROM events").fetchone()[0]),
            "source_bytes_scanned": scanned_bytes,
            "source_files": [{**item, "sha256_scanned_prefix": content_hashes.get(item["path"])}
                             for item in config["sources"]],
            "malformed_rows": malformed, "rows_without_receive_time": no_receive_time,
            "uncommitted_tails": uncommitted_tail,
            "source_changed_during_scan": source_changed,
            "source_changed_during_snapshot": source_changed,
            "immutable_source_snapshots": True,
            "dataset_id": config_id,
            "dataset_schema_version": VERSION,
            "ingestion_truncated": bool(source_changed or uncommitted_tail),
            "duplicate_payload_occurrences": duplicate_payload_excess,
            "duplicates_removed": 0,
            "monotonic_fallback_rows": monotonic_fallback_rows,
            "monotonic_regressions_clamped": monotonic_regressions,
            "feed_completeness": "not_validated_against_independent_source",
            "source_timestamp_preserved_raw": True,
            "source_timestamp_conversion_applied": False,
            "sequence_authority": "collector_seq within collector_session; not exchange sequence",
            "quality_note": "A fully scanned stored range does not establish completeness of the market feed.",
        }
        conn.execute("INSERT INTO manifest(key,value) VALUES('manifest',?)",
                     (json.dumps(manifest, ensure_ascii=False, sort_keys=True),))
        conn.commit()
        if progress:
            progress({"phase": "integrity_check", "events_done": inserted,
                      "events_total": inserted, "bytes_done": scanned_bytes,
                      "bytes_total": source_bytes_total})
        integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
        if integrity != "ok":
            raise ValueError("replay_database_integrity_check_failed")
        if progress:
            progress({"phase": "complete", "phase_percent": 100.0,
                      "bytes_done": scanned_bytes, "bytes_total": source_bytes_total,
                      "events_done": inserted, "events_total": inserted,
                      "files_done": len(paths), "files_total": len(paths)})

    def _connect(self, run_id: str) -> sqlite3.Connection:
        if not re.fullmatch(r"[0-9a-f]{64}", run_id):
            raise ValueError("invalid_replay_id")
        path = self.state_dir / f"replay-{run_id}.sqlite3"
        if not path.is_file() or path.is_symlink():
            raise ValueError("replay_session_not_found")
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5)
        conn.row_factory = sqlite3.Row
        return conn

    def info(self, run_id: str) -> dict:
        with closing(self._connect(run_id)) as conn:
            manifest = json.loads(conn.execute("SELECT value FROM manifest WHERE key='manifest'").fetchone()[0])
            first, last = conn.execute("SELECT MIN(receive_utc_ns),MAX(receive_utc_ns) FROM events").fetchone()
            count = int(conn.execute("SELECT COUNT(*) FROM events").fetchone()[0])
            manifest.setdefault("event_counts_by_type", {
                str(kind): int(amount) for kind, amount in conn.execute(
                    "SELECT event_type,COUNT(*) FROM events GROUP BY event_type").fetchall()
            })
            manifest.setdefault("first_event_receive_utc_ns", first)
            manifest.setdefault("last_event_receive_utc_ns", last)
            return {"run_id": run_id, "status": "ready", "read_only": True,
                    "event_count": count, "first_receive_utc_ns": first,
                    "last_receive_utc_ns": last, "manifest": manifest}

    def prepared_catalog(self, symbol: str | None = None) -> dict:
        """List validated persisted replay indexes without creating or rebuilding one."""
        items = []
        for path in sorted(self.state_dir.glob("replay-*.sqlite3")):
            if path.is_symlink() or not path.is_file():
                continue
            run_id = path.stem.removeprefix("replay-")
            if not re.fullmatch(r"[0-9a-f]{64}", run_id):
                continue
            try:
                info = self.info(run_id)
                manifest = info["manifest"]
                if symbol and manifest.get("symbol") != symbol:
                    continue
                items.append({"run_id": run_id, "status": "ready", "read_only": True,
                              "symbol": manifest.get("symbol"),
                              "date": (datetime.fromtimestamp(info["first_receive_utc_ns"] / 1_000_000_000,
                                                               timezone.utc).date().isoformat()
                                        if info["first_receive_utc_ns"] else None),
                              "from_receive_utc_ns": info["first_receive_utc_ns"],
                              "to_receive_utc_ns": info["last_receive_utc_ns"],
                              "event_count": info["event_count"],
                              "event_counts_by_type": manifest.get("event_counts_by_type", {}),
                              "feed_completeness": manifest.get("feed_completeness"),
                              "ingestion_truncated": bool(manifest.get("ingestion_truncated")),
                              "path_bytes": path.stat().st_size})
            except (OSError, sqlite3.Error, ValueError, KeyError, TypeError, json.JSONDecodeError):
                continue
        return {"read_only": True, "indexes": items}

    @staticmethod
    def _row(conn: sqlite3.Connection, order_index: int):
        row = conn.execute("""SELECT order_index,event_id,event_type,collector_session,collector_seq,
            receive_utc_ns,monotonic_ns,source_time_msc,virtual_elapsed_ns,source_path,source_offset,
            payload_json FROM events WHERE order_index=?""", (order_index,)).fetchone()
        if row is None:
            raise ValueError("replay_cursor_out_of_range")
        return {
            "order_index": row[0], "event_id": row[1], "event_type": row[2],
            "collector_session": row[3], "collector_seq": row[4], "receive_utc_ns": row[5],
            "monotonic_ns": row[6], "source_time_msc": row[7],
            "virtual_elapsed_ns": row[8], "source_path": row[9],
            "source_offset": row[10], "payload": json.loads(row[11]),
        }

    def state_at(self, run_id: str, cursor_order: int) -> dict:
        info = self.info(run_id)
        if type(cursor_order) is not int or cursor_order < 0 or cursor_order >= info["event_count"]:
            raise ValueError("replay_cursor_out_of_range")
        with self._lock:
            cached = self._cursor_cache.get(run_id)
            if cached and cached[0] == cursor_order:
                state = json.loads(json.dumps(cached[1]))
                return self._state_response(info, state, cursor_order)
            with closing(self._connect(run_id)) as conn:
                if cached and cached[0] < cursor_order:
                    # Playback continues incrementally from the last in-memory state;
                    # reverse seeks below still reconstruct from a persisted checkpoint.
                    start = cached[0] + 1
                    state = json.loads(json.dumps(cached[1]))
                else:
                    cp = conn.execute("SELECT order_index,state_json FROM checkpoints WHERE order_index<=? ORDER BY order_index DESC LIMIT 1",
                                      (cursor_order,)).fetchone()
                    if cp:
                        start = int(cp[0]) + 1
                        state = json.loads(cp[1])
                    else:
                        start, state = 0, _new_state()
                rows = conn.execute("""SELECT order_index,event_id,event_type,collector_session,collector_seq,
                    receive_utc_ns,virtual_elapsed_ns,source_path,source_offset,payload_json
                    FROM events WHERE order_index>=? AND order_index<=? ORDER BY order_index""",
                    (start, cursor_order))
                for row in rows:
                    _apply_event(state, {
                        "event_id": row[1], "event_type": row[2], "collector_session": row[3],
                        "collector_seq": row[4], "receive_utc_ns": row[5],
                        "virtual_elapsed_ns": row[6], "source_path": row[7],
                        "source_offset": row[8], "payload": json.loads(row[9]),
                    }, row[0])
                # Keep a single bounded checkpoint cache; replay sessions may be large.
                self._cursor_cache.clear()
                self._cursor_cache[run_id] = (cursor_order, json.loads(json.dumps(state)))
                return self._state_response(info, state, cursor_order)

    def advance_events(self, run_id: str, cursor_order: int, count: int = 1) -> dict:
        if type(count) is not int or not 1 <= count <= 100_000:
            raise ValueError("invalid_event_step")
        info = self.info(run_id)
        target = min(info["event_count"] - 1, cursor_order + count)
        return self.state_at(run_id, target)

    def advance_time(self, run_id: str, cursor_order: int, delta_ms: int) -> dict:
        if type(delta_ms) is not int or not 1 <= delta_ms <= 3_600_000:
            raise ValueError("invalid_virtual_time_step")
        info = self.info(run_id)
        if type(cursor_order) is not int or cursor_order < 0 or cursor_order >= info["event_count"]:
            raise ValueError("replay_cursor_out_of_range")
        with closing(self._connect(run_id)) as conn:
            current = conn.execute("SELECT virtual_elapsed_ns FROM events WHERE order_index=?", (cursor_order,)).fetchone()[0]
            target_ns = int(current) + delta_ms * 1_000_000
            row = conn.execute("SELECT MAX(order_index) FROM events WHERE order_index>? AND virtual_elapsed_ns<=?",
                               (cursor_order, target_ns)).fetchone()
            target = row[0] if row and row[0] is not None else cursor_order
        return self.state_at(run_id, int(target))

    def event_at(self, run_id: str, order_index: int) -> MarketEvent:
        """Internal single-event adapter; strategy consumers should use ReplayEventCursor."""
        with closing(self._connect(run_id)) as conn:
            row = self._row(conn, order_index)
        normalized = normalize_market_event(row["payload"], event_type=row["event_type"],
                                            event_id=row["event_id"], origin="replay",
                                            replay_virtual_ns=row["virtual_elapsed_ns"])
        return normalized

    def iter_events_through(self, run_id: str, cursor_order: int,
                            max_events: int = 200_000):
        """Yield one causal prefix from the indexed replay; never returns a future row."""
        if type(cursor_order) is not int or cursor_order < 0:
            raise ValueError("replay_cursor_out_of_range")
        if type(max_events) is not int or max_events < 1 or max_events > MAX_QUERY_PREFIX_EVENTS:
            raise ValueError("invalid_replay_feature_limit")
        info = self.info(run_id)
        if cursor_order >= info["event_count"]:
            raise ValueError("replay_cursor_out_of_range")
        if cursor_order + 1 > max_events:
            raise ValueError("replay_feature_prefix_limit_exceeded")
        with closing(self._connect(run_id)) as conn:
            rows = conn.execute("""SELECT order_index,event_id,event_type,virtual_elapsed_ns,payload_json
                FROM events WHERE order_index<=? ORDER BY order_index""", (cursor_order,))
            for order_index,event_id,event_type,virtual_elapsed_ns,payload_json in rows:
                if order_index > cursor_order:
                    raise ValueError("replay_future_row_guard")
                payload = json.loads(payload_json)
                yield normalize_market_event(payload,event_type=event_type,event_id=event_id,origin="replay",
                                             replay_virtual_ns=virtual_elapsed_ns,
                                             replay_prefix_complete=True)


    @staticmethod
    def _state_response(info: dict, state: dict, cursor_order: int) -> dict:
        last_book = state["snapshots"][-1] if state["snapshots"] else None
        spread_stats = {"current": last_book.get("spread") if last_book else None,
                        "delta": last_book.get("spread_delta") if last_book else None}
        prices = state["profile"]
        profile = [{"price": price, "volume": volume} for price, volume in
                   sorted(prices.items(), key=lambda x: Decimal(x[0]), reverse=True)[:40]]
        current_receive = state["latest_event"]["received_utc_ns"] if state["latest_event"] else None
        return {
            "schema_version": VERSION, "read_only": True, "mode": "REPLAY",
            "run_id": info["run_id"], "symbol": info["manifest"]["symbol"], "cursor_order": cursor_order,
            "event_count": info["event_count"], "cursor_receive_utc_ns": current_receive,
            "cursor_virtual_elapsed_ns": state["last_virtual_ns"],
            "timeline_basis": info["manifest"]["timeline_basis"],
            "source_time_msc": state["latest_event"].get("source_time_msc") if state["latest_event"] else None,
            "current_book": state["current_book"],
            "snapshots": state["snapshots"], "trades": state["trades"], "ticks": state["ticks"],
            "gaps": state["gaps"], "connectivity_events": state["connectivity_events"],
            "recovery_events": state["recovery_events"],
            "metrics": {
                "spread": spread_stats["current"], "spread_delta": spread_stats["delta"],
                "book_imbalance": last_book.get("book_imbalance") if last_book else None,
                "ofi_snapshot_proxy": last_book.get("ofi_snapshot_proxy") if last_book else None,
                "microprice": last_book.get("microprice") if last_book else None,
                "volume_delta": _fmt(sum((Decimal(x["signed_delta"]) for x in state["trades"][-100:]), Decimal(0))),
                "cumulative_volume_delta": state["cvd"],
                "buy_volume": state["buy_volume"], "sell_volume": state["sell_volume"],
                "unclassified_trade_rows": state["unclassified_trade_rows"],
                "volume_profile": profile, "profile_truncated": state["profile_truncated"],
                "liquidity_concentration": last_book.get("liquidity_concentration") if last_book else None,
                "liquidity_size_change_proxies": last_book.get("liquidity_size_change_proxies") if last_book else None,
            },
            "quality": {
                "ingestion_truncated": info["manifest"]["ingestion_truncated"],
                "malformed_rows": info["manifest"]["malformed_rows"],
                "rows_without_receive_time": info["manifest"]["rows_without_receive_time"],
                "source_changed_during_scan": info["manifest"]["source_changed_during_scan"],
                "feed_completeness": info["manifest"]["feed_completeness"],
                "profile_truncated": state["profile_truncated"],
                "source_timestamp_conversion_applied": False,
                "future_event_count_exposed": 0,
                "cursor_prefix_only": True,
            },
        }


class ReplayEventCursor:
    """Sequential strategy-facing source; exposes one event and no seek/future index."""

    def __init__(self, engine: MarketReplayEngine, run_id: str):
        self.engine = engine
        self.run_id = run_id
        self.position = -1

    def next_event(self) -> MarketEvent | None:
        count = self.engine.info(self.run_id)["event_count"]
        if self.position + 1 >= count:
            return None
        self.position += 1
        return self.engine.event_at(self.run_id, self.position)

