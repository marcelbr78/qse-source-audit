"""Private, read-only MBP reconstruction and observed order-flow metrics."""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import re
import statistics
import tempfile
import time
from threading import RLock

from auditor.incremental_jsonl import IncrementalJsonlReader
from auditor.mbo_contract import CURRENT_MBO_CAPABILITY
from auditor.liquidity_metrics import (
    FORMULAS, LIMITATIONS, book_imbalance as _imbalance,
    concentration as _concentration, microprice as _microprice,
    order_flow_imbalance as _ofi, persistence_metrics, size_change_proxies,
    spread as _spread, spread_dynamics, trade_metrics,
)

SYMBOL_RE = re.compile(r"^(?:WIN|IND|WDO|DOL)[FGHJKMNQUVXZ]\d{2}$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
BOOK_KINDS = ("book_snapshot", "book_error", "collector_status", "recovery_result")
TICK_KIND = "tick"
VERSION = 1
MAX_BYTES_PER_STREAM = 4 * 1024 * 1024
MAX_ROWS_PER_STREAM = 12_000
CACHE_TTL_SECONDS = 1.0

# MQL5 ENUM_BOOK_TYPE values used by the captured MarketBookGet records.
BOOK_SELL = 1
BOOK_BUY = 2

def _decimal(value) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return result if result.is_finite() else None


def _positive_volume(level: dict) -> Decimal | None:
    real = _decimal(level.get("volume_real"))
    if real is not None and real > 0:
        return real
    volume = _decimal(level.get("volume"))
    return volume if volume is not None and volume > 0 else None


def _fmt(value: Decimal | None) -> str | None:
    if value is None:
        return None
    return format(value, "f")


def _event_time_ns(event: dict) -> int | None:
    value = event.get("bridge_received_utc_ns")
    if type(value) is int and value > 0:
        return value
    value = event.get("collector_received_utc")
    try:
        stamp = datetime.fromisoformat(str(value))
        return int(stamp.timestamp() * 1_000_000_000) if stamp.tzinfo else None
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def _book_sides(levels: list) -> tuple[list[dict], list[dict]]:
    bids, asks = [], []
    for raw in levels:
        if not isinstance(raw, dict):
            continue
        price, volume = _decimal(raw.get("price")), _positive_volume(raw)
        typ = raw.get("type")
        if price is None or volume is None:
            continue
        level = {"price": _fmt(price), "volume": _fmt(volume)}
        if typ == BOOK_BUY:
            bids.append(level)
        elif typ == BOOK_SELL:
            asks.append(level)
    bids.sort(key=lambda row: Decimal(row["price"]), reverse=True)
    asks.sort(key=lambda row: Decimal(row["price"]))
    return bids, asks


def _level_map(side: list[dict]) -> dict[str, Decimal]:
    return {item["price"]: Decimal(item["volume"]) for item in side}


def _depth_changes(previous: dict | None, bids: list[dict], asks: list[dict]) -> list[dict]:
    if not previous:
        return []
    changes = []
    for side_name, old_side, new_side in (("bid", previous["bids"], bids), ("ask", previous["asks"], asks)):
        old, new = _level_map(old_side), _level_map(new_side)
        for price in sorted(set(old) | set(new), key=Decimal):
            before, after = old.get(price), new.get(price)
            if before == after:
                continue
            kind = ("newly_visible_in_current_observation" if before is None else
                    "no_longer_visible_in_current_observation" if after is None else
                    "size_increased" if after > before else "size_decreased")
            changes.append({"side": side_name, "price": price, "previous_volume": _fmt(before),
                            "current_volume": _fmt(after), "volume_delta": _fmt((after or 0) - (before or 0)),
                            "observed_change": kind})
    return changes


def _tick_direction(event: dict) -> str | None:
    direct = event.get("aggressor_direction")
    source = event.get("aggressor_source")
    if direct in ("buy", "sell") and source == "MqlTick.flags":
        return direct
    flags = event.get("flags")
    if isinstance(flags, list):
        buy, sell = "buy" in flags, "sell" in flags
        if buy != sell:
            return "buy" if buy else "sell"
    return None


def _is_trade_tick(event: dict) -> bool:
    flags = event.get("flags")
    return isinstance(flags, list) and any(flag in {"last", "volume", "buy", "sell"} for flag in flags)


def atomic_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path.parent, 0o700)
    fd, temporary = tempfile.mkstemp(prefix=".liquidity-", dir=path.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        folder_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(folder_fd)
        finally:
            os.close(folder_fd)
    finally:
        Path(temporary).unlink(missing_ok=True)


class LiquidityEngine:
    def __init__(self, data_dir: Path, state_dir: Path):
        self.data_dir = Path(data_dir)
        self.state_dir = Path(state_dir)
        self._lock = RLock()
        self._cache: dict[tuple, tuple[float, dict]] = {}
        self._feature_cache: dict[tuple, tuple[float, dict]] = {}
        self._reader = IncrementalJsonlReader(MAX_BYTES_PER_STREAM, MAX_ROWS_PER_STREAM)

    def _partition(self, kind: str, symbol: str, day: str) -> Path:
        return self.data_dir / f"event_type={kind}" / f"asset={symbol}" / f"date={day}" / "events.jsonl"

    def _state_path(self, symbol: str, day: str) -> Path:
        return self.state_dir / "checkpoints" / f"{symbol}_{day}.json"

    def view(self, symbol: str, day: str, snapshot_limit: int = 500, trade_limit: int = 2500,
             force: bool = False) -> dict:
        if not SYMBOL_RE.fullmatch(symbol) or not DATE_RE.fullmatch(day):
            raise ValueError("invalid_symbol_or_date")
        datetime.strptime(day, "%Y-%m-%d")
        snapshot_limit = max(10, min(int(snapshot_limit), 1500))
        trade_limit = max(50, min(int(trade_limit), 6000))
        cache_key = (symbol, day, snapshot_limit, trade_limit)
        with self._lock:
            cached = self._cache.get(cache_key)
            if not force and cached and time.monotonic() - cached[0] < CACHE_TTL_SECONDS:
                return {**cached[1], "cache_hit": True}
            result = self._build(symbol, day, snapshot_limit, trade_limit)
            self._cache[cache_key] = (time.monotonic(), result)
            return result

    def feature_events(self, symbol: str, day: str, per_stream_limit: int = 3000) -> dict:
        """Return a bounded, read-only recent raw-event view for the Microstructure Lab."""
        if not SYMBOL_RE.fullmatch(symbol) or not DATE_RE.fullmatch(day):
            raise ValueError("invalid_symbol_or_date")
        per_stream_limit = max(100, min(int(per_stream_limit), MAX_ROWS_PER_STREAM))
        cache_key = (symbol, day, per_stream_limit)
        with self._lock:
            cached = self._feature_cache.get(cache_key)
            if cached and time.monotonic() - cached[0] < CACHE_TTL_SECONDS:
                return {**cached[1], "cache_hit": True}
            kinds = ("tick", "book_snapshot", "book_error", "collector_status", "recovery_result")
            events = []
            streams = {}
            for kind in kinds:
                rows, source = self._reader.read(self._partition(kind, symbol, day))
                matching = [row for row in rows if row.get("symbol") == symbol]
                limited = matching[-per_stream_limit:]
                for row in limited:
                    events.append(row)
                streams[kind] = {"available": bool(source.get("available")),
                    "rows_in_reader": source.get("rows_read", 0),
                    "events_returned": len(limited),
                    "source_truncated": bool(source.get("truncated")),
                    "malformed_rows": source.get("malformed_rows", 0),
                    "file_bytes": source.get("file_bytes", 0),
                    "bytes_read_this_call": source.get("bytes_read", 0)}
            def order(row):
                stamp = _event_time_ns(row)
                session = str(row.get("collector_session") or "")
                seq = row.get("collector_seq")
                return (stamp if stamp is not None else 2**63-1, session,
                        seq if type(seq) is int else 2**63-1,
                        str(row.get("event_type") or ""))
            events.sort(key=order)
            result = {"symbol": symbol, "date_utc": day, "events": events,
                "ordering": "local receive UTC, then collector session/sequence; not exchange sequence",
                "preserves_identical_rows": True,
                "source_truncated": any(x["source_truncated"] for x in streams.values()),
                "streams": streams, "per_stream_limit": per_stream_limit,
                "source_mode": "incremental append-only JSONL reader; read only"}
            self._feature_cache[cache_key] = (time.monotonic(), result)
            return result

    def _build(self, symbol: str, day: str, snapshot_limit: int, trade_limit: int) -> dict:
        started = time.perf_counter_ns()
        cpu_started = time.process_time_ns()
        ticks, tick_source = self._reader.read(self._partition(TICK_KIND, symbol, day))
        books, book_source = self._reader.read(self._partition("book_snapshot", symbol, day))
        errors, error_source = self._reader.read(self._partition("book_error", symbol, day))
        statuses, status_source = self._reader.read(self._partition("collector_status", symbol, day))
        recoveries, recovery_source = self._reader.read(self._partition("recovery_result", symbol, day))
        inputs = []
        sequence_rows: dict[tuple[str, str], list[int]] = defaultdict(list)
        for kind, values in (("tick", ticks), ("book_snapshot", books), ("book_error", errors),
                             ("collector_status", statuses), ("recovery_result", recoveries)):
            for index, event in enumerate(values):
                if event.get("symbol") != symbol:
                    continue
                source_sequence = event.get("collector_seq")
                source_session = str(event.get("collector_session") or "")
                if type(source_sequence) is int:
                    sequence_rows[(kind, source_session)].append(source_sequence)
                stamp = _event_time_ns(event)
                sequence = event.get("collector_seq")
                monotonic = event.get("collector_received_ns")
                if type(sequence) is not int:
                    sequence = -1
                if stamp is None:
                    stamp = 0
                inputs.append((event.get("collector_session") or "", stamp, sequence,
                               monotonic if type(monotonic) is int else 0, index, kind, event))
        # Sequence is authoritative within one bridge session. Across restarts,
        # receive UTC orders sessions; source_time_msc is never used as a clock.
        starts: dict[str, int] = {}
        for session, stamp, *_ in inputs:
            starts[session] = min(starts.get(session, stamp), stamp)
        inputs.sort(key=lambda row: (starts[row[0]], row[2], row[1], row[5], row[4]))

        snapshots = []
        trades = []
        gaps = []
        book_errors = 0
        invalid_rows = 0
        prev_book = None
        prev_receive_ns = None
        current_book = None
        ofi_values = []
        depth_change = {"bid": Decimal(0), "ask": Decimal(0)}
        source_receive_offsets_ms = []
        host_clock_anomalies = 0
        previous_clock_by_session: dict[str, tuple[int, int]] = {}
        connection_states = []
        recovery_events = []

        for session, stamp, sequence, monotonic, index, kind, event in inputs:
            source_msc = event.get("source_time_msc")
            if kind == "tick" and stamp and type(source_msc) is int and source_msc > 0:
                source_receive_offsets_ms.append(source_msc - stamp // 1_000_000)
            if stamp and monotonic:
                prior_clock = previous_clock_by_session.get(session)
                if prior_clock:
                    wall_delta = stamp - prior_clock[0]
                    monotonic_delta = monotonic - prior_clock[1]
                    if monotonic_delta >= 0 and abs(wall_delta - monotonic_delta) > 250_000_000:
                        host_clock_anomalies += 1
                previous_clock_by_session[session] = (stamp, monotonic)
            if stamp and prev_receive_ns and stamp - prev_receive_ns > 2_000_000_000:
                gaps.append({"from_received_utc_ns": prev_receive_ns, "to_received_utc_ns": stamp,
                             "duration_ms": round((stamp - prev_receive_ns) / 1_000_000, 3),
                             "classification": "local_observation_gap_not_source_loss_proof"})
            if stamp:
                prev_receive_ns = stamp
            ref = {"collector_session": session, "collector_seq": sequence,
                   "received_utc_ns": stamp or None, "source_time_msc": event.get("source_time_msc"),
                   "source": event.get("source"), "collector_received_utc": event.get("collector_received_utc"),
                   "collector_received_ns": event.get("collector_received_ns"),
                   "collector_persisted_ns": event.get("collector_persisted_ns"),
                   "bridge_received_utc_ns": event.get("bridge_received_utc_ns"),
                   "bridge_processed_ns": event.get("bridge_processed_ns"),
                   "bridge_write_started_ns": event.get("bridge_write_started_ns"),
                   "ea_time_msc": event.get("ea_time_msc"), "producer_session": event.get("producer_session"),
                   "producer_seq": event.get("producer_seq")}
            if kind == "book_error":
                book_errors += 1
                continue
            if kind == "collector_status":
                connected = event.get("bridge_connected")
                if type(connected) is bool:
                    connection_states.append({**ref, "bridge_connected": connected,
                                              "buffered_events": event.get("buffered_events"),
                                              "dropped_events": event.get("dropped_events")})
                continue
            if kind == "recovery_result":
                recovery_events.append({**ref, "from_msc": event.get("from_msc"),
                                        "to_msc": event.get("to_msc"),
                                        "ticks_returned": event.get("ticks_returned"),
                                        "source": event.get("source")})
                continue
            if kind == "book_snapshot":
                raw_levels = event.get("levels")
                if not isinstance(raw_levels, list):
                    invalid_rows += 1
                    continue
                bids, asks = _book_sides(raw_levels)
                same_session = prev_book is not None and prev_book["session"] == session
                previous = prev_book["state"] if same_session else None
                changes = _depth_changes(previous, bids, asks)
                ofi_value = _ofi(previous, bids, asks)
                if ofi_value is not None:
                    ofi_values.append(ofi_value)
                old_depth = {"bid": sum((Decimal(x["volume"]) for x in (previous or {}).get("bids", [])), Decimal(0)),
                             "ask": sum((Decimal(x["volume"]) for x in (previous or {}).get("asks", [])), Decimal(0))}
                new_depth = {"bid": sum((Decimal(x["volume"]) for x in bids), Decimal(0)),
                             "ask": sum((Decimal(x["volume"]) for x in asks), Decimal(0))}
                depth_change = {side: new_depth[side] - old_depth[side] if previous else Decimal(0)
                                for side in ("bid", "ask")}
                state = {"bids": bids, "asks": asks}
                snapshot_imbalance = _imbalance(bids, asks)
                snapshot_microprice = _microprice(bids, asks)
                snapshot_spread = _spread(bids, asks)
                dynamics = spread_dynamics(previous, bids, asks)
                change_proxies = size_change_proxies(previous, bids, asks)
                snapshot = {**ref, "event_type": kind, "bids": bids, "asks": asks,
                            "reported_levels": event.get("reported_levels"), "captured_levels": event.get("captured_levels"),
                            "truncated": event.get("truncated", False), "baseline_available": previous is not None,
                            "book_changed": event.get("book_changed"), "depth_changes": changes,
                            "ofi_snapshot_proxy": _fmt(ofi_value), "bid_depth_delta": _fmt(depth_change["bid"]),
                            "ask_depth_delta": _fmt(depth_change["ask"]),
                            "book_imbalance": snapshot_imbalance["value"],
                            "microprice": snapshot_microprice, "spread": _fmt(snapshot_spread),
                            "spread_delta": dynamics["delta"], "liquidity_size_change_proxies": change_proxies}
                snapshots.append(snapshot)
                current_book = {"session": session, "state": state, "snapshot": snapshot}
                prev_book = current_book
            elif kind == "tick":
                flags = event.get("flags") if isinstance(event.get("flags"), list) else []
                if not _is_trade_tick(event):
                    continue
                price = _decimal(event.get("last"))
                raw_volume = _decimal(event.get("volume_real"))
                if raw_volume is None or raw_volume <= 0:
                    raw_volume = _decimal(event.get("volume"))
                if price is None or price <= 0 or raw_volume is None or raw_volume <= 0:
                    continue
                direction = _tick_direction(event)
                signed = raw_volume if direction == "buy" else -raw_volume if direction == "sell" else Decimal(0)
                row = {**ref, "event_type": kind, "price": _fmt(price), "volume": _fmt(raw_volume),
                       "direction": direction, "flags": flags, "aggressor_source": event.get("aggressor_source"),
                       "signed_delta": _fmt(signed), "cumulative_delta": None,
                       "classification": "explicit_mql_tick_flag" if direction else "unclassified_or_ambiguous"}
                trades.append(row)

        total_trade_rows = len(trades)
        total_snapshot_rows = len(snapshots)
        snapshots = snapshots[-snapshot_limit:]
        trades = trades[-trade_limit:]
        trade_summary = trade_metrics(trades)
        cvd = Decimal(0)
        for trade in trades:
            volume = _decimal(trade.get("volume")) or Decimal(0)
            direction = trade.get("direction")
            signed = volume if direction == "buy" else -volume if direction == "sell" else Decimal(0)
            cvd += signed
            trade["cumulative_delta"] = _fmt(cvd)
        ofi_values = [Decimal(row["ofi_snapshot_proxy"]) for row in snapshots
                      if row.get("ofi_snapshot_proxy") is not None]
        side = current_book["state"] if current_book else {"bids": [], "asks": []}
        bids, asks = side["bids"], side["asks"]
        spread_value = _spread(bids, asks)
        depth_metrics = _imbalance(bids, asks)
        latest_snapshot = snapshots[-1] if snapshots else None
        latest_previous = None
        if len(snapshots) > 1 and snapshots[-2].get("collector_session") == snapshots[-1].get("collector_session"):
            latest_previous = snapshots[-2]
        spread_stats = spread_dynamics(latest_previous, bids, asks)
        sequence_summary = []
        for (stream_name, session), values in sequence_rows.items():
            prior = None
            nonmonotonic = repeats = jumps = 0
            max_jump = 0
            for value in values:
                if prior is not None:
                    if value == prior:
                        repeats += 1
                    elif value < prior:
                        nonmonotonic += 1
                    elif value - prior > 1:
                        gap = value - prior - 1
                        jumps += 1
                        max_jump = max(max_jump, gap)
                prior = value
            sequence_summary.append({"stream": stream_name, "collector_session": session,
                                     "records": len(values), "first": values[0] if values else None,
                                     "last": values[-1] if values else None,
                                     "repeated_values": repeats, "nonmonotonic_steps": nonmonotonic,
                                     "jumps_over_one": jumps, "largest_skipped_integer_count": max_jump})
        disconnect_reports = sum(1 for row in connection_states if row["bridge_connected"] is False)
        disconnect_transitions = reconnection_transitions = 0
        prior_connected = None
        for row in connection_states:
            current_connected = row["bridge_connected"]
            if prior_connected is True and current_connected is False:
                disconnect_transitions += 1
            elif prior_connected is False and current_connected is True:
                reconnection_transitions += 1
            prior_connected = current_connected
        previous_conn = connection_states[-1] if connection_states else None
        persistence = persistence_metrics(snapshots)
        latest_change_proxies = (latest_snapshot.get("liquidity_size_change_proxies") if latest_snapshot
                                 else size_change_proxies(None, [], []))
        metrics = {
            "book_imbalance": depth_metrics,
            "ofi_snapshot_proxy": {"latest": _fmt(ofi_values[-1]) if ofi_values else None,
                                    "sample_sum": _fmt(sum(ofi_values, Decimal(0))), "samples": len(ofi_values)},
            "microprice": _microprice(bids, asks), "spread": _fmt(spread_value),
            "spread_dynamics": {**spread_stats, "scope": "latest same-session observed snapshots"},
            "volume_delta": trade_summary["volume_delta"], "cumulative_volume_delta": _fmt(cvd),
            "volume_delta_scope": "last 100 observed trade rows in bounded raw tail sample",
            "cumulative_volume_delta_scope": "bounded raw tail sample, not full-session delta",
            "buy_volume": trade_summary["buy_volume"], "sell_volume": trade_summary["sell_volume"],
            "unclassified_trade_rows": trade_summary["unclassified_trade_rows"],
            "volume_profile": trade_summary["volume_by_price"],
            "volume_by_price": trade_summary["volume_by_price"],
            "depth_variation": {"bid": _fmt(depth_change["bid"]), "ask": _fmt(depth_change["ask"]),
                                "scope": "latest observed snapshot versus previous available snapshot"},
            "liquidity_concentration": {"bid_max_level_share": _concentration(bids),
                                         "ask_max_level_share": _concentration(asks)},
            "liquidity_persistence": persistence,
            "liquidity_change_proxies": latest_change_proxies,
        }
        latest_price = next((row["price"] for row in reversed(trades) if row.get("price")), None)
        streams = {"tick": tick_source, "book": book_source, "book_error": error_source,
                   "collector_status": status_source, "recovery_result": recovery_source}
        source_truncated = any(row["truncated"] for row in streams.values())
        truncated_book = any(row.get("truncated") for row in snapshots)
        source_offset_median = statistics.median(source_receive_offsets_ms) if source_receive_offsets_ms else None
        source_offset_range = ([min(source_receive_offsets_ms), max(source_receive_offsets_ms)]
                               if source_receive_offsets_ms else None)
        result = {
            "schema_version": VERSION, "read_only": True, "status": "available" if inputs else "waiting_for_data",
            "symbol": symbol, "date_utc": day, "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "chronology": "collector_seq within bridge session; bridge receive UTC across sessions; source_time_msc retained separately",
            "source_clock": {"raw_timestamp_preserved": True, "conversion_applied": False,
                             "offset_status": "session-specific estimate not validated for replay",
                             "sample_count": len(source_receive_offsets_ms),
                             "raw_source_minus_host_receive_median_ms": source_offset_median,
                             "raw_source_minus_host_receive_min_max_ms": source_offset_range,
                             "interpretation": "Difference includes event age and unknown timestamp semantics; not proof of timezone offset.",
                             "host_wall_clock_anomalies_over_250ms": host_clock_anomalies},
            "input": {**streams, "reader_mode": "incremental_append_cursor_bounded_ring",
                      "history_truncated": source_truncated, "truncated_book_records": truncated_book,
                      "events_processed": len(inputs), "snapshots_processed": total_snapshot_rows,
                      "snapshots_returned": len(snapshots), "trade_rows_processed": total_trade_rows,
                      "trade_rows_returned": len(trades), "original_rows_modified": False,
                      "duplicates_removed": 0, "book_errors": book_errors, "invalid_rows": invalid_rows,
                      "observation_gaps_over_2s": len(gaps),
                      "reader_resets": sum(int(row.get("reset_count", 0)) for row in streams.values()),
                      "buffered_rows": sum(int(row.get("rows_read", 0)) for row in streams.values())},
            "current_book": {"bids": bids[:20], "asks": asks[:20], "source_ref": current_book["snapshot"] if current_book else None},
            "connectivity": {"last_reported_connected": previous_conn.get("bridge_connected") if previous_conn else None,
                             "false_connection_reports": disconnect_reports,
                             "observed_disconnect_transitions": disconnect_transitions,
                             "observed_reconnection_transitions": reconnection_transitions,
                             "events": connection_states[-100:],
                             "interpretation": "explicit collector_status only; time/sequence gaps are not connection-loss proof"},
            "sequence_diagnostics": {"per_event_stream_and_session": sequence_summary,
                                     "interpretation": "collector_seq spans other assets/event types; jumps within one asset/event stream are diagnostic and do not prove loss"},
            "recovery_history": {"events": recovery_events[-100:], "records_observed": len(recovery_events),
                                 "interpretation": "only logged recovery_result rows; unavailable periods are not reconstructed"},
            "book_model": {"observed": "MBP", "mbo": {
                          "available": CURRENT_MBO_CAPABILITY.available,
                          "status": "adapter_contract_prepared_no_order_lifecycle_feed_proven",
                          "reason": CURRENT_MBO_CAPABILITY.reason,
                          "required_fields": ["order_id", "action", "side", "price", "size", "source_time", "receive_time"]}},
            "last_price": latest_price, "metrics": metrics,
            "metric_units": {"price": "raw MT5 price value", "volume": "MT5 volume_real when positive, otherwise MT5 integer volume",
                             "volume_delta": "same unit as selected MT5 tick volume", "ofi_snapshot_proxy": "same unit as displayed book volume",
                             "spread": "raw MT5 price unit", "imbalance": "dimensionless"},
            "snapshots": snapshots, "trades": trades, "gaps": gaps[-100:], "formulas": FORMULAS,
            "limitations": LIMITATIONS,
            "performance": {"analysis_duration_ms": round((time.perf_counter_ns() - started) / 1_000_000, 3),
                            "process_cpu_ms": round((time.process_time_ns() - cpu_started) / 1_000_000, 3),
                            "bytes_read": sum(source["bytes_read"] for source in streams.values()),
                            "source_partition_bytes": sum(source.get("file_bytes", 0) for source in streams.values()),
                            "peak_rss_kib": _rss_kib()},
        }
        if inputs:
            self._persist(symbol, day, result)
        return result

    def _persist(self, symbol: str, day: str, result: dict) -> None:
        # Atomic checkpoint stores only a recoverable latest state and bounded
        # indicator summary. Original market rows remain in their source JSONL.
        checkpoint = {"schema_version": VERSION, "symbol": symbol, "date_utc": day,
                      "generated_at_utc": result["generated_at_utc"], "latest_state": result["current_book"],
                      "last_price": result["last_price"], "metrics": result["metrics"],
                      "source_clock": result["source_clock"], "input": result["input"]}
        atomic_json(self._state_path(symbol, day), checkpoint)

    def recovered_checkpoint(self, symbol: str, day: str) -> dict | None:
        path = self._state_path(symbol, day)
        try:
            saved = json.loads(path.read_text(encoding="utf-8"))
            if saved.get("schema_version") != VERSION:
                return None
            return {**saved, "status": "last_checkpoint_restored_stale", "read_only": True,
                    "limitations": LIMITATIONS}
        except (OSError, json.JSONDecodeError, AttributeError):
            return None


def _rss_kib() -> int | None:
    try:
        import resource
        return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    except (ImportError, OSError, ValueError):
        return None
