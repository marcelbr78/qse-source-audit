"""Resource-bounded local paper observer over the existing append-only JSONL feed."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import tempfile
import threading
import time
import traceback

from auditor.quant_intelligence import QuantitativeIntelligenceEngine
from auditor.quant_microstructure import MicrostructureConfig, MicrostructureFeatureEngine
from auditor.risk_paper import PaperTradingEngine, RiskConfig, RiskManager
from auditor.strategy_engine import StrategyConfig, StrategyEngine, build_strategy_response
from auditor.strategy_profile import load_strategy_profile
from auditor.instrument_specs import instrument_spec, SPEC_VERSION
from auditor.mt5_chart_live import DEFAULT_COMMON_FILES, build_live_record, write_live_record
from engine_interfaces import normalize_market_event

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
PRIVATE = ROOT / "runtime" / "web_private"
QUALITY = PRIVATE / "real_time_quality" / "latest.json"
STATE = PRIVATE / "paper_trading"
STRATEGY_PROFILES = STATE / "strategy_profiles.json"
STOP = threading.Event()
SYMBOLS = ("WINZ26", "INDZ26", "WDOF27", "DOLF27")
KINDS = ("book_snapshot", "tick")
MAX_ROWS_PER_STREAM_PER_CYCLE = 256
MAX_LINE_BYTES = 1_048_576
POLL_SECONDS = 0.5


def utc_partition_date(now: datetime | None = None) -> str:
    """Return the UTC date used by the bridge's JSONL partition paths."""
    value = datetime.now(timezone.utc) if now is None else now
    if value.tzinfo is None:
        raise ValueError("partition_clock_must_be_timezone_aware")
    return value.astimezone(timezone.utc).date().isoformat()


def _atomic_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path.parent, 0o700)
    fd, name = tempfile.mkstemp(prefix="."+path.name+"-", suffix=".tmp", dir=path.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(payload, stream, ensure_ascii=False, sort_keys=True, allow_nan=False)
            stream.write("\n"); stream.flush(); os.fsync(stream.fileno())
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


def _load_json(path: Path, default: dict) -> dict:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else default.copy()
    except (OSError, ValueError):
        return default.copy()


class JsonlTail:
    """Reads only complete appended lines and never alters active collector files."""
    def __init__(self, offsets: dict[str, int]):
        self.offsets = offsets
        self.initialized: set[str] = set(offsets)
        self.startup_baseline = True

    def read(self, path: Path, max_rows: int) -> list[tuple[dict, int]]:
        key = str(path)
        try:
            size = path.stat().st_size
        except FileNotFoundError:
            return []
        if key not in self.initialized:
            # Existing files at process start are baselined at EOF. A new
            # partition appearing later starts at byte zero so its first live
            # events are not silently skipped.
            self.offsets[key] = size if self.startup_baseline else 0
            self.initialized.add(key)
            if self.offsets[key] == size:
                return []
        offset = self.offsets.get(key, 0)
        if size < offset:
            # File replacement/truncation is an explicit integrity fault.
            self.offsets[key] = size
            raise ValueError("source_file_shrank")
        rows: list[tuple[dict, int]] = []
        with path.open("rb") as stream:
            stream.seek(offset)
            while len(rows) < max_rows:
                start = stream.tell()
                line = stream.readline(MAX_LINE_BYTES+1)
                if not line:
                    break
                if len(line) > MAX_LINE_BYTES:
                    raise ValueError("source_line_limit_exceeded")
                if not line.endswith(b"\n"):
                    stream.seek(start)
                    break
                try:
                    row = json.loads(line)
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise ValueError("source_jsonl_corrupt") from exc
                if not isinstance(row, dict):
                    raise ValueError("source_jsonl_row_not_object")
                rows.append((row, stream.tell()))
        return rows


class PaperRuntime:
    def __init__(self):
        self.stop = STOP
        self.checkpoint_path = STATE / "runtime_checkpoint.json"
        checkpoint = _load_json(self.checkpoint_path, {"schema_version": 1, "offsets": {}})
        self.offsets: dict[str, int] = {str(k): int(v) for k,v in checkpoint.get("offsets", {}).items()
            if isinstance(k, str) and type(v) is int and v >= 0}
        self.tail = JsonlTail(self.offsets)
        today = utc_partition_date()
        for symbol in SYMBOLS:
            for kind in KINDS:
                path = DATA / f"event_type={kind}" / f"asset={symbol}" / f"date={today}" / "events.jsonl"
                if str(path) not in self.offsets and path.is_file():
                    self.offsets[str(path)] = path.stat().st_size
                    self.tail.initialized.add(str(path))
        # From this point, newly created date partitions are tailed from byte 0;
        # existing partitions resume their saved offset or startup EOF baseline.
        self.tail.startup_baseline = False
        self.chart_common_files = Path(os.environ.get("QSE_MT5_COMMON_FILES", str(DEFAULT_COMMON_FILES)))
        self.chart_last_write_ns: dict[str, int] = {}
        self.chart_last_state: dict[str, tuple[str, str]] = {}
        self.engines: dict[str, tuple[MicrostructureFeatureEngine, QuantitativeIntelligenceEngine, StrategyEngine, PaperTradingEngine]] = {}
        self.strategy_profiles: dict[str, dict] = {}
        self.strategy_profile_signature: tuple[int, int] | None = None
        self.strategy_profiles_loaded = False
        self.counts = _load_json(STATE / "runtime_status.json", {"schema_version": 1, "events_read": 0,
            "events_processed": 0, "blocked_quality_events": 0, "invalid_signals": 0,
            "errors": 0, "last_error": None, "last_event_utc": None})
        self.counts.update({"runtime_status": "starting", "mode": "PAPER_OBSERVE_ONLY",
            "orders_enabled": False, "live_trading_enabled": False,
            "resource_policy": "systemd CPUQuota/MemoryMax; bounded per-stream read"})

    def _quality(self) -> dict:
        quality = _load_json(QUALITY, {})
        age = None
        try:
            stamp = datetime.fromisoformat(quality["generated_at_utc"])
            if stamp.tzinfo is None: raise ValueError("naive_quality_timestamp")
            age = (datetime.now(timezone.utc)-stamp.astimezone(timezone.utc)).total_seconds()
        except (KeyError, ValueError, TypeError):
            pass
        quality["snapshot_stale"] = age is None or age > 120 or age < -5
        quality["snapshot_age_seconds"] = age
        # Feed completeness remains unvalidated until an independent source is
        # available; the operator may not toggle this from the Paper UI.
        quality.setdefault("market_feed_completeness", "unvalidated")
        return quality

    def _refresh_strategy_profiles(self) -> None:
        """Apply the private site's per-symbol profile to the same live engine."""
        try:
            stat = STRATEGY_PROFILES.stat()
            signature = (stat.st_mtime_ns, stat.st_size)
        except FileNotFoundError:
            signature = None
        if self.strategy_profiles_loaded and signature == self.strategy_profile_signature:
            return
        for symbol in SYMBOLS:
            profile = load_strategy_profile(STRATEGY_PROFILES, symbol)
            previous = self.strategy_profiles.get(symbol)
            self.strategy_profiles[symbol] = profile
            if previous != profile and symbol in self.engines:
                micro, intelligence, _, paper = self.engines[symbol]
                self.engines[symbol] = (micro, intelligence,
                    StrategyEngine(StrategyConfig(**profile)), paper)
        self.strategy_profile_signature = signature
        self.strategy_profiles_loaded = True
        self.counts["active_strategy_profiles"] = {
            symbol: profile for symbol, profile in self.strategy_profiles.items()}

    def _engine(self, symbol: str):
        self._refresh_strategy_profiles()
        if symbol not in self.engines:
            spec = instrument_spec(symbol)
            micro = MicrostructureFeatureEngine(MicrostructureConfig(symbol=symbol, mode="LIVE", tick_size=spec.tick_size))
            intelligence = QuantitativeIntelligenceEngine()
            strategy = StrategyEngine(StrategyConfig(**self.strategy_profiles[symbol]))
            paper = PaperTradingEngine(symbol=symbol, state_path=STATE / f"{symbol}.json",
                risk=RiskManager(RiskConfig()), quantity=1, tick_size=spec.tick_size,
                stop_ticks=2.0, target_ticks=3.0, max_slippage_ticks=3,
                point_value=spec.point_value_brl, cost_model_configured=False)
            self.engines[symbol] = (micro, intelligence, strategy, paper)
        return self.engines[symbol]

    def _publish_chart(self, symbol: str, record: dict, *, force: bool = False) -> None:
        """Publish the existing engine state to MT5, rate-limited and read-only."""
        now = time.monotonic_ns()
        state_key = (str(record.get("state")), str(record.get("signal_id")))
        changed_direction = state_key[0] != self.chart_last_state.get(symbol, ("", ""))[0]
        if not force and not changed_direction and now-self.chart_last_write_ns.get(symbol, 0) < 1_000_000_000:
            return
        result = write_live_record(self.chart_common_files, record)
        self.chart_last_write_ns[symbol] = now
        self.chart_last_state[symbol] = state_key
        self.counts["chart_statuses_written"] = int(self.counts.get("chart_statuses_written", 0))+1
        self.counts["chart_last_sha256"] = result["sha256"]

    def step(self) -> None:
        self._refresh_strategy_profiles()
        today = utc_partition_date()
        found: list[tuple[dict, str, int]] = []
        for symbol in SYMBOLS:
            for kind in KINDS:
                path = DATA / f"event_type={kind}" / f"asset={symbol}" / f"date={today}" / "events.jsonl"
                for row, next_offset in self.tail.read(path, MAX_ROWS_PER_STREAM_PER_CYCLE):
                    found.append((row, str(path), next_offset))
        self.tail.startup_baseline = False
        found.sort(key=lambda item: (item[0].get("bridge_received_utc_ns", 0),
            item[0].get("collector_seq", 0), item[0].get("event_type", "")))
        quality = self._quality()
        dirty_engines: set[str] = set()
        chart_updates: dict[str, dict] = {}
        collector_quality = quality.get("collector", {})
        quality_ok = (quality.get("status") == "collecting" and quality.get("snapshot_stale") is False
            and collector_quality.get("terminal_connected") is True
            and collector_quality.get("heartbeat_fresh") is True
            and not collector_quality.get("bridge_send_errors", 0)
            and not collector_quality.get("discarded_events", 0)
            and quality.get("market_feed_completeness") == "validated")
        for row, path, next_offset in found:
            symbol = row.get("symbol")
            if symbol not in SYMBOLS:
                continue
            micro, intelligence, strategy, paper = self._engine(symbol)
            event = normalize_market_event(row, origin="live")
            self.counts["events_read"] = int(self.counts.get("events_read",0))+1
            self.counts["last_event_utc"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
            vector = micro.on_event(event)
            if vector is None:
                self.offsets[path] = next_offset
                continue
            # The current LIVE strategy quality contract independently requires
            # an eligible feed. This consumer starts at the current append-only
            # tail; the rolling feature engine supplies warm-up/coverage gates.
            # `input_complete` means the local observed prefix has not been
            # truncated by this consumer, not that the exchange feed is complete.
            intelligence_result = intelligence.observe(vector, event=row, now_ns=time.time_ns(),
                input_complete=True, source_truncated=False)
            response = build_strategy_response(vector, intelligence_result, now_ns=time.time_ns(), engine=strategy)
            self.counts["events_processed"] = int(self.counts.get("events_processed",0))+1
            self.counts["invalid_signals"] = int(self.counts.get("invalid_signals",0)) + sum(
                1 for item in response.get("signals",[]) if item.get("state") == "INVALID")
            actionable = [item for item in response.get("signals",[]) if item.get("state") in {"BUY", "SELL"}]
            if quality_ok:
                signal = actionable[0] if len({item["state"] for item in actionable}) == 1 and actionable else None
                paper.process(event,signal,quality,now_ns=time.time_ns(),persist=False)
                dirty_engines.add(symbol)
            else:
                self.counts["blocked_quality_events"] = int(self.counts.get("blocked_quality_events",0))+1
                self.counts["last_blocker"] = "feed_quality_or_independent_completeness_unvalidated"
            if response.get("quality_blockers"):
                self.counts["last_blocker"] = ";".join(response["quality_blockers"])
            chart_updates[symbol] = build_live_record(symbol, event=row, vector=vector,
                response=response, intelligence=intelligence_result, quality_eligible=quality_ok,
                blocker=None if quality_ok else "feed_quality_or_independent_completeness_unvalidated",
                generated_utc_ns=time.time_ns())
            self.offsets[path] = next_offset
        for symbol, record in chart_updates.items():
            latest = self.counts.setdefault("latest_chart_states", {})
            latest[symbol] = {key: record.get(key) for key in (
                "state", "strategy_id", "reference_price_observed", "reason", "signal_id",
                "feature_quality", "feed_completeness", "mode", "generated_utc_ns")}
            latest[symbol]["strategy_parameters"] = self.strategy_profiles.get(symbol, {})
            try:
                self._publish_chart(symbol, record)
            except (OSError, ValueError) as exc:
                self.counts["chart_publish_errors"] = int(self.counts.get("chart_publish_errors", 0))+1
                self.counts["chart_last_error"] = type(exc).__name__
        # Persist engine state before input cursors. A crash in between replays
        # at most the last batch; the paper engine's key ring makes that safe.
        for symbol in dirty_engines:
            self.engines[symbol][3].save()
        _atomic_json(self.checkpoint_path, {"schema_version":1,"offsets":self.offsets,
            "generated_at_utc":datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "read_only":True,"orders_enabled":False})
        self.counts.update({"runtime_status":"observing" if not quality_ok else "processing",
            "quality_eligible":quality_ok,"orders_enabled":False,"live_trading_enabled":False,
            "instrument_spec_version":SPEC_VERSION,
            "last_cycle_utc":datetime.now(timezone.utc).isoformat(timespec="milliseconds")})
        _atomic_json(STATE / "runtime_status.json", self.counts)

    def run(self) -> None:
        STATE.mkdir(parents=True,exist_ok=True,mode=0o700)
        for symbol in SYMBOLS:
            try:
                record = build_live_record(symbol, event=None, vector=None, response=None,
                    quality_eligible=False, blocker="waiting_for_market_event",
                    generated_utc_ns=time.time_ns())
                self.counts.setdefault("latest_chart_states", {})[symbol] = {
                    key: record.get(key) for key in ("state", "strategy_id", "reference_price_observed",
                        "reason", "signal_id", "feature_quality", "feed_completeness", "mode", "generated_utc_ns")}
                self.counts["latest_chart_states"][symbol]["strategy_parameters"] = load_strategy_profile(STRATEGY_PROFILES, symbol)
                self._publish_chart(symbol, record, force=True)
            except (OSError, ValueError) as exc:
                self.counts["chart_publish_errors"] = int(self.counts.get("chart_publish_errors", 0))+1
                self.counts["chart_last_error"] = type(exc).__name__
        while not self.stop.is_set():
            try:
                self.step()
            except Exception as exc:
                self.counts["errors"] = int(self.counts.get("errors",0))+1
                self.counts["last_error"] = type(exc).__name__
                self.counts["runtime_status"] = "degraded"
                _atomic_json(STATE / "runtime_status.json", self.counts)
            self.stop.wait(POLL_SECONDS)


def main() -> None:
    signal.signal(signal.SIGTERM, lambda *_: STOP.set())
    signal.signal(signal.SIGINT, lambda *_: STOP.set())
    PaperRuntime().run()


if __name__ == "__main__":
    main()
