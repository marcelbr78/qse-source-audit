"""Read-only status bridge from the existing QSE live engines to an MT5 chart.

This module serializes decisions already produced by PaperRuntime. It contains
no strategy, risk, broker, or order logic.
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
import os
from pathlib import Path
import re
import tempfile
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_COMMON_FILES = (ROOT / "runtime" / "wineprefix-11.23" / "drive_c" / "users"
    / "testeia" / "AppData" / "Roaming" / "MetaQuotes" / "Terminal" / "Common" / "Files")
FEATURES = (
    "midprice", "spread_relative", "book_imbalance_l1", "signed_trade_imbalance_1000ms",
    "microprice_deviation_ticks", "absorption_proxy", "liquidity_exhaustion_proxy",
    "realized_volatility_1000ms", "cumulative_volume_delta",
)


def _safe_text(value: Any, limit: int = 180) -> str:
    text = str(value or "").replace(";", ",").replace("\r", " ").replace("\n", " ")
    return text[:limit]


def build_live_record(symbol: str, *, event: dict | None, vector: dict | None,
                      response: dict | None, quality_eligible: bool,
                      intelligence: dict | None = None,
                      blocker: str | None = None, generated_utc_ns: int | None = None) -> dict:
    """Select one aggregate state and sanitize it for a local chart display."""
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,40}", symbol):
        raise ValueError("invalid_chart_symbol")
    event = event if isinstance(event, dict) else {}
    response = response if isinstance(response, dict) else {}
    signals = response.get("signals", [])
    signals = signals if isinstance(signals, list) else []
    active = [item for item in signals if isinstance(item, dict) and item.get("state") in {"BUY", "SELL"}]
    sides = {item["state"] for item in active}
    selected = active[0] if len(sides) == 1 and active else None
    if not quality_eligible:
        state = "INVALID"
        reason = blocker or "feed_quality_or_independent_completeness_unvalidated"
        strategy = ""
        signal_id = ""
    elif len(sides) > 1:
        state, reason, strategy, signal_id = "HOLD", "conflicting_strategy_directions", "", ""
    elif selected:
        state = selected["state"]
        reason = selected.get("reason") or "experimental_signal"
        strategy = selected.get("strategy_id") or "unknown"
        signal_id = selected.get("signal_id") or ""
    else:
        state = response.get("status") if response.get("status") in {"HOLD", "INVALID"} else "HOLD"
        reason = (response.get("quality_blockers") or [None])[0] or "no_experimental_entry_condition_met"
        strategy = ""
        signal_id = ""

    receive_ns = None
    if isinstance(vector, dict):
        receive_ns = vector.get("receive_utc_ns")
    if type(receive_ns) is not int:
        receive_ns = event.get("bridge_received_utc_ns")
    source_msc = vector.get("source_time_msc_raw") if isinstance(vector, dict) else event.get("source_time_msc")
    reference_price = selected.get("reference_price_observed") if selected else None
    feature_values: dict[str, float | None] = {}
    features = vector.get("features", {}) if isinstance(vector, dict) else {}
    for name in FEATURES:
        item = features.get(name) if isinstance(features, dict) else None
        value = item.get("value") if isinstance(item, dict) and item.get("valid") else None
        if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value)):
            feature_values[name] = float(value)
        else:
            feature_values[name] = None
    if reference_price is None:
        reference_price = feature_values.get("midprice")
    if not isinstance(reference_price, (int, float)) or not math.isfinite(float(reference_price)):
        raw = event.get("last")
        reference_price = float(raw) if isinstance(raw, (int, float)) and math.isfinite(float(raw)) else None

    intelligence = intelligence if isinstance(intelligence, dict) else {}
    regime = intelligence.get("regime", {})
    regime_label = regime.get("label", "insufficient_data") if isinstance(regime, dict) else "insufficient_data"
    scores = intelligence.get("heuristic_scores", {})
    scores = scores if isinstance(scores, dict) else {}
    def score_value(name: str) -> float | None:
        item = scores.get(name)
        value = item.get("value") if isinstance(item, dict) and item.get("valid") is not False else None
        return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value)) else None
    dq = intelligence.get("data_quality", {})
    dq_score = dq.get("score") if isinstance(dq, dict) else None
    if not isinstance(dq_score, (int, float)) or not math.isfinite(float(dq_score)):
        dq_score = None

    identity = {"symbol": symbol, "receive_ns": receive_ns, "source_msc": source_msc,
        "state": state, "strategy": strategy, "reason": reason}
    if not signal_id:
        signal_id = hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:24]
    quality = vector.get("quality", {}) if isinstance(vector, dict) else {}
    return {
        "schema": "QSE_CHART_LIVE_V2", "symbol": symbol,
        "generated_utc_ns": generated_utc_ns,
        "event_receive_utc_ns": receive_ns if type(receive_ns) is int else None,
        "source_time_msc_raw": source_msc if type(source_msc) is int else None,
        "state": state, "strategy_id": _safe_text(strategy, 80),
        "reference_price_observed": float(reference_price) if reference_price is not None else None,
        "reason": _safe_text(reason), "signal_id": _safe_text(signal_id, 48),
        "heuristic_score": (selected.get("heuristic_score") if selected and
            isinstance(selected.get("heuristic_score"), (int, float)) else None),
        "horizon_seconds": (selected.get("horizon_seconds") if selected else None),
        "calibrated_probability": None,
        "feature_quality": _safe_text(quality.get("status", "unavailable"), 40),
        "feed_completeness": _safe_text(quality.get("market_feed_completeness", "unvalidated"), 40),
        "regime": _safe_text(regime_label, 50),
        "buy_pressure": score_value("buy_pressure"),
        "sell_pressure": score_value("sell_pressure"),
        "institutional_activity_proxy": score_value("institutional_activity"),
        "data_quality_score": float(dq_score) if dq_score is not None else None,
        "features": feature_values, "mode": "LIVE_OBSERVATION",
        "orders_enabled": False, "probability_calibrated": False,
    }


def write_live_record(common_files: Path, record: dict) -> dict:
    """Atomically replace the one-row Common/Files status read by the indicator."""
    symbol = record.get("symbol")
    if not isinstance(symbol, str) or not re.fullmatch(r"[A-Za-z0-9._-]{1,40}", symbol):
        raise ValueError("invalid_chart_symbol")
    if record.get("schema") != "QSE_CHART_LIVE_V2" or record.get("orders_enabled") is not False:
        raise ValueError("unsafe_chart_record")
    common_files = Path(common_files)
    if common_files.is_symlink():
        raise ValueError("chart_directory_symlink_rejected")
    common_files.mkdir(parents=True, exist_ok=True)
    target = common_files / f"QSEChartLive_{symbol}.csv"
    if target.is_symlink():
        raise ValueError("chart_target_symlink_rejected")
    # Keep the wire marker identical to the MQL consumer's version check.
    # The leading '#' is part of the file protocol, not a CSV comment.
    fields = ["#" + record["schema"], symbol, record.get("generated_utc_ns") or "",
        record.get("event_receive_utc_ns") or "", record["state"], record["strategy_id"],
        "" if record.get("reference_price_observed") is None else format(record["reference_price_observed"], ".10g"),
        record["reason"], record["signal_id"], record["feature_quality"],
        record["feed_completeness"], record["mode"], "0",
        "" if record.get("heuristic_score") is None else format(record["heuristic_score"], ".10g"),
        "" if record.get("horizon_seconds") is None else str(record["horizon_seconds"]), "",
        record["regime"],
        "" if record.get("buy_pressure") is None else format(record["buy_pressure"], ".10g"),
        "" if record.get("sell_pressure") is None else format(record["sell_pressure"], ".10g"),
        "" if record.get("institutional_activity_proxy") is None else format(record["institutional_activity_proxy"], ".10g"),
        "" if record.get("data_quality_score") is None else format(record["data_quality_score"], ".10g")]
    fields.extend("" if record["features"].get(name) is None else format(record["features"][name], ".10g")
                  for name in FEATURES)
    fd, name = tempfile.mkstemp(prefix=".qse-live-", suffix=".tmp", dir=common_files)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="ascii", newline="") as stream:
            csv.writer(stream, delimiter=";", lineterminator="\r\n").writerow(fields)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, target)
        os.chmod(target, 0o600)
    finally:
        Path(name).unlink(missing_ok=True)
    raw = target.read_bytes()
    return {"path": target, "size_bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
