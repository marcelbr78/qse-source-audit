#!/usr/bin/env python3
"""Read-only local web platform and sanitized technical audit portal."""
from __future__ import annotations

import argparse
import base64
import binascii
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import html
import io
import inspect
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import threading
import time
from urllib.parse import parse_qs, quote, urlparse
import zipfile
from zoneinfo import ZoneInfo

from websockets.asyncio.server import serve
import asyncio
import urllib.request

from auditor.b3_market_data_auditor import TARGETS, build_audit
from auditor.backtesting import BacktestConfig, run_replay_backtest, persist_run
from auditor.liquidity_engine import LiquidityEngine, SYMBOL_RE as LIQUIDITY_SYMBOL_RE
from auditor.market_replay_engine import MarketReplayEngine
from auditor.mt5_chart_overlay import export_run as export_backtest_chart_overlay
from auditor.quant_microstructure import MicrostructureConfig, MicrostructureFeatureEngine, feature_catalog
from auditor.quant_intelligence import QuantitativeIntelligenceEngine
from auditor.strategy_engine import StrategyConfig, StrategyEngine, build_strategy_response
from auditor.strategy_profile import load_strategy_profile, save_strategy_profile
from auditor.risk_paper import PaperTradingEngine, RiskConfig, RiskManager
from auditor.instrument_specs import instrument_spec, SPEC_VERSION
from engine_interfaces import normalize_market_event

ROOT = Path(__file__).resolve().parents[1]
STATIC = ROOT / "web" / "static"
DATA_DIR = ROOT / "data"
REPORTS = ROOT / "reports"
UPLOAD_DIR = ROOT / "runtime" / "web_uploads"
PRIVATE_DIR = ROOT / "runtime" / "web_private"
MANUAL_DIR = PRIVATE_DIR / "manual"
MANUAL_ASSETS = {
    "overview.png", "quality.png", "market.png", "heatmap.png",
    "microstructure.png", "intelligence.png", "strategy.png",
    "backtest.png", "paper.png", "future.png",
}
PROMPT_LOG = PRIVATE_DIR / "development_prompts.jsonl"
QUALITY_SNAPSHOT = PRIVATE_DIR / "real_time_quality" / "latest.json"
QUALITY_MAX_BYTES = 2 * 1024 * 1024
QUALITY_STALE_SECONDS = 120
APP_VERSION = "0.1.1"
PANEL_BASE = "/qse-panel"
PANEL_PASSWORD_FILE = Path("/home/testeia/.config/qse-plotfix-admin-password")
PUBLIC_GET_APIS = {
    "/api/status", "/api/quality/live", "/api/assets", "/api/liquidity/assets",
    "/api/latency", "/api/historical/status", "/api/instrument/spec",
    "/api/strategy/catalog", "/api/strategy/profile", "/api/strategy/live",
    "/api/microstructure/catalog", "/api/microstructure/live",
    "/api/intelligence/catalog", "/api/intelligence/live",
    "/api/backtest/catalog", "/api/backtest/jobs/status", "/api/backtest/result", "/api/replay/catalog", "/api/replay/prepared", "/api/replay/jobs/status", "/api/paper/status", "/api/b3-audit",
}
PANEL_VIEWS = {
    "dashboard": "dashboard", "quality": "quality", "market": "market", "b3": "b3",
    "heatmap": "heatmap", "microstructure": "microstructure", "intelligence": "intelligence",
    "strategy": "strategy", "backtest": "backtest", "paper": "paper",
    "reports": "reports", "ai": "ai", "future": "future",
    "indicators": "microstructure",
    "chart": "market", "bookmap": "heatmap", "settings": "strategy",
    "signals": "strategy", "replay": "heatmap",
    "paper-trading": "paper", "diagnostics": "quality", "algorithms": "intelligence",
    "architecture": "reports", "audit": "b3", "tests": "reports", "tasks": "ai",
}
MAX_BODY = 128 * 1024 * 1024
MAX_QUERY_SCAN = 20_000
EVENT_KIND_RE = re.compile(r"^[A-Za-z0-9_.-]{1,80}$")
SYMBOL_RE = re.compile(r"^[A-Za-z0-9_.@$-]{1,32}$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
PORTAL_DOCS = {
    "architecture": ROOT / "ARCHITECTURE.md",
    "market-data": ROOT / "MARKET_DATA_AUDIT.md",
    "latency": ROOT / "LATENCY_REPORT.md",
    "limitations": ROOT / "DATA_LIMITATIONS.md",
    "next-steps": ROOT / "NEXT_STEPS.md",
    "deep-copyticksrange": REPORTS / "DEEP_COPYTICKSRANGE_AUDIT_WINZ26_2026-12-08.md",
}
REPORT_ALLOWLIST = {
    "b3-market-data-audit-2026-12-08.json",
    "DEEP_COPYTICKSRANGE_AUDIT_WINZ26_2026-12-08.md",
    "B3_Market_Data_Audit_2026-12-08.pdf",
}
EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="b3-import")
REPLAY_EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="market-replay")
BACKTEST_EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="quant-backtest")
JOBS: dict[str, dict] = {}
JOBS_LOCK = threading.Lock()
REPLAY_JOBS: dict[str, dict] = {}
REPLAY_JOBS_LOCK = threading.Lock()
BACKTEST_JOBS: dict[str, dict] = {}
BACKTEST_JOBS_LOCK = threading.Lock()
STATUS_URL = "http://127.0.0.1:18767/api/status"
B3_URL = "http://127.0.0.1:18767/api/b3-audit"
WS_PORT = 18770
HTTP_PORT = 18769
LIQUIDITY_ENGINE: LiquidityEngine | None = None
REPLAY_ENGINE: MarketReplayEngine | None = None
GPU_CACHE: tuple[float, dict] | None = None
GPU_LOCK = threading.Lock()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _valid_panel_auth(value: str | None) -> bool:
    if not value or len(value) > 512 or not value.startswith("Basic "):
        return False
    try:
        userpass = base64.b64decode(value[6:], validate=True).decode("utf-8")
        username, password = userpass.split(":", 1)
        expected = PANEL_PASSWORD_FILE.read_text(encoding="ascii").strip()
        return secrets.compare_digest(username, "qseadmin") and secrets.compare_digest(password, expected)
    except (ValueError, UnicodeError, binascii.Error, OSError):
        return False


def _plotfix_handshake() -> dict:
    path = PRIVATE_DIR / "plotfix_handshake.json"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        payload = {"identifier": secrets.token_hex(16), "created_at_utc": utc_now(),
                   "origin": "QSE original Python service", "route": "/qse-panel/audit/handshake.json"}
        path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(payload, stream, ensure_ascii=False)
    payload["publication_id"] = payload["identifier"]
    payload["version"] = APP_VERSION
    payload["commit"] = _git_info()["commit"]
    return payload


def _access_test_html() -> bytes:
    handshake = _plotfix_handshake()
    return ("<!doctype html><html lang=\"pt-BR\"><head><meta charset=\"utf-8\">"
            "<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">"
            "<title>QSE access test</title></head><body><main><h1>Quant Scalping Engine V1</h1>"
            "<p>Teste de acesso público ao backend original.</p>"
            f"<p>Identificador: <code>{html.escape(handshake['publication_id'])}</code></p>"
            f"<p>Timestamp UTC: <time>{html.escape(utc_now())}</time></p>"
            f"<p>Versão executada: <code>{html.escape(APP_VERSION)}</code></p>"
            f"<p>Commit: <code>{html.escape(str(handshake['commit']))}</code></p>"
            "</main></body></html>").encode("utf-8")


def _panel_safe_data(slug: str) -> dict:
    """Only operational metadata and code-owned technical descriptions are public."""
    status = status_snapshot()
    quality = quality_snapshot()
    try:
        commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True,
                                text=True, timeout=2, check=True).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        commit = "unavailable"
    data = {"generated_at_utc": utc_now(), "version": APP_VERSION, "commit": commit,
            "collector": status.get("status", "unknown"),
            "quality": quality.get("status", "unknown"),
            "quality_snapshot_stale": quality.get("snapshot_stale", True),
            "orders_enabled": False, "backend": "QSE web.app on original storage",
            "data_policy": "Market prices, book levels, account details and raw events require authentication.",
            "module": slug}
    data["source_sha256"] = {name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest()
                             for name in ("web/app.py", "web/static/index.html", "web/static/app.js")}
    local_api = f"http://127.0.0.1:{HTTP_PORT}/api/"
    def live_api(path: str, timeout: float = 4.0) -> dict:
        try:
            return _json_request(local_api + path, timeout=timeout)
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            return {"status": "unavailable", "reason": type(exc).__name__}
    if slug in {"dashboard", "diagnostics", "quality", "signals", "bookmap", "heatmap", "chart", "market", "paper-trading", "paper"}:
        data["pipeline"] = {
            "bridge": status.get("status", "unknown"),
            "events_per_second": status.get("events_per_second"),
            "ticks_per_second": status.get("ticks_per_second"),
            "book_updates_per_second": status.get("book_updates_per_second"),
            "queue_depth": status.get("queue_depth"),
            "quality": quality.get("status", "unknown"),
        }
    if slug in {"dashboard", "diagnostics", "quality", "bookmap", "heatmap", "chart", "market", "signals", "audit", "b3"}:
        data["feed_diagnostics"] = _public_quality(quality)
    if slug in {"paper-trading", "paper", "strategy", "settings", "signals", "audit", "b3"}:
        data["paper_runtime"] = _public_paper(live_api("paper/status"))
    if slug in {"strategy", "settings", "signals", "audit", "b3"}:
        symbols = liquidity_symbols()
        data["strategy_live"] = {
            symbol: _public_api_projection("/api/strategy/live",
                live_api("strategy/live?symbol=" + quote(symbol) + "&limit=500", timeout=8))
            for symbol in symbols[:4]}
    if slug in {"strategy", "settings", "signals", "algorithms", "indicators", "intelligence", "microstructure"}:
        symbols = liquidity_symbols()
        data["effective_strategy_parameters"] = {
            symbol: load_strategy_profile(PRIVATE_DIR / "paper_trading" / "strategy_profiles.json", symbol)
            for symbol in symbols}
        data["strategy_defaults"] = asdict(StrategyConfig())
        data["parameter_source"] = "validated saved strategy profiles or StrategyConfig defaults for current collector symbols"
        data["strategy_catalog"] = StrategyEngine().catalog()
        data["source_references"] = ["auditor/strategy_engine.py", "auditor/strategy_profile.py",
                                     "auditor/quant_microstructure.py"]
        if slug in {"algorithms", "indicators", "intelligence", "microstructure"}:
            data["feature_formulas"] = feature_catalog()
            data["authorized_code_excerpt"] = inspect.getsource(StrategyConfig)[:4000]
            data["live_indicator_state"] = {
                symbol: _public_api_projection("/api/microstructure/live",
                    live_api("microstructure/live?symbol=" + quote(symbol) + "&limit=1200", timeout=8))
                for symbol in symbols[:4]}
    if slug in {"backtest", "replay", "paper-trading", "paper", "heatmap", "bookmap"}:
        data["source_references"] = ["auditor/backtesting.py", "auditor/market_replay_engine.py",
                                     "auditor/paper_runtime.py"]
        data["execution"] = "simulation only; live order route unavailable"
        data["backtest_catalog"] = live_api("backtest/catalog")
        data["replay_storage"] = quality.get("replay", {})
    if slug in {"audit", "b3", "architecture", "reports", "tests", "tasks", "ai", "future"}:
        data["source_references"] = ["web/app.py", "auditor/strategy_engine.py",
                                     "auditor/backtesting.py", "auditor/paper_runtime.py"]
        if slug == "tests":
            data["last_recorded_test_result"] = _test_info()
            validation = REPORTS / "plotfix_migration_validation.json"
            if validation.exists():
                data["plotfix_route_validation"] = json.loads(validation.read_text(encoding="utf-8"))
        if slug in {"tasks", "ai"}:
            from web.collaboration import latest_task_state, public_tasks
            data["latest_task"] = latest_task_state(public_tasks())
        if slug in {"architecture", "reports"}:
            data["architecture"] = "MT5 collector → original bridge → append-only data → QSE web and paper observer → Plotfix proxy"
        if slug in {"audit", "b3"}:
            data["recent_changes"] = _recent_changes()
            data["latest_test_result"] = _test_info()
    return data


def _public_status(snapshot: dict) -> dict:
    allowed = ("status", "uptime_seconds", "events_per_second", "ticks_per_second",
               "recovered_ticks_per_second", "book_updates_per_second", "queue_depth",
               "queue_capacity", "quality_version", "connections_active", "queue_high_water",
               "data_bytes", "observed_at_utc", "market_server_timezone")
    result = {key: snapshot.get(key) for key in allowed}
    result["metrics"] = {key: snapshot.get("metrics", {}).get(key) for key in (
        "connections", "events_received", "events_persisted", "invalid_lines",
        "connections_closed", "queue_high_water", "flush_receipts_written")}
    result["host_cpu_ram"] = {key: snapshot.get("host_cpu_ram", {}).get(key) for key in (
        "cpu_percent_since_last_poll", "load_1m", "ram_total_mb",
        "ram_available_mb", "root_disk_free_gb")}
    result["assets"] = {
        symbol: {"last_event": {"source": (item.get("last_event") or {}).get("source")},
                 "last_book": {"captured_levels": (item.get("last_book") or {}).get("captured_levels")},
                 "market_values_restricted": True}
        for symbol, item in snapshot.get("assets", {}).items()
        if SYMBOL_RE.fullmatch(symbol) and isinstance(item, dict)}
    result["public_projection"] = True
    return result


def _public_quality(snapshot: dict) -> dict:
    allowed_top = ("schema_version", "status", "generated_at_utc", "started_at_utc",
                   "window_seconds", "rate_denominator_seconds", "source_clock", "bridge",
                   "collector", "resources", "sessions", "b3_comparison_status",
                   "input_quality", "replay", "limitations", "snapshot_age_seconds",
                   "snapshot_stale")
    result = {key: snapshot.get(key) for key in allowed_top}
    by_symbol_keys = {
        "ticks_per_second", "trade_flagged_ticks_per_second", "book_snapshots_per_second",
        "book_changes_per_second", "book_callbacks_per_second", "recovery_ticks_per_second",
        "book_unchanged_count", "book_change_unknown_count", "book_errors_count",
        "book_callback_sequence_gaps_inside_window", "repeated_book_callback_sequences",
        "market_book_get_us", "unavailable_tick_count", "unknown_tick_origin_count",
        "live_tick_counts_by_source", "collector_callback_rates",
        "callback_measurement_window_seconds", "book_depth_levels", "source_time_msc",
        "source_time_utc_estimate", "latest_live_tick_source", "last_ea_observed_utc_msc",
        "last_received_utc", "last_processing_mark_utc", "last_persisted_utc",
        "persistence_semantics", "last_observed_on_disk_utc", "bridge_queue_delay_us",
        "collector_processing_us", "bridge_processing_us", "bridge_write_to_flush_us",
        "bridge_persist_duration_us", "bridge_receive_to_flush_us",
        "tick_arrival_interval_us", "window_truncated",
    }
    result["by_symbol"] = {symbol: {k: v for k, v in item.items() if k in by_symbol_keys}
                           for symbol, item in snapshot.get("by_symbol", {}).items()
                           if SYMBOL_RE.fullmatch(symbol) and isinstance(item, dict)}
    result.update({"read_only": True, "private_only": False, "public_projection": True})
    return result


def _public_paper(snapshot: dict) -> dict:
    keys = ("status", "mode", "orders_enabled", "live_trading_enabled", "read_only",
            "blocked_quality_events", "chart_statuses_written", "errors",
            "events_processed", "events_read", "instrument_spec_version",
            "invalid_signals", "last_blocker", "last_cycle_utc", "last_event_utc",
            "quality_eligible", "resource_policy", "runtime_status", "schema_version")
    result = {key: snapshot.get(key) for key in keys}
    result["active_strategy_profiles"] = snapshot.get("active_strategy_profiles", {})
    result["latest_chart_states"] = {
        symbol: {key: item.get(key) for key in ("feature_quality", "feed_completeness",
                  "generated_utc_ns", "mode", "reason", "reference_price_observed",
                  "state", "strategy_id", "strategy_parameters")}
        for symbol, item in snapshot.get("latest_chart_states", {}).items()
        if SYMBOL_RE.fullmatch(symbol) and isinstance(item, dict)}
    result["symbols"] = {symbol: {"status": item.get("status"),
                                   "events_seen": item.get("events_seen"),
                                   "rejected_signals": item.get("rejected_signals"),
                                   "rejection_reasons": item.get("rejection_reasons", {}),
                                   "private_positions_and_trades": True}
                         for symbol, item in snapshot.get("symbols", {}).items()
                         if SYMBOL_RE.fullmatch(symbol) and isinstance(item, dict)}
    result["public_projection"] = True
    return result


def _public_api_projection(path: str, payload: dict) -> dict:
    if path == "/api/status":
        return _public_status(payload)
    if path == "/api/quality/live":
        return _public_quality(payload)
    if path == "/api/paper/status":
        return _public_paper(payload)
    if path == "/api/b3-audit":
        return _public_b3_summary(payload)
    if path == "/api/strategy/live":
        result = {k: payload.get(k) for k in ("engine_version", "status", "mode", "symbol",
                  "reason", "quality_blockers", "probabilities_available", "orders_enabled",
                  "request_diagnostics", "confluence", "economic_expectancy",
                  "future_events_used")}
        result["signals"] = [{k: signal.get(k) for k in ("state", "strategy_id",
            "strategy_version", "symbol", "mode", "entry_conditions",
            "invalidation_conditions", "horizon_seconds", "heuristic_score",
            "heuristic_score_semantics", "calibrated_probability", "data_quality",
            "reason", "parameters", "experimental", "validated", "orders_enabled")}
            for signal in payload.get("signals", []) if isinstance(signal, dict)]
        result["public_projection"] = True
        return result
    if path in {"/api/microstructure/live", "/api/intelligence/live"}:
        result = {k: payload.get(k) for k in ("status", "mode", "symbol", "engine_version",
                  "quality", "data_quality", "request_diagnostics", "source_event_count",
                  "probabilities", "future_events_used") if k in payload}
        safe_units = {"ratio", "log-return", "correlation", "dimensionless proxy",
                      "categorical", "status", "trades/s", "snapshots/s", "trades/event"}
        result["features"] = {}
        for name, feature in payload.get("features", {}).items():
            if not isinstance(feature, dict):
                continue
            unit = feature.get("unit")
            result["features"][name] = {k: feature.get(k) for k in (
                "unit", "data_class", "valid", "quality", "coverage_count", "provenance")}
            if unit in safe_units:
                result["features"][name]["value"] = feature.get("value")
            else:
                result["features"][name].update({"value": None,
                    "validity": "restricted_market_value"})
        statistics = payload.get("statistics", {})
        if isinstance(statistics, dict):
            result["statistics"] = {k: statistics.get(k) for k in (
                "flow_price_correlation", "lagged_flow_price_correlation") if k in statistics}
        result["public_projection"] = True
        return result
    return payload


def _panel_html(slug: str, operational: bool = False) -> bytes:
    view = PANEL_VIEWS[slug]
    page = (STATIC / "index.html").read_text(encoding="utf-8")
    page = page.replace('href="/static/', 'href="/qse-panel/static/').replace('src="/static/', 'src="/qse-panel/static/')
    page = page.replace('href="/audit/', 'href="/qse-panel/internal-audit/').replace('href="/manual/', 'href="/qse-panel/manual/')
    page = page.replace('class="view active" id="view-dashboard"', 'class="view" id="view-dashboard"')
    marker = f'class="view" id="view-{view}"'
    page = page.replace(marker, f'class="view active" id="view-{view}"', 1)
    data = _panel_safe_data(slug)
    safe_json = html.escape(json.dumps(data, ensure_ascii=False, indent=2, default=str))
    links = " ".join(f'<a href="/qse-panel/{name}/">{html.escape(name)}</a>' for name in PANEL_VIEWS)
    summary = (f'<details class="panel" id="server-rendered-state"><summary>Estado técnico · {html.escape(slug)} · '
               f'{html.escape(str(data["collector"]))} · {html.escape(str(data["quality"]))}</summary>'
               f'<p>Atualizado pelo backend original em {html.escape(data["generated_at_utc"])}.</p>'
               f'<p>{links}</p><pre>{safe_json}</pre></details>')
    page = page.replace('</main>', summary + '</main>', 1)
    page = page.replace('Conectando à ponte local…', f'Ponte: {html.escape(str(data["collector"]))}')
    page = page.replace('id="updated-at">—', f'id="updated-at">{html.escape(data["generated_at_utc"])}')
    return page.encode("utf-8")


def _json_request(url: str, timeout: float = 3.0):
    request = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        if response.status != 200:
            raise OSError(f"upstream HTTP {response.status}")
        return json.loads(response.read(8 * 1024 * 1024))


def status_snapshot() -> dict:
    try:
        payload = _json_request(STATUS_URL)
        payload["observed_at_utc"] = utc_now()
        payload["source"] = "existing_local_bridge_status_api"
        payload["market_server_timezone"] = "unknown_not_instrumented"
        return payload
    except Exception as exc:
        return {"status": "unavailable", "reason": type(exc).__name__,
                "observed_at_utc": utc_now(), "source": "existing_local_bridge_status_api",
                "market_server_timezone": "unknown_not_instrumented"}


def b3_snapshot() -> dict:
    try:
        return _json_request(B3_URL)
    except Exception as exc:
        return {"status": "unavailable", "reason": type(exc).__name__, "read_only": True}


def quality_snapshot() -> dict:
    private_access = {"read_only": True, "private_only": True}
    try:
        with QUALITY_SNAPSHOT.open("rb") as stream:
            raw = stream.read(QUALITY_MAX_BYTES + 1)
        if len(raw) > QUALITY_MAX_BYTES:
            raise ValueError("snapshot_too_large")
        snapshot = json.loads(raw)
        if not isinstance(snapshot, dict) or snapshot.get("schema_version") != 1:
            raise ValueError("unknown_snapshot_schema")
        generated_at = datetime.fromisoformat(snapshot["generated_at_utc"])
        if generated_at.utcoffset() is None:
            raise ValueError("snapshot_timezone_missing")
        age = (datetime.now(timezone.utc) - generated_at).total_seconds()
        if age < -5:
            raise ValueError("snapshot_clock_ahead")
    except FileNotFoundError:
        return {**private_access, "status": "waiting_for_data", "reason": "snapshot_pending"}
    except (OSError, ValueError, TypeError, KeyError):
        return {**private_access, "status": "unavailable", "reason": "snapshot_unreadable"}
    return {**snapshot, **private_access, "snapshot_age_seconds": max(0, round(age)),
            "snapshot_stale": age > QUALITY_STALE_SECONDS}


def liquidity_engine() -> LiquidityEngine:
    global LIQUIDITY_ENGINE
    if (LIQUIDITY_ENGINE is None or LIQUIDITY_ENGINE.data_dir != DATA_DIR
            or LIQUIDITY_ENGINE.state_dir != PRIVATE_DIR / "liquidity"):
        LIQUIDITY_ENGINE = LiquidityEngine(DATA_DIR, PRIVATE_DIR / "liquidity")
    return LIQUIDITY_ENGINE


def liquidity_symbols() -> list[str]:
    quality = quality_snapshot()
    collector = quality.get("collector", {}) if isinstance(quality, dict) else {}
    symbols = collector.get("selected_symbols", []) if isinstance(collector, dict) else []
    if not isinstance(symbols, list):
        return []
    return sorted({symbol for symbol in symbols if isinstance(symbol, str) and LIQUIDITY_SYMBOL_RE.fullmatch(symbol)})


def strategy_config_from_query(query: dict) -> StrategyConfig:
    """Parse bounded experimental numeric parameters; no command or order fields."""
    fields={"max_realized_volatility":"max_realized_volatility","max_spread_relative":"max_spread_relative",
        "min_depth":"min_depth","flow_threshold":"flow_threshold","return_threshold":"return_threshold",
        "institutional_activity_threshold":"institutional_activity_threshold"}
    values={}
    for key,field in fields.items():
        raw=query.get(key,[None])[0]
        if raw in (None,""): continue
        try: values[field]=float(raw)
        except (TypeError,ValueError): raise ValueError("invalid_strategy_parameter:"+key)
    raw=query.get("min_warmup_events",[None])[0]
    if raw not in (None,""):
        try: values["min_warmup_events"]=int(raw)
        except (TypeError,ValueError): raise ValueError("invalid_strategy_parameter:min_warmup_events")
    return StrategyConfig(**values)


def replay_engine() -> MarketReplayEngine:
    global REPLAY_ENGINE
    replay_state = PRIVATE_DIR / "market_replay"
    if (REPLAY_ENGINE is None or REPLAY_ENGINE.data_dir != DATA_DIR
            or REPLAY_ENGINE.state_dir != replay_state):
        REPLAY_ENGINE = MarketReplayEngine(DATA_DIR, replay_state)
    return REPLAY_ENGINE


def _local_receive_window(day: str, start: str, end: str) -> tuple[int, int]:
    """Convert an explicitly BRT wall-clock window to UTC; never rewrites source time."""
    if not DATE_RE.fullmatch(day) or not re.fullmatch(r"\d{2}:\d{2}:\d{2}", start) or not re.fullmatch(r"\d{2}:\d{2}:\d{2}", end):
        raise ValueError("date_and_HH_MM_SS_range_required")
    try:
        local_start = datetime.fromisoformat(f"{day}T{start}").replace(tzinfo=ZoneInfo("America/Sao_Paulo"))
        local_end = datetime.fromisoformat(f"{day}T{end}").replace(tzinfo=ZoneInfo("America/Sao_Paulo"))
    except ValueError as exc:
        raise ValueError("invalid_local_replay_range") from exc
    if local_end <= local_start:
        raise ValueError("replay_end_must_follow_start_on_same_day")
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    def ns(value: datetime) -> int:
        delta = value.astimezone(timezone.utc) - epoch
        return ((delta.days * 86_400 + delta.seconds) * 1_000_000_000
                + delta.microseconds * 1_000)
    return ns(local_start), ns(local_end)


def _prepare_replay_job(job_id: str, symbol: str, from_ns: int, to_ns: int):
    started_monotonic = time.monotonic()
    phase_state = {"name": None, "started": started_monotonic, "done_start": 0}
    with REPLAY_JOBS_LOCK:
        REPLAY_JOBS[job_id].update({"status": "in_progress", "started_at_utc": utc_now(),
                                    "_started_monotonic": started_monotonic,
                                    "progress": {"phase": "starting", "elapsed_seconds": 0.0}})
    def report_progress(raw: dict):
        now = time.monotonic()
        item = dict(raw)
        phase = item.get("phase")
        metric_done = item.get("events_done") if phase in {"ordering", "rebuilding_state", "complete"} else item.get("bytes_done")
        metric_total = item.get("events_total") if phase in {"ordering", "rebuilding_state", "complete"} else item.get("bytes_total")
        if phase != phase_state["name"]:
            phase_state.update({"name": phase, "started": now,
                                "done_start": int(metric_done or 0)})
        item["elapsed_seconds"] = round(now - started_monotonic, 1)
        if phase not in {"creating_indexes", "integrity_check"} and isinstance(metric_total, (int, float)) and metric_total > 0 and isinstance(metric_done, (int, float)):
            item["phase_percent"] = round(max(0.0, min(100.0, metric_done * 100.0 / metric_total)), 1)
            phase_elapsed = now - phase_state["started"]
            phase_done = max(0, metric_done - phase_state["done_start"])
            if phase_elapsed >= 3.0 and phase_done > 0:
                rate = phase_done / phase_elapsed
                item["phase_eta_seconds"] = round(max(0.0, metric_total - metric_done) / rate, 1)
        with REPLAY_JOBS_LOCK:
            if job_id in REPLAY_JOBS:
                REPLAY_JOBS[job_id].update({"progress": item, "elapsed_seconds": item["elapsed_seconds"]})
    try:
        info = replay_engine().prepare(symbol, from_ns, to_ns, progress=report_progress)
        with REPLAY_JOBS_LOCK:
            REPLAY_JOBS[job_id].update({"status": "ready", "finished_at_utc": utc_now(),
                                        "run_id": info["run_id"], "event_count": info["event_count"],
                                        "manifest": info["manifest"], "elapsed_seconds": round(time.monotonic()-started_monotonic, 1),
                                        "progress": {"phase": "complete", "phase_percent": 100.0,
                                            "elapsed_seconds": round(time.monotonic()-started_monotonic, 1),
                                            "events_done": info["event_count"], "events_total": info["event_count"]},
                                        "error": None})
    except Exception as exc:
        with REPLAY_JOBS_LOCK:
            REPLAY_JOBS[job_id].update({"status": "failed", "finished_at_utc": utc_now(),
                                        "elapsed_seconds": round(time.monotonic()-started_monotonic, 1),
                                        "progress": {**REPLAY_JOBS[job_id].get("progress", {}),
                                            "phase": "failed", "elapsed_seconds": round(time.monotonic()-started_monotonic, 1)},
                                        "error": str(exc)[:160]})


def _chart_overlay_status(run_id: str) -> dict:
    """Export a completed private backtest for the already-installed MT5 overlay."""
    try:
        result = export_backtest_chart_overlay(run_id)
        return {"status": "exported", "marker_count": result["marker_count"],
            "sha256": result["sha256"], "symbol": result["symbol"]}
    except (OSError, ValueError, KeyError) as exc:
        return {"status": "unavailable", "reason": type(exc).__name__, "marker_count": 0}


def _run_backtest_job(job_id: str, run_id: str, payload: dict):
    started_ns = time.perf_counter_ns()
    with BACKTEST_JOBS_LOCK:
        BACKTEST_JOBS[job_id].update({"status": "in_progress", "started_at_utc": utc_now()})
    try:
        info = replay_engine().info(run_id)
        def report_progress(item: dict):
            progress = dict(item)
            done = progress.get("events_done")
            total = progress.get("events_total")
            if isinstance(done, int) and isinstance(total, int) and total > 0:
                progress["phase_percent"] = round(min(100.0, done * 100.0 / total), 1)
            progress["elapsed_seconds"] = round((time.perf_counter_ns() - started_ns) / 1_000_000_000, 1)
            with BACKTEST_JOBS_LOCK:
                if job_id in BACKTEST_JOBS:
                    BACKTEST_JOBS[job_id]["progress"] = progress
        symbol = info["manifest"].get("symbol")
        if symbol not in liquidity_symbols():
            raise ValueError("replay_symbol_not_in_active_collector_selection")
        allowed = {"symbol", "strategy_id", "order_type", "scenario", "tick_size", "quantity",
            "position_limit", "latency_ms", "max_wait_ms", "stop_offset_ticks", "max_slippage_ticks",
            "commission_per_contract_side", "exchange_fee_per_contract_side", "point_value",
            "initial_capital", "stop_ticks", "target_ticks", "trailing_ticks", "breakeven_after_ticks",
            "max_holding_ms", "daily_loss_limit_points", "seed", "max_events"}
        raw_config = payload.get("config", {})
        if not isinstance(raw_config, dict) or set(raw_config) - allowed:
            raise ValueError("invalid_backtest_config_fields")
        raw_config["symbol"] = symbol
        spec = instrument_spec(symbol)
        if "tick_size" in raw_config and abs(float(raw_config["tick_size"])-spec.tick_size) > 1e-9:
            raise ValueError("configured_tick_size_mismatches_B3_contract_spec")
        if raw_config.get("point_value") is not None and abs(float(raw_config["point_value"])-spec.point_value_brl) > 1e-9:
            raise ValueError("configured_point_value_mismatches_B3_contract_spec")
        raw_config["tick_size"] = spec.tick_size
        raw_config["point_value"] = spec.point_value_brl
        config = BacktestConfig(**raw_config)
        strategy_params = payload.get("strategy_parameters", {})
        strategy_allowed = {"stale_after_ns", "max_spread_relative", "min_depth", "flow_threshold",
            "return_threshold", "institutional_activity_threshold", "max_realized_volatility",
            "disabled_strategy_ids", "min_warmup_events"}
        if not isinstance(strategy_params, dict) or set(strategy_params) - strategy_allowed:
            raise ValueError("invalid_strategy_parameters")
        strategy_config = StrategyConfig(**strategy_params)
        enabled_indicators = payload.get("enabled_indicators")
        if (not isinstance(enabled_indicators, list)
                or any(not isinstance(item, str) or not item for item in enabled_indicators)
                or len(set(enabled_indicators)) != len(enabled_indicators)):
            raise ValueError("invalid_enabled_indicators")
        known_strategies = {item["strategy_id"] for item in StrategyEngine().catalog()["strategies"]}
        if config.strategy_id not in known_strategies:
            raise ValueError("unknown_strategy_id")
        feature_engine = MicrostructureFeatureEngine(MicrostructureConfig(symbol=symbol, mode="REPLAY", tick_size=spec.tick_size))
        intelligence_engine = QuantitativeIntelligenceEngine()
        strategy_engine = StrategyEngine(strategy_config)
        selected_strategy = next(item for item in strategy_engine.catalog()["strategies"]
                                 if item["strategy_id"] == config.strategy_id)
        required_indicators = list(selected_strategy.get("required_features", []))
        if any(item not in required_indicators for item in enabled_indicators):
            raise ValueError("enabled_indicator_not_required_by_strategy")
        effective_indicators = required_indicators if enabled_indicators is None else enabled_indicators
        indicator_version = hashlib.sha256(json.dumps({"strategy_id": config.strategy_id,
            "enabled_indicators": effective_indicators, "strategy_parameters": asdict(strategy_config)},
            sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:16]
        source_truncated = bool(info["manifest"].get("ingestion_truncated") or info["manifest"].get("truncated"))

        def signal_for_prefix(event):
            vector = feature_engine.on_event(event)
            virtual_now_ns = (event.replay_virtual_ns if type(event.replay_virtual_ns) is int
                              else event.receive_utc_ns)
            intelligence = intelligence_engine.observe(vector, event=event.payload,
                now_ns=virtual_now_ns, input_complete=event.replay_prefix_complete,
                source_truncated=source_truncated)
            result = build_strategy_response(vector, intelligence, now_ns=virtual_now_ns, engine=strategy_engine)
            signal = next((item for item in result.get("signals", [])
                           if item.get("strategy_id") == config.strategy_id), None)
            if signal is None:
                return None
            signal = dict(signal)
            signal["enabled_indicators"] = effective_indicators
            signal["indicator_version"] = indicator_version
            signal["indicator_decisions"] = {
                name: {"value": (vector.get("features", {}).get(name) or {}).get("value"),
                       "valid": bool((vector.get("features", {}).get(name) or {}).get("valid")),
                       "status": "enabled" if name in effective_indicators else "disabled",
                       "limit": None, "unit": (vector.get("features", {}).get(name) or {}).get("unit")}
                for name in required_indicators}
            missing = [name for name in required_indicators if name not in effective_indicators]
            if missing and signal.get("state") in {"BUY", "SELL"}:
                signal.update({"state": "HOLD", "reason": "indicator_disabled",
                               "invalidation_conditions": missing})
            return signal

        result = run_replay_backtest(replay_engine(), run_id, config, signal_for_prefix,
                                     progress=report_progress)
        result["strategy_parameters"] = asdict(strategy_config)
        result["enabled_indicators"] = effective_indicators
        result["indicator_version"] = indicator_version
        result["replay_run_id"] = run_id
        result["replay_manifest"] = {k: info["manifest"].get(k) for k in (
            "symbol", "from_receive_utc_ns", "to_receive_utc_ns", "event_count", "feed_completeness",
            "event_counts_by_type", "first_event_receive_utc_ns", "last_event_receive_utc_ns",
            "ingestion_truncated", "malformed_rows", "source_changed_during_scan", "timeline_basis")}
        stored = persist_run(result, PRIVATE_DIR / "backtests")
        overlay_status = _chart_overlay_status(stored["run_id"])
        with BACKTEST_JOBS_LOCK:
            BACKTEST_JOBS[job_id].update({"status": "ready", "finished_at_utc": utc_now(),
                "backtest_run_id": stored["run_id"], "result_hash": stored["result_hash"],
                "chart_overlay": overlay_status,
                "result_path": stored["path"], "summary": {"trade_count": result["metrics"]["trade_count"],
                    "sample_status": result["sample_status"], "dataset_hash": result["dataset_hash"],
                    "orders_enabled": False}, "runtime_ns": time.perf_counter_ns()-started_ns,
                "progress": {"phase": "complete", "phase_percent": 100.0,
                             "events_done": result.get("event_count_processed"),
                             "events_total": result.get("event_count_processed"),
                             "elapsed_seconds": round((time.perf_counter_ns()-started_ns)/1_000_000_000, 1)},
                "error": None})
    except Exception as exc:
        with BACKTEST_JOBS_LOCK:
            BACKTEST_JOBS[job_id].update({"status": "failed", "finished_at_utc": utc_now(),
                "error": str(exc)[:180]})


def gpu_snapshot() -> dict:
    """Optional host-wide NVIDIA telemetry; never attributed to the browser."""
    global GPU_CACHE
    with GPU_LOCK:
        if GPU_CACHE and time.monotonic() - GPU_CACHE[0] < 10:
            return dict(GPU_CACHE[1])
        executable = shutil.which("nvidia-smi")
        if not executable:
            value = {"available": False, "reason": "nvidia_smi_unavailable"}
        else:
            try:
                result = subprocess.run(
                    [executable, "--query-gpu=name,memory.used,memory.total,utilization.gpu",
                     "--format=csv,noheader,nounits"],
                    check=True, capture_output=True, text=True, timeout=0.8,
                )
                first = result.stdout.splitlines()[0].split(",", 3)
                if len(first) != 4:
                    raise ValueError("unexpected_nvidia_smi_shape")
                name, used, total, utilization = (part.strip() for part in first)
                value = {"available": True, "name": name,
                         "memory_used_bytes": int(used) * 1024 * 1024,
                         "memory_total_bytes": int(total) * 1024 * 1024,
                         "utilization_percent": int(utilization),
                         "scope": "host-wide; cannot be attributed to the browser or collector"}
            except (OSError, subprocess.SubprocessError, ValueError, IndexError):
                value = {"available": False, "reason": "nvidia_smi_query_failed"}
        GPU_CACHE = (time.monotonic(), value)
        return dict(value)


def _safe_partition(value: str, pattern: re.Pattern, label: str) -> str:
    if not pattern.fullmatch(value):
        raise ValueError(f"invalid_{label}")
    return value


def _event_file(kind: str, symbol: str, day: str) -> Path:
    kind = _safe_partition(kind, EVENT_KIND_RE, "event_type")
    symbol = _safe_partition(symbol, SYMBOL_RE, "symbol")
    day = _safe_partition(day, DATE_RE, "date")
    try:
        datetime.strptime(day, "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError("invalid_date") from exc
    path = DATA_DIR / f"event_type={kind}" / f"asset={symbol}" / f"date={day}" / "events.jsonl"
    resolved = path.resolve()
    if not resolved.is_relative_to(DATA_DIR.resolve()):
        raise ValueError("invalid_partition")
    return path


def event_page(kind: str, symbol: str, day: str, offset: int = 0, limit: int = 100,
               from_msc: int | None = None, to_msc: int | None = None) -> dict:
    path = _event_file(kind, symbol, day)
    limit = max(1, min(int(limit), 250))
    offset = max(0, int(offset))
    rows: list[dict] = []
    scanned = 0
    next_offset = offset
    complete = True
    if path.exists():
        with path.open("rb") as stream:
            if offset:
                stream.seek(offset - 1)
                if stream.read(1) != b"\n":
                    raise ValueError("offset_must_be_line_boundary")
            stream.seek(offset)
            while len(rows) < limit and scanned < MAX_QUERY_SCAN:
                line_start = stream.tell()
                line = stream.readline(1_048_577)
                if not line:
                    next_offset = stream.tell()
                    break
                if len(line) > 1_048_576:
                    scanned += 1
                    next_offset = stream.tell()
                    continue
                if not line.endswith(b"\n"):
                    stream.seek(line_start)
                    next_offset = line_start
                    complete = False
                    break
                next_offset = stream.tell()
                scanned += 1
                try:
                    row = json.loads(line)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    continue
                ts = row.get("source_time_msc")
                if from_msc is not None and (not isinstance(ts, (int, float)) or ts < from_msc):
                    continue
                if to_msc is not None and (not isinstance(ts, (int, float)) or ts > to_msc):
                    continue
                rows.append(row)
            if scanned >= MAX_QUERY_SCAN and len(rows) < limit:
                complete = False
            if len(rows) >= limit:
                complete = False
    else:
        next_offset = 0
    return {"rows": rows, "symbol": symbol, "event_type": kind, "partition_date_utc": day,
            "offset": offset, "next_offset": next_offset, "limit": limit, "scanned": scanned,
            "scan_limit": MAX_QUERY_SCAN, "complete": complete, "preserves_duplicate_rows": True,
            "ordering": "append_order_received_by_collector", "available": path.exists()}


def latest_events(kind: str, symbol: str, day: str, limit: int = 250) -> dict:
    path = _event_file(kind, symbol, day)
    limit = max(1, min(int(limit), 1000))
    rows = []
    if path.exists():
        with path.open("rb") as stream:
            size = path.stat().st_size
            start = max(0, size - 16 * 1024 * 1024)
            stream.seek(start)
            if start:
                stream.readline()  # Drop the first partial record only.
            block = stream.read(16 * 1024 * 1024)
        for line in block.splitlines()[-limit:]:
            try:
                rows.append(json.loads(line))
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
    return {"rows": rows, "symbol": symbol, "event_type": kind, "partition_date_utc": day,
            "count": len(rows), "limit": limit, "ordering": "append_order_received_by_collector",
            "preserves_duplicate_rows": True, "source_file_available": path.exists()}


def available_symbols() -> dict:
    symbols = set()
    for kind in ("tick", "book_snapshot", "collector_status"):
        parent = DATA_DIR / f"event_type={kind}"
        try:
            for path in parent.glob("asset=*/*/events.jsonl"):
                match = re.search(r"asset=([^/]+)", str(path))
                if match:
                    symbol = match.group(1)
                    if SYMBOL_RE.fullmatch(symbol):
                        symbols.add(symbol)
        except OSError:
            continue
    return {"symbols": sorted(symbols), "official_targets": list(TARGETS), "source": "JSONL partitions"}


def _percentile(values: list[int], p: float):
    if not values:
        return None
    values = sorted(values)
    return values[min(len(values) - 1, round((len(values) - 1) * p))]


def latency_sample(limit_files: int = 8, limit_lines: int = 3000) -> dict:
    files = sorted(DATA_DIR.glob("event_type=*/asset=*/date=*/events.jsonl"), key=lambda p: p.stat().st_mtime_ns, reverse=True)[:limit_files]
    values = []
    events_read = 0
    for path in files:
        try:
            with path.open("rb") as f:
                size = path.stat().st_size
                f.seek(max(0, size - 4 * 1024 * 1024))
                if f.tell():
                    f.readline()
                lines = f.read().splitlines()[-limit_lines:]
            for line in lines:
                events_read += 1
                try:
                    value = json.loads(line).get("bridge_queue_delay_us")
                    if isinstance(value, (int, float)) and value >= 0:
                        values.append(int(value))
                except (json.JSONDecodeError, UnicodeDecodeError):
                    continue
        except OSError:
            continue
    return {"definition": "bridge receive to JSONL persistence delay; not Clear/exchange latency",
            "sample_rows": len(values), "files_sampled": len(files), "rows_read": events_read,
            "p50_us": _percentile(values, .50), "p95_us": _percentile(values, .95),
            "p99_us": _percentile(values, .99), "maximum_us": max(values) if values else None,
            "sampled_at_utc": utc_now()}


def _redact(text: str) -> str:
    text = re.sub(r"(?i)(password|senha|token|secret|api[_-]?key|access[_-]?key)(\s*[:=]\s*)([^\s,;`]+)",
                  r"\1\2[REDACTED]", text)
    text = re.sub(r"(?i)(account|conta)(\s*[:=]\s*)(\d{5,})", r"\1\2[REDACTED]", text)
    text = re.sub(r"/home/[^\s`\])]+", "[local path omitted]", text)
    return text


def _git_info() -> dict:
    try:
        commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True,
                                text=True, timeout=2, check=True).stdout.strip()
        dirty = subprocess.run(["git", "status", "--porcelain"], cwd=ROOT, capture_output=True,
                               text=True, timeout=2, check=True).stdout.strip() != ""
        return {"available": True, "commit": commit, "working_tree_dirty": dirty}
    except (OSError, subprocess.SubprocessError):
        return {"available": False, "commit": None}


def _test_info() -> dict:
    p = REPORTS / "web_test_status.json"
    if p.exists():
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            pass
    return {"status": "not_recorded", "message": "No teste automatizado recente registrado por esta plataforma."}


def _recent_changes() -> list[dict]:
    names = ("README.md", "ARCHITECTURE.md", "MARKET_DATA_AUDIT.md", "WEB_PLATFORM.md",
             "web/app.py", "web/static/index.html", "web/static/app.js", "web/static/app.css")
    changes = []
    for name in names:
        path = ROOT / name
        if path.exists():
            changes.append({"file": name, "modified_at_utc": datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat()})
    return sorted(changes, key=lambda x: x["modified_at_utc"], reverse=True)[:8]


def latest_report() -> dict:
    status = status_snapshot()
    audit = b3_snapshot()
    return {
        "project": {"name": "Quant Scalping Engine", "version": APP_VERSION,
                    "updated_at_utc": utc_now(), "git": _git_info()},
        "architecture": {"web": "local Python standard library HTTP API + WebSocket", "collector": "existing MT5/Wine MQL5 EA",
                         "bridge": "existing asyncio TCP/JSONL bridge", "storage": "append-only partitioned JSONL",
                         "external_access": "Plotfix HTTPS proxy; operational APIs require authentication"},
        "operational_status": {"collector": status.get("status", "unknown"),
                               "observed_at_utc": status.get("observed_at_utc"),
                               "queue_depth": status.get("queue_depth"),
                               "events_per_second": status.get("events_per_second"),
                               "ticks_per_second": status.get("ticks_per_second"),
                               "book_updates_per_second": status.get("book_updates_per_second"),
                               "metrics": {k: status.get("metrics", {}).get(k) for k in
                                           ("events_received", "events_persisted", "connections", "invalid_lines", "connection_errors")},
                               "active_symbols": sorted(status.get("assets", {}).keys()),
                               "host_resources": status.get("host_cpu_ram", {}),
                               "jsonl_storage_bytes": status.get("data_bytes"),
                               "server_timezone": "not captured by the EA"},
        "b3_audit": _public_b3_summary(audit),
        "latency_sample": latency_sample(),
        "tests": _test_info(),
        "implemented": ["existing MQL5 read-only collector", "local TCP bridge", "append-only JSONL storage",
                        "incremental B3 XML auditor", "local dashboard and technical audit portal",
                        "market data explorer with cursor pagination", "status WebSocket"],
        "decisions": ["Reuse the active bridge and B3 auditor without restarting them.",
                      "Keep the web and WebSocket listeners on loopback until access and licensing are authorized.",
                      "Use standard library HTTP and installed WebSocket dependency; avoid installing another frontend stack in this phase."],
        "recent_changes": _recent_changes(),
        "pending": ["remote MQL5 historical query control", "verified full-day CopyTicksRange retrieval",
                    "external publication and authorization", "license review for redistribution",
                    "React/FastAPI migration only if justified", "Parquet/DuckDB analytical layer",
                    "market replay", "strategy/backtest", "live execution (disabled)"],
        "known_limitations": ["Historical results do not demonstrate real-time feed completeness.",
                              "The raw WINZ26 B3 comparison includes two identical 499-tick responses; 796 stored trade rows are not independent coverage (one response: 398 trades, 30,286 volume). Original rows remain preserved.",
                              "MT5 server timezone is not recorded by the current EA.",
                              "The previous 499-tick return lacks GetLastError and call duration.",
                              "Book snapshots have no exchange timestamp or individual order IDs."],
        "external_publication": {"enabled": False, "reason": "DNS/Cloudflare publication and market-data redistribution require authorization and licensing review."},
        "read_only": True,
    }


def _public_b3_summary(audit: dict) -> dict:
    if not isinstance(audit, dict) or not audit.get("comparison"):
        return {"status": audit.get("status", "unavailable") if isinstance(audit, dict) else "unavailable"}
    allowed_fields = ("official_trades", "recovered_trade_ticks", "apparent_trade_coverage_percent",
                      "official_contracts", "recovered_volume", "apparent_volume_coverage_percent",
                      "trade_count_divergence", "volume_divergence", "status")
    comparison = {symbol: {k: row.get(k) for k in allowed_fields if k in row}
                  for symbol, row in audit.get("comparison", {}).items()}
    return {"status": audit.get("status", "ready"), "target_date": audit.get("target_date"),
            "comparison": comparison, "limitations": audit.get("limitations", []),
            "overlap_assessment": {
                "counts_are_raw_persisted_rows": True,
                "WINZ26": {
                    "evidence": "The two recorded COPY_TICKS_ALL requests returned identical sequences of 499 ticks.",
                    "raw_persisted_trade_ticks": 796,
                    "single_response_trade_ticks": 398,
                    "single_response_volume": 30286,
                    "single_response_apparent_trade_coverage_percent": 0.006266,
                    "single_response_apparent_volume_coverage_percent": 0.149887,
                    "raw_counts_preserved": True,
                    "independent_full_day_coverage_proven": False,
                },
                "other_symbols": "The source audit warns of repeated recovery queries; exact event-level overlap is not corrected without proof.",
            },
            "external_redistribution": "not authorized; local access only until licensing review",
            "source": "existing local B3 audit; apparent historical coverage only"}


def latest_markdown(report: dict | None = None) -> str:
    report = report or latest_report()
    status = report["operational_status"]
    b3 = report["b3_audit"]
    lines = ["# Quant Scalping Engine — status técnico", "",
             f"Atualizado em: {report['project']['updated_at_utc']}",
             f"Versão: {report['project']['version']}",
             f"Commit Git: indisponível ({report['project']['git']['reason']}).", "",
             "## Arquitetura", "",
             "Web local em Python stdlib + WebSocket; EA MQL5 existente no MT5/Wine; ponte asyncio existente; JSONL append-only.",
             "FastAPI/React não estão instalados; essa implementação lateral evitou trocar serviços de coleta operacionais.",
             "Acesso externo está desabilitado (bind em loopback).", "", "## Estado operacional", "",
             f"Status da ponte: {status.get('collector', 'unknown')}",
             f"Eventos/s: {status.get('events_per_second', 'n/d')} | ticks/s: {status.get('ticks_per_second', 'n/d')} | book/s: {status.get('book_updates_per_second', 'n/d')}",
             f"Fila: {status.get('queue_depth', 'n/d')} | fuso do servidor MT5: não instrumentado.", "",
             f"Eventos recebidos/persistidos: {status.get('metrics', {}).get('events_received', 'n/d')} / {status.get('metrics', {}).get('events_persisted', 'n/d')}",
             f"Símbolos ativos recentes: {', '.join(status.get('active_symbols', [])) or 'nenhum evento recente'}",
             f"Armazenamento JSONL: {status.get('jsonl_storage_bytes', 'n/d')} bytes | recursos: {status.get('host_resources', {})}", "",
             "## Auditoria B3", "", f"Status: {b3.get('status', 'unavailable')} | pregão: {b3.get('target_date', 'n/d')}",
             "", "| Ativo | Trades B3 | Recuperados | Cobertura aparente | Volume B3 | Volume recuperado |",
             "|---|---:|---:|---:|---:|---:|"]
    for symbol, row in b3.get("comparison", {}).items():
        lines.append(f"| {symbol} | {row.get('official_trades', 'n/d')} | {row.get('recovered_trade_ticks', 'n/d')} | {row.get('apparent_trade_coverage_percent', 'n/d')}% | {row.get('official_contracts', 'n/d')} | {row.get('recovered_volume', 'n/d')} |")
    lines += ["", "A tabela mostra contagens brutas de linhas persistidas; coberturas são aparentes e não medem completude do feed ao vivo.",
              "Sobreposição WIN comprovada: as duas respostas de 499 ticks foram idênticas. As 796 linhas de negócio persistidas incluem a mesma resposta duas vezes; uma resposta continha 398 negócios e volume 30.286 (cobertura aparente de 0,006266% e 0,149887%). Nenhuma linha original foi removida.", "",
              "## Latência interna", "", json.dumps(report.get("latency_sample", {}), ensure_ascii=False, indent=2), "",
              "## Testes", "", json.dumps(report.get("tests", {}), ensure_ascii=False, indent=2), "",
              "## Alterações recentes", ""]
    lines += [f"- {item['modified_at_utc']} — `{item['file']}`" for item in report.get("recent_changes", [])]
    lines += ["", "## Limitações comprovadas e pendências", ""]
    lines += [f"- {item}" for item in report.get("known_limitations", [])]
    lines += ["", "Pendências:", ""]
    lines += [f"- {item}" for item in report.get("pending", [])]
    lines += ["", "Este documento é gerado a cada requisição; relatórios históricos permanecem preservados."]
    return "\n".join(lines) + "\n"


def persist_status_snapshot(report: dict | None = None) -> Path:
    report = report or latest_report()
    folder = REPORTS / "platform-snapshots"
    folder.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    target = folder / f"QSE_Status_{stamp}_{secrets.token_hex(4)}.json"
    temporary = target.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, target)
    return target


def _snapshot_loop(interval_seconds: int = 900):
    while True:
        try:
            path = persist_status_snapshot()
            print(f"status report snapshot stored: {path.name}")
        except Exception as exc:
            print(f"status report snapshot failed: {type(exc).__name__}")
        time.sleep(interval_seconds)


def _portal_html(title: str, content: str, route: str) -> bytes:
    safe_title = html.escape(title)
    safe_content = html.escape(_redact(content))
    body = ("<!doctype html><html lang='pt-BR'><meta charset='utf-8'>"
            "<meta name='viewport' content='width=device-width,initial-scale=1'>"
            f"<title>{safe_title} · QSE Audit</title>"
            "<style>body{font:16px/1.6 system-ui;background:#0b1118;color:#d7e0e8;max-width:1100px;margin:32px auto;padding:0 18px}"
            "a{color:#79c7ff}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#111a24;border:1px solid #263746;border-radius:10px;padding:20px}"
            "nav{display:flex;gap:14px;flex-wrap:wrap}</style><nav><a href='/'>Painel</a>"
            "<a href='/audit/'>Central de auditoria</a><a href='/audit/latest.md'>latest.md</a>"
            f"</nav><h1>{safe_title}</h1><p>Rota: <code>{html.escape(route)}</code> · leitura somente local</p>"
            f"<pre>{safe_content}</pre></html>")
    return body.encode("utf-8")


def _json_portal(title: str, payload: dict, route: str):
    text = json.dumps(payload, ensure_ascii=False, indent=2)
    return 200, "text/html; charset=utf-8", _portal_html(title, text, route)


def _audit_routes(path: str):
    if path == "/audit/latest.json":
        return 200, "application/json; charset=utf-8", json.dumps(latest_report(), ensure_ascii=False, indent=2).encode()
    if path == "/audit/latest.md":
        return 200, "text/markdown; charset=utf-8", latest_markdown().encode()
    if path == "/audit/status":
        report = latest_report()
        return _json_portal("Status operacional", report["operational_status"], path)
    if path == "/audit/status.json":
        report = latest_report()
        return 200, "application/json; charset=utf-8", json.dumps(report["operational_status"], ensure_ascii=False, indent=2).encode()
    if path in ("/audit/", "/audit"):
        links = ["status", "architecture", "market-data", "history", "b3-comparison", "latency", "book", "errors", "tests", "changelog", "limitations", "next-steps", "reports", "latest.md", "latest.json"]
        content = "# Central de auditoria técnica\n\n" + "\n".join(f"- [{x}](/audit/{x})" for x in links)
        return 200, "text/html; charset=utf-8", _portal_html("Central de auditoria técnica", content, path)
    if path == "/audit/architecture":
        content = PORTAL_DOCS["architecture"].read_text(encoding="utf-8")
        return 200, "text/html; charset=utf-8", _portal_html("Arquitetura", content, path)
    if path == "/audit/market-data":
        content = PORTAL_DOCS["market-data"].read_text(encoding="utf-8")
        return 200, "text/html; charset=utf-8", _portal_html("Auditoria de market data", content, path)
    if path == "/audit/latency":
        report = latest_report()
        content = PORTAL_DOCS["latency"].read_text(encoding="utf-8") + "\n\n## Amostra dinâmica\n\n" + json.dumps(report["latency_sample"], ensure_ascii=False, indent=2)
        return 200, "text/html; charset=utf-8", _portal_html("Latência", content, path)
    if path == "/audit/book":
        status = status_snapshot()
        rows = []
        for symbol, asset in status.get("assets", {}).items():
            book = asset.get("last_book") or {}
            rows.append({"symbol": symbol, "captured_levels": book.get("captured_levels"),
                         "reported_levels": book.get("reported_levels"),
                         "snapshot_ea_time_msc": book.get("ea_time_msc"),
                         "source_timestamp": book.get("source_time_msc"),
                         "individual_order_ids": False})
        content = "## Book observado\n\n" + json.dumps({"observed_at_utc": status.get("observed_at_utc"), "assets": rows,
                                                              "classification": "Snapshots agregados por nível (MBP observado); MBO não comprovado.",
                                                              "timestamp_limitation": "Book snapshot não informa timestamp da bolsa."}, ensure_ascii=False, indent=2)
        return 200, "text/html; charset=utf-8", _portal_html("Book observado", content, path)
    if path == "/audit/b3-comparison":
        content = json.dumps(_public_b3_summary(b3_snapshot()), ensure_ascii=False, indent=2)
        return 200, "text/html; charset=utf-8", _portal_html("Comparação B3", content, path)
    if path == "/audit/b3-comparison.json":
        content = json.dumps(_public_b3_summary(b3_snapshot()), ensure_ascii=False, indent=2)
        return 200, "application/json; charset=utf-8", content.encode()
    if path == "/audit/tests":
        return _json_portal("Testes", _test_info(), path)
    if path == "/audit/tests.json":
        return 200, "application/json; charset=utf-8", json.dumps(_test_info(), ensure_ascii=False, indent=2).encode()
    if path == "/audit/errors":
        status = status_snapshot()
        content = {"observed_at_utc": status.get("observed_at_utc"), "status": status.get("status"),
                   "alerts": status.get("alerts", []), "metrics": status.get("metrics", {}),
                   "known": ["MT5 terminal error codes and history query durations were not logged by the current EA."],
                   "external_attribution": "No Clear-specific feed limitation is proved by existing evidence."}
        return 200, "text/html; charset=utf-8", _portal_html("Erros e alertas", json.dumps(content, ensure_ascii=False, indent=2), path)
    if path == "/audit/errors.json":
        status = status_snapshot()
        content = {"observed_at_utc": status.get("observed_at_utc"), "status": status.get("status"),
                   "alerts": status.get("alerts", []), "metrics": status.get("metrics", {}),
                   "known": ["MT5 terminal error codes and history query durations were not logged by the current EA."],
                   "external_attribution": "No Clear-specific feed limitation is proved by existing evidence."}
        return 200, "application/json; charset=utf-8", json.dumps(content, ensure_ascii=False, indent=2).encode()
    if path == "/audit/limitations":
        content = PORTAL_DOCS["limitations"].read_text(encoding="utf-8")
        return 200, "text/html; charset=utf-8", _portal_html("Limitações", content, path)
    if path == "/audit/next-steps":
        content = PORTAL_DOCS["next-steps"].read_text(encoding="utf-8")
        return 200, "text/html; charset=utf-8", _portal_html("Próximos passos", content, path)
    if path in ("/audit/history", "/audit/history.json"):
        entries = []
        for p in sorted(REPORTS.iterdir(), key=lambda f: f.stat().st_mtime_ns, reverse=True):
            if p.is_file() and p.name in REPORT_ALLOWLIST:
                entries.append({"name": p.name, "modified_utc": datetime.fromtimestamp(p.stat().st_mtime, timezone.utc).isoformat(), "bytes": p.stat().st_size})
        imports = REPORTS / "b3-imports"
        if imports.exists():
            for p in imports.glob("B3_Audit_*.json"):
                entries.append({"name": p.name,
                                "modified_utc": datetime.fromtimestamp(p.stat().st_mtime, timezone.utc).isoformat(),
                                "bytes": p.stat().st_size, "versioned_import": True})
        snapshots = REPORTS / "platform-snapshots"
        if snapshots.exists():
            for p in snapshots.glob("QSE_Status_*.json"):
                entries.append({"name": p.name,
                                "modified_utc": datetime.fromtimestamp(p.stat().st_mtime, timezone.utc).isoformat(),
                                "bytes": p.stat().st_size, "versioned_snapshot": True})
        entries.sort(key=lambda x: x["modified_utc"], reverse=True)
        payload = {"reports": entries}
        if path.endswith(".json"):
            return 200, "application/json; charset=utf-8", json.dumps(payload, indent=2).encode()
        return _json_portal("Histórico de relatórios", payload, path)
    if path.startswith("/audit/history/"):
        name = path.removeprefix("/audit/history/")
        want_json = name.endswith("/json")
        if want_json:
            name = name[:-5]
        if re.fullmatch(r"QSE_Status_\d{8}T\d{6}Z_[0-9a-f]{8}\.json", name):
            folder = (REPORTS / "platform-snapshots").resolve()
            target = (folder / name).resolve()
            if not target.is_relative_to(folder) or not target.exists():
                return 404, "application/json; charset=utf-8", b'{"error":"not_found"}'
            data = json.loads(target.read_text(encoding="utf-8"))
            if want_json:
                return 200, "application/json; charset=utf-8", json.dumps(data, ensure_ascii=False, indent=2).encode()
            return _json_portal("Snapshot técnico versionado", data, path)
        if not re.fullmatch(r"B3_Audit_\d{4}-\d{2}-\d{2}_[0-9a-f]{16}\.json", name):
            return 404, "application/json; charset=utf-8", b'{"error":"not_found"}'
        folder = (REPORTS / "b3-imports").resolve()
        target = (folder / name).resolve()
        if not target.is_relative_to(folder) or not target.exists():
            return 404, "application/json; charset=utf-8", b'{"error":"not_found"}'
        data = json.loads(target.read_text(encoding="utf-8"))
        summary = _public_b3_summary(data)
        if want_json:
            return 200, "application/json; charset=utf-8", json.dumps(summary, ensure_ascii=False, indent=2).encode()
        return _json_portal("Auditoria B3 versionada", summary, path)
    if path in ("/audit/changelog", "/audit/changelog.json"):
        files = ["README.md", "ARCHITECTURE.md", "MARKET_DATA_AUDIT.md", "LATENCY_REPORT.md", "DATA_LIMITATIONS.md", "NEXT_STEPS.md", "web/app.py", "web/static/index.html", "web/static/app.js", "web/static/app.css"]
        rows = []
        for name in files:
            p = ROOT / name
            if p.exists():
                rows.append({"file": name, "modified_utc": datetime.fromtimestamp(p.stat().st_mtime, timezone.utc).isoformat(), "bytes": p.stat().st_size})
        payload = {"git": _git_info(), "files": rows}
        if path.endswith(".json"):
            return 200, "application/json; charset=utf-8", json.dumps(payload, indent=2).encode()
        if path.endswith(".json"):
            return 200, "application/json; charset=utf-8", json.dumps(payload, indent=2).encode()
        return _json_portal("Changelog técnico", payload, path)
    if path == "/audit/reports":
        links = {
            "DEEP_COPYTICKSRANGE_AUDIT_WINZ26_2026-12-08.md": "/audit/reports/deep-copyticksrange.md",
            "B3_Market_Data_Audit_2026-12-08.pdf": "/audit/reports/B3_Market_Data_Audit_2026-12-08.pdf",
            "b3-market-data-audit-2026-12-08.json": "/audit/reports/b3-market-data-audit-2026-12-08.json",
        }
        content = "# Relatórios autorizados\n\n" + "\n".join(f"- [{name}]({links[name]})" for name in sorted(REPORT_ALLOWLIST))
        return 200, "text/html; charset=utf-8", _portal_html("Relatórios", content, path)
    for key, p in PORTAL_DOCS.items():
        if path == f"/audit/reports/{key}.md" and p.exists():
            return 200, "text/markdown; charset=utf-8", _redact(p.read_text(encoding="utf-8")).encode()
    if path == "/audit/reports/b3-market-data-audit-2026-12-08.json":
        data = _public_b3_summary(b3_snapshot())
        return 200, "application/json; charset=utf-8", json.dumps(data, ensure_ascii=False, indent=2).encode()
    if path == "/audit/reports/B3_Market_Data_Audit_2026-12-08.pdf":
        p = REPORTS / "B3_Market_Data_Audit_2026-12-08.pdf"
        if p.exists():
            return 200, "application/pdf", p.read_bytes()
    return 404, "application/json; charset=utf-8", b'{"error":"not_found"}'


def _compute_b3_job(job_id: str, zip_path: Path, target_date: str):
    with JOBS_LOCK:
        JOBS[job_id]["status"] = "processing"
        JOBS[job_id]["started_at_utc"] = utc_now()
    try:
        output = REPORTS / "b3-imports" / f"B3_Audit_{target_date}_{job_id}.json"
        result = build_audit(zip_path, DATA_DIR, target_date)
        output.parent.mkdir(parents=True, exist_ok=True)
        temp = output.with_suffix(".json.tmp")
        temp.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(temp, output)
        with JOBS_LOCK:
            JOBS[job_id].update({"status": "complete", "finished_at_utc": utc_now(),
                                 "report": output.relative_to(ROOT).as_posix(),
                                 "selected_bulletin": result.get("official_source", {}).get("selected_bulletin"),
                                 "comparison": result.get("comparison", {})})
    except Exception as exc:
        with JOBS_LOCK:
            JOBS[job_id].update({"status": "failed", "finished_at_utc": utc_now(), "error": type(exc).__name__})


def _parse_json_body(body: bytes) -> dict:
    payload = json.loads(body.decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("object_required")
    return payload


def _validate_b3_zip(body: bytes) -> None:
    try:
        with zipfile.ZipFile(io.BytesIO(body)) as archive:
            infos = archive.infolist()
            if len(infos) > 10_000 or sum(i.file_size for i in infos) > 5_000_000_000:
                raise ValueError("archive_limits_exceeded")
            nested = [i for i in infos if i.filename.lower().endswith(".zip")]
            if not nested:
                raise ValueError("nested_zip_not_found")
            if any(i.file_size > 256 * 1024 * 1024 for i in nested):
                raise ValueError("nested_archive_too_large")
    except zipfile.BadZipFile as exc:
        raise ValueError("invalid_zip") from exc


def _record_prompt(payload: dict) -> dict:
    objective = str(payload.get("objective", "")).strip()[:2000]
    prompt = str(payload.get("prompt", "")).strip()[:100_000]
    result = str(payload.get("result", "")).strip()[:20_000]
    status = str(payload.get("status", "received"))[:40]
    if not objective or not prompt:
        raise ValueError("objective_and_prompt_required")
    record = {"id": secrets.token_hex(8), "recorded_at_utc": utc_now(), "objective": _redact(objective),
              "prompt": _redact(prompt), "result": _redact(result), "status": status,
              "read_only_log": True, "commands_executed_from_prompt": False}
    PRIVATE_DIR.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(PRIVATE_DIR, 0o700)
    fd = os.open(PROMPT_LOG, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.write(fd, (json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n").encode())
    finally:
        os.close(fd)
    os.chmod(PROMPT_LOG, 0o600)
    return {key: value for key, value in record.items() if key != "prompt"}


class Handler(BaseHTTPRequestHandler):
    server_version = f"QSEWeb/{APP_VERSION}"

    def log_message(self, fmt, *args):
        # Avoid logging query values, prompt text or uploaded file names.
        try:
            method, raw_path, _ = self.requestline.split(" ", 2)
            path = urlparse(raw_path).path
            print(f"{utc_now()} {self.client_address[0]} {method} {path} {self.command_status}")
        except Exception:
            pass

    def _send(self, status: int, content_type: str, body: bytes, download_name: str | None = None):
        self.command_status = status
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self' ws:; object-src 'none'; base-uri 'self'; frame-ancestors 'none'")
        if download_name:
            self.send_header("Content-Disposition", f"attachment; filename*=UTF-8''{quote(download_name)}")
        self.end_headers()
        if not getattr(self, "_head_only", False):
            self.wfile.write(body)

    def _json(self, status: int, payload: dict):
        path = urlparse(self.path).path
        if (status == 200 and self.command in {"GET", "HEAD"}
                and self.headers.get("X-QSE-Panel") == "1"
                and path in PUBLIC_GET_APIS
                and not _valid_panel_auth(self.headers.get("Authorization"))):
            payload = _public_api_projection(path, payload)
        self._send(status, "application/json; charset=utf-8", json.dumps(payload, ensure_ascii=False).encode())

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_qs(parsed.query)
        try:
            self._validate_host()
            if self.headers.get("X-QSE-Panel") == "1":
                if path == "/access-test.html":
                    self._send(200, "text/html; charset=utf-8", _access_test_html()); return
                authorized = _valid_panel_auth(self.headers.get("Authorization"))
                if self.headers.get("X-QSE-Internal-Audit") == "1" and not authorized:
                    if path == "/audit/latest.json":
                        self._json(200, latest_report()); return
                    if path == "/audit/history.json":
                        status, content_type, body = _audit_routes(path)
                        self._send(status, content_type, body); return
                    self._json(403, {"error": "restricted_private_audit"}); return
                if path.startswith("/api/") and path not in PUBLIC_GET_APIS and not authorized:
                    self._json(403, {"error": "restricted_market_or_private_data"}); return
                if (path.startswith("/manual") or path == "/session/") and not authorized:
                    self._json(403, {"error": "restricted_private_content"}); return
                if path == "/session/" and self.headers.get("X-QSE-Operational") == "1":
                    self._send(200, "text/html; charset=utf-8", _panel_html("dashboard", operational=True)); return
                if path == "/audit/handshake.json":
                    self._json(200, _plotfix_handshake()); return
                if path.startswith("/audit") and self.headers.get("X-QSE-Internal-Audit") != "1":
                    if path not in ("/audit", "/audit/"):
                        self._json(404, {"error": "not_found"}); return
                slug = path.strip("/")
                if path in ("/", "/index.html"):
                    slug = "dashboard"
                if slug in PANEL_VIEWS:
                    self._send(200, "text/html; charset=utf-8", _panel_html(slug)); return
            if path == "/" or path == "/index.html":
                self._send(200, "text/html; charset=utf-8", (STATIC / "index.html").read_bytes())
                return
            if path.startswith("/static/"):
                name = path.removeprefix("/static/")
                if name not in {"app.css", "app.js"}:
                    self._json(404, {"error": "not_found"}); return
                content_type = "text/css; charset=utf-8" if name.endswith(".css") else "text/javascript; charset=utf-8"
                self._send(200, content_type, (STATIC / name).read_bytes()); return
            if path == "/manual/":
                manual = MANUAL_DIR / "manual.html"
                if not manual.is_file():
                    self._json(503, {"error": "private_manual_unavailable"}); return
                self._send(200, "text/html; charset=utf-8", manual.read_bytes()); return
            if path == "/manual/manual.css":
                manual_css = MANUAL_DIR / "manual.css"
                if not manual_css.is_file():
                    self._json(503, {"error": "private_manual_style_unavailable"}); return
                self._send(200, "text/css; charset=utf-8", manual_css.read_bytes()); return
            if path == "/manual.pdf":
                manual_pdf = MANUAL_DIR / "manual.pdf"
                if not manual_pdf.is_file():
                    self._json(503, {"error": "private_manual_pdf_unavailable"}); return
                self._send(200, "application/pdf", manual_pdf.read_bytes(),
                           download_name="QSE-V1-Manual-PT-BR.pdf"); return
            if path.startswith("/manual/assets/"):
                name = path.removeprefix("/manual/assets/")
                if name not in MANUAL_ASSETS:
                    self._json(404, {"error": "not_found"}); return
                asset = MANUAL_DIR / "assets" / name
                if not asset.is_file():
                    self._json(404, {"error": "not_found"}); return
                self._send(200, "image/png", asset.read_bytes()); return
            if path == "/healthz":
                self._json(200, {"status": "ok", "version": APP_VERSION, "read_only": True, "host_bind": "loopback"}); return
            if path == "/api/status":
                self._json(200, status_snapshot()); return
            if path == "/api/b3-audit":
                self._json(200, b3_snapshot()); return
            if path == "/api/assets":
                self._json(200, available_symbols()); return
            if path == "/api/instrument/spec":
                symbol = query.get("symbol", [""])[0]
                spec = instrument_spec(symbol)
                self._json(200, {"symbol":symbol,"family":spec.family,"tick_size":spec.tick_size,
                    "point_value_brl":spec.point_value_brl,"tick_value_brl":spec.tick_value_brl,
                    "spec_version":SPEC_VERSION,"source_url":spec.source_url,"read_only":True,
                    "fees_included":False}); return
            if path == "/api/liquidity/assets":
                symbols = liquidity_symbols()
                self._json(200, {"symbols": symbols, "read_only": True,
                                 "source": "current instrumented collector selection",
                                 "selection_available": bool(symbols)}); return
            if path == "/api/microstructure/catalog":
                self._json(200, {"engine_version": "1.0.0", "features": feature_catalog(),
                                 "read_only": True, "signals": False,
                                 "window_basis": "local receive UTC; experimental windows are not feed guarantees"}); return
            if path == "/api/microstructure/live":
                symbol = query.get("symbol", [""])[0]
                if symbol not in liquidity_symbols():
                    self._json(400, {"error": "symbol_not_in_active_collector_selection"}); return
                try:
                    per_stream_limit = int(query.get("limit", ["1200"])[0])
                except ValueError:
                    raise ValueError("invalid_microstructure_limit")
                if not 100 <= per_stream_limit <= 3000:
                    raise ValueError("microstructure_limit_out_of_range")
                started = time.perf_counter_ns()
                day = datetime.now(timezone.utc).date().isoformat()
                source = liquidity_engine().feature_events(symbol, day, per_stream_limit)
                engine = MicrostructureFeatureEngine(MicrostructureConfig(symbol=symbol, mode="LIVE", tick_size=instrument_spec(symbol).tick_size))
                result = engine.on_events(normalize_market_event(row, origin="live") for row in source["events"])
                elapsed = time.perf_counter_ns() - started
                if result is None:
                    self._json(200, {"status": "waiting_for_data", "mode": "LIVE", "symbol": symbol,
                        "source_event_count": len(source["events"]), "read_only": True}); return
                result["request_diagnostics"] = {"source_event_count": len(source["events"]),
                    "source_truncated": source["source_truncated"], "streams": source["streams"],
                    "processing_elapsed_ns": elapsed, "cache_hit": source.get("cache_hit", False),
                    "source_ordering": source["ordering"], "feature_input_completeness": "bounded_recent_jsonl_view"}
                result["quality"]["status"] = "degraded" if source["source_truncated"] or result["quality"]["status"] == "degraded" else result["quality"]["status"]
                self._json(200, result); return
            if path == "/api/liquidity/view":
                symbol = query.get("symbol", [""])[0]
                day = query.get("date", [datetime.now(timezone.utc).date().isoformat()])[0]
                if symbol not in liquidity_symbols():
                    self._json(400, {"error": "symbol_not_in_active_collector_selection"}); return
                snapshot_limit = int(query.get("snapshots", ["500"])[0])
                trade_limit = int(query.get("trades", ["2500"])[0])
                force = query.get("refresh", [""])[0] == "1"
                engine = liquidity_engine()
                result = engine.view(symbol, day, snapshot_limit, trade_limit, force=force)
                quality = quality_snapshot()
                result["collector_impact_snapshot"] = {
                    "quality_snapshot_age_seconds": quality.get("snapshot_age_seconds"),
                    "snapshot_stale": quality.get("snapshot_stale"),
                    "bridge_queue_depth": quality.get("bridge", {}).get("queue_depth"),
                    "bridge_queue_capacity": quality.get("bridge", {}).get("queue_capacity"),
                    "ea_pending_events": quality.get("collector", {}).get("pending_events"),
                    "ea_discarded_events": quality.get("collector", {}).get("discarded_events"),
                    "host_resources": quality.get("resources", {}),
                    "gpu": gpu_snapshot(),
                    "causality": "observation only; no controlled attribution to this renderer",
                }
                if result["status"] == "waiting_for_data":
                    checkpoint = engine.recovered_checkpoint(symbol, day)
                    if checkpoint:
                        result = checkpoint
                self._json(200, result); return
            if path == "/api/replay/jobs/status":
                job_id = query.get("job_id", [""])[0]
                if not re.fullmatch(r"[0-9a-f]{24}", job_id):
                    self._json(400, {"error": "invalid_job_id"}); return
                with REPLAY_JOBS_LOCK:
                    job = dict(REPLAY_JOBS.get(job_id, {}))
                started = job.pop("_started_monotonic", None)
                if started is not None and job.get("status") in {"queued", "in_progress"}:
                    job["elapsed_seconds"] = round(max(0.0, time.monotonic() - started), 1)
                    if isinstance(job.get("progress"), dict):
                        job["progress"] = {**job["progress"], "elapsed_seconds": job["elapsed_seconds"]}
                self._json(200 if job else 404, job or {"error": "job_not_found"}); return
            if path == "/api/replay/catalog":
                symbol = query.get("symbol", [""])[0]
                if symbol not in liquidity_symbols():
                    self._json(400, {"error": "symbol_not_in_active_collector_selection"}); return
                self._json(200, replay_engine().catalog(symbol)); return
            if path == "/api/replay/prepared":
                symbol = query.get("symbol", [None])[0]
                if symbol and symbol not in liquidity_symbols():
                    self._json(400, {"error": "symbol_not_in_active_collector_selection"}); return
                self._json(200, replay_engine().prepared_catalog(symbol)); return
            if path == "/api/replay/state":
                run_id = query.get("run_id", [""])[0]
                cursor = int(query.get("cursor_order", ["0"])[0])
                result = replay_engine().state_at(run_id, cursor)
                self._json(200, result); return
            if path == "/api/microstructure/replay":
                run_id = query.get("run_id", [""])[0]
                cursor = int(query.get("cursor_order", ["-1"])[0])
                started = time.perf_counter_ns()
                replay = replay_engine()
                info = replay.info(run_id)
                if info["manifest"].get("symbol") not in liquidity_symbols():
                    self._json(400, {"error": "replay_symbol_not_in_active_collector_selection"}); return
                symbol = info["manifest"]["symbol"]
                engine = MicrostructureFeatureEngine(MicrostructureConfig(symbol=symbol, mode="REPLAY", tick_size=instrument_spec(symbol).tick_size))
                vector = engine.on_events(replay.iter_events_through(run_id, cursor, max_events=200_000))
                result = {"read_only": True, "mode": "REPLAY", "run_id": run_id,
                    "cursor_order": cursor, "event_count": info["event_count"],
                    "feature_vector": vector, "processing_elapsed_ns": time.perf_counter_ns()-started,
                    "future_events_used": 0, "prefix_guard": "order_index <= cursor_order"}
                self._json(200, result); return
            if path == "/api/intelligence/catalog":
                from auditor.quant_intelligence import model_capabilities, PROBABILITY_HORIZONS_SECONDS
                self._json(200, {"engine_version": "1.0.0", "read_only": True, "signals": False,
                    "probability_horizons_seconds": list(PROBABILITY_HORIZONS_SECONDS),
                    "probabilities_available": False, "models": model_capabilities(),
                    "institutional_identity_available": False}); return
            if path == "/api/intelligence/live":
                symbol = query.get("symbol", [""])[0]
                if symbol not in liquidity_symbols():
                    self._json(400, {"error": "symbol_not_in_active_collector_selection"}); return
                try:
                    limit = int(query.get("limit", ["500"])[0])
                except ValueError:
                    raise ValueError("invalid_intelligence_limit")
                if not 100 <= limit <= 1500:
                    raise ValueError("intelligence_limit_out_of_range")
                started = time.perf_counter_ns()
                day = datetime.now(timezone.utc).date().isoformat()
                source = liquidity_engine().feature_events(symbol, day, limit)
                micro = MicrostructureFeatureEngine(MicrostructureConfig(symbol=symbol, mode="LIVE", tick_size=instrument_spec(symbol).tick_size))
                intelligence = QuantitativeIntelligenceEngine()
                result = None
                for row in source["events"]:
                    vector = micro.on_event(normalize_market_event(row, origin="live"))
                    result = intelligence.observe(vector, event=row, now_ns=time.time_ns(), input_complete=False,
                        source_truncated=source["source_truncated"])
                elapsed = time.perf_counter_ns() - started
                if result is None:
                    self._json(200, {"status": "waiting_for_data", "mode": "LIVE", "symbol": symbol,
                        "read_only": True, "probabilities": {"status": "unavailable"}}); return
                result["status"] = "degraded" if source["source_truncated"] or result["data_quality"]["status"] == "degraded" else "observed_partial"
                result["request_diagnostics"] = {"events_processed": len(source["events"]),
                    "source_truncated": source["source_truncated"], "source_ordering": source["ordering"],
                    "processing_elapsed_ns": elapsed, "cache_hit": source.get("cache_hit", False),
                    "full_session_or_feed_claimed": False}
                self._json(200, result); return
            if path == "/api/intelligence/replay":
                run_id = query.get("run_id", [""])[0]
                cursor = int(query.get("cursor_order", ["-1"])[0])
                started = time.perf_counter_ns()
                replay = replay_engine()
                info = replay.info(run_id)
                symbol = info["manifest"].get("symbol")
                if symbol not in liquidity_symbols():
                    self._json(400, {"error": "replay_symbol_not_in_active_collector_selection"}); return
                micro = MicrostructureFeatureEngine(MicrostructureConfig(symbol=symbol, mode="REPLAY", tick_size=instrument_spec(symbol).tick_size))
                intelligence = QuantitativeIntelligenceEngine()
                result = None
                count = 0
                for event in replay.iter_events_through(run_id, cursor, max_events=200_000):
                    vector = micro.on_event(event)
                    manifest = info["manifest"]
                    truncated = bool(manifest.get("ingestion_truncated") or manifest.get("truncated"))
                    result = intelligence.observe(vector, event=event.payload, input_complete=False,
                        source_truncated=truncated)
                    count += 1
                elapsed = time.perf_counter_ns() - started
                if result is None:
                    self._json(200, {"status": "waiting_for_data", "mode": "REPLAY", "symbol": symbol,
                        "run_id": run_id, "cursor_order": cursor, "read_only": True,
                        "probabilities": {"status": "unavailable"}}); return
                result["status"] = "degraded" if result["data_quality"]["status"] == "degraded" else "observed_partial"
                result["request_diagnostics"] = {"events_processed": count, "event_count": info["event_count"],
                    "cursor_order": cursor, "future_events_used": 0,
                    "prefix_guard": "order_index <= cursor_order", "processing_elapsed_ns": elapsed,
                    "full_session_or_feed_claimed": False}
                self._json(200, result); return
            if path == "/api/strategy/catalog":
                self._json(200, StrategyEngine().catalog() | {"symbols":liquidity_symbols()}); return
            if path == "/api/strategy/profile":
                symbol = query.get("symbol", [""])[0]
                if symbol not in liquidity_symbols():
                    self._json(400, {"error": "symbol_not_in_active_collector_selection"}); return
                profile = load_strategy_profile(PRIVATE_DIR / "paper_trading" / "strategy_profiles.json", symbol)
                self._json(200, {"symbol": symbol, "strategy_parameters": profile,
                    "source": "shared_private_site_and_paper_runtime", "orders_enabled": False,
                    "live_trading_enabled": False}); return
            if path == "/api/paper/status":
                status_path = PRIVATE_DIR / "paper_trading" / "runtime_status.json"
                status = {"status": "waiting_for_runtime", "mode": "PAPER_OBSERVE_ONLY",
                    "orders_enabled": False, "live_trading_enabled": False, "read_only": True}
                try:
                    raw = status_path.read_bytes()
                    if len(raw) > 256 * 1024: raise ValueError("paper_status_too_large")
                    parsed = json.loads(raw)
                    if isinstance(parsed, dict): status.update(parsed)
                except FileNotFoundError:
                    pass
                except (OSError, ValueError, json.JSONDecodeError):
                    status.update({"status": "unavailable", "reason": "paper_runtime_status_unreadable"})
                symbol_states = {}
                root = PRIVATE_DIR / "paper_trading"
                for symbol in liquidity_symbols():
                    try:
                        raw = (root / f"{symbol}.json").read_bytes()
                        if len(raw) > 2 * 1024 * 1024: continue
                        item = json.loads(raw)
                        if item.get("symbol") == symbol and item.get("mode") == "PAPER" and item.get("orders_enabled") is False:
                            symbol_states[symbol] = {k:item.get(k) for k in (
                                "status", "events_seen", "events_deduplicated", "rejected_signals",
                                "rejection_reasons", "positions", "trades", "decisions", "daily_net_points")}
                    except (OSError, ValueError, json.JSONDecodeError):
                        continue
                status.update({"symbols":symbol_states,"mode":"PAPER_OBSERVE_ONLY",
                    "orders_enabled":False,"live_trading_enabled":False,"read_only":True})
                self._json(200,status); return
            if path == "/api/backtest/catalog":
                catalog = StrategyEngine().catalog()
                self._json(200, {"engine_version": "1.0.0", "mode": "BACKTEST", "read_only": True,
                    "orders_enabled": False, "symbols": liquidity_symbols(), "scenarios": [
                    {"id": "conservative", "limit_participation": 0.0, "market_slippage_fraction": 1.0},
                    {"id": "intermediate", "limit_participation": 0.1, "market_slippage_fraction": 0.5},
                    {"id": "optimistic", "limit_participation": 0.5, "market_slippage_fraction": 0.0}],
                    "strategies": catalog["strategies"], "execution_modes": ["market", "limit", "stop"],
                    "live_enabled": False, "requirements": "first prepare a Market Replay dataset"}); return
            if path == "/api/backtest/jobs/status":
                job_id = query.get("job_id", [""])[0]
                with BACKTEST_JOBS_LOCK:
                    job = dict(BACKTEST_JOBS.get(job_id, {}))
                if job:
                    self._json(200, job)
                else:
                    self._json(404, {"error": "backtest_job_not_found"})
                return
            if path == "/api/backtest/result":
                run_id = query.get("run_id", [""])[0]
                if not re.fullmatch(r"[0-9a-f]{32}", run_id):
                    self._json(400, {"error": "invalid_backtest_run_id"}); return
                root = (PRIVATE_DIR / "backtests").resolve()
                target = (root / f"{run_id}.json").resolve()
                if not target.is_relative_to(root) or not target.is_file():
                    self._json(404, {"error": "backtest_result_not_found"}); return
                data = json.loads(target.read_text(encoding="utf-8"))
                if data.get("run_id") != run_id or data.get("orders_enabled") is not False:
                    self._json(409, {"error": "backtest_result_integrity_error"}); return
                result_body = {key: value for key, value in data.items()
                               if key not in {"run_id", "schema_version", "result_hash"}}
                digest = hashlib.sha256(json.dumps(result_body, sort_keys=True,
                    separators=(",", ":"), allow_nan=False).encode()).hexdigest()
                if digest != data.get("result_hash") or not digest.startswith(run_id):
                    self._json(409, {"error": "backtest_result_hash_mismatch"}); return
                self._json(200, data); return
            if path == "/api/strategy/live":
                symbol = query.get("symbol", [""])[0]
                if symbol not in liquidity_symbols():
                    self._json(400, {"error": "symbol_not_in_active_collector_selection"}); return
                try: limit = int(query.get("limit", ["500"])[0])
                except ValueError: raise ValueError("invalid_strategy_limit")
                if not 100 <= limit <= 1500: raise ValueError("strategy_limit_out_of_range")
                strategy=StrategyEngine(strategy_config_from_query(query))
                started=time.perf_counter_ns(); day=datetime.now(timezone.utc).date().isoformat()
                source=liquidity_engine().feature_events(symbol,day,limit)
                micro=MicrostructureFeatureEngine(MicrostructureConfig(symbol=symbol,mode="LIVE",tick_size=instrument_spec(symbol).tick_size))
                intelligence_engine=QuantitativeIntelligenceEngine();vector=None;intel_result=None
                for row in source["events"]:
                    vector=micro.on_event(normalize_market_event(row,origin="live"))
                    intel_result=intelligence_engine.observe(vector,event=row,now_ns=time.time_ns(),input_complete=False,
                        source_truncated=source["source_truncated"])
                result=build_strategy_response(vector,intel_result,now_ns=time.time_ns(),engine=strategy)
                result["request_diagnostics"]={"events_processed":len(source["events"]),
                    "source_truncated":source["source_truncated"],"processing_elapsed_ns":time.perf_counter_ns()-started,
                    "full_session_or_feed_claimed":False,"signals_persisted":False}
                self._json(200,result); return
            if path == "/api/strategy/replay":
                run_id=query.get("run_id",[""])[0]
                try: cursor=int(query.get("cursor_order",["-1"])[0])
                except ValueError: raise ValueError("invalid_strategy_cursor")
                started=time.perf_counter_ns(); replay=replay_engine(); info=replay.info(run_id)
                symbol=info["manifest"].get("symbol")
                if symbol not in liquidity_symbols():
                    self._json(400,{"error":"replay_symbol_not_in_active_collector_selection"}); return
                strategy=StrategyEngine(strategy_config_from_query(query))
                micro=MicrostructureFeatureEngine(MicrostructureConfig(symbol=symbol,mode="REPLAY",tick_size=instrument_spec(symbol).tick_size))
                intelligence_engine=QuantitativeIntelligenceEngine();vector=None;intel_result=None;count=0
                virtual_now_ns=None
                for event in replay.iter_events_through(run_id,cursor,max_events=200_000):
                    vector=micro.on_event(event)
                    virtual_now_ns=(event.replay_virtual_ns if type(event.replay_virtual_ns) is int
                                    else event.receive_utc_ns)
                    manifest=info["manifest"]
                    truncated=bool(manifest.get("ingestion_truncated") or manifest.get("truncated"))
                    intel_result=intelligence_engine.observe(vector,event=event.payload,now_ns=virtual_now_ns,
                        input_complete=event.replay_prefix_complete,source_truncated=truncated)
                    count+=1
                result=build_strategy_response(vector,intel_result,now_ns=virtual_now_ns,engine=strategy)
                result.update({"run_id":run_id,"cursor_order":cursor,"future_events_used":0,
                    "prefix_guard":"order_index <= cursor_order",
                    "evaluation_clock":"replay_virtual_elapsed" if virtual_now_ns is not None else "replay_receive_fallback",
                    "evaluation_time_ns":virtual_now_ns,"request_diagnostics":{"events_processed":count,
                    "event_count":info["event_count"],"processing_elapsed_ns":time.perf_counter_ns()-started,
                    "source_truncated":bool(info["manifest"].get("ingestion_truncated") or info["manifest"].get("truncated")),
                    "full_session_or_feed_claimed":False,"signals_persisted":False}})
                self._json(200,result); return
            if path == "/api/replay/advance":
                run_id = query.get("run_id", [""])[0]
                cursor = int(query.get("cursor_order", ["0"])[0])
                mode = query.get("mode", ["event"])[0]
                value = int(query.get("value", ["1"])[0])
                if mode == "event":
                    result = replay_engine().advance_events(run_id, cursor, value)
                elif mode == "time":
                    result = replay_engine().advance_time(run_id, cursor, value)
                else:
                    raise ValueError("invalid_replay_advance_mode")
                self._json(200, result); return
            if path == "/api/market/events":
                kind = query.get("event_type", ["tick"])[0]
                symbol = query.get("symbol", ["WINZ26"])[0]
                day = query.get("date", [datetime.now(timezone.utc).date().isoformat()])[0]
                offset = int(query.get("offset", ["0"])[0]); limit = int(query.get("limit", ["100"])[0])
                f = int(query["from_msc"][0]) if query.get("from_msc", [None])[0] else None
                t = int(query["to_msc"][0]) if query.get("to_msc", [None])[0] else None
                result = event_page(kind, symbol, day, offset, limit, f, t)
                if query.get("format", [""])[0] == "csv":
                    fields = ["event_type", "symbol", "source", "source_time_msc", "ea_time_msc", "last", "volume", "volume_real", "bid", "ask", "flags", "levels"]
                    import csv
                    import io
                    out = io.StringIO(); writer = csv.DictWriter(out, fieldnames=fields, extrasaction="ignore"); writer.writeheader()
                    for row in result["rows"]:
                        writer.writerow({**row, "flags": json.dumps(row.get("flags")), "levels": json.dumps(row.get("levels"))})
                    self._send(200, "text/csv; charset=utf-8", out.getvalue().encode(), f"{symbol}_{kind}_{day}.csv"); return
                self._json(200, result); return
            if path == "/api/market/latest":
                kind = query.get("event_type", ["tick"])[0]
                symbol = query.get("symbol", ["WINZ26"])[0]
                day = query.get("date", [datetime.now(timezone.utc).date().isoformat()])[0]
                limit = int(query.get("limit", ["300"])[0])
                self._json(200, latest_events(kind, symbol, day, limit)); return
            if path == "/api/latency":
                self._json(200, latency_sample()); return
            if path == "/api/quality/live":
                self._json(200, quality_snapshot()); return
            if path == "/api/historical/status":
                self._json(200, {"available": False, "read_only": True, "instrumented": False,
                                 "reason": "EA atual não expõe controle remoto de consultas históricas; nenhuma chamada nova será disparada pela plataforma.",
                                 "filters_supported_by_ui": ["COPY_TICKS_ALL", "COPY_TICKS_TRADE", "COPY_TICKS_INFO"],
                                 "required_instrumentation": ["GetLastError", "duration", "ArraySize", "first/last timestamps", "synchronization and subdivision status"]}); return
            if path == "/api/development/prompts":
                entries = []
                if PROMPT_LOG.exists():
                    with PROMPT_LOG.open(encoding="utf-8") as f:
                        for line in f:
                            try:
                                row = json.loads(line); entries.append(row)
                            except json.JSONDecodeError:
                                continue
                self._json(200, {"entries": entries[-200:], "private_only": True}); return
            if path.startswith("/api/b3/jobs/"):
                job_id = path.removeprefix("/api/b3/jobs/")
                with JOBS_LOCK:
                    job = dict(JOBS.get(job_id, {}))
                if job:
                    self._json(200, job)
                else:
                    self._json(404, {"error": "job_not_found"})
                return
            if path.startswith("/audit"):
                status, content_type, body = _audit_routes(path)
                self._send(status, content_type, body); return
            self._json(404, {"error": "not_found"})
        except LoopbackHostError:
            self._json(421, {"error": "loopback_host_required"})
        except ValueError as exc:
            self._json(400, {"error": str(exc)})
        except (OSError, json.JSONDecodeError) as exc:
            self._json(503, {"error": type(exc).__name__})

    def do_HEAD(self):
        self._head_only = True
        self.do_GET()

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            self._validate_host()
            if self.headers.get("X-QSE-Panel") == "1" and not _valid_panel_auth(self.headers.get("Authorization")):
                self._json(401, {"error": "authentication_required"}); return
            origin = self.headers.get("Origin")
            expected_origin_host = self.headers.get("X-Forwarded-Host") if self.headers.get("X-QSE-Panel") == "1" else self.headers.get("Host", "")
            if origin and urlparse(origin).netloc != expected_origin_host:
                self._json(403, {"error": "cross_origin_request_rejected"}); return
            size = int(self.headers.get("Content-Length", "0"))
            if size < 0 or size > MAX_BODY:
                self._json(413, {"error": "body_too_large", "max_bytes": MAX_BODY}); return
            body = self.rfile.read(size)
            if len(body) != size:
                self._json(400, {"error": "incomplete_body"}); return
            if path == "/api/development/prompts":
                record = _record_prompt(_parse_json_body(body))
                self._json(201, {"status": "recorded", **record}); return
            if path == "/api/strategy/profile":
                if size > 16 * 1024:
                    self._json(413, {"error": "strategy_profile_too_large"}); return
                payload = _parse_json_body(body)
                symbol = payload.get("symbol")
                if symbol not in liquidity_symbols():
                    self._json(400, {"error": "symbol_not_in_active_collector_selection"}); return
                params = payload.get("strategy_parameters")
                if not isinstance(params, dict):
                    self._json(400, {"error": "strategy_parameters_object_required"}); return
                allowed = set(asdict(StrategyConfig()))
                if set(params) - allowed:
                    self._json(400, {"error": "invalid_strategy_parameters"}); return
                disabled = params.get("disabled_strategy_ids", [])
                known = {item["strategy_id"] for item in StrategyEngine().catalog()["strategies"]}
                if (not isinstance(disabled, list) or any(not isinstance(item, str) for item in disabled)
                        or set(disabled) - known):
                    self._json(400, {"error": "unknown_disabled_strategy_id"}); return
                profile = save_strategy_profile(PRIVATE_DIR / "paper_trading" / "strategy_profiles.json",
                    symbol, params)
                self._json(200, {"symbol": symbol, "strategy_parameters": profile,
                    "status": "applied_to_paper_runtime_and_mt5_chart", "orders_enabled": False,
                    "live_trading_enabled": False}); return
            if path == "/api/backtest/run":
                payload = _parse_json_body(body)
                run_id = payload.get("replay_run_id")
                if not isinstance(run_id, str) or not re.fullmatch(r"[0-9a-f]{64}", run_id):
                    self._json(400, {"error": "valid_replay_run_id_required"}); return
                with BACKTEST_JOBS_LOCK:
                    if len(BACKTEST_JOBS) >= 100:
                        for old_id in list(BACKTEST_JOBS):
                            if BACKTEST_JOBS[old_id].get("status") in {"ready", "failed"}:
                                del BACKTEST_JOBS[old_id]
                                if len(BACKTEST_JOBS) < 80:
                                    break
                    job_id = secrets.token_hex(12)
                    BACKTEST_JOBS[job_id] = {"job_id": job_id, "status": "queued",
                        "created_at_utc": utc_now(), "replay_run_id": run_id,
                        "mode": "BACKTEST", "read_only": True, "orders_enabled": False,
                        "progress": {"phase": "queued", "elapsed_seconds": 0.0}}
                BACKTEST_EXECUTOR.submit(_run_backtest_job, job_id, run_id, payload)
                self._json(202, {"job_id": job_id, "status": "queued", "read_only": True,
                    "orders_enabled": False, "poll": f"/api/backtest/jobs/status?job_id={job_id}"}); return
            if path == "/api/b3/import":
                target_date = self.headers.get("X-B3-Date", "2026-12-08")
                if not DATE_RE.fullmatch(target_date):
                    self._json(400, {"error": "invalid_date"}); return
                try:
                    datetime.strptime(target_date, "%Y-%m-%d")
                except ValueError:
                    self._json(400, {"error": "invalid_date"}); return
                if self.headers.get_content_type() != "application/zip":
                    self._json(415, {"error": "application_zip_required"}); return
                _validate_b3_zip(body)
                UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
                digest = hashlib.sha256(body).hexdigest()
                archive_path = UPLOAD_DIR / f"{digest}.zip"
                if not archive_path.exists():
                    tmp = archive_path.with_suffix(".zip.tmp")
                    tmp.write_bytes(body); os.replace(tmp, archive_path)
                job_id = secrets.token_hex(8)
                with JOBS_LOCK:
                    JOBS[job_id] = {"id": job_id, "status": "queued", "created_at_utc": utc_now(),
                                    "target_date": target_date, "archive_sha256": digest,
                                    "source": "user_uploaded_archive", "read_only": True}
                EXECUTOR.submit(_compute_b3_job, job_id, archive_path, target_date)
                self._json(202, {"job_id": job_id, "status": "queued", "read_only": True,
                                 "poll": f"/api/b3/jobs/{job_id}", "archive_sha256": digest}); return
            if path == "/api/replay/open":
                payload = _parse_json_body(body)
                symbol = payload.get("symbol")
                if not isinstance(symbol, str) or symbol not in liquidity_symbols():
                    raise ValueError("symbol_not_in_active_collector_selection")
                day, start, end = payload.get("date"), payload.get("start_brt"), payload.get("end_brt")
                if not all(isinstance(value, str) for value in (day, start, end)):
                    raise ValueError("date_and_BRT_range_required")
                from_ns, to_ns = _local_receive_window(day, start, end)
                job_id = secrets.token_hex(12)
                with REPLAY_JOBS_LOCK:
                    # Keep the async job registry bounded; completed status can be reopened.
                    if len(REPLAY_JOBS) >= 100:
                        for old_id in list(REPLAY_JOBS):
                            if REPLAY_JOBS[old_id].get("status") in {"ready", "failed"}:
                                del REPLAY_JOBS[old_id]
                                if len(REPLAY_JOBS) < 80:
                                    break
                    REPLAY_JOBS[job_id] = {"job_id": job_id, "status": "queued", "created_at_utc": utc_now(),
                                           "symbol": symbol, "date": day, "timeline_basis": "BRT request converted to UTC receive time; source_time_msc unconverted",
                                           "elapsed_seconds": 0.0,
                                           "progress": {"phase": "queued", "elapsed_seconds": 0.0},
                                           "read_only": True}
                REPLAY_EXECUTOR.submit(_prepare_replay_job, job_id, symbol, from_ns, to_ns)
                self._json(202, {"job_id": job_id, "status": "queued", "read_only": True,
                                 "poll": f"/api/replay/jobs/status?job_id={job_id}"}); return
            self._json(404, {"error": "not_found"})
        except LoopbackHostError:
            self._json(421, {"error": "loopback_host_required"})
        except ValueError as exc:
            self._json(400, {"error": str(exc)})
        except Exception as exc:
            self._json(500, {"error": type(exc).__name__})

    def do_OPTIONS(self):
        self._json(405, {"error": "method_not_allowed"})

    def _validate_host(self):
        host = self.headers.get("Host", "").lower()
        port = self.server.server_port
        if host not in {f"127.0.0.1:{port}", f"localhost:{port}", f"[::1]:{port}"}:
            raise LoopbackHostError


class LocalServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 64


class LoopbackHostError(Exception):
    pass


async def _ws_client(websocket):
    try:
        public = (websocket.request.headers.get("Origin") == "https://plotfix.com.br"
                  and not _valid_panel_auth(websocket.request.headers.get("Authorization")))
        while True:
            snapshot = status_snapshot()
            await websocket.send(json.dumps(_public_status(snapshot) if public else snapshot, ensure_ascii=False))
            await asyncio.sleep(2.5)
    except Exception:
        return


async def _serve_ws(host: str, port: int):
    async with serve(_ws_client, host, port, origins=[None, f"http://127.0.0.1:{HTTP_PORT}", f"http://localhost:{HTTP_PORT}", "https://plotfix.com.br"],
                     max_size=64 * 1024, max_queue=4, ping_interval=20, ping_timeout=20):
        await asyncio.Future()


def main():
    global STATUS_URL, B3_URL, DATA_DIR, REPORTS, UPLOAD_DIR, PRIVATE_DIR, PROMPT_LOG, WS_PORT, HTTP_PORT
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=HTTP_PORT)
    parser.add_argument("--ws-host", default="127.0.0.1")
    parser.add_argument("--ws-port", type=int, default=WS_PORT)
    parser.add_argument("--status-url", default=STATUS_URL)
    parser.add_argument("--b3-url", default=B3_URL)
    parser.add_argument("--data-dir", type=Path, default=DATA_DIR)
    parser.add_argument("--reports-dir", type=Path, default=REPORTS)
    args = parser.parse_args()
    if args.host not in ("127.0.0.1", "::1") or args.ws_host not in ("127.0.0.1", "::1"):
        raise SystemExit("Somente bind loopback permitido nesta etapa; publicação externa requer autorização e autenticação.")
    STATUS_URL, B3_URL = args.status_url, args.b3_url
    DATA_DIR, REPORTS = args.data_dir.resolve(), args.reports_dir.resolve()
    UPLOAD_DIR = ROOT / "runtime" / "web_uploads"
    PRIVATE_DIR = ROOT / "runtime" / "web_private"
    PROMPT_LOG = PRIVATE_DIR / "development_prompts.jsonl"
    WS_PORT, HTTP_PORT = args.ws_port, args.port
    httpd = LocalServer((args.host, args.port), Handler)
    snapshot_thread = threading.Thread(target=_snapshot_loop, daemon=True, name="qse-audit-snapshots")
    snapshot_thread.start()
    ws_thread = threading.Thread(target=lambda: asyncio.run(_serve_ws(args.ws_host, args.ws_port)),
                                 daemon=True, name="qse-status-websocket")
    ws_thread.start()
    print(f"QSE web {APP_VERSION} listening on http://{args.host}:{args.port} and ws://{args.ws_host}:{args.ws_port}; loopback only")
    try:
        httpd.serve_forever(poll_interval=0.5)
    finally:
        httpd.server_close()


if __name__ == "__main__":
    main()
