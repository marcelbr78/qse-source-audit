"""Causal, read-only microstructure features over the shared MarketEvent contract.

The engine only consumes observations. It never infers individual order actions from
MBP snapshots and never converts the raw MT5 source clock.
"""
from __future__ import annotations

from bisect import bisect_right
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import heapq
import json
import math
import statistics
from typing import Any, Iterable

from auditor.liquidity_engine import _book_sides, _tick_direction, _is_trade_tick
from auditor.liquidity_metrics import book_imbalance as _canonical_book_imbalance
from auditor.liquidity_metrics import microprice as _canonical_microprice
from auditor.liquidity_metrics import order_flow_imbalance as _canonical_ofi
from auditor.liquidity_metrics import spread as _canonical_spread
from engine_interfaces import MarketEvent

ENGINE_VERSION = "1.0.0"
VECTOR_SCHEMA_VERSION = 1
DEFAULT_TIME_WINDOWS_MS = (100, 250, 500, 1_000, 2_000, 5_000, 10_000,
                           30_000, 60_000, 300_000)
DEFAULT_EVENT_WINDOWS = (50, 100, 500)
DEFAULT_VOLUME_WINDOWS = (100.0, 500.0, 1_000.0)
MAX_ROLLING_EVENTS = 100_000
MAX_NORMALIZER_VALUES = 2_048
MAX_TRADE_SIZES = 512
MAX_PROFILE_LEVELS = 8_192


@dataclass(frozen=True)
class FeatureSpec:
    feature_id: str
    formula: str
    unit: str
    data_class: str
    source: str
    complexity: str = "O(1) amortized per event"
    limitations: str = ""


def _spec(feature_id: str, formula: str, unit: str, data_class: str = "derived_math",
          source: str = "MarketEvent", complexity: str = "O(1) amortized per event",
          limitations: str = "") -> FeatureSpec:
    return FeatureSpec(feature_id, formula, unit, data_class, source, complexity, limitations)


BASE_SPECS = {
    "midprice": _spec("midprice", "(best_bid + best_ask) / 2", "price", "directly_observed", "observed bid/ask"),
    "microprice": _spec("microprice", "(ask*bid_size + bid*ask_size)/(bid_size+ask_size)", "price", limitations="Requires observed top-level MBP sizes."),
    "microprice_deviation": _spec("microprice_deviation", "microprice - midprice", "price"),
    "microprice_deviation_ticks": _spec("microprice_deviation_ticks", "(microprice - midprice)/configured_tick_size", "ticks", limitations="Invalid until tick_size is explicitly configured."),
    "spread_absolute": _spec("spread_absolute", "best_ask - best_bid", "price", "directly_observed", "observed bid/ask"),
    "spread_relative": _spec("spread_relative", "(best_ask - best_bid)/midprice", "ratio"),
    "spread_change_snapshot": _spec("spread_change_snapshot", "current observed spread - previous observed snapshot spread", "price", "proxy_inference", "consecutive MBP snapshots", limitations="Snapshot sampling can omit intermediate spread changes."),
    "volatility_scaled_return_1000ms": _spec("volatility_scaled_return_1000ms", "1s log return / 1s realized volatility", "ratio", limitations="Causal descriptive scaling only; invalid if volatility is zero or the window incomplete."),
    "book_depth_bid": _spec("book_depth_bid", "sum displayed bid volume over captured levels", "MT5 volume", "directly_observed", "observed MBP"),
    "book_depth_ask": _spec("book_depth_ask", "sum displayed ask volume over captured levels", "MT5 volume", "directly_observed", "observed MBP"),
    "book_imbalance_l1": _spec("book_imbalance_l1", "(bid_1-ask_1)/(bid_1+ask_1)", "ratio"),
    "queue_imbalance_l1": _spec("queue_imbalance_l1", "(best_bid_size-best_ask_size)/(best_bid_size+best_ask_size)", "ratio", limitations="Descriptive visible queue-size imbalance, not a priority or queue-position estimate."),
    "book_imbalance_l5": _spec("book_imbalance_l5", "(sum bid[1:5]-sum ask[1:5])/sum both sides[1:5]", "ratio"),
    "book_imbalance_l10": _spec("book_imbalance_l10", "(sum bid[1:10]-sum ask[1:10])/sum both sides[1:10]", "ratio"),
    "weighted_depth_imbalance": _spec("weighted_depth_imbalance", "sum(w_i*bid_i)-sum(w_i*ask_i), divided by weighted total; w_i=2^(-i)", "ratio", limitations="Weights are an experimental adaptation."),
    "mlofi_mbp_proxy": _spec("mlofi_mbp_proxy", "Level-wise CK&S OFI formula over consecutive observed MBP ranks; summed vector also returned", "MT5 volume", "proxy_inference", "consecutive MBP snapshots", limitations="Rank alignment is not order-level flow; visible levels can shift and snapshots may omit events."),
    "book_slope_bid": _spec("book_slope_bid", "OLS slope of displayed volume against distance from mid across visible bid levels", "volume/price", limitations="Cross-level shape proxy; tick size is not inferred."),
    "book_slope_ask": _spec("book_slope_ask", "OLS slope of displayed volume against distance from mid across visible ask levels", "volume/price", limitations="Cross-level shape proxy; tick size is not inferred."),
    "liquidity_concentration_bid": _spec("liquidity_concentration_bid", "max(level volume)/sum(side volume)", "ratio"),
    "liquidity_concentration_ask": _spec("liquidity_concentration_ask", "max(level volume)/sum(side volume)", "ratio"),
    "liquidity_concentration_hhi_bid": _spec("liquidity_concentration_hhi_bid", "sum((level volume/side total)^2)", "ratio"),
    "liquidity_concentration_hhi_ask": _spec("liquidity_concentration_hhi_ask", "sum((level volume/side total)^2)", "ratio"),
    "liquidity_concentration_distance_bid": _spec("liquidity_concentration_distance_bid", "midprice - price of largest bid level", "price"),
    "liquidity_concentration_distance_ask": _spec("liquidity_concentration_distance_ask", "price of largest ask level - midprice", "price"),
    "liquidity_asymmetry": _spec("liquidity_asymmetry", "bid concentration share - ask concentration share", "ratio"),
    "liquidity_persistence_levels": _spec("liquidity_persistence_levels", "visible (side,price,size) tuples unchanged in consecutive snapshots", "levels", "proxy_inference", "consecutive observed MBP", limitations="Persistence of displayed aggregate size is not persistence of an individual order."),
    "liquidity_resilience_proxy": _spec("liquidity_resilience_proxy", "positive common-price visible-size increase divided by the most recent observed total-depth reduction", "ratio", "proxy_inference", "consecutive observed MBP", limitations="Snapshot differences do not prove replenishing order events or causality; one pending depletion is retained."),
    "liquidity_withdrawal_proxy": _spec("liquidity_withdrawal_proxy", "sum(max(0,old size-new size)) at common visible prices in consecutive snapshots", "MT5 volume", "proxy_inference", "consecutive observed MBP", limitations="Not an individual cancel event."),
    "liquidity_replenishment_proxy": _spec("liquidity_replenishment_proxy", "sum(max(0,new size-old size)) at common visible prices in consecutive snapshots", "MT5 volume", "proxy_inference", "consecutive observed MBP", limitations="Not an individual add or refill event."),
    "volume_delta_session": _spec("volume_delta_session", "sum(explicit buy-flag volume) - sum(explicit sell-flag volume)", "MT5 volume"),
    "cumulative_volume_delta_session": _spec("cumulative_volume_delta_session", "running sum of explicitly classified signed volume; reset by session", "MT5 volume"),
    "signed_trade_imbalance_session": _spec("signed_trade_imbalance_session", "(explicit buy volume-explicit sell volume)/(explicit buy+sell volume)", "ratio"),
    "trade_size_mean": _spec("trade_size_mean", "arithmetic mean of last bounded observed trade sizes", "MT5 volume"),
    "trade_size_median": _spec("trade_size_median", "median of last bounded observed trade sizes", "MT5 volume", complexity="O(n log n) on bounded sample"),
    "trade_size_p95": _spec("trade_size_p95", "nearest-rank 95th percentile of last bounded observed trade sizes", "MT5 volume", complexity="O(n log n) on bounded sample"),
    "session_vwap": _spec("session_vwap", "sum(observed trade price*volume)/sum(observed trade volume); reset by session", "price"),
    "volume_profile_session": _spec("volume_profile_session", "observed trade volume grouped by raw trade price; bounded at max levels", "MT5 volume", limitations="Truncation flag is set if the unique-price bound is reached."),
    "aggressor_run_length": _spec("aggressor_run_length", "consecutive observed trades with the same explicit MqlTick flag direction", "trades"),
    "aggressor_run_volume": _spec("aggressor_run_volume", "sum volume in current explicit-direction run", "MT5 volume"),
    "source_clock_features": _spec("source_clock_features", "Disabled until MT5 source timestamp semantics are independently validated", "unavailable", "unavailable", "source_time_msc", limitations="Original source_time_msc is preserved, but never converted or used for durations."),
    "ofi_bbo_snapshot": _spec("ofi_bbo_snapshot", "Top-of-book CK&S event formula applied to consecutive observed snapshots", "MT5 volume", "proxy_inference", "consecutive MBP snapshots", limitations="Snapshot proxy; intermediate order events are not observed."),
    "absorption_proxy": _spec("absorption_proxy", "abs(explicit signed-trade imbalance)/(1+abs(last_mid-first_mid)/tick_size)", "dimensionless proxy", "proxy_inference", "explicit flags + observed quote", limitations="Uses observed price displacement in contract ticks; does not prove passive absorption or hidden liquidity."),
    "liquidity_exhaustion_proxy": _spec("liquidity_exhaustion_proxy", "Disabled pending validated causal linkage of depth shocks to trades", "unavailable", "proxy_inference", "MBP + trades"),
    "liquidity_sweep_proxy": _spec("liquidity_sweep_proxy", "Disabled without event-level trade-to-depth consumption linkage", "unavailable", "proxy_inference", "MBP + trades"),
    "price_flow_divergence_proxy": _spec("price_flow_divergence_proxy", "Disabled until adequate concurrent receive-time pairs exist", "unavailable", "proxy_inference", "signed trades + quotes"),
    "regime_experimental": _spec("regime_experimental", "Past-only descriptive thresholds with explicit insufficient states", "categorical", "derived_math", "causal rolling history", limitations="Experimental, uncalibrated and not a trading signal."),
    "source_timestamp_status": _spec("source_timestamp_status", "source_time_msc is preserved without conversion; dependent calculations disabled", "status", "unavailable", "source_time_msc"),
}

TIME_FEATURE_FORMULAS = {
    "trade_intensity": ("explicitly flagged trade ticks / window seconds", "trades/s", "derived_math"),
    "volume_intensity": ("observed trade volume / window seconds", "MT5 volume/s", "derived_math"),
    "volume_delta": ("sum(explicit buy volume) - sum(explicit sell volume)", "MT5 volume", "derived_math"),
    "signed_trade_imbalance": ("(explicit buy volume-explicit sell volume)/(explicit buy+sell volume)", "ratio", "derived_math"),
    "book_update_intensity": ("observed MBP snapshots / window seconds", "snapshots/s", "derived_math"),
    "ofi_mbp_proxy": ("sum of BBO snapshot OFI proxies in window", "MT5 volume", "proxy_inference"),
    "realized_volatility": ("sqrt(sum squared log returns of observed mid updates)", "log-return", "derived_math"),
    "price_return": ("log(last observed mid / first observed mid in window)", "log-return", "derived_math"),
    "price_velocity": ("sum observed mid changes / configured window seconds", "price/s", "derived_math"),
    "price_efficiency": ("absolute net mid change / sum absolute observed mid changes", "ratio", "derived_math"),
    "flow_price_correlation": ("Pearson correlation of paired observed mid change and explicit signed trade volume", "correlation", "derived_math"),
    "volatility_scaled_return": ("window log-return / realized volatility in the same observed window", "ratio", "derived_math"),
}


@dataclass(frozen=True)
class MicrostructureConfig:
    symbol: str
    mode: str
    tick_size: float | None = None
    time_windows_ms: tuple[int, ...] = DEFAULT_TIME_WINDOWS_MS
    event_windows: tuple[int, ...] = DEFAULT_EVENT_WINDOWS
    volume_windows: tuple[float, ...] = DEFAULT_VOLUME_WINDOWS
    max_events: int = MAX_ROLLING_EVENTS
    warmup_observations: int = 20
    gap_threshold_ms: int = 2_000
    expected_levels_per_side: int = 10
    session_start_complete: bool = False

    def __post_init__(self):
        if self.mode not in {"LIVE", "REPLAY"}:
            raise ValueError("mode_must_be_LIVE_or_REPLAY")
        if not self.symbol or len(self.symbol) > 32:
            raise ValueError("invalid_symbol")
        if self.tick_size is not None and (not math.isfinite(self.tick_size) or self.tick_size <= 0):
            raise ValueError("tick_size_must_be_positive_finite")
        if self.max_events < 100 or self.max_events > MAX_ROLLING_EVENTS:
            raise ValueError("max_events_out_of_range")
        if any(type(x) is not int or x <= 0 for x in self.time_windows_ms):
            raise ValueError("invalid_time_windows")
        if any(type(x) is not int or x <= 0 for x in self.event_windows):
            raise ValueError("invalid_event_windows")
        if any(not math.isfinite(float(x)) or float(x) <= 0 for x in self.volume_windows):
            raise ValueError("invalid_volume_windows")


class _RollingWindow:
    FIELDS = ("events", "trades", "books", "buy", "sell", "unknown", "volume", "signed",
              "ofi", "rv", "abs_move", "pair_n", "dx", "flow", "dx2", "flow2", "dxflow")

    def __init__(self, duration_ns: int, max_events: int):
        self.duration_ns = duration_ns
        self.max_events = max_events
        self.rows: deque[dict] = deque()
        self.mid_observations: deque[tuple[int, float]] = deque()
        self.next_ordinal = 0
        self.totals = {name: 0.0 for name in self.FIELDS}

    def add(self, timestamp_ns: int, row: dict) -> None:
        item = {"t": timestamp_ns, "_ordinal": self.next_ordinal, **row}
        self.next_ordinal += 1
        self.rows.append(item)
        if item.get("mid") is not None:
            self.mid_observations.append((item["_ordinal"], item["mid"]))
        for name in self.FIELDS:
            self.totals[name] += float(item.get(name, 0.0) or 0.0)
        cutoff = timestamp_ns - self.duration_ns
        while self.rows and (self.rows[0]["t"] < cutoff or len(self.rows) > self.max_events):
            old = self.rows.popleft()
            if old.get("mid") is not None and self.mid_observations and self.mid_observations[0][0] == old["_ordinal"]:
                self.mid_observations.popleft()
            for name in self.FIELDS:
                self.totals[name] -= float(old.get(name, 0.0) or 0.0)
            # A return crossing the left edge is outside this interval.
            if self.rows:
                first = self.rows[0]
                if first.get("return_from_ns") == old["t"]:
                    for name in ("rv", "abs_move", "pair_n", "dx", "dx2", "dxflow"):
                        self.totals[name] -= float(first.get(name, 0.0) or 0.0)
                    first["rv"] = first["abs_move"] = first["pair_n"] = 0.0
                    first["dx"] = first["dx2"] = first["dxflow"] = 0.0
                    first["return_from_ns"] = None

    def values(self) -> dict:
        return {key: max(0.0, value) if key not in {"signed", "ofi", "dx", "flow", "dxflow"}
                else value for key, value in self.totals.items()}

    def first_mid(self) -> float | None:
        return self.mid_observations[0][1] if self.mid_observations else None


class _RollingEventWindow:
    """O(1) rolling totals for the last N observed events."""

    def __init__(self, capacity: int):
        self.capacity = capacity
        self.rows: deque[dict] = deque()
        self.buy = self.sell = 0.0
        self.trades = 0

    def clear(self) -> None:
        self.rows.clear()
        self.buy = self.sell = 0.0
        self.trades = 0

    def add(self, row: dict) -> None:
        if len(self.rows) == self.capacity:
            old = self.rows.popleft()
            self.buy -= old["buy"]
            self.sell -= old["sell"]
            self.trades -= int(old["trade"])
        self.rows.append(row)
        self.buy += row["buy"]
        self.sell += row["sell"]
        self.trades += int(row["trade"])

    @property
    def count(self) -> int:
        return len(self.rows)


class _RollingVolumeWindow:
    """Shortest recent trade suffix reaching a target volume, bounded by N trades."""

    def __init__(self, target: float, capacity: int):
        self.target = target
        self.capacity = capacity
        self.rows: deque[tuple[int, dict]] = deque()
        self.min_times: deque[tuple[int, int]] = deque()
        self.max_times: deque[tuple[int, int]] = deque()
        self.next_index = 0
        self.volume = self.buy = self.sell = self.signed = 0.0

    def clear(self) -> None:
        self.rows.clear(); self.min_times.clear(); self.max_times.clear()
        self.next_index = 0
        self.volume = self.buy = self.sell = self.signed = 0.0

    def _remove_oldest(self) -> None:
        index, row = self.rows.popleft()
        self.volume -= row["volume"]
        self.buy -= row["buy"]
        self.sell -= row["sell"]
        self.signed -= row["signed"]
        if self.min_times and self.min_times[0][0] == index:
            self.min_times.popleft()
        if self.max_times and self.max_times[0][0] == index:
            self.max_times.popleft()

    def add(self, row: dict) -> None:
        index = self.next_index
        self.next_index += 1
        self.rows.append((index, row))
        self.volume += row["volume"]
        self.buy += row["buy"]
        self.sell += row["sell"]
        self.signed += row["signed"]
        stamp = row.get("time_ns")
        if stamp is not None:
            while self.min_times and self.min_times[-1][1] > stamp:
                self.min_times.pop()
            while self.max_times and self.max_times[-1][1] < stamp:
                self.max_times.pop()
            self.min_times.append((index, stamp))
            self.max_times.append((index, stamp))
        while len(self.rows) > self.capacity:
            self._remove_oldest()
        while len(self.rows) > 1 and self.volume - self.rows[0][1]["volume"] >= self.target:
            self._remove_oldest()

    @property
    def count(self) -> int:
        return len(self.rows)

    @property
    def coverage_ms(self) -> float | None:
        if not self.min_times or not self.max_times:
            return None
        return (self.max_times[0][1] - self.min_times[0][1]) / 1_000_000


class CausalNormalizer:
    """Bounded past-only normalizer with amortized reference-stat refresh."""
    def __init__(self, capacity: int = MAX_NORMALIZER_VALUES, warmup: int = 20,
                 alpha: float = 0.1, refresh_every: int = 64):
        self.values: deque[float] = deque(maxlen=capacity)
        self.warmup = warmup
        self.alpha = alpha
        self.refresh_every = max(1, refresh_every)
        self.ewma: float | None = None
        self._reference: dict | None = None
        self._reference_total = 0
        self.total_observations = 0

    def observe(self, value: float | None) -> dict:
        if value is None or not math.isfinite(value):
            return {"valid": False, "reason": "current_value_unavailable", "n_prior": len(self.values)}
        prior_n = len(self.values)
        result = {"valid": prior_n >= self.warmup, "n_prior": prior_n,
                  "zscore": None, "mad_zscore": None, "causal_percentile": None,
                  "ewma_prior": self.ewma,
                  "reason": None if prior_n >= self.warmup else "normalizer_warmup"}
        if prior_n >= self.warmup and (self._reference is None or self.total_observations-self._reference_total >= self.refresh_every):
            prior = sorted(self.values)
            mean = statistics.fmean(prior)
            sd = statistics.pstdev(prior)
            med = statistics.median(prior)
            mad = statistics.median(abs(x - med) for x in prior)
            self._reference = {"sorted": prior, "mean": mean, "std": sd, "median": med, "mad": mad}
            self._reference_total = self.total_observations
        if self._reference is not None:
            ref=self._reference
            result["reference_n"] = len(ref["sorted"])
            result["reference_age_events"] = self.total_observations-self._reference_total
            result["rolling_mean_prior"] = ref["mean"]
            result["rolling_std_prior"] = ref["std"]
            result["median_prior"] = ref["median"]
            result["mad_prior"] = ref["mad"]
            result["zscore"] = (value-ref["mean"])/ref["std"] if ref["std"]>0 else None
            result["mad_zscore"] = (0.67448975*(value-ref["median"])/ref["mad"]) if ref["mad"]>0 else None
            # The reference is already sorted and frozen from the past-only
            # prefix. bisect_right preserves the prior <= tie convention while
            # avoiding a full scan of the bounded history on every event.
            result["causal_percentile"] = bisect_right(ref["sorted"], value)/len(ref["sorted"])
        self.values.append(value)
        self.total_observations += 1
        self.ewma = value if self.ewma is None else self.alpha * value + (1 - self.alpha) * self.ewma
        result["ewma_including_current"] = self.ewma
        return result


class MicrostructureFeatureEngine:
    """Incremental feature engine isolated by symbol, collector session and mode."""

    def __init__(self, config: MicrostructureConfig):
        self.config = config
        self.specs = dict(BASE_SPECS)
        for duration in config.time_windows_ms:
            suffix = f"_{duration}ms"
            for prefix, (formula, unit, data_class) in TIME_FEATURE_FORMULAS.items():
                feature_id = prefix + suffix
                self.specs[feature_id] = _spec(feature_id, formula, unit, data_class,
                    "local receive-time bounded window", limitations="Invalid if the observed window is incomplete or crosses a detected local gap.")
        for count in config.event_windows:
            for feature_id, formula, unit in (
                (f"volume_delta_events_{count}", "explicit signed volume in last N observed events", "MT5 volume"),
                (f"trade_intensity_events_{count}", "explicit trade count / N observed events", "trades/event"),
                (f"signed_trade_imbalance_events_{count}", "(explicit buy-sell volume)/(explicit classified volume) in last N events", "ratio")):
                self.specs[feature_id] = _spec(feature_id, formula, unit, "derived_math", "last N observed events")
        for target in config.volume_windows:
            tag = format(target, "g")
            for feature_id, formula, unit in (
                (f"volume_delta_volume_{tag}", "explicit signed volume in trailing observed volume bucket", "MT5 volume"),
                (f"signed_trade_imbalance_volume_{tag}", "(explicit buy-sell volume)/(explicit classified volume) in trailing observed volume bucket", "ratio")):
                self.specs[feature_id] = _spec(feature_id, formula, unit, "derived_math", "trailing observed volume bucket")
        self.config_hash = hashlib.sha256(json.dumps({
            "engine_version": ENGINE_VERSION, "symbol": config.symbol, "mode": config.mode,
            "tick_size": config.tick_size, "time_windows_ms": config.time_windows_ms,
            "event_windows": config.event_windows, "volume_windows": config.volume_windows,
            "max_events": config.max_events, "warmup": config.warmup_observations,
            "session_start_complete": config.session_start_complete,
        }, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        self.session: str | None = None
        self.position = 0
        self.last_event: MarketEvent | None = None
        self.last_vector: dict | None = None
        self.last_receive_ns: int | None = None
        self.last_mid: float | None = None
        self.last_mid_time_ns: int | None = None
        self.current_book: tuple[list[dict], list[dict]] | None = None
        self.previous_book: tuple[list[dict], list[dict]] | None = None
        self.last_book_receive_ns: int | None = None
        self.last_trade_receive_ns: int | None = None
        self.last_quote_receive_ns: int | None = None
        self.last_snapshot_spread: float | None = None
        self.book_streaks: dict[tuple[str, str, str], tuple[int, int]] = {}
        self.connected: bool | None = None
        self.session_event_count = 0
        self.session_trade_count = 0
        self.session_book_count = 0
        self.session_buy = self.session_sell = self.session_unknown = 0.0
        self.session_volume = self.session_vwap_numerator = 0.0
        self.cvd = 0.0
        self.profile: dict[str, float] = {}
        self.profile_truncated = False
        self.trade_sizes: deque[float] = deque(maxlen=MAX_TRADE_SIZES)
        self.trade_rows: deque[dict] = deque(maxlen=max(config.event_windows) if config.event_windows else 500)
        self.observation_rows: deque[dict] = deque(maxlen=max(config.event_windows) if config.event_windows else 500)
        event_capacity = max(config.event_windows) if config.event_windows else 500
        self.event_window_states = {count: _RollingEventWindow(count) for count in config.event_windows}
        self.volume_window_states = {target: _RollingVolumeWindow(target, event_capacity)
                                     for target in config.volume_windows}
        self.windows = {w: _RollingWindow(w * 1_000_000, config.max_events)
                        for w in config.time_windows_ms}
        self.normalizers: dict[str, CausalNormalizer] = {}
        self.duplicate_ids: deque[tuple] = deque(maxlen=8192)
        self.duplicate_id_set: set[tuple] = set()
        self.duplicate_identity_count = 0
        self.missing_time_count = 0
        self.time_regression_count = 0
        self.gap_count = 0
        self.disconnect_count = 0
        self.invalid_order_count = 0
        self._book_features: dict[str, Any] = {}
        self._last_trade_direction: str | None = None
        self._aggressor_run_length = 0
        self._aggressor_run_volume = 0.0
        self._previous_window_metrics: dict[int, dict] = {}
        self.last_collector_sequence: int | None = None
        self.session_accumulators_complete = bool(config.session_start_complete)
        self.pending_depth_depletion: float | None = None

    def _reset_session(self, session: str) -> None:
        self.session = session
        self.position = 0
        self.last_event = None
        self.last_receive_ns = None
        self.last_mid = None
        self.last_mid_time_ns = None
        self.last_book_receive_ns = None
        self.last_trade_receive_ns = None
        self.last_quote_receive_ns = None
        self.last_snapshot_spread = None
        self.current_book = self.previous_book = None
        self.book_streaks.clear()
        self.connected = None
        self.session_event_count = self.session_trade_count = self.session_book_count = 0
        self.session_buy = self.session_sell = self.session_unknown = 0.0
        self.session_volume = self.session_vwap_numerator = self.cvd = 0.0
        self.profile.clear(); self.profile_truncated = False
        self.trade_sizes.clear(); self.trade_rows.clear(); self.observation_rows.clear()
        for window in self.event_window_states.values(): window.clear()
        for window in self.volume_window_states.values(): window.clear()
        self.windows = {w: _RollingWindow(w * 1_000_000, self.config.max_events)
                        for w in self.config.time_windows_ms}
        self.normalizers.clear()
        self._book_features = {}
        self._last_trade_direction = None
        self._aggressor_run_length = 0; self._aggressor_run_volume = 0.0
        self._previous_window_metrics.clear()
        self.last_collector_sequence = None
        self.session_accumulators_complete = bool(self.config.session_start_complete)
        self.pending_depth_depletion = None

    def _clear_temporal_state(self) -> None:
        self.last_mid = None
        self.last_mid_time_ns = None
        self.last_snapshot_spread = None
        self.current_book = self.previous_book = None
        self.book_streaks.clear()
        self.trade_rows.clear()
        self.observation_rows.clear()
        for window in self.event_window_states.values(): window.clear()
        for window in self.volume_window_states.values(): window.clear()
        for window in self.windows.values():
            window.rows.clear()
            window.mid_observations.clear()
            window.totals = {key: 0.0 for key in window.FIELDS}
        self.normalizers.clear()
        self.session_accumulators_complete = False
        self.pending_depth_depletion = None
        self._previous_window_metrics.clear()

    def _identity(self, event: MarketEvent) -> tuple | None:
        if event.collector_session and event.collector_sequence is not None:
            return (event.collector_session, event.collector_sequence)
        if event.event_id:
            return (event.collector_session or "", event.event_id)
        return None

    def _register_identity(self, identity: tuple | None) -> bool:
        if identity is None:
            return False
        if identity in self.duplicate_id_set:
            self.duplicate_identity_count += 1
            return True
        if len(self.duplicate_ids) == self.duplicate_ids.maxlen:
            removed = self.duplicate_ids.popleft()
            self.duplicate_id_set.discard(removed)
        self.duplicate_ids.append(identity)
        self.duplicate_id_set.add(identity)
        return False

    @staticmethod
    def _float(value: Any) -> float | None:
        try:
            number = float(value)
            return number if math.isfinite(number) else None
        except (TypeError, ValueError, OverflowError):
            return None

    @staticmethod
    def _ratio(numerator: float | None, denominator: float | None) -> float | None:
        if (numerator is None or denominator is None
                or not math.isfinite(numerator) or not math.isfinite(denominator)
                or denominator <= 0):
            return None
        return numerator / denominator

    @staticmethod
    def _side_volume(side: list[dict]) -> float:
        return sum(float(level["volume"]) for level in side)

    def _book_calc(self, event: MarketEvent, timestamp_ns: int | None) -> dict:
        payload = event.payload
        levels = payload.get("levels") if isinstance(payload.get("levels"), list) else []
        bids, asks = _book_sides(levels)
        bids = bids[:self.config.expected_levels_per_side]
        asks = asks[:self.config.expected_levels_per_side]
        old_spread = self.last_snapshot_spread
        prev_bids, prev_asks = self.current_book or ([], [])
        old_top_bids, old_top_asks = prev_bids, prev_asks
        had_previous = self.current_book is not None
        features: dict[str, Any] = {}
        self.last_book_receive_ns = timestamp_ns
        for depth, feature_id in ((1, "book_imbalance_l1"), (5, "book_imbalance_l5"),
                                  (10, "book_imbalance_l10")):
            features[feature_id] = _canonical_book_imbalance(bids, asks, depth)["value"]
        features["queue_imbalance_l1"] = features["book_imbalance_l1"]
        weights = [2.0 ** -i for i in range(max(len(bids), len(asks)))]
        wb = sum(float(x["volume"]) * weights[i] for i, x in enumerate(bids))
        wa = sum(float(x["volume"]) * weights[i] for i, x in enumerate(asks))
        features["weighted_depth_imbalance"] = self._ratio(wb - wa, wb + wa)
        bid_depth, ask_depth = self._side_volume(bids), self._side_volume(asks)
        features["book_depth_bid"], features["book_depth_ask"] = bid_depth, ask_depth
        previous_total_depth = self._side_volume(prev_bids) + self._side_volume(prev_asks)
        depth_delta = (bid_depth + ask_depth) - previous_total_depth if had_previous else None
        if bids and asks:
            bpx, apx = float(bids[0]["price"]), float(asks[0]["price"])
            mid = (bpx + apx) / 2
            spread_decimal = _canonical_spread(bids, asks)
            spr = float(spread_decimal) if spread_decimal is not None else None
            micro_decimal = _canonical_microprice(bids, asks)
            micro = float(micro_decimal) if micro_decimal is not None else None
            features.update(midprice=mid, microprice=micro,
                            microprice_deviation=(micro - mid) if micro is not None else None,
                            microprice_deviation_ticks=((micro - mid) / self.config.tick_size
                                if micro is not None and self.config.tick_size else None),
                            spread_absolute=spr, spread_relative=self._ratio(spr, mid))
            features["spread_change_snapshot"] = spr-old_spread if had_previous and old_spread is not None and spr is not None else None
            self.last_snapshot_spread = spr
        else:
            mid = None
            features.update(midprice=None, microprice=None, microprice_deviation=None,
                            microprice_deviation_ticks=None, spread_absolute=None, spread_relative=None,
                            spread_change_snapshot=None, queue_imbalance_l1=None)
            self.last_snapshot_spread = None
        def side_shape(side, side_name):
            if not side or mid is None:
                return None, None, None
            volumes = [float(x["volume"]) for x in side]
            total = sum(volumes)
            shares = [x / total for x in volumes] if total > 0 else []
            max_i = max(range(len(volumes)), key=volumes.__getitem__) if volumes else 0
            price = float(side[max_i]["price"]) if volumes else mid
            distance = (mid - price) if side_name == "bid" else (price - mid)
            x = [abs(float(level["price"]) - mid) for level in side]
            slope = None
            if len(x) >= 2:
                xm, ym = statistics.fmean(x), statistics.fmean(volumes)
                den = sum((v - xm) ** 2 for v in x)
                if den > 0:
                    slope = sum((a - xm) * (b - ym) for a, b in zip(x, volumes)) / den
            return max(shares) if shares else None, sum(a*a for a in shares), (distance, slope)
        bid_conc, bid_hhi, bid_shape = side_shape(bids, "bid")
        ask_conc, ask_hhi, ask_shape = side_shape(asks, "ask")
        features.update(liquidity_concentration_bid=bid_conc,
                        liquidity_concentration_ask=ask_conc,
                        liquidity_concentration_hhi_bid=bid_hhi,
                        liquidity_concentration_hhi_ask=ask_hhi,
                        liquidity_concentration_distance_bid=bid_shape[0] if bid_shape else None,
                        liquidity_concentration_distance_ask=ask_shape[0] if ask_shape else None,
                        book_slope_bid=bid_shape[1] if bid_shape else None,
                        book_slope_ask=ask_shape[1] if ask_shape else None,
                        liquidity_asymmetry=(bid_conc - ask_conc) if bid_conc is not None and ask_conc is not None else None)
        level_imbalance = []
        for i in range(max(len(bids), len(asks))):
            bv = float(bids[i]["volume"]) if i < len(bids) else None
            av = float(asks[i]["volume"]) if i < len(asks) else None
            level_imbalance.append(self._ratio(bv - av, bv + av) if bv is not None and av is not None else None)
        mlofi_levels = []
        ofi_top = None
        replenishment = 0.0
        withdrawal = 0.0
        persistence = 0
        next_streaks = {}
        resilience = None
        if had_previous:
            old_bids, old_asks = old_top_bids, old_top_asks
            for side_name, old_side, new_side, side_sign in (("bid", old_bids, bids, 1), ("ask", old_asks, asks, -1)):
                vector = []
                for i in range(min(len(old_side), len(new_side), self.config.expected_levels_per_side)):
                    pp, pq = float(old_side[i]["price"]), float(old_side[i]["volume"])
                    cp, cq = float(new_side[i]["price"]), float(new_side[i]["volume"])
                    if side_name == "bid":
                        v = cq if cp > pp else -pq if cp < pp else cq - pq
                    else:
                        v = -cq if cp < pp else pq if cp > pp else pq - cq
                    vector.append(v)
                mlofi_levels.append(vector)
                old_map = {x["price"]: float(x["volume"]) for x in old_side}
                new_map = {x["price"]: float(x["volume"]) for x in new_side}
                replenishment += sum(max(0.0, new_map[p] - old_map[p]) for p in old_map.keys() & new_map.keys())
                withdrawal += sum(max(0.0, old_map[p] - new_map[p]) for p in old_map.keys() & new_map.keys())
                for level in new_side:
                    key = (side_name, level["price"], level["volume"])
                    if key in self.book_streaks:
                        streak, _ = self.book_streaks[key]
                        persistence += 1
                    else:
                        streak = 0
                    next_streaks[key] = (streak + 1, timestamp_ns or 0)
            canonical_ofi = _canonical_ofi({"bids": old_bids, "asks": old_asks}, bids, asks)
            ofi_top = float(canonical_ofi) if canonical_ofi is not None else None
            if self.pending_depth_depletion and replenishment > 0:
                resilience = replenishment / self.pending_depth_depletion
                self.pending_depth_depletion = None
            if depth_delta is not None and depth_delta < 0:
                self.pending_depth_depletion = abs(depth_delta)
            self.book_streaks = next_streaks
        else:
            self.book_streaks = {(side_name, level["price"], level["volume"]): (1, timestamp_ns or 0)
                for side_name, side in (("bid", bids), ("ask", asks)) for level in side}
        self.previous_book = self.current_book
        self.current_book = (bids, asks)
        self.session_book_count += 1
        mlofi_value = ({"levels": mlofi_levels,
                        "sum": [sum(x) for x in zip(*mlofi_levels)] if mlofi_levels and len({len(x) for x in mlofi_levels}) == 1 else None,
                        "level_imbalance": level_imbalance} if had_previous else None)
        features.update(mlofi_mbp_proxy=mlofi_value,
                        ofi_bbo_snapshot=ofi_top,
                        liquidity_persistence_levels=persistence if had_previous else None,
                        liquidity_resilience_proxy=resilience,
                        liquidity_withdrawal_proxy=withdrawal if had_previous else None,
                        liquidity_replenishment_proxy=replenishment if had_previous else None,
                        reported_levels=payload.get("reported_levels"),
                        captured_levels=payload.get("captured_levels"),
                        book_truncated=bool(payload.get("truncated", False)))
        self._book_features = features
        return {"mid": mid, "ofi": ofi_top, "book": True, "features": features,
                "depth_delta": depth_delta,
                "replenishment": replenishment if had_previous else None}

    def _event_stats(self, event: MarketEvent, timestamp_ns: int | None) -> dict:
        trade = False; buy = sell = unknown = volume = 0.0; price = None
        if event.event_type == "tick" and _is_trade_tick(event.payload):
            price = self._float(event.payload.get("last"))
            volume = self._float(event.payload.get("volume_real"))
            if volume is None or volume <= 0:
                volume = self._float(event.payload.get("volume"))
            trade = price is not None and price > 0 and volume is not None and volume > 0
            if trade:
                self.last_trade_receive_ns = timestamp_ns
                direction = _tick_direction(event.payload)
                if direction == "buy": buy = volume
                elif direction == "sell": sell = volume
                else: unknown = volume
                self.session_trade_count += 1
                self.session_buy += buy; self.session_sell += sell; self.session_unknown += unknown
                self.session_volume += volume; self.session_vwap_numerator += price * volume
                self.cvd += buy - sell
                self.trade_sizes.append(volume)
                if price in self.profile or len(self.profile) < MAX_PROFILE_LEVELS:
                    key = format(price, ".12g")
                    self.profile[key] = self.profile.get(key, 0.0) + volume
                else:
                    self.profile_truncated = True
                if buy or sell:
                    direction = "buy" if buy else "sell"
                    self._aggressor_run_length = self._aggressor_run_length + 1 if direction == self._last_trade_direction else 1
                    self._aggressor_run_volume = (self._aggressor_run_volume + volume if direction == self._last_trade_direction else volume)
                    self._last_trade_direction = direction
                else:
                    self._aggressor_run_length = 0; self._aggressor_run_volume = 0.0
                    self._last_trade_direction = None
                self.trade_rows.append({"time_ns": timestamp_ns, "volume": volume, "signed": buy - sell,
                                        "buy": buy, "sell": sell, "price": price, "direction": direction if buy or sell else None})
                volume_row = {"time_ns": timestamp_ns, "volume": volume, "signed": buy - sell,
                              "buy": buy, "sell": sell}
                for window in self.volume_window_states.values():
                    window.add(volume_row)
        # Top-of-book quotes from MqlTick are directly observable even without a book snapshot.
        mid = None; quote_bid = self._float(event.payload.get("bid")); quote_ask = self._float(event.payload.get("ask"))
        if quote_bid is not None and quote_ask is not None and quote_bid > 0 and quote_ask >= quote_bid:
            mid = (quote_bid + quote_ask) / 2
            self.last_quote_receive_ns = timestamp_ns
        if mid is None and self.current_book and self.current_book[0] and self.current_book[1]:
            mid = (float(self.current_book[0][0]["price"]) + float(self.current_book[1][0]["price"])) / 2
        return {"trade": trade, "buy": buy, "sell": sell, "unknown": unknown,
                "volume": volume if trade else 0.0, "price": price,
                "mid": mid, "event": 1.0, "book": 0.0,
                "source_time_available": event.source_time_msc is not None}

    def _make_features(self, event: MarketEvent, timestamp_ns: int | None, row: dict,
                       gap: bool, clock_valid: bool) -> dict:
        features: dict[str, dict] = {}
        def put(feature_id: str, value: Any, *, valid: bool | None = None,
                reason: str | None = None, count: int | None = None,
                data_class: str | None = None, age_ns: int | None = None,
                method: str | None = None):
            spec = self.specs.get(feature_id)
            if spec is None:
                spec = _spec(feature_id, "See formula catalog", "varies")
            if age_ns is None and timestamp_ns is not None:
                if feature_id.startswith(("book_", "mlofi", "ofi_", "liquidity_", "microprice", "spread_")):
                    age_ns = max(0, timestamp_ns - self.last_book_receive_ns) if self.last_book_receive_ns is not None else None
                elif feature_id.startswith(("trade_", "volume_", "signed_trade", "cumulative_volume", "session_vwap", "aggressor_")):
                    age_ns = max(0, timestamp_ns - self.last_trade_receive_ns) if self.last_trade_receive_ns is not None else None
            # A feature can contain nested vectors (notably the observed-volume
            # profile). Validate it once: the same recursive finite check was
            # previously repeated for value, valid and reason on every event.
            if isinstance(value, float):
                finite_value = math.isfinite(value)
            elif isinstance(value, (dict, list, tuple)):
                finite_value = _json_finite(value)
            else:
                finite_value = True
            is_valid = value is not None if valid is None else valid
            if reason is None and not is_valid:
                reason = "insufficient_or_unavailable_input"
            features[feature_id] = {"value": value if finite_value else None,
                "unit": spec.unit, "valid": bool(is_valid and finite_value),
                "validity": "valid" if is_valid and finite_value else "invalid",
                "reason": None if is_valid and finite_value else reason,
                "data_class": data_class or spec.data_class,
                "provenance": spec.source, "formula": spec.formula,
                "coverage_count": count, "age_ns": age_ns,
                "quality": "degraded" if gap or not clock_valid else "observed",
                "method": method or spec.limitations or None}
        for feature_id, value in self._book_features.items():
            if feature_id in {"reported_levels", "captured_levels", "book_truncated"}:
                continue
            put(feature_id, value, valid=value is not None,
                reason="book_level_missing_or_insufficient" if value is None else None,
                count=self.session_book_count,
                data_class="proxy_inference" if feature_id in {"mlofi_mbp_proxy", "liquidity_persistence_levels", "liquidity_resilience_proxy"} else None)
        for feature_id, value in row.items():
            if feature_id in BASE_SPECS:
                put(feature_id, value, count=self.session_event_count)
        put("volume_delta_session", self.session_buy - self.session_sell,
            valid=self.session_trade_count > 0 and self.session_accumulators_complete,
            reason="session_has_observation_gap" if not self.session_accumulators_complete else "no_observed_trades",
            count=self.session_trade_count)
        put("cumulative_volume_delta_session", self.cvd,
            valid=self.session_trade_count > 0 and self.session_accumulators_complete,
            reason="session_has_observation_gap" if not self.session_accumulators_complete else "no_observed_trades",
            count=self.session_trade_count)
        total_classified = self.session_buy + self.session_sell
        put("signed_trade_imbalance_session", self._ratio(self.session_buy - self.session_sell, total_classified),
            count=self.session_trade_count, reason="no_classified_aggressor_volume")
        sizes = list(self.trade_sizes)
        put("trade_size_mean", statistics.fmean(sizes) if sizes else None, count=len(sizes), reason="no_observed_trade_sizes")
        put("trade_size_median", statistics.median(sizes) if sizes else None, count=len(sizes), reason="no_observed_trade_sizes")
        put("trade_size_p95", _percentile(sizes, .95), count=len(sizes), reason="no_observed_trade_sizes")
        put("session_vwap", self.session_vwap_numerator / self.session_volume if self.session_volume else None,
            valid=bool(self.session_volume) and self.session_accumulators_complete,
            count=self.session_trade_count,
            reason="session_start_or_data_completeness_unknown" if not self.session_accumulators_complete else "no_observed_trade_volume")
        top_profile = heapq.nlargest(80, self.profile.items(), key=lambda kv: float(kv[0]))
        put("volume_profile_session", {"levels": [{"price": k, "volume": v} for k, v in top_profile],
                                        "unique_price_count": len(self.profile), "returned_levels": min(80, len(self.profile)),
                                        "truncated": self.profile_truncated, "scope": "observed run; partial unless session start is validated"},
            valid=bool(self.profile) and not self.profile_truncated and self.session_accumulators_complete,
            reason="profile_empty" if not self.profile else "session_start_or_data_completeness_unknown" if not self.session_accumulators_complete else "profile_unique_price_limit_reached" if self.profile_truncated else None,
            count=self.session_trade_count)
        put("aggressor_run_length", self._aggressor_run_length,
            valid=self._last_trade_direction is not None, reason="latest_trade_side_unknown_or_no_trade",
            count=self._aggressor_run_length, data_class="directly_observed")
        put("aggressor_run_volume", self._aggressor_run_volume,
            valid=self._last_trade_direction is not None, reason="latest_trade_side_unknown_or_no_trade",
            count=self._aggressor_run_length, data_class="directly_observed")
        put("source_clock_features", None, valid=False, reason="source_clock_semantics_unvalidated",
            data_class="unavailable", method="source_time_msc preserved in the vector envelope only")

        time_windows = {}
        now = timestamp_ns
        for duration_ms, window in self.windows.items():
            stats = window.values()
            coverage_ms = ((now - window.rows[0]["t"]) / 1_000_000) if now is not None and window.rows else 0.0
            complete = clock_valid and not gap and coverage_ms >= duration_ms and len(window.rows) < window.max_events
            enough = complete and stats["events"] > 1
            suffix = f"{duration_ms}ms"
            values = {
                f"trade_intensity_{suffix}": stats["trades"] / (duration_ms / 1000),
                f"volume_intensity_{suffix}": stats["volume"] / (duration_ms / 1000),
                f"volume_delta_{suffix}": stats["signed"],
                f"signed_trade_imbalance_{suffix}": self._ratio(stats["signed"], stats["buy"] + stats["sell"]),
                f"book_update_intensity_{suffix}": stats["books"] / (duration_ms / 1000),
                f"ofi_mbp_proxy_{suffix}": stats["ofi"],
                f"realized_volatility_{suffix}": math.sqrt(max(0.0, stats["rv"])),
                f"price_return_{suffix}": ((math.log(row["mid"] / window.rows[0]["mid"]) if window.rows and window.rows[0].get("mid") and row.get("mid") else None)),
                f"price_velocity_{suffix}": (stats["dx"] / (duration_ms / 1000)),
                f"price_efficiency_{suffix}": None,
                f"flow_price_correlation_{suffix}": _corr(stats["pair_n"], stats["dx"], stats["flow"], stats["dx2"], stats["flow2"], stats["dxflow"]),
            }
            # `row` is the current observation; use a midpoint at the left edge, not a future sample.
            start_mid = window.first_mid()
            end_mid = row.get("mid")
            values[f"price_return_{suffix}"] = (math.log(end_mid / start_mid)
                if end_mid is not None and start_mid is not None and start_mid > 0 else None)
            values[f"price_efficiency_{suffix}"] = (self._ratio(abs(end_mid-start_mid), stats["abs_move"])
                if end_mid is not None and start_mid is not None else None)
            values[f"volatility_scaled_return_{suffix}"] = self._ratio(
                values[f"price_return_{suffix}"], values[f"realized_volatility_{suffix}"])
            history = self._previous_window_metrics.get(duration_ms)
            dt_s = ((timestamp_ns - history["timestamp_ns"]) / 1e9
                    if timestamp_ns is not None and history and timestamp_ns > history["timestamp_ns"] else None)
            velocity = stats["dx"] / (duration_ms / 1000) if enough else None
            values[f"price_acceleration_{suffix}"] = ((velocity - history["velocity"]) / dt_s
                if enough and history and velocity is not None and history.get("velocity") is not None and dt_s else None)
            values[f"trade_intensity_acceleration_{suffix}"] = ((values[f"trade_intensity_{suffix}"] - history["trade_intensity"]) / dt_s
                if enough and history and dt_s and history.get("trade_intensity") is not None else None)
            values[f"short_term_momentum_{suffix}"] = values[f"price_return_{suffix}"] if enough else None
            previous_return = history.get("price_return") if history else None
            current_return = values[f"price_return_{suffix}"]
            values[f"short_term_reversal_{suffix}"] = (-previous_return * current_return
                if enough and previous_return is not None and current_return is not None else None)
            if enough and timestamp_ns is not None:
                self._previous_window_metrics[duration_ms] = {"timestamp_ns": timestamp_ns,
                    "velocity": velocity, "trade_intensity": values[f"trade_intensity_{suffix}"],
                    "price_return": current_return}
            time_windows[suffix] = {"duration_ms": duration_ms, "coverage_ms": round(coverage_ms, 3),
                "start_mid": start_mid, "end_mid": end_mid,
                "observed_events": int(stats["events"]), "valid": enough,
                "reason": None if enough else "clock_gap_warmup_or_incomplete_window",
                "features": {key: (value if value is not None and _json_finite(value) and enough else None)
                             for key, value in values.items()}}
            for feature_id, value in values.items():
                if feature_id not in self.specs:
                    base = feature_id.rsplit("_", 1)[0]
                    formula = {
                        "price_acceleration": "first difference of rolling price velocity divided by observed receive-time delta",
                        "trade_intensity_acceleration": "first difference of rolling explicit trade intensity divided by observed receive-time delta",
                        "short_term_momentum": "current causal window log-return",
                        "short_term_reversal": "negative product of previous and current causal window log-returns",
                        "volatility_scaled_return": "window log-return divided by realized volatility from the same observed receive-time window",
                    }.get(base, "causal bounded time-window statistic")
                    unit = "price/s^2" if base == "price_acceleration" else "trades/s^2" if base == "trade_intensity_acceleration" else "log-return product" if base == "short_term_reversal" else "ratio" if base == "volatility_scaled_return" else "log-return"
                    self.specs[feature_id] = _spec(feature_id, formula, unit, "derived_math", "local receive-time window")
                put(feature_id, value, valid=enough and value is not None,
                    reason="warmup_or_incomplete_window" if not enough else "prior_valid_window_unavailable",
                    count=int(stats["events"]))
        event_windows = {}
        for count in self.config.event_windows:
            state = self.event_window_states[count]
            enough = state.count == count
            total_buy, total_sell = state.buy, state.sell
            event_windows[str(count)] = {"observed_events": state.count, "valid": enough,
                "features": {"volume_delta": total_buy-total_sell if enough else None,
                    "trade_intensity_per_event": state.trades/count if enough else None,
                    "signed_trade_imbalance": self._ratio(total_buy-total_sell,total_buy+total_sell) if enough else None}}
            for key, value in event_windows[str(count)]["features"].items():
                feature_id = {"volume_delta":f"volume_delta_events_{count}",
                              "trade_intensity_per_event":f"trade_intensity_events_{count}",
                              "signed_trade_imbalance":f"signed_trade_imbalance_events_{count}"}[key]
                put(feature_id, value, valid=enough and value is not None,
                    reason="event_window_warmup_or_unclassified" if not enough or value is None else None,
                    count=state.count)
        volume_windows = {}
        for target in self.config.volume_windows:
            state = self.volume_window_states[target]
            enough = state.volume >= target
            volume_windows[format(target,"g")]={"target_volume":target,"observed_volume":state.volume,
                "observed_trades":state.count,"valid":enough,"coverage_ms":state.coverage_ms if enough else None,
                "features":{"volume_delta":state.signed if enough else None,
                    "signed_trade_imbalance":self._ratio(state.buy-state.sell,state.buy+state.sell) if enough else None}}
            for key, value in volume_windows[format(target,"g")]["features"].items():
                feature_id = (f"volume_delta_volume_{format(target,'g')}" if key=="volume_delta"
                              else f"signed_trade_imbalance_volume_{format(target,'g')}")
                put(feature_id, value, valid=enough and value is not None,
                    reason="insufficient_observed_volume_or_classification" if not enough or value is None else None,
                    count=state.count)
        latest = self.last_vector
        normalized = {}
        for feature_id in ("book_imbalance_l1", "weighted_depth_imbalance", "ofi_bbo_snapshot",
                           "trade_intensity_1000ms", "realized_volatility_1000ms", "book_depth_total"):
            value = None
            if feature_id == "ofi_bbo_snapshot": value = self._book_features.get(feature_id)
            elif feature_id.startswith("trade_intensity_"):
                value = time_windows.get("1000ms",{}).get("features",{}).get(feature_id)
            elif feature_id.startswith("realized_volatility_"):
                value = time_windows.get("1000ms",{}).get("features",{}).get(feature_id)
            elif feature_id == "book_depth_total":
                value = sum((self._book_features.get("book_depth_bid") or 0.0,
                             self._book_features.get("book_depth_ask") or 0.0))
            else: value = self._book_features.get(feature_id)
            normalizer = self.normalizers.get(feature_id)
            if normalizer is None:
                normalizer = CausalNormalizer(warmup=self.config.warmup_observations)
                self.normalizers[feature_id] = normalizer
            normalized[feature_id]=normalizer.observe(value if isinstance(value,(int,float)) else None)

        price_move = None
        if row.get("mid") is not None and self.last_mid is not None:
            price_move = row["mid"] - self.last_mid
        # Regimes are descriptive thresholds against past observations, not trading signals.
        def historical_ratio(feature_id,value):
            norm=self.normalizers.get(feature_id)
            reference=norm._reference if norm else None
            med=reference.get("median") if reference else None
            return value/med if med and med>0 else None
        depth_now=(self._book_features.get("book_depth_bid",0.0) or 0.0)+(self._book_features.get("book_depth_ask",0.0) or 0.0)
        rv_1s=time_windows.get("1000ms",{}).get("features",{}).get("realized_volatility_1000ms")
        rv_history=self.normalizers.get("realized_volatility_1000ms")
        rv_median=rv_history._reference.get("median") if rv_history and rv_history._reference else None
        rv_ratio=rv_1s/rv_median if rv_1s is not None and rv_median and rv_median>0 else None
        regime={"quality":"insufficient_or_degraded" if gap or not clock_valid or self.connected is False else "observed",
            "liquidity":"insufficient" if not self.session_book_count else
                "reduced" if historical_ratio("book_depth_total",depth_now) is not None and historical_ratio("book_depth_total",depth_now)<.5 else
                "elevated" if historical_ratio("book_depth_total",depth_now) is not None and historical_ratio("book_depth_total",depth_now)>1.5 else "baseline_or_unclassified",
            "volatility":"insufficient" if rv_1s is None else "expansion" if rv_ratio is not None and rv_ratio>1.5 else "compression" if rv_ratio is not None and rv_ratio<.5 else "baseline_or_unclassified",
            "flow":"buy_dominant" if total_classified and self.session_buy/self._safe_total(total_classified)>.6 else
                "sell_dominant" if total_classified and self.session_sell/self._safe_total(total_classified)>.6 else
                "balanced_or_unclassified" if total_classified else "insufficient",
            "price_state":"unclassified_without_valid_5s_window"}
        w5=time_windows.get("5000ms",{}).get("features",{})
        ret5=w5.get("price_return_5000ms")
        if time_windows.get("5000ms",{}).get("valid") and ret5 is not None:
            regime["price_state"]="directional_up" if ret5>0 else "directional_down" if ret5<0 else "flat_in_observed_window"
        regime["directional_efficiency"] = ("directional" if (w5.get("price_efficiency_5000ms") or 0)>.7 else
            "lateral_or_choppy" if w5.get("price_efficiency_5000ms") is not None else "insufficient")
        # Store current depth only after regime labels have used the prior distribution.
        dnorm=self.normalizers.get("book_depth_total")
        if dnorm is None:
            dnorm=CausalNormalizer(warmup=self.config.warmup_observations)
            self.normalizers["book_depth_total"] = dnorm
        dnorm.observe(depth_now if self.session_book_count else None)
        features["regime_experimental"]={"value":regime,"unit":"categorical","valid":True,
            "validity":"valid" if regime["quality"]=="observed" else "degraded",
            "reason":None if regime["quality"]=="observed" else "data_quality_or_clock_degraded",
            "data_class":"derived_math","provenance":"causal thresholds with explicit insufficient states",
            "formula":"past-only descriptive thresholds: depth and realized-volatility versus prior median, explicit flow share, 5s return/efficiency; no operational signal","coverage_count":self.session_event_count,
            "age_ns":0,"quality":regime["quality"],"method":"experimental; thresholds are not calibrated or predictive"}
        for name, score in normalized.items():
            features[f"normalized.{name}"]={"value":score,"unit":"normalization_bundle","valid":score.get("valid",False),
                "validity":"valid" if score.get("valid") else "warmup","reason":score.get("reason"),
                "data_class":"derived_math","provenance":"causal past-only rolling normalizer","formula":"prior-window z-score, robust MAD score, percentile and EWMA",
                "coverage_count":score.get("n_prior"),"age_ns":0,"quality":"observed"}
        features["absorption_proxy"]={"value":self._absorption_proxy(time_windows),"unit":"dimensionless proxy",
            "valid":self._absorption_proxy(time_windows) is not None,"validity":"valid" if self._absorption_proxy(time_windows) is not None else "invalid",
            "reason":None if self._absorption_proxy(time_windows) is not None else "insufficient_valid_1s_window",
            "data_class":"proxy_inference","provenance":"explicit signed trades + observed mid displacement",
            "formula":"abs(signed trade imbalance)/(1+abs(last_mid-first_mid)/tick_size); 1s observed window",
            "coverage_count":time_windows.get("1000ms",{}).get("observed_events"),"age_ns":0,"quality":"degraded" if gap else "observed",
            "method":"does not prove passive absorption or hidden orders"}
        features["liquidity_withdrawal_proxy"]={"value":self._book_features.get("liquidity_withdrawal_proxy"),
            "unit":"MT5 volume","valid":False,"validity":"proxy_only","reason":"snapshot_difference_not_order_event",
            "data_class":"proxy_inference","provenance":"successive MBP snapshots","formula":"absolute negative common-price displayed-size changes; not individual cancels",
            "coverage_count":self.session_book_count,"age_ns":0,"quality":"degraded" if gap else "observed"}
        features["liquidity_replenishment_proxy"]={"value":self._book_features.get("liquidity_replenishment_proxy"),
            "unit":"MT5 volume","valid":False,"validity":"proxy_only","reason":"snapshot_difference_not_order_event",
            "data_class":"proxy_inference","provenance":"successive MBP snapshots","formula":"positive common-price displayed-size changes; not individual additions",
            "coverage_count":self.session_book_count,"age_ns":0,"quality":"degraded" if gap else "observed"}
        features["liquidity_exhaustion_proxy"]={"value":None,"unit":"unavailable","valid":False,"validity":"insufficient",
            "reason":"no_validated_depth_shock_causal_link","data_class":"proxy_inference","provenance":"MBP + observed trades",
            "formula":"experimental; disabled until temporal/shock calibration is available","coverage_count":0,"age_ns":None,"quality":"insufficient"}
        features["liquidity_sweep_proxy"]={"value":None,"unit":"unavailable","valid":False,"validity":"insufficient",
            "reason":"snapshot_data_does_not_link_trade_to_multi_level_consumption","data_class":"proxy_inference",
            "provenance":"MBP snapshots + trade ticks","formula":"not implemented without event-level depth/trade linkage","coverage_count":0,"age_ns":None,"quality":"insufficient"}
        features["price_flow_divergence_proxy"]={"value":None,"unit":"unavailable","valid":False,"validity":"insufficient",
            "reason":"no_valid_causal_5s_flow_price_pair","data_class":"proxy_inference","provenance":"signed trades + local receive timeline",
            "formula":"requires adequate concurrent window coverage","coverage_count":0,"age_ns":None,"quality":"insufficient"}
        features["source_timestamp_status"]={"value":"preserved_unconverted_semantics_unvalidated","unit":"status","valid":False,
            "validity":"unavailable","reason":"source_clock_semantics_unvalidated","data_class":"unavailable",
            "provenance":"MarketEvent.source_time_msc raw payload","formula":"no source-clock feature until independent clock validation","coverage_count":0,"age_ns":None,"quality":"unavailable"}
        self.last_mid = row.get("mid") if row.get("mid") is not None else self.last_mid
        if self.last_mid is not None and timestamp_ns is not None:
            self.last_mid_time_ns = timestamp_ns
        return features, time_windows, event_windows, volume_windows

    @staticmethod
    def _safe_total(value): return value if value and math.isfinite(value) else 0.0

    def _absorption_proxy(self, windows: dict) -> float | None:
        window=windows.get("1000ms",{})
        if not window.get("valid"): return None
        values=window.get("features",{})
        imbalance=values.get("signed_trade_imbalance_1000ms")
        if imbalance is None: return None
        tick=self.config.tick_size
        if tick is None: return None
        start=window.get("start_mid")
        end=window.get("end_mid")
        if start is None or end is None or not math.isfinite(float(start)) or not math.isfinite(float(end)):
            return None
        displacement_ticks=abs(float(end)-float(start))/tick
        return abs(imbalance)/(1+displacement_ticks)

    def on_event(self, event: MarketEvent) -> dict:
        if event.symbol != self.config.symbol:
            raise ValueError("feature_engine_symbol_mismatch")
        expected_origin = "live" if self.config.mode == "LIVE" else "replay"
        if event.origin != expected_origin:
            raise ValueError("feature_engine_mode_origin_mismatch")
        session = event.collector_session or event.producer_session or "session-unknown"
        if self.session is None:
            self._reset_session(session)
        elif session != self.session:
            self._reset_session(session)
        identity=self._identity(event)
        if self._register_identity(identity):
            if self.last_vector is None:
                return self._empty_vector(event,"duplicate_identity_before_first_feature")
            duplicate=json.loads(json.dumps(self.last_vector))
            duplicate["diagnostics"]["duplicate_identity_count"]=self.duplicate_identity_count
            duplicate["diagnostics"]["last_input_was_duplicate_identity"]=True
            return duplicate
        receive_timestamp=event.receive_utc_ns
        uses_virtual_clock=(self.config.mode=="REPLAY" and type(event.replay_virtual_ns) is int)
        timestamp=event.replay_virtual_ns if uses_virtual_clock else receive_timestamp
        clock_valid=(type(timestamp) is int and timestamp >= 0 if uses_virtual_clock
                     else type(timestamp) is int and timestamp > 0)
        if not clock_valid: self.missing_time_count+=1
        gap=False
        if clock_valid and self.last_receive_ns is not None:
            if timestamp < self.last_receive_ns:
                self.time_regression_count+=1; clock_valid=False
            elif timestamp-self.last_receive_ns > self.config.gap_threshold_ms*1_000_000:
                self.gap_count+=1; gap=True
        if event.collector_sequence is not None:
            if self.last_collector_sequence is not None and event.collector_sequence <= self.last_collector_sequence:
                self.invalid_order_count += 1
                clock_valid = False
            elif clock_valid:
                self.last_collector_sequence = event.collector_sequence
        if gap:
            self._clear_temporal_state()
        if timestamp is not None and clock_valid: self.last_receive_ns=timestamp
        if event.event_type == "collector_status" and type(event.payload.get("bridge_connected")) is bool:
            connected=event.payload["bridge_connected"]
            if connected is False and self.connected is not False:
                self.disconnect_count+=1
                self._clear_temporal_state()
            elif connected is True and self.connected is False:
                self._clear_temporal_state()
            self.connected=connected
        raw=self._event_stats(event,timestamp if clock_valid else None)
        book_result=None
        if event.event_type=="book_snapshot":
            book_result=self._book_calc(event,timestamp if clock_valid else None)
            raw["mid"]=book_result["mid"] or raw["mid"]
            raw["book"]=1.0
            raw["ofi"]=book_result["ofi"] or 0.0
        mid=raw.get("mid")
        return_row={"events":1.0,"trades":1.0 if raw["trade"] else 0.0,"books":raw["book"],
            "buy":raw["buy"],"sell":raw["sell"],"unknown":raw["unknown"],"volume":raw["volume"],
            "signed":raw["buy"]-raw["sell"],"ofi":raw.get("ofi",0.0) or 0.0,
            "rv":0.0,"abs_move":0.0,"pair_n":0.0,"dx":0.0,"flow":(raw["buy"]-raw["sell"]),
            "dx2":0.0,"flow2":(raw["buy"]-raw["sell"])**2,"dxflow":0.0,
            "mid":mid,"return_from_ns":None}
        if mid is not None and self.last_mid is not None and self.last_mid>0 and clock_valid:
            delta=mid-self.last_mid
            logret=math.log(mid/self.last_mid)
            flow=raw["buy"]-raw["sell"]
            return_row.update(rv=logret*logret,abs_move=abs(delta),pair_n=1.0,dx=delta,
                dx2=delta*delta,dxflow=delta*flow,return_from_ns=self.last_mid_time_ns)
        self.position+=1; self.session_event_count+=1
        observation={"trade":bool(raw["trade"]),"buy":raw["buy"],"sell":raw["sell"],"signed":raw["buy"]-raw["sell"]}
        self.observation_rows.append(observation)
        for window in self.event_window_states.values():
            window.add(observation)
        if clock_valid and event.event_type not in {"collector_status", "book_error"}:
            for window in self.windows.values(): window.add(timestamp,return_row)
        if event.event_type=="book_error":
            self.current_book=self.previous_book=None; self.book_streaks.clear(); self.last_snapshot_spread=None
        # Snapshot-derived base values and direct tick fields are combined without changing the raw event.
        if event.event_type=="tick" and raw["mid"] is not None:
            quote=dict(self._book_features)
            quote.update(midprice=raw["mid"])
            quote_bid=self._float(event.payload.get("bid")); quote_ask=self._float(event.payload.get("ask"))
            if quote_bid and quote_ask and quote_ask>=quote_bid:
                quote.update(spread_absolute=quote_ask-quote_bid,spread_relative=self._ratio(quote_ask-quote_bid,raw["mid"]))
            self._book_features=quote
        values=dict(self._book_features)
        values["mid"]=raw.get("mid")
        if event.event_type=="tick":
            values.update(midprice=raw["mid"] if raw["mid"] is not None else values.get("midprice"))
            if values.get("microprice") is not None and values.get("midprice") is not None:
                values["microprice_deviation"]=values["microprice"]-values["midprice"]
                values["microprice_deviation_ticks"]=(values["microprice_deviation"]/self.config.tick_size if self.config.tick_size else None)
        values["book_imbalance_l1"]=values.get("book_imbalance_l1")
        self.last_event=event
        features,time_windows,event_windows,volume_windows=self._make_features(event,timestamp,values,gap,clock_valid)
        values["trade_intensity_1000ms"]=time_windows.get("1000ms",{}).get("features",{}).get("trade_intensity_1000ms")
        values["realized_volatility_1000ms"]=time_windows.get("1000ms",{}).get("features",{}).get("realized_volatility_1000ms")
        diagnostics={"position":self.position,"session_event_count":self.session_event_count,
            "session_trade_count":self.session_trade_count,"session_book_count":self.session_book_count,
            "duplicate_identity_count":self.duplicate_identity_count,"last_input_was_duplicate_identity":False,
            "missing_receive_timestamp_count":self.missing_time_count,"receive_clock_regressions":self.time_regression_count,
            "invalid_sequence_order_count":self.invalid_order_count,
            "observed_gaps_over_threshold":self.gap_count,"disconnect_events":self.disconnect_count,
            "connected_state":self.connected,"book_reported_levels":self._book_features.get("reported_levels"),
            "book_captured_levels":self._book_features.get("captured_levels"),
            "book_truncated":bool(self._book_features.get("book_truncated",False)),
            "input_ring_capacity":self.config.max_events,"normalizer_capacity":MAX_NORMALIZER_VALUES,
            "profile_truncated":self.profile_truncated,
            "input_is_complete":bool(event.replay_prefix_complete),
            "input_completeness_reason":("complete observed prefix from immutable replay index; feed completeness remains separate"
                if event.replay_prefix_complete else "bounded source view or prefix not independently established")}
        vector={"schema_version":VECTOR_SCHEMA_VERSION,"engine_version":ENGINE_VERSION,
            "config_hash":self.config_hash,"mode":self.config.mode,"symbol":event.symbol,
            "collector_session":self.session,"event_id":event.event_id,
            "collector_sequence":event.collector_sequence,"producer_sequence":event.producer_sequence,
            "origin":event.origin,"event_type":event.event_type,
            "source_time_msc_raw":event.source_time_msc,"receive_utc_ns":receive_timestamp,
            "replay_virtual_ns":timestamp if uses_virtual_clock else None,
            "receive_monotonic_ns":event.receive_monotonic_ns,
            "timeline_basis":"replay_virtual_monotonic" if uses_virtual_clock else "local_receive_UTC; not exchange/source time",
            "feature_clock_ns":timestamp,"feature_clock_basis":"replay_virtual_elapsed_ns" if uses_virtual_clock else "receive_utc_ns",
            "as_of_receive_utc_ns":receive_timestamp,
            "feature_registry_version":1,
            "feature_registry":{key:{"formula":item["formula"],"unit":item["unit"],
                "data_class":item.get("data_class"),"provenance":item.get("provenance"),
                "method":item.get("method")} for key,item in features.items()},
            "features":features,
            "windows":{"time":time_windows,"events":event_windows,"volume":volume_windows},
            "diagnostics":diagnostics,
            # Session aggregates remain invalid when the session start/gaps are
            # incomplete, but a later clean window can recover independently.
            # Operational eligibility still sees the session/feed gates.
            "quality":{"status":"degraded" if gap or not clock_valid or self.connected is False else "observed",
                "clock_source":"replay_virtual_elapsed_ns" if uses_virtual_clock else "receive_utc_ns",
                "source_clock_features_enabled":False,
                "future_events_used":0,"cursor_prefix_only":self.config.mode=="REPLAY",
                "market_feed_completeness":"not_validated","public_market_data":False}}
        self.last_vector=vector
        return vector

    def _empty_vector(self,event:MarketEvent,reason:str)->dict:
        return {"schema_version":VECTOR_SCHEMA_VERSION,"engine_version":ENGINE_VERSION,
            "config_hash":self.config_hash,"mode":self.config.mode,"symbol":event.symbol,
            "collector_session":event.collector_session,"origin":event.origin,"features":{},
            "windows":{"time":{},"events":{},"volume":{}},
            "diagnostics":{"last_input_was_duplicate_identity":True,"reason":reason},
            "quality":{"status":"degraded","future_events_used":0,"cursor_prefix_only":self.config.mode=="REPLAY"}}

    def on_events(self, events: Iterable[MarketEvent]) -> dict | None:
        result=None
        for event in events: result=self.on_event(event)
        return result

    def _json_state(self) -> dict:
        return {"config_hash":self.config_hash,"mode":self.config.mode,"symbol":self.config.symbol,
                "session":self.session,"position":self.position,"last_vector":self.last_vector}


def _json_finite(value: Any) -> bool:
    if isinstance(value,float): return math.isfinite(value)
    if isinstance(value,dict): return all(_json_finite(v) for v in value.values())
    if isinstance(value,(list,tuple)): return all(_json_finite(v) for v in value)
    return True


def _percentile(values: list[float], p: float) -> float | None:
    if not values: return None
    ordered=sorted(values)
    return ordered[min(len(ordered)-1,max(0,math.ceil(p*len(ordered))-1))]


def _corr(n: float, sx: float, sy: float, sxx: float, syy: float, sxy: float) -> float | None:
    if n<2: return None
    vx=sxx-sx*sx/n; vy=syy-sy*sy/n
    den=math.sqrt(max(0.0,vx)*max(0.0,vy))
    return (sxy-sx*sy/n)/den if den>0 else None


def feature_catalog(config: MicrostructureConfig | None = None) -> dict:
    if config is None:
        config = MicrostructureConfig(symbol="WINZ26", mode="LIVE")
    specs = MicrostructureFeatureEngine(config).specs
    return {key:{"formula":spec.formula,"unit":spec.unit,"data_class":spec.data_class,
                 "source":spec.source,"complexity":spec.complexity,"limitations":spec.limitations}
            for key,spec in specs.items()}

