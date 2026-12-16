"""Causal, read-only intelligence and research utilities over QSE feature vectors.

This module deliberately separates descriptive heuristics from calibrated model
probabilities. It consumes a prefix only; no decision or order API exists here.
"""
from __future__ import annotations

from collections import defaultdict, deque
from bisect import bisect_right, insort
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import lru_cache
import importlib.util
import math
import statistics
from typing import Callable, Iterable, Sequence

ENGINE_VERSION = "1.0.0"
SCHEMA_VERSION = 1
PROBABILITY_HORIZONS_SECONDS = (1, 2, 5, 10, 30, 60)
DEFAULT_HISTORY = 512
DEFAULT_WARMUP = 30


def _number(value) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    value = float(value)
    return value if math.isfinite(value) else None


def _feature(vector: dict, name: str) -> float | None:
    item = vector.get("features", {}).get(name)
    if not isinstance(item, dict) or item.get("valid") is False:
        return None
    return _number(item.get("value"))


def _clip(value: float, low: float = -1.0, high: float = 1.0) -> float:
    return max(low, min(high, value))


def _percentile_rank(value: float, history: Sequence[float]) -> float | None:
    if not history:
        return None
    return sum(x <= value for x in history) / len(history)


def _robust_z(value: float, history: Sequence[float]) -> float | None:
    if len(history) < 3:
        return None
    median = statistics.median(history)
    mad = statistics.median(abs(x - median) for x in history)
    if mad > 0:
        return 0.6744897501960817 * (value - median) / mad
    spread = statistics.pstdev(history)
    return (value - median) / spread if spread > 0 else (0.0 if value == median else None)


class AdaptiveHistory:
    """Bounded ordered sample with exact ranks and amortized robust reference refresh."""
    def __init__(self, capacity: int, refresh_interval: int = 32):
        self.capacity = capacity
        self.refresh_interval = refresh_interval
        self.values: deque[float] = deque(maxlen=capacity)
        self.ordered: list[float] = []
        self.reference: tuple[float, float, float] | None = None
        self.reference_age = 0
        self._updates = refresh_interval

    def __len__(self): return len(self.values)

    def add(self, value: float) -> None:
        if len(self.values) == self.capacity:
            oldest = self.values[0]
            self.ordered.pop(bisect_right(self.ordered, oldest)-1)
        self.values.append(value)
        insort(self.ordered, value)
        self.reference_age += 1
        self._updates += 1
        if len(self.values) >= 3 and self._updates >= self.refresh_interval:
            median = self.ordered[(len(self.ordered)-1)//2] if len(self.ordered)%2 else (self.ordered[len(self.ordered)//2-1]+self.ordered[len(self.ordered)//2])/2
            deviations=sorted(abs(item-median) for item in self.values)
            mad = deviations[(len(deviations)-1)//2] if len(deviations)%2 else (deviations[len(deviations)//2-1]+deviations[len(deviations)//2])/2
            mean=math.fsum(self.values)/len(self.values)
            std=math.sqrt(math.fsum((item-mean)**2 for item in self.values)/len(self.values))
            self.reference=(median,mad,std)
            self.reference_age=0
            self._updates=0

    def percentile(self, value: float) -> float | None:
        return bisect_right(self.ordered,value)/len(self.ordered) if self.ordered else None

    def robust_z(self, value: float) -> float | None:
        if self.reference is None:
            return _robust_z(value, self.values)
        median,mad,std=self.reference
        if mad>0: return 0.6744897501960817*(value-median)/mad
        return (value-median)/std if std>0 else (0.0 if value==median else None)

    def median(self) -> float | None:
        if not self.ordered: return None
        n=len(self.ordered)
        return self.ordered[n//2] if n%2 else (self.ordered[n//2-1]+self.ordered[n//2])/2

    def snapshot(self) -> list[float]:
        return list(self.values)


def _correlation(pairs: Sequence[tuple[float, float]]) -> float | None:
    if len(pairs) < 3:
        return None
    xs = [p[0] for p in pairs]
    ys = [p[1] for p in pairs]
    mx, my = statistics.fmean(xs), statistics.fmean(ys)
    vx = sum((x - mx) ** 2 for x in xs)
    vy = sum((y - my) ** 2 for y in ys)
    if vx <= 0 or vy <= 0:
        return None
    return sum((x - mx) * (y - my) for x, y in pairs) / math.sqrt(vx * vy)


@dataclass(frozen=True)
class ParticipantFlowRecord:
    """Vendor-neutral optional participant data contract; absent values stay absent."""
    source: str
    symbol: str
    timestamp_ns: int | None = None
    buyer_broker_id: str | None = None
    seller_broker_id: str | None = None
    order_id: str | None = None
    trade_id: str | None = None
    volume: float | None = None
    participant_balance: float | None = None
    participant_average_price: float | None = None
    aggressor_side: str | None = None

    def availability(self) -> dict:
        return {name: ("available" if getattr(self, name) is not None else "unavailable")
                for name in ("buyer_broker_id", "seller_broker_id", "order_id", "trade_id",
                             "volume", "participant_balance", "participant_average_price", "aggressor_side")}


class InstitutionalFlowEngine:
    """Adaptive, per-symbol/session outlier and flow proxies, never an identity detector."""

    def __init__(self, history_size: int = DEFAULT_HISTORY, warmup: int = DEFAULT_WARMUP):
        if history_size < 10 or warmup < 3 or warmup >= history_size:
            raise ValueError("invalid_adaptive_history_configuration")
        self.history_size = history_size
        self.warmup = warmup
        self._trades: dict[tuple[str, str, str, int | None, str], AdaptiveHistory] = defaultdict(lambda: AdaptiveHistory(history_size))
        self._feature_history: dict[tuple[str, str, str, int | None, str, str], AdaptiveHistory] = defaultdict(lambda: AdaptiveHistory(history_size))
        self._large_events: dict[tuple[str, str, str], deque[int]] = defaultdict(lambda: deque(maxlen=history_size))
        self._volatility: dict[tuple[str, str, str], AdaptiveHistory] = defaultdict(lambda: AdaptiveHistory(history_size))

    def observe(self, vector: dict, event: dict | None = None) -> dict:
        symbol = str(vector.get("symbol") or "")
        session = str(vector.get("collector_session") or "unknown")
        mode = str(vector.get("mode") or "")
        if not symbol or mode not in {"LIVE", "REPLAY"}:
            raise ValueError("intelligence_vector_missing_identity")
        key = (symbol, session, mode)
        stamp = vector.get("receive_utc_ns")
        try:
            receive_hour = datetime.fromtimestamp(stamp/1_000_000_000, tz=timezone.utc).hour if type(stamp) is int else None
        except (ValueError, OverflowError, OSError):
            receive_hour = None
        vol_now = _feature(vector, "realized_volatility_1000ms")
        volatility_history = self._volatility[key]
        vol_median=volatility_history.median()
        volatility_regime = ("high_receive_window_volatility" if vol_now is not None and vol_median is not None
                             and vol_now > vol_median else
                             "low_receive_window_volatility" if vol_now is not None and vol_median is not None else
                             "volatility_warmup")
        conditioning = (symbol, session, mode, receive_hour, volatility_regime)
        f = vector.get("features", {})
        trade_size = None
        side = None
        if event and event.get("event_type") == "tick":
            flags = event.get("flags") or []
            direction = event.get("aggressor_direction")
            if direction not in {"buy", "sell"}:
                direction = "buy" if "buy" in flags else "sell" if "sell" in flags else None
            if "last" in flags or "volume" in flags or event.get("last") is not None:
                trade_size = _number(event.get("volume_real"))
                if trade_size is None:
                    trade_size = _number(event.get("volume"))
                side = direction

        prior_sizes = self._trades[conditioning]
        percentile = prior_sizes.percentile(trade_size) if trade_size is not None and len(prior_sizes) >= self.warmup else None
        robust_z = prior_sizes.robust_z(trade_size) if trade_size is not None and len(prior_sizes) >= self.warmup else None
        is_large_outlier = percentile is not None and percentile >= 0.99
        if trade_size is not None and trade_size >= 0:
            prior_sizes.add(trade_size)
        if is_large_outlier:
            self._large_events[(symbol, session, mode)].append(1)

        def adaptive(feature_id: str, value: float | None) -> dict:
            history = self._feature_history[(symbol, session, mode, receive_hour, volatility_regime, feature_id)]
            result = {"value": None, "valid": False, "status": "warmup_insufficient", "data_class": "unavailable"}
            if value is not None:
                if len(history) >= self.warmup:
                    rank = history.percentile(value)
                    z = history.robust_z(value)
                    result = {"value": rank, "valid": rank is not None, "status": "observed_percentile",
                              "percentile": rank, "robust_z": z, "history_count": len(history),
                              "data_class": "derived_math", "method": "past_only_empirical_rank",
                              "reference_age_events": history.reference_age}
                history.add(value)
            return result

        volume_intensity = _feature(vector, "volume_intensity_1000ms")
        persistence = _feature(vector, "liquidity_persistence_levels")
        replenishment = _feature(vector, "liquidity_replenishment_proxy")
        withdrawal = _feature(vector, "liquidity_withdrawal_proxy")
        absorption = _feature(vector, "absorption_proxy")
        volume_anomaly = adaptive("volume_intensity", volume_intensity)
        persistence_rank = adaptive("liquidity_persistence", persistence)
        replenish_rank = adaptive("liquidity_replenishment", replenishment)
        withdrawal_rank = adaptive("liquidity_withdrawal", withdrawal)
        absorption_rank = adaptive("absorption_proxy", absorption)
        if percentile is not None:
            self._feature_history[(symbol, session, mode, receive_hour, volatility_regime, "trade_size")].add(trade_size)
        if vol_now is not None:
            volatility_history.add(vol_now)

        activity_components = [x for x in (percentile, volume_anomaly.get("percentile")) if x is not None]
        activity = (100 * statistics.fmean(activity_components)) if activity_components else None
        buy_sell = _feature(vector, "signed_trade_imbalance_1000ms")
        buy_score = 50 + 50 * _clip(buy_sell) if buy_sell is not None else None
        sell_score = 50 - 50 * _clip(buy_sell) if buy_sell is not None else None
        large_count = len(self._large_events[(symbol, session, mode)])
        cluster = {"value": large_count, "valid": len(prior_sizes) >= self.warmup,
                   "status": "co_occurrence_proxy_only", "same_investor_inferred": False}
        known_proxy = vector.get("features", {}).get("liquidity_sweep_proxy", {})
        known_exhaustion = vector.get("features", {}).get("liquidity_exhaustion_proxy", {})
        return {
            "schema_version": SCHEMA_VERSION, "engine_version": ENGINE_VERSION,
            "symbol": symbol, "collector_session": session, "mode": mode,
            "as_of_receive_utc_ns": vector.get("as_of_receive_utc_ns"),
            "quality": vector.get("quality", {}),
            "institutional_flow": {
                "large_trade": {"observed_trade_size": trade_size, "side": side,
                    "empirical_percentile_vs_past": percentile, "robust_z_vs_past": robust_z,
                    "outlier_at_or_above_empirical_p99": is_large_outlier if percentile is not None else None,
                    "status": "adaptive_sample_ready" if percentile is not None else "warmup_insufficient",
                    "identity_inferred": False},
                "adaptive_conditioning": {"asset": symbol, "receive_clock_hour_utc": receive_hour,
                    "volatility_regime": volatility_regime,
                    "basis": "local receive time only; not exchange session time"},
                "abnormal_volume": volume_anomaly,
                "institutional_activity_score": {"value": activity, "scale": "0-100 heuristic",
                    "formula": "100 * mean(available past-only empirical ranks of trade size and 1s volume intensity)",
                    "valid": activity is not None, "probability": False,
                    "meaning": "unusual observed activity proxy; not evidence of an institution"},
                "buy_pressure_score": {"value": buy_score, "scale": "0-100 heuristic",
                    "formula": "50 + 50 * clip(explicit signed trade imbalance, -1, 1)",
                    "valid": buy_score is not None, "probability": False},
                "sell_pressure_score": {"value": sell_score, "scale": "0-100 heuristic",
                    "formula": "50 - 50 * clip(explicit signed trade imbalance, -1, 1)",
                    "valid": sell_score is not None, "probability": False},
                "absorption_score": absorption_rank,
                "liquidity_persistence_score": persistence_rank,
                "liquidity_replenishment_score": replenish_rank,
                "liquidity_withdrawal_score": withdrawal_rank,
                "liquidity_sweep_proxy": {"value": None, "valid": False,
                    "reason": known_proxy.get("reason", "event_level_trade_to_depth_linkage_unavailable"),
                    "data_class": "unavailable"},
                "accumulation_distribution_proxy": {"value": buy_sell, "valid": buy_sell is not None,
                    "formula": "latest explicit signed-trade imbalance; descriptive flow proxy only",
                    "same_participant_inferred": False},
                "exhaustion_score": {"value": None, "valid": False,
                    "reason": known_exhaustion.get("reason", "insufficient_causal_linkage"),
                    "data_class": "unavailable"},
                "price_flow_divergence": {"value": None, "valid": False,
                    "reason": "not_computed_without_valid_concurrent_pairs", "data_class": "unavailable"},
                "large_order_clustering_proxy": cluster,
            },
        }


class CausalStatisticsEngine:
    """Past-only descriptive statistics, anomaly ranks and drift diagnostics."""

    def __init__(self, history_size: int = DEFAULT_HISTORY, warmup: int = DEFAULT_WARMUP):
        self.history_size, self.warmup = history_size, warmup
        self._history: dict[tuple[str, str, str, str], AdaptiveHistory] = defaultdict(lambda: AdaptiveHistory(history_size))
        self._price_flow_pairs: dict[tuple[str, str, str], deque[tuple[float, float]]] = defaultdict(lambda: deque(maxlen=history_size))
        self._lagged_flow_price_pairs: dict[tuple[str, str, str], deque[tuple[float, float]]] = defaultdict(lambda: deque(maxlen=history_size))
        self._cross_history: dict[tuple[str, str, str], deque[dict[str, float]]] = defaultdict(lambda: deque(maxlen=history_size))
        self._previous: dict[tuple[str, str, str], dict[str, float]] = {}
        self._update_count: dict[tuple[str, str, str], int] = defaultdict(int)
        self._summary: dict[tuple[str, str, str], dict] = {}

    def observe(self, vector: dict) -> dict:
        symbol, session, mode = (str(vector.get(k) or "") for k in ("symbol", "collector_session", "mode"))
        if not symbol or not session or mode not in {"LIVE", "REPLAY"}:
            raise ValueError("statistics_vector_missing_identity")
        context = (symbol, session, mode)
        features = vector.get("features", {})
        now = {key: val for key in ("price_return_1000ms", "realized_volatility_1000ms",
                                     "volume_intensity_1000ms", "signed_trade_imbalance_1000ms",
                                     "book_imbalance_l1", "ofi_bbo_snapshot")
               if (val := _feature(vector, key)) is not None}
        analysis = {}
        for name, value in now.items():
            history = self._history[(symbol, session, mode, name)]
            analysis[name] = {"valid": len(history) >= self.warmup,
                "past_only_count": len(history), "robust_z": history.robust_z(value) if len(history) >= self.warmup else None,
                "empirical_percentile": history.percentile(value) if len(history) >= self.warmup else None,
                "status": "ready" if len(history) >= self.warmup else "warmup_insufficient"}
            history.add(value)
        previous = self._previous.get(context, {})
        flow = now.get("signed_trade_imbalance_1000ms")
        price = now.get("price_return_1000ms")
        pairs = self._price_flow_pairs[context]
        previous_flow = previous.get("signed_trade_imbalance_1000ms")
        lag_pairs = self._lagged_flow_price_pairs[context]
        lagged = _correlation(list(lag_pairs)) if len(lag_pairs) >= self.warmup else None
        if flow is not None and price is not None:
            pairs.append((flow, price))
            if previous_flow is not None:
                lag_pairs.append((previous_flow, price))
        if now:
            self._cross_history[context].append(now)
        self._previous[context] = now
        count=self._update_count[context]+1
        self._update_count[context]=count
        summary=self._summary.setdefault(context,{"flow_price_correlation":{"value":None,"valid":False,
                "method":"rolling Pearson of same-vector observed 1s flow and price return; descriptive only"},
            "lagged_flow_price_correlation":{"value":None,"valid":False,
                "method":"prior paired flow versus current paired price; causal receive-order diagnostic"},
            "distribution_shift":{},"feature_redundancy":{}})
        if count==1 or count%16==0:
            contemporaneous=_correlation(list(pairs)) if len(pairs)>=self.warmup else None
            lagged=_correlation(list(lag_pairs)) if len(lag_pairs)>=self.warmup else None
            summary["flow_price_correlation"]={"value":contemporaneous,"valid":contemporaneous is not None,
                "method":"rolling Pearson of same-vector observed 1s flow and price return; descriptive only",
                "reference_age_events":0}
            summary["lagged_flow_price_correlation"]={"value":lagged,"valid":lagged is not None,
                "method":"prior paired flow versus current paired price; causal receive-order diagnostic",
                "reference_age_events":0}
        else:
            summary["flow_price_correlation"]["reference_age_events"]+=1
            summary["lagged_flow_price_correlation"]["reference_age_events"]+=1
        if count==1 or count%64==0:
            cross_rows=list(self._cross_history[context])
            redundancy={}
            names=sorted(set().union(*(row.keys() for row in cross_rows))) if cross_rows else []
            for i,left in enumerate(names):
                for right in names[i+1:]:
                    paired=[(row[left],row[right]) for row in cross_rows if left in row and right in row]
                    value=_correlation(paired)
                    if value is not None:
                        redundancy[f"{left}|{right}"]={"correlation":value,"count":len(paired),
                            "descriptive_only":True,"reference_age_events":0}
            summary["feature_redundancy"]=redundancy
            summary["distribution_shift"]=self._drift(now,context)
        else:
            for item in summary["feature_redundancy"].values(): item["reference_age_events"]+=1
            for item in summary["distribution_shift"].values(): item["reference_age_events"]+=1
        return {"features":analysis,
            "flow_price_correlation":dict(summary["flow_price_correlation"]),
            "lagged_flow_price_correlation":dict(summary["lagged_flow_price_correlation"]),
            "distribution_shift":{k:dict(v) for k,v in summary["distribution_shift"].items()},
            "feature_redundancy":{k:dict(v) for k,v in summary["feature_redundancy"].items()},
            "previous_vector_available":bool(previous),"uses_future":False}

    def _drift(self, now: dict, context: tuple[str, str, str]) -> dict:
        out = {}
        symbol, session, mode = context
        for name, current in now.items():
            history = self._history[(symbol, session, mode, name)].snapshot()
            if len(history) < max(self.warmup, 10):
                out[name] = {"valid": False, "status": "warmup_insufficient", "effect_size": None,
                             "reference_age_events":0}
                continue
            # Compare two adjacent historical windows; current is compared to older baseline only.
            split = len(history) // 2
            older, recent = history[:split], history[split:]
            scale = statistics.pstdev(older) if len(older) > 1 else 0.0
            effect = ((statistics.fmean(recent) - statistics.fmean(older)) / scale
                      if scale > 0 and recent else None)
            out[name] = {"valid": effect is not None, "status": "descriptive_shift", "effect_size": effect,
                         "comparison": "older_half_vs_recent_half_of_past_window","reference_age_events":0}
        return out


def purged_walk_forward_splits(records: Sequence[dict], n_splits: int = 3,
                               embargo_ns: int = 0) -> list[dict]:
    """Chronological expanding folds; purge train labels overlapping test labels and embargo.

    Each record needs ordered integer `feature_time_ns`, `label_start_ns`, and `label_end_ns`.
    The function refuses shuffled/malformed records rather than guessing temporal semantics.
    """
    if n_splits < 2 or embargo_ns < 0:
        raise ValueError("invalid_walk_forward_configuration")
    normalized = []
    for idx, row in enumerate(records):
        vals = [row.get(k) for k in ("feature_time_ns", "label_start_ns", "label_end_ns")]
        if any(type(v) is not int for v in vals) or vals[1] > vals[2]:
            raise ValueError("invalid_label_interval")
        normalized.append((idx, *vals))
    if any(normalized[i][1] > normalized[i + 1][1] for i in range(len(normalized) - 1)):
        raise ValueError("records_must_be_chronological")
    n = len(normalized)
    first_test = n // (n_splits + 1)
    if first_test < 1:
        raise ValueError("insufficient_records_for_walk_forward")
    folds = []
    for fold in range(n_splits):
        start = first_test * (fold + 1)
        end = n if fold == n_splits - 1 else min(n, start + first_test)
        test = normalized[start:end]
        if not test:
            continue
        test_start = min(r[2] for r in test)
        test_end = max(r[3] for r in test)
        train = [r for r in normalized[:start]
                 if r[3] < test_start and r[3] + embargo_ns < test_start]
        folds.append({"fold": fold, "train_indices": [r[0] for r in train],
                      "test_indices": [r[0] for r in test], "purged_count": start - len(train),
                      "test_feature_start_ns": test[0][1], "label_overlap_check": "train_label_end < test_label_start",
                      "embargo_ns": embargo_ns})
    return folds


def probability_metrics(probabilities: Sequence[float], labels: Sequence[int],
                        threshold: float = 0.5) -> dict:
    if len(probabilities) != len(labels) or not probabilities:
        raise ValueError("probability_and_label_lengths_must_match_and_be_nonempty")
    if any(y not in (0, 1) for y in labels):
        raise ValueError("binary_labels_required")
    eps = 1e-15
    brier = 0.0
    loss = 0.0
    tp = fp = fn = 0
    bins = [[0, 0.0, 0.0] for _ in range(10)]
    for p, y in zip(probabilities, labels):
        p = _number(p)
        if p is None or not 0 <= p <= 1:
            raise ValueError("probabilities_must_be_finite_and_between_zero_and_one")
        brier += (p - y) ** 2
        loss -= y * math.log(max(eps, p)) + (1-y) * math.log(max(eps, 1-p))
        pred = p >= threshold
        tp += int(pred and y == 1); fp += int(pred and y == 0); fn += int(not pred and y == 1)
        b = min(9, int(p * 10)); bins[b][0] += 1; bins[b][1] += p; bins[b][2] += y
    return {"n": len(labels), "brier_score": brier/len(labels), "log_loss": loss/len(labels),
            "precision": tp/(tp+fp) if tp+fp else None, "recall": tp/(tp+fn) if tp+fn else None,
            "reliability_bins": [{"count": n, "mean_probability": sp/n if n else None,
                                  "observed_frequency": sy/n if n else None} for n,sp,sy in bins]}


def mutual_information_discrete(x: Sequence, y: Sequence, *, partition: str | None = None) -> float:
    """Empirical discrete MI in nats, explicitly restricted to training samples."""
    if partition != "train":
        raise ValueError("feature_selection_must_run_inside_training_partition")
    if len(x) != len(y) or not x:
        raise ValueError("mutual_information_input_mismatch")
    joint = defaultdict(int); cx = defaultdict(int); cy = defaultdict(int); n = len(x)
    for a,b in zip(x,y): joint[(a,b)] += 1; cx[a] += 1; cy[b] += 1
    return sum((count/n)*math.log((count*n)/(cx[a]*cy[b])) for (a,b),count in joint.items())


def permutation_importance(rows: Sequence[dict], labels: Sequence[int], feature: str,
                           predict: Callable[[dict], float], metric: Callable[[Sequence[float], Sequence[int]], float],
                           seed: int = 0, partition: str | None = None, higher_is_better: bool = True) -> dict:
    """Deterministic permutation diagnostic. The caller must supply the training partition only."""
    if partition != "train":
        raise ValueError("feature_selection_must_run_inside_training_partition")
    if len(rows) != len(labels) or not rows:
        raise ValueError("permutation_importance_input_mismatch")
    import random
    baseline = metric([predict(r) for r in rows], labels)
    order = list(range(len(rows))); random.Random(seed).shuffle(order)
    changed = [dict(row) for row in rows]
    values = [row.get(feature) for row in rows]
    for i, j in enumerate(order): changed[i][feature] = values[j]
    permuted = metric([predict(r) for r in changed], labels)
    importance = baseline-permuted if higher_is_better else permuted-baseline
    return {"feature": feature, "baseline_metric": baseline, "permuted_metric": permuted,
            "importance": importance, "higher_is_better": higher_is_better,
            "data_partition": "training_only",
            "seed": seed}


def ablation_importance(rows: Sequence[dict], labels: Sequence[int], feature: str,
                        predict: Callable[[dict], float], metric: Callable[[Sequence[float], Sequence[int]], float],
                        *, partition: str | None = None, higher_is_better: bool = True) -> dict:
    """Training-only ablation using the training median as a neutral replacement."""
    if partition != "train":
        raise ValueError("feature_selection_must_run_inside_training_partition")
    values = [_number(row.get(feature)) for row in rows]
    if not rows or len(rows) != len(labels) or any(value is None for value in values):
        raise ValueError("ablation_requires_finite_training_values")
    replacement = statistics.median(values)
    baseline = metric([predict(row) for row in rows], labels)
    ablated = []
    for row in rows:
        changed = dict(row); changed[feature] = replacement
        ablated.append(predict(changed))
    score = metric(ablated, labels)
    importance = baseline-score if higher_is_better else score-baseline
    return {"feature": feature, "baseline_metric": baseline, "ablated_metric": score,
            "training_median_replacement": replacement, "importance": importance,
            "data_partition": "training_only", "higher_is_better": higher_is_better}


def feature_selection_stability(by_session: dict[str, dict[str, float]], *, partition: str | None = None) -> dict:
    if partition != "train":
        raise ValueError("feature_selection_must_run_inside_training_partition")
    if not by_session:
        return {"valid": False, "reason": "no_sessions"}
    names = sorted({name for values in by_session.values() for name in values})
    output = {}
    for name in names:
        vals = [_number(values.get(name)) for values in by_session.values()]
        vals = [v for v in vals if v is not None]
        output[name] = {"session_count": len(vals), "mean_importance": statistics.fmean(vals) if vals else None,
                        "std_importance": statistics.pstdev(vals) if len(vals) > 1 else (0.0 if vals else None),
                        "status": "descriptive_only"}
    return {"valid": True, "features": output, "sessions": len(by_session)}


def parameter_sensitivity(base_parameters: dict, variations: dict[str, Sequence],
                          evaluate: Callable[[dict], float], *, partition: str | None = None) -> dict:
    """Training-only one-factor sensitivity; reports metrics and does not select a winner."""
    if partition != "train":
        raise ValueError("parameter_analysis_must_run_inside_training_partition")
    baseline=float(evaluate(dict(base_parameters)))
    results={}
    for name,values in variations.items():
        rows=[]
        for value in values:
            params={**base_parameters,name:value}
            score=float(evaluate(params))
            if not math.isfinite(score): raise ValueError("non_finite_sensitivity_metric")
            rows.append({"value":value,"metric":score,"delta_from_baseline":score-baseline})
        results[name]=rows
    return {"baseline_metric":baseline,"parameters":results,"winner_selected":False,
            "partition":"train_only","interpretation":"descriptive_sensitivity_not_validation"}


class LogisticRegressionBaseline:
    """Small pure-Python research baseline; fitting is gated by explicit split metadata."""
    def __init__(self, learning_rate: float = 0.05, l2: float = 0.001, epochs: int = 300):
        if learning_rate <= 0 or l2 < 0 or epochs < 1:
            raise ValueError("invalid_logistic_configuration")
        self.learning_rate, self.l2, self.epochs = learning_rate, l2, epochs
        self.feature_names: list[str] = []
        self.means: list[float] = []
        self.scales: list[float] = []
        self.weights: list[float] = []
        self.bias = 0.0
        self.status = "untrained"

    @staticmethod
    def _sigmoid(value: float) -> float:
        value = _clip(value, -35, 35)
        return 1/(1+math.exp(-value))

    def fit(self, rows: Sequence[dict], labels: Sequence[int], *, metadata: dict) -> dict:
        if metadata.get("partition") != "train" or not metadata.get("time_ordered") or not metadata.get("label_overlap_checked"):
            raise ValueError("training_requires_chronological_purged_training_partition")
        if not metadata.get("synthetic") and metadata.get("source_quality") != "complete":
            raise ValueError("refusing_to_train_on_incomplete_market_data")
        if len(rows) != len(labels) or len(rows) < 4 or any(y not in (0,1) for y in labels):
            raise ValueError("invalid_logistic_training_data")
        names = sorted(set.intersection(*(set(row) for row in rows)))
        names = [name for name in names if all(_number(row[name]) is not None for row in rows)]
        if not names:
            raise ValueError("no_finite_common_features")
        self.feature_names = names
        columns = [[float(row[name]) for row in rows] for name in names]
        self.means = [statistics.fmean(col) for col in columns]
        self.scales = [statistics.pstdev(col) or 1.0 for col in columns]
        x = [[(float(row[name])-self.means[j])/self.scales[j] for j,name in enumerate(names)] for row in rows]
        self.weights = [0.0]*len(names); self.bias = 0.0
        n = len(rows)
        for _ in range(self.epochs):
            gw = [0.0]*len(names); gb = 0.0
            for values, label in zip(x, labels):
                pred = self._sigmoid(self.bias + sum(w*v for w,v in zip(self.weights, values)))
                error = pred-label; gb += error
                for j,val in enumerate(values): gw[j] += error*val
            self.bias -= self.learning_rate*gb/n
            self.weights = [w-self.learning_rate*(g/n+self.l2*w) for w,g in zip(self.weights,gw)]
        self.status = "synthetic_engineering_only" if metadata.get("synthetic") else "trained_not_calibrated_or_oos_validated"
        return {"status": self.status, "training_rows": n, "features": list(self.feature_names),
                "training_interval": metadata.get("training_interval"), "synthetic": bool(metadata.get("synthetic"))}

    def predict_probability(self, row: dict) -> dict:
        if self.status == "untrained":
            return {"value": None, "valid": False, "status": "model_untrained"}
        if any(_number(row.get(name)) is None for name in self.feature_names):
            return {"value": None, "valid": False, "status": "feature_missing_or_invalid"}
        values = [(float(row[name])-self.means[j])/self.scales[j] for j,name in enumerate(self.feature_names)]
        return {"value": self._sigmoid(self.bias+sum(w*v for w,v in zip(self.weights,values))),
                "valid": True, "status": self.status, "calibrated": False, "oos_validated": False}


class PlattCalibrator:
    """Platt sigmoid calibration fit only on an explicitly separate validation fold."""
    def __init__(self):
        self.a = self.b = None

    def fit(self, probabilities: Sequence[float], labels: Sequence[int], *, metadata: dict) -> dict:
        if metadata.get("partition") != "validation" or not metadata.get("time_ordered"):
            raise ValueError("calibration_requires_chronological_validation_partition")
        if len(probabilities) != len(labels) or len(labels) < 4 or any(y not in (0,1) for y in labels):
            raise ValueError("invalid_calibration_data")
        logits=[]
        for p in probabilities:
            p=_number(p)
            if p is None or not 0 < p < 1: raise ValueError("calibration_probabilities_must_be_between_zero_and_one")
            logits.append(math.log(p/(1-p)))
        a,b=1.0,0.0
        for _ in range(500):
            preds=[LogisticRegressionBaseline._sigmoid(a*x+b) for x in logits]
            ga=sum((p-y)*x for p,y,x in zip(preds,labels,logits))/len(labels)
            gb=sum(p-y for p,y in zip(preds,labels))/len(labels)
            a-=0.02*ga; b-=0.02*gb
        self.a,self.b=a,b
        return {"status":"calibrator_fit_on_validation_only","a":a,"b":b,"samples":len(labels),
                "oos_validated":False,"holdout_test_required":True}

    def transform(self, probability: float) -> dict:
        if self.a is None: return {"value":None,"valid":False,"status":"calibrator_unfitted"}
        p=_number(probability)
        if p is None or not 0 < p < 1: return {"value":None,"valid":False,"status":"invalid_probability"}
        calibrated=LogisticRegressionBaseline._sigmoid(self.a*math.log(p/(1-p))+self.b)
        return {"value":calibrated,"valid":True,"status":"calibrated_model_still_requires_oos_evaluation"}


@lru_cache(maxsize=1)
def model_capabilities() -> dict:
    packages = {name: importlib.util.find_spec(name) is not None
                for name in ("sklearn", "lightgbm", "xgboost", "hmmlearn", "shap")}
    return {"registry_version": 1, "training_enabled": False,
        "models": {
            "logistic_regression": {"status": "baseline_interface_ready_training_disabled", "dependency": "pure Python utilities"},
            "random_forest": {"status": "adapter_not_implemented" if not packages["sklearn"] else "available_library_not_integrated", "dependency_available": packages["sklearn"]},
            "lightgbm": {"status": "dependency_unavailable" if not packages["lightgbm"] else "available_not_integrated", "dependency_available": packages["lightgbm"]},
            "xgboost": {"status": "dependency_unavailable" if not packages["xgboost"] else "available_not_integrated", "dependency_available": packages["xgboost"]},
            "hidden_markov": {"status": "dependency_unavailable" if not packages["hmmlearn"] else "available_not_integrated", "dependency_available": packages["hmmlearn"]},
            "temporal_models": {"status": "not_justified_or_implemented"},
            "shap": {"status": "dependency_unavailable" if not packages["shap"] else "not_integrated", "dependency_available": packages["shap"]}},
        "probabilities": "unavailable_until_complete_training_calibration_and_out_of_sample_validation"}


class QuantitativeIntelligenceEngine:
    """Per-symbol/session/mode causal interpreter; returns no trading recommendation."""
    SCORE_FEATURES = ("signed_trade_imbalance_1000ms", "book_imbalance_l1", "ofi_bbo_snapshot",
                      "absorption_proxy", "liquidity_persistence_levels", "liquidity_replenishment_proxy",
                      "liquidity_withdrawal_proxy", "realized_volatility_1000ms", "price_return_5000ms")

    def __init__(self, history_size: int = DEFAULT_HISTORY, warmup: int = DEFAULT_WARMUP,
                 max_age_ns: int = 5_000_000_000):
        self.history_size, self.warmup, self.max_age_ns = history_size, warmup, max_age_ns
        self.flow = InstitutionalFlowEngine(history_size, warmup)
        self.stats = CausalStatisticsEngine(history_size, warmup)
        self._previous_key = None
        self._last_sequence = None

    def observe(self, vector: dict, event: dict | None = None, now_ns: int | None = None,
                input_complete: bool = False, source_truncated: bool = False) -> dict:
        symbol, session, mode = (str(vector.get(k) or "") for k in ("symbol", "collector_session", "mode"))
        if not symbol or not session or mode not in {"LIVE", "REPLAY"}:
            raise ValueError("intelligence_vector_missing_identity")
        key = (symbol, session, mode)
        sequence = vector.get("collector_sequence")
        out_of_order = (self._previous_key == key and type(sequence) is int and
                        type(self._last_sequence) is int and sequence <= self._last_sequence)
        if out_of_order:
            return self._unavailable(vector, "collector_sequence_not_increasing")
        if self._previous_key is not None and self._previous_key != key:
            self.flow = InstitutionalFlowEngine(self.history_size, self.warmup)
            self.stats = CausalStatisticsEngine(self.history_size, self.warmup)
            self._last_sequence = None
        self._previous_key = key
        if type(sequence) is int:
            self._last_sequence = sequence
        quality = vector.get("quality", {})
        diagnostics = vector.get("diagnostics", {})
        stamp = _number(vector.get("receive_utc_ns"))
        age_ns = max(0, int(now_ns-stamp)) if now_ns is not None and stamp is not None else None
        reasons = []
        if quality.get("status") == "degraded": reasons.append("feature_vector_degraded")
        if diagnostics.get("connected_state") is False: reasons.append("feed_disconnected")
        if diagnostics.get("observed_gaps_over_threshold", 0): reasons.append("observed_gap")
        if diagnostics.get("missing_receive_timestamp_count", 0): reasons.append("receive_timestamp_missing")
        if diagnostics.get("receive_clock_regressions", 0): reasons.append("receive_order_invalid")
        if diagnostics.get("invalid_sequence_order_count", 0): reasons.append("sequence_order_invalid")
        if not input_complete: reasons.append("input_completeness_unproven")
        if source_truncated: reasons.append("source_truncated")
        if mode == "LIVE" and age_ns is not None and age_ns > self.max_age_ns: reasons.append("input_stale")
        if mode == "LIVE" and stamp is not None and now_ns is not None and stamp > now_ns + 1_000_000_000:
            reasons.append("receive_timestamp_in_future")
        valid_ids = [name for name in self.SCORE_FEATURES if _feature(vector, name) is not None]
        dq = 100 * len(valid_ids)/len(self.SCORE_FEATURES)
        stats = self.stats.observe(vector)
        flow = self.flow.observe(vector, event)
        feats = vector.get("features", {})
        signed = _feature(vector, "signed_trade_imbalance_1000ms")
        vol_rank = stats["features"].get("realized_volatility_1000ms", {}).get("empirical_percentile")
        ret = _feature(vector, "price_return_5000ms")
        vol = _feature(vector, "realized_volatility_1000ms")
        trend = _clip(ret/vol) if ret is not None and vol is not None and vol > 0 else None
        reversal = _feature(vector, "short_term_reversal_1000ms")
        pressure = flow["institutional_flow"]["buy_pressure_score"]["value"]
        valid_fraction = len(valid_ids)/len(self.SCORE_FEATURES)
        regime = "insufficient_data"
        hard_invalid = [reason for reason in reasons if reason not in {"input_completeness_unproven", "feature_vector_degraded"}]
        if not hard_invalid and valid_fraction >= 0.5:
            if vol_rank is not None and vol_rank >= 0.8: regime = "high_volatility_observed"
            elif vol_rank is not None and vol_rank <= 0.2: regime = "low_volatility_observed"
            elif signed is not None and signed > 0: regime = "positive_explicit_flow_observed"
            elif signed is not None and signed < 0: regime = "negative_explicit_flow_observed"
            elif ret is not None: regime = "low_directional_pressure_observed"
        calibrated_probabilities = {f"{direction}_{horizon}s": {"value": None, "valid": False,
            "status": "unavailable_model_not_trained_calibrated_and_oos_validated"}
            for horizon in PROBABILITY_HORIZONS_SECONDS
            for direction in ("up", "down", "sideways", "continuation", "reversal", "volatility_expansion")}
        features = {name: {"value": _feature(vector, name), "valid": _feature(vector, name) is not None,
                           "source": "QSE-011 feature vector"} for name in self.SCORE_FEATURES}
        heuristic_scores = {"buy_pressure": flow["institutional_flow"]["buy_pressure_score"],
            "sell_pressure": flow["institutional_flow"]["sell_pressure_score"],
            "institutional_activity": flow["institutional_flow"]["institutional_activity_score"],
            "liquidity_quality": {"value": dq, "scale": "0-100 heuristic", "formula": "100 * valid required feature count / configured required feature count", "valid": True},
            "trend": {"value": trend, "valid": trend is not None, "formula": "clip(5s log-return / observed 1s realized volatility)", "probability": False},
            "reversal": {"value": reversal, "valid": reversal is not None, "probability": False},
            "volatility_risk": {"value": 100*vol_rank if vol_rank is not None else None,
                "valid": vol_rank is not None, "formula": "100 * past-only empirical rank of observed realized volatility", "probability": False},
            "data_quality": {"value": dq, "valid": True, "formula": "valid feature fraction", "probability": False},
            "model_confidence": {"value": None, "valid": False, "reason": "no trained/calibrated OOS model"}}
        if hard_invalid:
            for item in stats["features"].values():
                item.update(valid=False, status="invalidated_by_data_quality", robust_z=None, empirical_percentile=None)
            for name in ("flow_price_correlation", "lagged_flow_price_correlation"):
                stats[name].update(value=None, valid=False, reason="invalidated_by_data_quality")
            for item in stats["distribution_shift"].values():
                item.update(valid=False, status="invalidated_by_data_quality", effect_size=None)
            for item in stats.get("feature_redundancy", {}).values():
                item.update(valid=False, status="invalidated_by_data_quality", correlation=None)
            for item in features.values():
                item.update(value=None, valid=False, reason="invalidated_by_data_quality")
            for name, item in heuristic_scores.items():
                if name != "data_quality": item.update(value=None, valid=False, reason="invalidated_by_data_quality")
            for name, item in flow["institutional_flow"].items():
                if isinstance(item, dict) and "valid" in item:
                    item.update(value=None, valid=False, status="invalidated_by_data_quality")
            flow["institutional_flow"]["large_trade"].update(empirical_percentile_vs_past=None,
                robust_z_vs_past=None,outlier_at_or_above_empirical_p99=None,status="invalidated_by_data_quality")
            regime = "insufficient_data"
        return {"schema_version": SCHEMA_VERSION, "engine_version": ENGINE_VERSION,
            "symbol": symbol, "collector_session": session, "mode": mode,
            "as_of_receive_utc_ns": vector.get("as_of_receive_utc_ns"),
            "timeline_basis": vector.get("timeline_basis", "local receive UTC; not exchange time"),
            "data_quality": {"score": dq, "status": "degraded" if hard_invalid else "observed_partial",
                "input_complete": bool(input_complete), "valid_feature_fraction": valid_fraction,
                "age_ns": age_ns, "invalid_reasons": reasons, "source_clock_used": False},
            "heuristic_scores": heuristic_scores,
            "institutional_flow": flow["institutional_flow"],
            "regime": {"label": regime, "experimental": True, "uses_future": False,
                "criteria": "quality gate, prior-only volatility rank, explicit signed flow; no action signal"},
            "statistics": stats, "feature_explanations": features,
            "probabilities": {"status": "unavailable", "horizons_seconds": list(PROBABILITY_HORIZONS_SECONDS),
                "models_trained": False, "calibrated": False, "out_of_sample_validated": False,
                "values": calibrated_probabilities},
            "models": model_capabilities(), "read_only": True, "signals": False, "orders": False,
            "future_events_used": 0}

    @staticmethod
    def _unavailable(vector: dict, reason: str) -> dict:
        return {"schema_version": SCHEMA_VERSION, "engine_version": ENGINE_VERSION,
            "symbol": vector.get("symbol"), "mode": vector.get("mode"),
            "data_quality": {"score": 0, "status": "invalid", "input_complete": False,
                             "invalid_reasons": [reason]}, "probabilities": {"status": "unavailable"},
            "heuristic_scores": {}, "read_only": True, "signals": False, "orders": False,
            "future_events_used": 0}
