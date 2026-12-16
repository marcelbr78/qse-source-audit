"""Experimental, read-only strategy hypothesis engine. No order/execution interface."""
from __future__ import annotations

from dataclasses import dataclass, asdict
from datetime import datetime, timezone
import hashlib
import json
import math
from typing import Any

ENGINE_VERSION = "1.0.0"
SIGNAL_STATES = ("BUY", "SELL", "HOLD", "EXIT", "INVALID")


@dataclass(frozen=True)
class StrategyConfig:
    stale_after_ns: int = 2_000_000_000
    max_spread_relative: float = 0.0005
    min_depth: float = 1.0
    flow_threshold: float = 0.25
    return_threshold: float = 0.25
    institutional_activity_threshold: float = 75.0
    max_realized_volatility: float | None = None
    disabled_strategy_ids: tuple[str, ...] = ()
    min_warmup_events: int = 30
    absorption_threshold: float = 0.0
    confirmation_window_ns: int = 2_000_000_000

    def __post_init__(self):
        numeric=(self.max_spread_relative,self.min_depth,self.flow_threshold,self.return_threshold,
                 self.institutional_activity_threshold,self.stale_after_ns,self.min_warmup_events,
                 self.absorption_threshold,self.confirmation_window_ns)
        if any(not math.isfinite(float(x)) for x in numeric):
            raise ValueError("non_finite_strategy_parameter")
        if self.stale_after_ns <= 0 or self.max_spread_relative <= 0 or self.min_depth < 0:
            raise ValueError("invalid_strategy_quality_threshold")
        if not 0 < self.flow_threshold <= 1 or not 0 < self.return_threshold <= 1:
            raise ValueError("invalid_strategy_experimental_threshold")
        if not 0 <= self.institutional_activity_threshold <= 100:
            raise ValueError("invalid_institutional_activity_threshold")
        if self.absorption_threshold < 0 or self.absorption_threshold > 1:
            raise ValueError("invalid_absorption_threshold")
        if self.confirmation_window_ns <= 0:
            raise ValueError("invalid_confirmation_window")
        if self.max_realized_volatility is not None and (not math.isfinite(self.max_realized_volatility) or self.max_realized_volatility <= 0):
            raise ValueError("invalid_max_realized_volatility")
        if self.min_warmup_events < 3:
            raise ValueError("invalid_strategy_warmup")


def _feature(vector: dict, name: str) -> tuple[float | None, bool]:
    item = vector.get("features", {}).get(name)
    if not isinstance(item, dict):
        return None, False
    value = item.get("value")
    valid = bool(item.get("valid"))
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)):
        return None, False
    return float(value), valid


def _score(name: str, strategy: str, state: str, vector: dict, *, reason: str,
           entry: list[str] | None = None, invalidation: list[str] | None = None,
           horizon_seconds: int | None = None, heuristic_score: float | None = None,
           probability: float | None = None, reference_price: float | None = None,
           params: dict | None = None) -> dict:
    identity = {"engine": ENGINE_VERSION, "mode": vector.get("mode"), "symbol": vector.get("symbol"),
                "strategy": name, "event_id": vector.get("event_id"),
                "sequence": vector.get("collector_sequence"), "state": state}
    signal_id = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()[:24]
    receive_ns = vector.get("receive_utc_ns")
    return {
        "signal_id": signal_id, "state": state, "strategy_id": name,
        "strategy_version": strategy, "symbol": vector.get("symbol"), "mode": vector.get("mode"),
        "timestamp_receive_utc_ns": receive_ns,
        "timestamp_source_raw_msc": vector.get("source_time_msc_raw"),
        "reference_price_observed": reference_price,
        "entry_conditions": entry or [], "invalidation_conditions": invalidation or [],
        "horizon_seconds": horizon_seconds, "heuristic_score": heuristic_score,
        "heuristic_score_semantics": "rule_coverage_0_to_100_not_probability" if heuristic_score is not None else None,
        "calibrated_probability": probability,
        "data_quality": vector.get("quality", {}).get("status", "unavailable"),
        "reason": reason, "parameters": params or {},
        "experimental": True, "validated": False, "orders_enabled": False,
    }


class StrategyEngine:
    """Evaluate transparent hypotheses over a causal feature-vector prefix.

    The engine deliberately fails closed on partial/degraded inputs. It has no
    broker, order, position, or execution dependency.
    """
    def __init__(self, config: StrategyConfig | None = None):
        self.config = config or StrategyConfig()
        self._absorption_pending: dict[str, dict] = {}
        self._catalog = self._build_catalog()

    def catalog(self) -> dict:
        # Return a detached value to callers; evaluate() uses the cached
        # immutable-by-convention template instead of rebuilding all strategy
        # metadata on every market event.
        return json.loads(json.dumps(self._catalog))

    def _build_catalog(self) -> dict:
        c = self.config
        strategies = [
            ("buy_absorption_reversal", "Absorção compradora seguida de reversão", ["absorption_proxy", "signed_trade_imbalance_1000ms", "price_return_1000ms", "short_term_reversal_1000ms"], "experimental_rule"),
            ("sell_absorption_reversal", "Absorção vendedora seguida de reversão", ["absorption_proxy", "signed_trade_imbalance_1000ms", "price_return_1000ms", "short_term_reversal_1000ms"], "experimental_rule"),
            ("buy_flow_continuation", "Continuidade do fluxo comprador", ["signed_trade_imbalance_1000ms", "microprice_deviation_ticks", "price_return_1000ms"], "experimental_rule"),
            ("sell_flow_continuation", "Continuidade do fluxo vendedor", ["signed_trade_imbalance_1000ms", "microprice_deviation_ticks", "price_return_1000ms"], "experimental_rule"),
            ("institutional_flow_continuation", "Continuidade de fluxo anômalo adaptativo", ["large_trade.empirical_percentile_vs_past", "institutional_activity_score", "signed_trade_imbalance_1000ms", "price_return_1000ms"], "experimental_rule_requires_warmup"),
            ("buy_exhaustion", "Exaustão compradora", ["liquidity_exhaustion_proxy"], "unavailable_without_causal_linkage"),
            ("sell_exhaustion", "Exaustão vendedora", ["liquidity_exhaustion_proxy"], "unavailable_without_causal_linkage"),
            ("flow_confirmed_breakout", "Rompimento confirmado por fluxo", ["volatility_scaled_return_5000ms", "signed_trade_imbalance_1000ms", "volume_intensity_1000ms"], "experimental_rule"),
            ("false_breakout", "Falso rompimento", ["price_return_5000ms", "volume_intensity_1000ms", "reversal_confirmation"], "unavailable_without_level_history"),
            ("liquidity_imbalance", "Desequilíbrio de liquidez MBP", ["book_imbalance_l1", "spread_relative"], "experimental_rule"),
            ("liquidity_withdrawal", "Retirada de liquidez proxy", ["liquidity_withdrawal_proxy"], "unavailable_individual_orders"),
            ("liquidity_replenishment", "Reposição de liquidez proxy", ["liquidity_replenishment_proxy"], "unavailable_order_linkage"),
            ("price_flow_divergence", "Divergência preço/fluxo", ["price_flow_divergence_proxy"], "unavailable_without_synchronized_trade_book"),
            ("microstructure_momentum", "Momentum de microestrutura", ["price_return_1000ms", "signed_trade_imbalance_1000ms", "microprice_deviation_ticks"], "experimental_rule"),
            ("mean_reversion", "Reversão à média", ["short_term_reversal_1000ms", "spread_relative"], "experimental_rule"),
            ("win_ind_confirmation", "Confirmação WIN/IND", ["win_flow", "ind_flow", "pair_receive_skew"], "unavailable_without_paired_context"),
            ("index_fx_relation", "Relação experimental índice/câmbio", ["index_return", "fx_return", "pair_receive_skew"], "unavailable_without_paired_context"),
        ]
        return {"engine_version": ENGINE_VERSION, "read_only": True, "orders_enabled": False,
                "states": list(SIGNAL_STATES), "strategies": [
                    {"strategy_id": key, "name": label, "status": status, "required_features": req,
                     "parameters": asdict(c), "probability": "unavailable_until_calibrated_OOS",
                     "experimental": True, "validated": False} for key,label,req,status in strategies]}

    def _quality_blockers(self, vector: dict, now_ns: int | None) -> list[str]:
        c = self.config
        blockers=[]
        q=vector.get("quality",{})
        d=vector.get("diagnostics",{})
        if q.get("status") != "observed": blockers.append("feed_quality_not_observed")
        if q.get("market_feed_completeness") != "validated": blockers.append("market_feed_completeness_unvalidated")
        if d.get("input_is_complete") is not True: blockers.append("input_prefix_incomplete")
        if d.get("connected_state") is not True: blockers.append("feed_disconnected_or_unconfirmed")
        if d.get("observed_gaps_over_threshold",0): blockers.append("temporal_gap_observed")
        if d.get("invalid_sequence_order_count",0) or d.get("receive_clock_regressions",0): blockers.append("event_order_invalid")
        if d.get("session_event_count",0) < c.min_warmup_events: blockers.append("warmup_incomplete")
        spread,spread_valid=_feature(vector,"spread_relative")
        if not spread_valid or spread is None: blockers.append("spread_unavailable")
        elif spread > c.max_spread_relative: blockers.append("spread_outside_experimental_limit")
        bid,bid_valid=_feature(vector,"book_depth_bid");ask,ask_valid=_feature(vector,"book_depth_ask")
        if not bid_valid or not ask_valid or bid is None or ask is None: blockers.append("displayed_liquidity_unavailable")
        elif bid+ask < c.min_depth: blockers.append("displayed_depth_below_experimental_minimum")
        volatility,volatility_valid=_feature(vector,"realized_volatility_1000ms")
        if c.max_realized_volatility is None: blockers.append("volatility_limit_not_configured")
        elif not volatility_valid or volatility is None: blockers.append("volatility_unavailable")
        elif volatility > c.max_realized_volatility: blockers.append("volatility_above_experimental_limit")
        replay_stamp=vector.get("replay_virtual_ns")
        stamp=(replay_stamp if vector.get("mode") == "REPLAY" and type(replay_stamp) is int
               else vector.get("receive_utc_ns"))
        if type(stamp) is not int: blockers.append("receive_timestamp_unavailable")
        elif now_ns is not None and (stamp > now_ns or now_ns-stamp > c.stale_after_ns): blockers.append("market_vector_stale_or_future")
        return blockers

    @staticmethod
    def _quality_scope(vector: dict, blockers: list[str]) -> dict:
        """Separate current-window quality from session/feed provenance and eligibility."""
        q = vector.get("quality", {})
        d = vector.get("diagnostics", {})
        window_ok = q.get("status") == "observed" and not any(
            d.get(key, 0) for key in ("missing_receive_timestamp_count", "receive_clock_regressions",
                                       "invalid_sequence_order_count", "observed_gaps_over_threshold"))
        session_ok = d.get("connected_state") is True and not bool(d.get("disconnect_events")) \
            and not bool(d.get("observed_gaps_over_threshold"))
        return {
            "current_window": {"status": "observed" if window_ok else "degraded",
                               "reason": None if window_ok else "current_prefix_has_quality_or_timing_issue"},
            "session": {"status": "observed" if session_ok else "degraded",
                         "reason": None if session_ok else "session_contains_gap_disconnect_or_order_issue"},
            "feed_provenance": {"status": q.get("market_feed_completeness", "not_validated"),
                                 "reason": "independent_source_comparison_not_available"},
            "operational_eligibility": {"eligible": not bool(blockers),
                                         "reason": None if not blockers else "quality_or_risk_gates_blocked"},
        }

    def _absorption_temporal_step(self, vector: dict, now_ns: int | None, *, allow_initial: bool = True) -> dict:
        """Causal two-phase proxy: initial adverse flow, then later reversal."""
        symbol = str(vector.get("symbol") or "")
        stamp = vector.get("replay_virtual_ns") if vector.get("mode") == "REPLAY" \
            and type(vector.get("replay_virtual_ns")) is int else vector.get("receive_utc_ns")
        flow, flow_ok = _feature(vector, "signed_trade_imbalance_1000ms")
        ret, ret_ok = _feature(vector, "price_return_1000ms")
        reversal, reversal_ok = _feature(vector, "short_term_reversal_1000ms")
        absorption, absorption_ok = _feature(vector, "absorption_proxy")
        diagnostics = vector.get("diagnostics", {})
        if diagnostics.get("observed_gaps_over_threshold") or diagnostics.get("disconnect_events"):
            self._absorption_pending.pop(symbol, None)
            return {"status": "gap_invalidated", "initial": None, "confirmation": None,
                    "reason": "gap_or_disconnect_cleared_pending_confirmation"}
        if not allow_initial:
            self._absorption_pending.pop(symbol, None)
            return {"status": "blocked_by_quality", "initial": None, "confirmation": None,
                    "reason": "operational_quality_gate_blocks_temporal_candidate"}
        pending = self._absorption_pending.get(symbol)
        expired = False
        if pending and type(stamp) is int and stamp - pending["timestamp_ns"] > self.config.confirmation_window_ns:
            self._absorption_pending.pop(symbol, None)
            pending = None
            expired = True
        if pending and type(stamp) is int and stamp > pending["timestamp_ns"]:
            confirmed = ((pending["direction"] == "buy" and ret_ok and reversal_ok and ret is not None
                          and reversal is not None and ret > 0 and reversal > 0) or
                         (pending["direction"] == "sell" and ret_ok and reversal_ok and ret is not None
                          and reversal is not None and ret < 0 and reversal > 0))
            if confirmed:
                self._absorption_pending.pop(symbol, None)
                return {"status": "confirmed", "initial": pending, "confirmation": {
                    "timestamp_ns": stamp, "event_id": vector.get("event_id"),
                    "return": ret, "reversal": reversal}, "reason": "posterior_reversal_confirmed"}
        initial = None
        if type(stamp) is int and flow_ok and ret_ok and absorption_ok and flow is not None and ret is not None and absorption is not None and absorption > self.config.absorption_threshold:
            if flow < -self.config.flow_threshold and ret <= 0:
                initial = {"direction": "buy", "timestamp_ns": stamp, "event_id": vector.get("event_id"),
                           "flow": flow, "return": ret, "absorption": absorption}
            elif flow > self.config.flow_threshold and ret >= 0:
                initial = {"direction": "sell", "timestamp_ns": stamp, "event_id": vector.get("event_id"),
                           "flow": flow, "return": ret, "absorption": absorption}
        if initial and not pending:
            self._absorption_pending[symbol] = initial
            return {"status": "initial_observed", "initial": initial, "confirmation": None,
                    "reason": "adverse_flow_and_absorption_proxy_recorded"}
        if expired:
            return {"status": "expired", "initial": None, "confirmation": None,
                    "reason": "confirmation_window_expired"}
        if pending:
            return {"status": "awaiting_confirmation", "initial": pending, "confirmation": None,
                    "reason": "posterior_reversal_not_yet_confirmed"}
        return {"status": "awaiting_initial", "initial": None, "confirmation": None,
                "reason": "insufficient_initial_absorption_conditions"}

    def evaluate(self, vector: dict, intelligence: dict | None = None, *, now_ns: int | None = None,
                 research_only: bool = False) -> dict:
        symbol=str(vector.get("symbol") or "")
        mode=vector.get("mode")
        if not symbol or mode not in {"LIVE","REPLAY"}:
            raise ValueError("strategy_vector_missing_identity")
        blockers=self._quality_blockers(vector,now_ns)
        temporal = self._absorption_temporal_step(vector, now_ns,
                                                  allow_initial=research_only or not blockers)
        f=vector.get("features",{})
        c=self.config
        price,price_valid=_feature(vector,"midprice")
        if not price_valid: price,price_valid=_feature(vector,"mid")
        if not price_valid: price=None
        spread,spread_ok=_feature(vector,"spread_relative")
        biddepth,bid_ok=_feature(vector,"book_depth_bid")
        askdepth,ask_ok=_feature(vector,"book_depth_ask")
        if spread_ok and spread is not None and spread > c.max_spread_relative: blockers.append("spread_outside_experimental_limit")
        if bid_ok and ask_ok and (biddepth or 0)+(askdepth or 0) < c.min_depth: blockers.append("displayed_depth_below_experimental_minimum")
        if blockers and not research_only:
            unique_blockers=list(dict.fromkeys(blockers))
            invalid_signals=[]
            for spec in self._catalog["strategies"]:
                invalid_signals.append(_score(spec["strategy_id"],"1.0.0","INVALID",vector,
                    reason=";".join(unique_blockers),invalidation=unique_blockers,
                    reference_price=price,params=asdict(c)))
            return {"engine_version":ENGINE_VERSION,"mode":mode,"symbol":symbol,"status":"INVALID",
                    "signals":invalid_signals,"quality_blockers":unique_blockers,"probabilities_available":False,
                    "quality_scope":self._quality_scope(vector, unique_blockers),
                    "temporal_confirmation": temporal,
                    "orders_enabled":False,"source_clock_used":False,"future_events_used":0,
                    "evaluation_clock":"replay_virtual_elapsed_ns" if mode=="REPLAY" and vector.get("replay_virtual_ns") is not None else "receive_utc_ns",
                    "exit_engine":{"status":"interface_only_no_position_state","active":False}}

        def value(key): return _feature(vector,key)
        def emit(key,condition,side,horizon,expr,why):
            if condition is None:
                state="INVALID"; reason="required_feature_unavailable_or_invalid"
            elif condition:
                state=side; reason=why
            else:
                state="HOLD"; reason="experimental_rule_conditions_not_met"
            score=100.0 if condition else (0.0 if condition is False else None)
            return _score(key,"1.0.0",state,vector,reason=reason,entry=expr,
                invalidation=["data_quality_gate_failed","spread_or_depth_gate_failed"],
                horizon_seconds=horizon,heuristic_score=score,probability=None,
                reference_price=price,params=asdict(c))

        flow,flow_ok=value("signed_trade_imbalance_1000ms")
        ret1,ret1_ok=value("price_return_1000ms")
        ret5,ret5_ok=value("volatility_scaled_return_5000ms")
        micro,micro_ok=value("microprice_deviation_ticks")
        absorp,absorp_ok=value("absorption_proxy")
        vol,vol_ok=value("volume_intensity_1000ms")
        imbalance,imb_ok=value("book_imbalance_l1")
        reversal,rev_ok=value("short_term_reversal_1000ms")
        inst=(intelligence or {}).get("institutional_flow",{})
        activity=inst.get("institutional_activity_score",{})
        activity_value=activity.get("value") if isinstance(activity,dict) else None
        activity_valid=bool(isinstance(activity,dict) and activity.get("valid") and isinstance(activity_value,(int,float)))
        large_trade=inst.get("large_trade",{})
        large_rank=large_trade.get("empirical_percentile_vs_past") if isinstance(large_trade,dict) else None
        large_trade_valid=isinstance(large_rank,(int,float)) and large_trade.get("status")=="adaptive_sample_ready"
        conditions={
          "buy_absorption_reversal": (temporal["status"] == "confirmed" and temporal.get("initial", {}).get("direction") == "buy" and absorp_ok and flow_ok and ret1_ok and rev_ok and absorp is not None and flow is not None and ret1 is not None and reversal is not None,
              "BUY",2,["signed_trade_imbalance_1000ms < -flow_threshold","price_return_1000ms > 0","short_term_reversal_1000ms > 0 (confirmação posterior)"],"proxy de fluxo contrário seguido de reversão temporal; não prova absorção passiva"),
          "sell_absorption_reversal": (temporal["status"] == "confirmed" and temporal.get("initial", {}).get("direction") == "sell" and absorp_ok and flow_ok and ret1_ok and rev_ok and absorp is not None and flow is not None and ret1 is not None and reversal is not None,
              "SELL",2,["signed_trade_imbalance_1000ms > flow_threshold","price_return_1000ms < 0","short_term_reversal_1000ms > 0 (confirmação posterior)"],"proxy de fluxo contrário seguido de reversão temporal; não prova absorção passiva"),
          "buy_flow_continuation": (flow_ok and micro_ok and ret1_ok and flow is not None and micro is not None and ret1 is not None and flow>c.flow_threshold and micro>0 and ret1>0,
              "BUY",2,["positive signed flow","positive microprice deviation","positive observed return"],"conjunction across flow, quote and price domains"),
          "sell_flow_continuation": (flow_ok and micro_ok and ret1_ok and flow is not None and micro is not None and ret1 is not None and flow < -c.flow_threshold and micro<0 and ret1<0,
              "SELL",2,["negative signed flow","negative microprice deviation","negative observed return"],"conjunction across flow, quote and price domains"),
          "institutional_flow_continuation": (activity_valid and large_trade_valid and flow_ok and ret1_ok and
              flow is not None and ret1 is not None and activity_value is not None and
              activity_value >= c.institutional_activity_threshold and abs(flow)>c.flow_threshold and flow*ret1>0,
              "BUY" if flow and flow>0 else "SELL",2,["adaptive large-trade percentile available","activity proxy >= configured threshold",
              "explicit signed flow and observed return agree"],"adaptive outlier/activity proxy; does not identify an institution or participant"),
          "flow_confirmed_breakout": (flow_ok and ret5_ok and vol_ok and flow is not None and ret5 is not None and vol is not None and abs(ret5)>c.return_threshold and abs(flow)>c.flow_threshold and flow*ret5>0 and vol>0,
              "BUY" if ret5 and ret5>0 else "SELL",5,["abs(volatility_scaled_return_5000ms) > return_threshold","flow aligned and above threshold","volume intensity valid"],"experimental displacement/flow conjunction; no future threshold or execution claim"),
          "liquidity_imbalance": (imb_ok and spread_ok and imbalance is not None and spread is not None and abs(imbalance)>c.flow_threshold and spread<=c.max_spread_relative,
              "BUY" if imbalance and imbalance>0 else "SELL",1,["abs(book_imbalance_l1) > flow_threshold","spread within configured limit"],"observed MBP imbalance only"),
          "microstructure_momentum": (flow_ok and ret1_ok and micro_ok and flow is not None and ret1 is not None and micro is not None and flow*ret1>0 and abs(flow)>c.flow_threshold and flow*micro>0,
              "BUY" if flow and flow>0 else "SELL",1,["flow, microprice deviation and return signs agree","flow and return exceed configured thresholds"],"experimental same-direction conjunction"),
          "mean_reversion": (rev_ok and ret1_ok and spread_ok and reversal is not None and ret1 is not None and spread is not None and reversal>0 and spread<=c.max_spread_relative,
              "BUY" if ret1 and ret1>0 else "SELL",2,["short_term_reversal_1000ms > 0","direction follows current return after sign change","spread within configured limit"],"experimental reversal proxy; no calibrated edge"),
        }
        required_by_rule={
          "buy_absorption_reversal": ("absorption_proxy","signed_trade_imbalance_1000ms","price_return_1000ms","short_term_reversal_1000ms"),
          "sell_absorption_reversal": ("absorption_proxy","signed_trade_imbalance_1000ms","price_return_1000ms","short_term_reversal_1000ms"),
          "buy_flow_continuation": ("signed_trade_imbalance_1000ms","microprice_deviation_ticks","price_return_1000ms"),
          "sell_flow_continuation": ("signed_trade_imbalance_1000ms","microprice_deviation_ticks","price_return_1000ms"),
          "institutional_flow_continuation": ("signed_trade_imbalance_1000ms","price_return_1000ms"),
          "flow_confirmed_breakout": ("signed_trade_imbalance_1000ms","volatility_scaled_return_5000ms","volume_intensity_1000ms"),
          "liquidity_imbalance": ("book_imbalance_l1","spread_relative"),
          "microstructure_momentum": ("signed_trade_imbalance_1000ms","price_return_1000ms","microprice_deviation_ticks"),
          "mean_reversion": ("short_term_reversal_1000ms","price_return_1000ms","spread_relative"),
        }
        unavailable={"buy_exhaustion":"liquidity_exhaustion_proxy","sell_exhaustion":"liquidity_exhaustion_proxy",
          "false_breakout":"reversal_confirmation","liquidity_withdrawal":"liquidity_withdrawal_proxy",
          "liquidity_replenishment":"liquidity_replenishment_proxy","price_flow_divergence":"price_flow_divergence_proxy",
          "win_ind_confirmation":"paired_WIN_IND_context","index_fx_relation":"paired_index_FX_context"}
        signals=[]
        for name,(cond,side,horizon,entry,why) in conditions.items():
            if name in c.disabled_strategy_ids:
                signals.append(_score(name,"1.0.0","INVALID",vector,reason="strategy_disabled",
                    invalidation=["strategy_disabled"],reference_price=price,params=asdict(c)))
                continue
            vector_requirements=required_by_rule[name]
            if not all(value(feature)[1] for feature in vector_requirements):
                cond=None
            if name=="institutional_flow_continuation" and not (activity_valid and large_trade_valid):
                cond=None
            signal = emit(name,cond,side,horizon,entry,why)
            if name in {"buy_absorption_reversal", "sell_absorption_reversal"} and temporal["status"] != "confirmed":
                signal["reason"] = temporal["reason"]
                signal["temporal_confirmation"] = temporal
            if research_only:
                signal.update({"research_only": True, "operational_eligible": False,
                               "quality_blockers": list(dict.fromkeys(blockers))})
            signals.append(signal)
        for name,feature in unavailable.items():
            signals.append(_score(name,"1.0.0","INVALID",vector,reason=f"unavailable:{feature}",
                invalidation=[f"{feature} unavailable"],reference_price=price,params=asdict(c)))
        active=[s for s in signals if s["state"] in {"BUY","SELL"}]
        overall="INVALID" if all(s["state"]=="INVALID" for s in signals) else "HOLD"
        if active:
            directions={s["state"] for s in active}
            overall=next(iter(directions)) if len(directions)==1 else "HOLD"
        unique_blockers = list(dict.fromkeys(blockers))
        return {"engine_version":ENGINE_VERSION,"mode":mode,"symbol":symbol,
          "status":"RESEARCH_ONLY" if research_only else overall,
          "signals":signals,"quality_blockers":unique_blockers if research_only else [],
          "quality_scope":self._quality_scope(vector, unique_blockers if research_only else []),"probabilities_available":False,
          "temporal_confirmation": temporal,
          "research_only":research_only,"operational_eligible":False if research_only else not bool(blockers),
          "confluence":{"state":"not_scored","reason":"no empirically estimated covariance weights or OOS validation; correlated features are not summed"},
          "economic_expectancy":{"value":None,"status":"unavailable_without_calibrated_probabilities_and_execution_costs",
             "formula":"p_win * mean_win - p_loss * mean_loss - spread - slippage - fees - latency/partial-fill costs"},
          "probability_horizons_seconds":[1,2,5,10,30,60],"orders_enabled":False,
          "source_clock_used":False,"future_events_used":0,
          "evaluation_clock":"replay_virtual_elapsed_ns" if mode=="REPLAY" and vector.get("replay_virtual_ns") is not None else "receive_utc_ns",
          "exit_engine":{"status":"interface_only_no_position_state","policies":["fixed_stop","adaptive_stop","volatility_stop","time_stop","mathematical_invalidation","fixed_target","adaptive_target","trailing_stop","flow_reversal_exit","liquidity_deterioration_exit"],"active":False}}


def build_strategy_response(vector: dict | None, intelligence: dict | None = None,
                            *, now_ns: int | None = None, engine: StrategyEngine | None = None,
                            research_only: bool = False) -> dict:
    if vector is None:
        return {"engine_version":ENGINE_VERSION,"status":"INVALID","signals":[],"reason":"no_observed_events",
                "orders_enabled":False,"probabilities_available":False}
    return (engine or StrategyEngine()).evaluate(vector,intelligence,now_ns=now_ns,
                                                  research_only=research_only)
