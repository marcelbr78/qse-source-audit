"""Causal, deterministic and read-only execution simulation over Market Replay.

No broker integration. Market orders require a later observed book snapshot;
limit orders require a later trade-through. MBP queue position is unknown.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import statistics
import time
from typing import Callable, Iterable

from engine_interfaces import MarketEvent

ENGINE_VERSION = "1.0.1"
SCENARIOS = {
    "conservative": {"limit_participation": 0.0, "market_slippage_fraction": 1.0},
    "intermediate": {"limit_participation": 0.1, "market_slippage_fraction": 0.5},
    "optimistic": {"limit_participation": 0.5, "market_slippage_fraction": 0.0},
}
ORDER_TYPES = {"market", "limit", "stop"}
MAX_BACKTEST_EVENTS = 8_000_000  # Matches the bounded replay index capacity.


@dataclass(frozen=True)
class BacktestConfig:
    symbol: str
    strategy_id: str = "buy_flow_continuation"
    order_type: str = "market"
    scenario: str = "conservative"
    tick_size: float = 1.0
    quantity: int = 1
    position_limit: int = 1
    latency_ms: int = 0
    max_wait_ms: int = 2_000
    stop_offset_ticks: float = 1.0
    max_slippage_ticks: int = 3
    commission_per_contract_side: float = 0.0
    exchange_fee_per_contract_side: float = 0.0
    point_value: float | None = None
    initial_capital: float = 0.0
    margin_per_contract_brl: float | None = None
    stop_ticks: float | None = None
    target_ticks: float | None = None
    trailing_ticks: float | None = None
    breakeven_after_ticks: float | None = None
    max_holding_ms: int | None = None
    daily_loss_limit_points: float | None = None
    seed: int = 0
    max_events: int = MAX_BACKTEST_EVENTS

    def __post_init__(self):
        if not self.symbol or len(self.symbol) > 32:
            raise ValueError("invalid_symbol")
        if self.order_type not in ORDER_TYPES or self.scenario not in SCENARIOS:
            raise ValueError("invalid_execution_mode")
        if self.quantity < 1 or self.position_limit < 1 or self.quantity > self.position_limit:
            raise ValueError("invalid_position_size")
        if self.tick_size <= 0 or not math.isfinite(self.tick_size):
            raise ValueError("invalid_tick_size")
        if min(self.latency_ms, self.max_wait_ms, self.max_slippage_ticks, self.seed) < 0 or self.stop_offset_ticks <= 0:
            raise ValueError("invalid_execution_parameter")
        if self.max_events < 1 or self.max_events > MAX_BACKTEST_EVENTS:
            raise ValueError("event_limit_out_of_range")
        for name in ("commission_per_contract_side", "exchange_fee_per_contract_side", "initial_capital"):
            value = getattr(self, name)
            if value < 0 or not math.isfinite(value):
                raise ValueError("invalid_cost_or_capital:" + name)
        for name in ("point_value", "margin_per_contract_brl", "stop_ticks", "target_ticks", "trailing_ticks",
                     "breakeven_after_ticks", "max_holding_ms", "daily_loss_limit_points"):
            value = getattr(self, name)
            if value is not None and (value <= 0 or not math.isfinite(float(value))):
                raise ValueError("invalid_risk_parameter:" + name)
        if (self.commission_per_contract_side + self.exchange_fee_per_contract_side) and not self.point_value:
            raise ValueError("point_value_required_to_convert_currency_costs")
        if self.margin_per_contract_brl is not None and (not self.point_value or self.initial_capital <= 0):
            raise ValueError("margin_model_requires_point_value_and_initial_capital")
        # Canonical numeric representation keeps semantically identical config
        # hashes stable when callers pass 1 or 1.0 for float-valued fields.
        for name in ("tick_size", "stop_offset_ticks", "commission_per_contract_side",
                     "exchange_fee_per_contract_side", "point_value", "margin_per_contract_brl", "stop_ticks",
                     "target_ticks", "trailing_ticks", "breakeven_after_ticks",
                     "daily_loss_limit_points"):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, float(value))


def _f(value) -> float | None:
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _book_levels(event: MarketEvent) -> tuple[list[tuple[float, float]], list[tuple[float, float]]]:
    if event.event_type != "book_snapshot":
        return [], []
    bids, asks = [], []
    raw = event.payload.get("levels", [])
    for level in raw if isinstance(raw, list) else []:
        price, size = _f(level.get("price")), _f(level.get("volume"))
        if price is None or size is None or price <= 0 or size <= 0:
            continue
        if level.get("type") == 2:
            bids.append((price, size))
        elif level.get("type") == 1:
            asks.append((price, size))
    return sorted(bids, reverse=True), sorted(asks)


def _trade(event: MarketEvent) -> tuple[float | None, float | None, str | None]:
    payload = event.payload
    flags = payload.get("flags") if isinstance(payload.get("flags"), list) else []
    if "last" not in flags:
        return None, None, None
    price = _f(payload.get("last"))
    volume = _f(payload.get("volume_real")) or _f(payload.get("volume"))
    side = "buy" if "buy" in flags else "sell" if "sell" in flags else None
    return (price if price and price > 0 else None,
            volume if volume and volume > 0 else None, side)


def _quote(event: MarketEvent) -> tuple[float | None, float | None]:
    bid, ask = _f(event.payload.get("bid")), _f(event.payload.get("ask"))
    if bid and ask and ask >= bid:
        return bid, ask
    bids, asks = _book_levels(event)
    return (bids[0][0] if bids else None, asks[0][0] if asks else None)


class ExecutionSimulator:
    """Simulated fills from observed later events, with explicit scenario rules."""

    def __init__(self, config: BacktestConfig):
        self.config = config
        self.limit_participation = SCENARIOS[config.scenario]["limit_participation"]
        self.limit_credit = 0.0

    def fill(self, event: MarketEvent, side: int, quantity: int, order_type: str,
             *, limit_price: float | None = None) -> dict:
        if order_type == "limit":
            price, volume, aggressor = _trade(event)
            crossed = price is not None and limit_price is not None and (
                price < limit_price if side > 0 else price > limit_price)
            opposite = aggressor == ("sell" if side > 0 else "buy")
            if not crossed or not opposite or self.limit_participation <= 0:
                return {"filled": 0, "price": None, "reason": "limit_not_trade_through_or_queue_unavailable"}
            self.limit_credit += (volume or 0) * self.limit_participation
            filled = min(quantity, int(self.limit_credit))
            self.limit_credit -= filled
            return {"filled": filled, "price": limit_price if filled else None,
                    "reason": "scenario_volume_participation_assumption" if filled else "no_assumed_queue_available"}

        bids, asks = _book_levels(event)
        if event.event_type != "book_snapshot" or not bids or not asks:
            return {"filled": 0, "price": None, "reason": "no_fresh_observed_executable_book"}
        levels = asks if side > 0 else bids
        remaining, filled, notional = quantity, 0, 0.0
        for price, size in levels:
            take = min(remaining, int(size))
            if take <= 0:
                continue
            filled += take
            remaining -= take
            notional += take * price
            if remaining == 0:
                break
        if filled == 0:
            return {"filled": 0, "price": None, "reason": "insufficient_visible_depth"}
        average = notional / filled
        slip = (self.config.max_slippage_ticks * self.config.tick_size
                * SCENARIOS[self.config.scenario]["market_slippage_fraction"])
        average += side * slip
        return {"filled": filled, "price": average, "reason": "observed_book_depth_with_scenario_slippage"}

    def liquidation_mark(self, event: MarketEvent, position_side: int, quantity: int) -> float | None:
        """Return a scenario liquidation price only when observed MBP can fill all units."""
        if position_side not in {-1, 1} or quantity < 1:
            return None
        result = self.fill(event, -position_side, quantity, "market")
        return result["price"] if result["filled"] == quantity else None


def calculate_metrics(trades: list[dict], *, point_value: float | None = None,
                      initial_capital: float = 0.0) -> dict:
    values = [float(trade["net_points"]) for trade in trades]
    gross = [float(trade["gross_points"]) for trade in trades]
    wins, losses = [x for x in values if x > 0], [x for x in values if x < 0]
    equity = peak = max_drawdown = 0.0
    streak = max_streak = 0
    for value in values:
        equity += value
        peak = max(peak, equity)
        max_drawdown = max(max_drawdown, peak - equity)
        streak = streak + 1 if value < 0 else 0
        max_streak = max(max_streak, streak)
    mean = statistics.fmean(values) if values else None
    std = statistics.stdev(values) if len(values) > 1 else None
    downside = [min(0.0, value) for value in values]
    downside_std = statistics.stdev(downside) if len(downside) > 1 else None
    net_loss = -sum(x for x in values if x < 0)
    gross_profit = sum(x for x in gross if x > 0)
    gross_loss = -sum(x for x in gross if x < 0)
    net_profit = sum(x for x in values if x > 0)
    currency_rows = [t.get("net_currency") for t in trades]
    gross_currency_rows = [t.get("gross_currency") for t in trades]
    currency_valid = bool(trades) and all(_f(x) is not None for x in currency_rows)
    gross_currency_valid = bool(trades) and all(_f(x) is not None for x in gross_currency_rows)
    currency_values = [float(x) for x in currency_rows] if currency_valid else []
    gross_currency = [float(x) for x in gross_currency_rows] if gross_currency_valid else []
    currency_equity = currency_peak = currency_drawdown = 0.0
    if currency_valid:
        for value in currency_values:
            currency_equity += value
            currency_peak = max(currency_peak, currency_equity)
            currency_drawdown = max(currency_drawdown, currency_peak-currency_equity)
    return {
        "trade_count": len(trades),
        "win_rate": len(wins) / len(values) if values else None,
        "profit_factor": gross_profit / gross_loss if gross_loss else None,
        "net_profit_factor_after_costs": net_profit / net_loss if net_loss else None,
        "expectancy_net_points_per_trade": mean,
        "gross_profit_points": sum(x for x in gross if x > 0),
        "gross_loss_points": -sum(x for x in gross if x < 0),
        "net_profit_points": sum(values),
        "average_win_points": statistics.fmean(wins) if wins else None,
        "average_loss_points": statistics.fmean(losses) if losses else None,
        "max_drawdown_points": max_drawdown,
        "sharpe_per_trade_unannualized": mean / std if mean is not None and std else None,
        "sortino_per_trade_unannualized": mean / downside_std if mean is not None and downside_std else None,
        "recovery_factor": sum(values) / max_drawdown if values and max_drawdown else None,
        "max_consecutive_losses": max_streak,
        "average_duration_ms": statistics.fmean(t["duration_ms"] for t in trades) if trades else None,
        "mean_mae_points": statistics.fmean(t["mae_points"] for t in trades) if trades else None,
        "mean_mfe_points": statistics.fmean(t["mfe_points"] for t in trades) if trades else None,
        "total_cost_points": sum(t["cost_points"] for t in trades),
        "gross_profit_brl": sum(x for x in gross_currency if x > 0) if gross_currency_valid else None,
        "gross_loss_brl": -sum(x for x in gross_currency if x < 0) if gross_currency_valid else None,
        "net_profit_brl": sum(currency_values) if currency_valid else None,
        "expectancy_net_brl_per_trade": statistics.fmean(currency_values) if currency_valid else None,
        "max_drawdown_brl": currency_drawdown if currency_valid else None,
        "ending_equity_brl": initial_capital+sum(currency_values) if currency_valid and initial_capital > 0 else None,
        "return_on_initial_capital": sum(currency_values)/initial_capital if currency_valid and initial_capital > 0 else None,
        "total_cost_brl": sum(float(t["cost_currency"]) for t in trades) if trades and all(_f(t.get("cost_currency")) is not None for t in trades) else None,
        "currency_metrics_status": "available_from_configured_point_value" if currency_valid and point_value else "unavailable_without_point_value",
        "confidence_intervals": {"status": "unavailable_without_independent_trades_and_block_bootstrap"},
    }


class BacktestEngine:
    """Single-position V1 simulator; signal_fn must use only the current prefix."""

    def __init__(self, config: BacktestConfig):
        self.config = config
        self.execution = ExecutionSimulator(config)

    def run(self, events: Iterable[MarketEvent], signal_fn: Callable[[MarketEvent], dict | None],
            *, dataset_hash: str | None = None, dataset_complete: bool = False,
            progress: Callable[[dict], None] | None = None,
            events_total: int | None = None) -> dict:
        trades: list[dict] = []
        pending: dict | None = None
        position: dict | None = None
        rows = 0
        previous_clock: int | None = None
        blocked = False
        daily_pnl: dict[str, float] = {}
        realized_net_brl = 0.0
        rejected: dict[str, int] = {}
        signal_states: dict[str, int] = {}
        signal_reasons: dict[str, int] = {}
        indicator_decision_counts: dict[str, dict[str, int]] = {}
        signal_trace: list[dict] = []
        signal_trace_limit = 20_000
        signal_trace_truncated = False
        signal_trace_missing_source_time = 0
        previous_visual_state: tuple[str, str] | None = None
        timeline_clock_bases: set[str] = set()

        def reject(reason: str):
            rejected[reason] = rejected.get(reason, 0) + 1

        for event in events:
            if rows >= self.config.max_events:
                break
            rows += 1
            if progress and rows % 10_000 == 0:
                progress({"phase": "simulation", "events_done": rows,
                          "events_total": events_total or self.config.max_events})
            receive_timestamp = event.receive_utc_ns
            uses_virtual_clock = event.origin == "replay" and type(event.replay_virtual_ns) is int
            timeline_clock_bases.add("replay_virtual_elapsed_ns" if uses_virtual_clock else "receive_utc_ns_fallback")
            timestamp = event.replay_virtual_ns if uses_virtual_clock else receive_timestamp
            if event.symbol != self.config.symbol:
                reject("symbol_mismatch")
                continue
            if receive_timestamp is None or timestamp is None or (previous_clock is not None and timestamp < previous_clock):
                blocked = True
                pending = None
                reject("invalid_or_regressing_simulation_clock")
                continue
            previous_clock = timestamp
            if event.event_type == "collector_status":
                if event.payload.get("bridge_connected") is False:
                    blocked, pending = True, None
                    reject("feed_disconnect")
                elif event.payload.get("bridge_connected") is True:
                    blocked = False
                continue
            if event.event_type == "book_error":
                blocked, pending = True, None
                reject("book_error")
                continue
            if blocked:
                continue
            # The feature/strategy consumer advances on every eligible observed
            # event, even while an order or position is open.
            signal = signal_fn(event)
            if isinstance(signal, dict) and signal.get("state"):
                state = str(signal["state"])
                signal_states[state] = signal_states.get(state, 0) + 1
                reason = signal.get("reason")
                if reason:
                    # Keep the complete, sanitized blocker string. These are
                    # low-cardinality causal reasons and truncation made the
                    # published result impossible to audit precisely.
                    reason_key = str(reason)[:512]
                    signal_reasons[reason_key] = signal_reasons.get(reason_key, 0) + 1
                for name, decision in (signal.get("indicator_decisions") or {}).items():
                    status = str(decision.get("status", "unknown")) if isinstance(decision, dict) else "unknown"
                    bucket = indicator_decision_counts.setdefault(str(name), {})
                    bucket[status] = bucket.get(status, 0) + 1
            # Preserve transitions for a chart overlay without changing
            # strategy or simulator decisions. Repeated BUY/SELL states on
            # adjacent events produce one marker until the state resets.
            visual_state = (str(signal.get("state")), str(signal.get("strategy_id", self.config.strategy_id))) \
                if isinstance(signal, dict) and signal.get("state") in {"BUY", "SELL"} else None
            if visual_state != previous_visual_state and visual_state is not None:
                if type(event.source_time_msc) is int and event.source_time_msc > 0:
                    if len(signal_trace) < signal_trace_limit:
                        signal_trace.append({
                            "state": visual_state[0], "strategy_id": visual_state[1],
                            "source_time_msc_raw": event.source_time_msc,
                            "receive_utc_ns": receive_timestamp,
                            "reference_price_observed": _f(signal.get("reference_price_observed")),
                            "heuristic_score": _f(signal.get("heuristic_score")),
                            "horizon_seconds": signal.get("horizon_seconds"),
                            "signal_id": str(signal.get("signal_id") or ""),
                            "reason": str(signal.get("reason") or "")[:512],
                        })
                    else:
                        signal_trace_truncated = True
                else:
                    signal_trace_missing_source_time += 1
            previous_visual_state = visual_state
            day = datetime.fromtimestamp(receive_timestamp / 1e9, timezone.utc).date().isoformat()
            daily_locked = (self.config.daily_loss_limit_points is not None and
                            daily_pnl.get(day, 0.0) <= -self.config.daily_loss_limit_points)
            exit_book_used_for_fill = False
            if daily_locked and pending is not None and pending.get("purpose") == "entry":
                pending = None
                reject("daily_loss_limit")
            if daily_locked and position is None and pending is None:
                reject("daily_loss_limit")
                continue

            if pending is not None:
                if timestamp - pending["submitted_ns"] > self.config.max_wait_ms * 1_000_000:
                    reject("order_expired")
                    pending = None
                elif timestamp >= pending["eligible_ns"] and rows > pending["submitted_row"]:
                    if pending["order_type"] == "stop":
                        trade_price, _, _ = _trade(event)
                        stop_price = pending.get("stop_price")
                        triggered = trade_price is not None and stop_price is not None and (
                            trade_price > stop_price if pending["side"] > 0 else trade_price < stop_price)
                        if triggered:
                            pending["order_type"] = "market"
                            pending["purpose"] = pending.get("purpose", "entry")
                            pending["submitted_row"] = rows
                        fill = {"filled": 0, "price": None, "reason": "stop_not_triggered"}
                    else:
                        fill = self.execution.fill(event, pending["side"], pending["remaining"],
                            pending["order_type"], limit_price=pending.get("limit_price"))
                    if fill["filled"]:
                        quantity = fill["filled"]
                        if pending["purpose"] == "entry":
                            if position is None:
                                position = {"side": pending["side"], "quantity": quantity,
                                "entry_price": fill["price"], "entry_clock_ns": timestamp,
                                "entry_receive_utc_ns": receive_timestamp,
                                "entry_fill_source_time_msc_raw": event.source_time_msc,
                                "entry_signal_source_time_msc_raw": pending.get("signal_source_time_msc_raw"),
                                "entry_signal_reference_price": pending.get("signal_reference_price"),
                                    "signal_id": pending.get("signal_id"), "strategy_id": pending["strategy_id"],
                                    "mae": 0.0, "mfe": 0.0, "best_price": fill["price"],
                                    "excursion_mark_count": 0, "excursion_unavailable_book_count": 0}
                            else:
                                old_qty = position["quantity"]
                                position["entry_price"] = (position["entry_price"]*old_qty+fill["price"]*quantity)/(old_qty+quantity)
                                position["quantity"] += quantity
                        elif position:
                            exit_book_used_for_fill = event.event_type == "book_snapshot"
                            # The actual simulated liquidation fill is executable
                            # under this scenario and belongs in the excursion path.
                            signed_mark = position["side"] * (fill["price"] - position["entry_price"])
                            position["mfe"] = max(position["mfe"], signed_mark)
                            position["mae"] = max(position["mae"], -signed_mark)
                            position["excursion_mark_count"] += 1
                            quantity = min(quantity, position["quantity"])
                            gross = position["side"] * (fill["price"] - position["entry_price"]) * quantity
                            fees = (self.config.commission_per_contract_side + self.config.exchange_fee_per_contract_side) * quantity * 2
                            fee_points = fees / self.config.point_value if self.config.point_value else 0.0
                            net = gross - fee_points
                            trade = {"side": "BUY" if position["side"] > 0 else "SELL",
                                "quantity": quantity, "entry_price": position["entry_price"],
                                "exit_price": fill["price"], "entry_receive_utc_ns": position["entry_receive_utc_ns"],
                                "exit_receive_utc_ns": receive_timestamp,
                                "entry_fill_source_time_msc_raw": position.get("entry_fill_source_time_msc_raw"),
                                "entry_signal_source_time_msc_raw": position.get("entry_signal_source_time_msc_raw"),
                                "entry_signal_reference_price": position.get("entry_signal_reference_price"),
                                "exit_fill_source_time_msc_raw": event.source_time_msc,
                                "exit_trigger_source_time_msc_raw": pending.get("trigger_source_time_msc_raw"),
                                "entry_replay_virtual_ns": position["entry_clock_ns"] if uses_virtual_clock else None,
                                "exit_replay_virtual_ns": timestamp if uses_virtual_clock else None,
                                "gross_points": gross,
                                "net_points": net, "cost_points": fee_points,
                                "duration_ms": max(0.0, (timestamp-position["entry_clock_ns"])/1_000_000),
                                "mae_points": position["mae"], "mfe_points": position["mfe"],
                                "excursion_mark_count": position["excursion_mark_count"],
                                "excursion_unavailable_book_count": position["excursion_unavailable_book_count"],
                                "excursion_basis": "sampled_scenario_market_liquidation_via_observed_mbp_depth_and_slippage",
                                "excursion_sampling_limit": "unobserved_between_snapshots_extrema_may_be_missed; unavailable_depth_marks_are_not_imputed",
                                "exit_reason": pending.get("exit_reason", "simulated_exit"),
                                "fill_assumption": fill["reason"], "strategy_id": position["strategy_id"],
                                "scenario": self.config.scenario}
                            trade["gross_currency"] = gross*self.config.point_value if self.config.point_value else None
                            trade["net_currency"] = net*self.config.point_value if self.config.point_value else None
                            trade["cost_currency"] = fees
                            trades.append(trade)
                            if trade["net_currency"] is not None:
                                realized_net_brl += trade["net_currency"]
                            daily_pnl[day] = daily_pnl.get(day, 0.0) + net
                            position["quantity"] -= quantity
                            if position["quantity"] <= 0:
                                position = None
                        pending["remaining"] -= quantity
                        if pending["remaining"] <= 0:
                            pending = None
                    else:
                        reject(fill["reason"])

            # Stop/target touch is a trigger, not a fill. Exit execution is deferred
            # until a later eligible book snapshot.
            if position and event.event_type == "book_snapshot" and not exit_book_used_for_fill:
                liquidation_mark = self.execution.liquidation_mark(event, position["side"], position["quantity"])
                if liquidation_mark is None:
                    position["excursion_unavailable_book_count"] += 1
                else:
                    signed_liquidation = position["side"] * (liquidation_mark - position["entry_price"])
                    position["mfe"] = max(position["mfe"], signed_liquidation)
                    position["mae"] = max(position["mae"], -signed_liquidation)
                    position["excursion_mark_count"] += 1

            if position and pending is None:
                price, _, _ = _trade(event)
                bid, ask = _quote(event)
                # Trade-through remains a trigger only. It is deliberately
                # separate from MAE/MFE, which require executable MBP depth.
                mark = price or ((bid + ask) / 2 if bid and ask else None)
                if mark is not None:
                    signed = position["side"] * (mark - position["entry_price"])
                    reason = None
                    stop = self.config.stop_ticks * self.config.tick_size if self.config.stop_ticks else None
                    target = self.config.target_ticks * self.config.tick_size if self.config.target_ticks else None
                    if stop and signed <= -stop:
                        reason = "stop_triggered_trade_through"
                    elif target and signed >= target:
                        reason = "target_triggered_trade_through"
                    elif self.config.max_holding_ms and timestamp-position["entry_clock_ns"] >= self.config.max_holding_ms*1_000_000:
                        reason = "time_exit_triggered"
                    elif self.config.trailing_ticks:
                        if position["side"] > 0:
                            position["best_price"] = max(position["best_price"], mark)
                            if mark <= position["best_price"]-self.config.trailing_ticks*self.config.tick_size:
                                reason = "trailing_triggered"
                        else:
                            position["best_price"] = min(position["best_price"], mark)
                            if mark >= position["best_price"]+self.config.trailing_ticks*self.config.tick_size:
                                reason = "trailing_triggered"
                    if self.config.breakeven_after_ticks and position["mfe"] >= self.config.breakeven_after_ticks*self.config.tick_size and signed <= 0:
                        reason = "breakeven_triggered"
                    if reason:
                        pending = {"purpose": "exit", "side": -position["side"],
                            "remaining": position["quantity"], "submitted_ns": timestamp,
                            "eligible_ns": timestamp+self.config.latency_ms*1_000_000,
                            "submitted_row": rows, "order_type": "market", "exit_reason": reason,
                            "trigger_source_time_msc_raw": event.source_time_msc}
                        continue

            if position is not None or pending is not None:
                if position is not None and pending is None and isinstance(signal, dict) and signal.get("state") == "EXIT":
                    pending = {"purpose": "exit", "side": -position["side"],
                        "remaining": position["quantity"], "submitted_ns": timestamp,
                        "eligible_ns": timestamp+self.config.latency_ms*1_000_000,
                        "submitted_row": rows, "order_type": "market", "exit_reason": "strategy_exit",
                        "trigger_source_time_msc_raw": event.source_time_msc}
                continue
            if daily_locked:
                reject("daily_loss_limit")
                continue
            if not isinstance(signal, dict) or signal.get("state") not in {"BUY", "SELL"}:
                continue
            if signal.get("symbol", self.config.symbol) != self.config.symbol:
                reject("signal_symbol_mismatch")
                continue
            if (self.config.margin_per_contract_brl is not None and
                    self.config.initial_capital + realized_net_brl <
                    self.config.margin_per_contract_brl * self.config.quantity):
                reject("insufficient_configured_margin")
                continue
            side = 1 if signal["state"] == "BUY" else -1
            limit_price = None
            if self.config.order_type == "limit":
                bid, ask = _quote(event)
                limit_price = bid if side > 0 else ask
            bid, ask = _quote(event)
            observed_price = _f(signal.get("reference_price_observed"))
            if observed_price is None and bid is not None and ask is not None:
                observed_price = (bid+ask)/2
            stop_price = (observed_price + side*self.config.stop_offset_ticks*self.config.tick_size
                          if self.config.order_type == "stop" and observed_price is not None else None)
            if self.config.order_type == "stop" and stop_price is None:
                reject("stop_order_missing_observed_reference_price")
                continue
            pending = {"purpose": "entry", "side": side, "remaining": self.config.quantity,
                "submitted_ns": timestamp, "eligible_ns": timestamp+self.config.latency_ms*1_000_000,
                "submitted_row": rows, "order_type": self.config.order_type,
                "limit_price": limit_price, "stop_price": stop_price, "signal_id": signal.get("signal_id"),
                "signal_source_time_msc_raw": event.source_time_msc,
                "signal_reference_price": observed_price,
                "strategy_id": signal.get("strategy_id", self.config.strategy_id)}

        if progress:
            progress({"phase": "simulation", "events_done": rows,
                      "events_total": events_total or rows})
        config_json = json.dumps(asdict(self.config), sort_keys=True, separators=(",", ":"))
        return {"engine_version": ENGINE_VERSION, "mode": "BACKTEST", "read_only": True,
            "orders_enabled": False, "symbol": self.config.symbol, "strategy_id": self.config.strategy_id,
            "scenario": self.config.scenario, "config": asdict(self.config),
            "config_hash": hashlib.sha256(config_json.encode()).hexdigest(), "dataset_hash": dataset_hash,
            "seed": self.config.seed, "event_count_processed": rows, "dataset_complete": bool(dataset_complete),
            "timeline_clock_basis": (next(iter(timeline_clock_bases)) if len(timeline_clock_bases) == 1
                                     else "mixed" if timeline_clock_bases else "unavailable"),
            "sample_status": "complete" if dataset_complete else "partial_or_unvalidated",
            "future_events_used": 0, "truncated_by_event_limit": rows >= self.config.max_events,
            "trades": trades, "metrics": calculate_metrics(trades, point_value=self.config.point_value,
                initial_capital=self.config.initial_capital),
            "signal_trace": signal_trace, "signal_trace_limit": signal_trace_limit,
            "signal_trace_truncated": signal_trace_truncated,
            "signal_trace_missing_source_time": signal_trace_missing_source_time,
            "signal_state_counts": signal_states, "signal_reason_counts": signal_reasons,
            "indicator_decision_counts": indicator_decision_counts,
            "pending_order_at_end": pending is not None, "open_position_at_end": position is not None,
            "rejections": rejected, "daily_net_points_by_receive_utc_day": daily_pnl,
            "execution_limits": {"book_type": "MBP", "queue_position": "unknown",
                "excursion_metric": "sampled MAE/MFE use scenario liquidation VWAP from full-quantity observed MBP depth, including configured slippage; actual exit fills are included; no midpoint/trade-price imputation; fees excluded; extrema between snapshots may be missed",
                "margin_gate": {"configured_per_contract_brl": self.config.margin_per_contract_brl,
                    "checked_on_entry": self.config.margin_per_contract_brl is not None,
                    "intratrade_margin_call_or_forced_liquidation": "not_simulated"},
                "limit_touch_is_fill": False,
                "limit_fill_rule": "strict later trade-through + explicit opposing aggression + scenario participation",
                "market_fill_rule": "fresh later observed book snapshot only; visible levels consumed",
                "scenario_assumptions": SCENARIOS[self.config.scenario],
                "confidence_intervals": "unavailable; block bootstrap not implemented"},
            "optimization": {"enabled": False,
                "reason": "sample completeness and out-of-sample validation unconfirmed"}}


def run_replay_backtest(replay_engine, run_id: str, config: BacktestConfig,
                        signal_fn: Callable[[MarketEvent], dict | None],
                        progress: Callable[[dict], None] | None = None) -> dict:
    info = replay_engine.info(run_id)
    if info["manifest"].get("symbol") != config.symbol:
        raise ValueError("replay_symbol_mismatch")
    if info["event_count"] > config.max_events:
        raise ValueError("backtest_event_limit_exceeded")
    events = replay_engine.iter_events_through(run_id, info["event_count"]-1, max_events=config.max_events)
    manifest = info["manifest"]
    dataset_hash = hashlib.sha256(json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    complete = (manifest.get("feed_completeness") == "validated_against_independent_source"
                and not bool(manifest.get("ingestion_truncated") or manifest.get("truncated")
                    or manifest.get("malformed_rows") or manifest.get("rows_without_receive_time"))
                and manifest.get("session_start_validated") is True)
    return BacktestEngine(config).run(events, signal_fn, dataset_hash=dataset_hash,
        dataset_complete=complete, progress=progress, events_total=info["event_count"])


def persist_run(result: dict, state_dir: Path) -> dict:
    """Atomically store private reproducibility metadata/results, never source events."""
    root = Path(state_dir).resolve()
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(root, 0o700)
    body = json.dumps(result, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    digest = hashlib.sha256(body).hexdigest()
    run_id = digest[:32]
    document = {"run_id": run_id, "schema_version": 1, "result_hash": digest, **result}
    target = root / f"{run_id}.json"
    temp = root / f".{run_id}.tmp"
    with temp.open("xb") as stream:
        os.chmod(temp, 0o600)
        stream.write((json.dumps(document, sort_keys=True, indent=2, allow_nan=False)+"\n").encode())
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temp, target)
    os.chmod(target, 0o600)
    return {"run_id": run_id, "path": str(target), "result_hash": digest}
