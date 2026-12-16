"""Fail-closed risk gate and simulated-only paper execution state machine.

This module has no broker adapter or order-transmission primitive. Defaults are
engineering test limits, not owner-approved financial risk settings.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import json
import math
import os
from pathlib import Path
import tempfile
import time
from typing import Any

from auditor.backtesting import BacktestConfig, ExecutionSimulator
from engine_interfaces import MarketEvent

ENGINE_VERSION = "1.0.0"


@dataclass(frozen=True)
class RiskConfig:
    max_contracts: int = 1
    initial_capital_brl: float | None = None
    margin_per_contract_brl: float | None = None
    max_loss_per_trade_points: float = 8.0
    max_daily_loss_points: float = 16.0
    max_daily_drawdown_points: float = 16.0
    max_consecutive_losses: int = 2
    max_trades_per_day: int = 10
    max_spread_relative: float = 0.0005
    stale_after_ns: int = 2_000_000_000
    cooldown_ns: int = 5_000_000_000
    require_independent_feed_validation: bool = True
    kill_switch: bool = False

    def __post_init__(self):
        if min(self.max_contracts, self.max_consecutive_losses, self.max_trades_per_day) < 1:
            raise ValueError("risk_count_limits_must_be_positive")
        for name in ("max_loss_per_trade_points", "max_daily_loss_points", "max_daily_drawdown_points", "max_spread_relative"):
            value = getattr(self, name)
            if not math.isfinite(value) or value <= 0:
                raise ValueError("risk_limit_must_be_finite_positive:" + name)
        if (self.initial_capital_brl is None) != (self.margin_per_contract_brl is None):
            raise ValueError("margin_model_requires_capital_and_margin")
        for name in ("initial_capital_brl", "margin_per_contract_brl"):
            value = getattr(self, name)
            if value is not None and (not math.isfinite(value) or value <= 0):
                raise ValueError("margin_model_values_must_be_finite_positive:" + name)
        if self.stale_after_ns <= 0 or self.cooldown_ns < 0:
            raise ValueError("risk_clock_limits_invalid")


class RiskManager:
    """Pure risk evaluation. Every missing or degraded prerequisite rejects."""

    def __init__(self, config: RiskConfig | None = None):
        self.config = config or RiskConfig()

    def check_entry(self, *, signal: dict, event: MarketEvent, quality: dict,
                    now_ns: int, open_quantity: int = 0, daily_net_points: float = 0.0,
                    daily_drawdown_points: float = 0.0, consecutive_losses: int = 0,
                    trades_today: int = 0, last_exit_ns: int | None = None,
                    estimated_loss_points: float | None = None) -> list[str]:
        c = self.config
        reasons: list[str] = []
        if c.kill_switch: reasons.append("kill_switch_active")
        replay_paper = event.origin == "replay" and type(event.replay_virtual_ns) is int
        if event.origin != "live" and not replay_paper:
            reasons.append("paper_requires_live_or_virtual_replay_event")
        if signal.get("state") not in {"BUY", "SELL"}: reasons.append("signal_not_actionable")
        if signal.get("validated") is not False or signal.get("orders_enabled") is not False:
            reasons.append("signal_contract_invalid_or_not_experimental")
        if signal.get("calibrated_probability") is not None:
            # Probabilities are not used to authorize a trade in this V1.
            reasons.append("probability_path_not_authorized")
        if event.receive_utc_ns is None or event.receive_utc_ns > now_ns or now_ns - event.receive_utc_ns > c.stale_after_ns:
            reasons.append("market_event_missing_future_or_stale")
        if quality.get("snapshot_stale") is True or quality.get("status") != "collecting":
            reasons.append("quality_snapshot_unavailable_or_stale")
        collector = quality.get("collector", {}) if isinstance(quality, dict) else {}
        if collector.get("terminal_connected") is not True or collector.get("heartbeat_fresh") is not True:
            reasons.append("collector_not_confirmed_connected")
        if collector.get("bridge_send_errors", 0) or collector.get("discarded_events", 0):
            reasons.append("collector_or_bridge_loss_observed")
        if c.require_independent_feed_validation and quality.get("market_feed_completeness") != "validated":
            reasons.append("market_feed_completeness_unvalidated")
        if open_quantity:
            reasons.append("position_already_open")
        if open_quantity + c.max_contracts > c.max_contracts:
            reasons.append("contract_exposure_limit")
        if (c.initial_capital_brl is not None and c.margin_per_contract_brl is not None and
                c.initial_capital_brl < c.margin_per_contract_brl*c.max_contracts):
            reasons.append("insufficient_configured_margin")
        if daily_net_points <= -c.max_daily_loss_points:
            reasons.append("daily_loss_limit")
        if daily_drawdown_points >= c.max_daily_drawdown_points:
            reasons.append("daily_drawdown_limit")
        if consecutive_losses >= c.max_consecutive_losses:
            reasons.append("consecutive_loss_limit")
        if trades_today >= c.max_trades_per_day:
            reasons.append("daily_trade_count_limit")
        if estimated_loss_points is None or not math.isfinite(estimated_loss_points):
            reasons.append("trade_risk_estimate_unavailable")
        elif estimated_loss_points > c.max_loss_per_trade_points:
            reasons.append("per_trade_loss_limit")
        if last_exit_ns is not None and event.receive_utc_ns is not None and event.receive_utc_ns-last_exit_ns < c.cooldown_ns:
            reasons.append("cooldown_active")
        bid = _number(event.payload.get("bid")); ask = _number(event.payload.get("ask"))
        if bid is None or ask is None or bid <= 0 or ask < bid:
            reasons.append("valid_quote_unavailable")
        elif (ask-bid)/max((ask+bid)/2, 1e-12) > c.max_spread_relative:
            reasons.append("spread_limit")
        return list(dict.fromkeys(reasons))


def _number(value: Any) -> float | None:
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _event_key(event: MarketEvent) -> str:
    identity = [event.event_id, event.symbol, event.event_type, event.collector_session,
                event.collector_sequence, event.receive_utc_ns]
    return hashlib.sha256(json.dumps(identity, separators=(",", ":"), sort_keys=True).encode()).hexdigest()


class PaperTradingEngine:
    """Incremental simulated execution, independent of the dashboard renderer."""

    def __init__(self, *, symbol: str, state_path: Path,
                 risk: RiskManager | None = None, quantity: int = 1,
                 tick_size: float = 1.0, stop_ticks: float = 2.0,
                 target_ticks: float = 3.0, max_slippage_ticks: int = 3,
                 latency_ms: int = 100,
                 commission_per_contract_side: float = 0.0,
                 exchange_fee_per_contract_side: float = 0.0,
                 point_value: float | None = None, cost_model_configured: bool = False):
        if not symbol or quantity < 1 or tick_size <= 0 or stop_ticks <= 0 or target_ticks <= 0 or latency_ms < 0:
            raise ValueError("invalid_paper_configuration")
        if (commission_per_contract_side + exchange_fee_per_contract_side) and not point_value:
            raise ValueError("point_value_required_for_currency_costs")
        self.symbol, self.state_path = symbol, Path(state_path)
        self.risk = risk or RiskManager()
        self.quantity, self.tick_size = quantity, tick_size
        self.stop_ticks, self.target_ticks = stop_ticks, target_ticks
        self.latency_ms = latency_ms
        self.commission, self.exchange_fee, self.point_value = commission_per_contract_side, exchange_fee_per_contract_side, point_value
        self.cost_model_configured = bool(cost_model_configured)
        self.execution = ExecutionSimulator(BacktestConfig(symbol=symbol, quantity=quantity,
            position_limit=quantity, scenario="conservative", tick_size=tick_size,
            max_slippage_ticks=max_slippage_ticks))
        self.state = self._load()

    def _load(self) -> dict:
        try:
            raw = json.loads(self.state_path.read_text(encoding="utf-8"))
            if raw.get("schema_version") != 1 or raw.get("symbol") != self.symbol:
                raise ValueError("paper_state_schema_or_symbol_mismatch")
            return raw
        except FileNotFoundError:
            return {"schema_version": 1, "engine_version": ENGINE_VERSION, "symbol": self.symbol,
                "mode": "PAPER", "orders_enabled": False, "status": "OBSERVATION_ONLY",
                "events_seen": 0, "events_deduplicated": 0, "rejected_signals": 0,
                "rejection_reasons": {}, "positions": [], "trades": [], "decisions": [],
                "daily_net_points": {}, "daily_peak_points": {}, "max_drawdown_points": 0.0,
                "last_exit_receive_ns": None, "last_event_key": None, "last_receive_ns": None,
                "processed_event_keys": [], "trades_today": {}}

    def _save(self) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(self.state_path.parent, 0o700)
        fd, name = tempfile.mkstemp(prefix=".paper-state-", suffix=".tmp", dir=self.state_path.parent)
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                json.dump(self.state, stream, sort_keys=True, ensure_ascii=False, allow_nan=False)
                stream.write("\n"); stream.flush(); os.fsync(stream.fileno())
            os.replace(name, self.state_path)
        finally:
            Path(name).unlink(missing_ok=True)

    def _record_decision(self, event: MarketEvent, state: str, reason: str, signal: dict | None = None) -> None:
        self.state["decisions"].append({"event_id": event.event_id, "event_key": _event_key(event),
            "receive_utc_ns": event.receive_utc_ns, "strategy_id": (signal or {}).get("strategy_id"),
            "signal_state": (signal or {}).get("state", "NONE"), "paper_state": state,
            "reason": reason, "orders_enabled": False})
        self.state["decisions"] = self.state["decisions"][-5000:]

    def save(self) -> None:
        self.state["orders_enabled"] = False
        self.state["mode"] = "PAPER"
        self.state["risk_limits_semantics"] = "engineering_test_defaults_not_owner_approved"
        self._save()

    def process(self, event: MarketEvent, signal: dict | None, quality: dict, *, now_ns: int | None = None,
                persist: bool = True) -> dict:
        now_ns = time.time_ns() if now_ns is None else now_ns
        if event.symbol != self.symbol:
            raise ValueError("paper_symbol_mismatch")
        key = _event_key(event)
        if key in self.state.get("processed_event_keys", []):
            self.state["events_deduplicated"] += 1
            if persist: self.save()
            return self.snapshot()
        if event.receive_utc_ns is None or (self.state.get("last_receive_ns") is not None and event.receive_utc_ns < self.state["last_receive_ns"]):
            self.state["status"] = "BLOCKED_EVENT_ORDER"
            self.state["events_seen"] += 1; self.state["last_event_key"] = key
            self._record_decision(event, "INVALID", "missing_or_regressing_receive_clock")
            self.state.setdefault("processed_event_keys", []).append(key)
            if len(self.state["processed_event_keys"]) > 1024: self.state["processed_event_keys"] = self.state["processed_event_keys"][-1024:]
            if persist: self.save()
            return self.snapshot()
        self.state["last_event_key"], self.state["last_receive_ns"] = key, event.receive_utc_ns
        self.state.setdefault("processed_event_keys", []).append(key)
        if len(self.state["processed_event_keys"]) > 1024: self.state["processed_event_keys"] = self.state["processed_event_keys"][-1024:]
        self.state["events_seen"] += 1
        day = time.strftime("%Y-%m-%d", time.gmtime(event.receive_utc_ns / 1e9))
        position = self.state["positions"][0] if self.state["positions"] else None

        # A submitted entry is only filled on a later observed executable book.
        pending = self.state.get("pending")
        if pending and pending.get("kind") == "entry" and event.event_type == "book_snapshot":
            eligible_ns = pending.get("submitted_receive_ns", 0) + self.latency_ms*1_000_000
            if event.receive_utc_ns < eligible_ns:
                pending["waited_events"] = int(pending.get("waited_events",0))+1
            else:
                remaining = self.quantity-int(pending.get("filled_quantity", 0))
                fill = self.execution.fill(event, int(pending["side"]), remaining, "market")
                if fill["filled"]:
                    side, fill_qty, price = int(pending["side"]), int(fill["filled"]), float(fill["price"])
                    pending["filled_quantity"] = int(pending.get("filled_quantity", 0))+fill_qty
                    pending["filled_notional"] = float(pending.get("filled_notional", 0.0))+price*fill_qty
                    average = pending["filled_notional"]/pending["filled_quantity"]
                    if self.state["positions"]:
                        position = self.state["positions"][0]
                        position["entry_price"] = average
                        position["quantity"] = pending["filled_quantity"]
                        position["stop_price"] = average-side*self.stop_ticks*self.tick_size
                        position["target_price"] = average+side*self.target_ticks*self.tick_size
                    else:
                        position = {"side": side, "quantity": pending["filled_quantity"], "entry_price": average,
                            "entry_receive_ns": event.receive_utc_ns, "entry_event_id": event.event_id,
                            "strategy_id": pending["strategy_id"], "stop_price": average-side*self.stop_ticks*self.tick_size,
                            "target_price": average+side*self.target_ticks*self.tick_size,
                            "best_mark": average, "worst_mark": average}
                        self.state["positions"] = [position]
                        self.state.setdefault("trades_today", {})[day] = self.state.get("trades_today", {}).get(day, 0) + 1
                    self.state["status"] = "PAPER_POSITION_OPEN"
                    self._record_decision(event, "PARTIAL_FILL_SIMULATED" if pending["filled_quantity"] < self.quantity else "FILLED_SIMULATED",
                        "later_observed_book_conservative_fill", {"strategy_id": pending["strategy_id"], "state": pending["state"]})
                    if pending["filled_quantity"] >= self.quantity:
                        self.state.pop("pending", None)
                else:
                    pending["waited_events"] = int(pending.get("waited_events", 0))+1
            if pending.get("waited_events", 0) > 1000:
                self._record_decision(event, "REJECTED", "entry_fill_timeout")
                self.state.pop("pending", None)

        if position and event.event_type == "book_snapshot":
            bid, ask = _number(event.payload.get("bid")), _number(event.payload.get("ask"))
            if bid is None or ask is None:
                levels = event.payload.get("levels", [])
                bids = [_number(x.get("price")) for x in levels if isinstance(x, dict) and x.get("type") == 2]
                asks = [_number(x.get("price")) for x in levels if isinstance(x, dict) and x.get("type") == 1]
                bid = max((x for x in bids if x is not None), default=None)
                ask = min((x for x in asks if x is not None), default=None)
            mark = bid if position["side"] > 0 else ask
            if mark is not None:
                position["best_mark"] = max(position["best_mark"], mark) if position["side"] > 0 else min(position["best_mark"], mark)
                position["worst_mark"] = min(position["worst_mark"], mark) if position["side"] > 0 else max(position["worst_mark"], mark)
                stop_hit = mark <= position["stop_price"] if position["side"] > 0 else mark >= position["stop_price"]
                target_hit = mark >= position["target_price"] if position["side"] > 0 else mark <= position["target_price"]
                if (stop_hit or target_hit) and not self.state.get("pending"):
                    self.state["pending"] = {"kind": "exit", "side": -position["side"],
                        "reason": "stop_observed" if stop_hit else "target_observed", "trigger_event_id": event.event_id,
                        "trigger_receive_ns": event.receive_utc_ns}
            pending = self.state.get("pending")
            exit_eligible_ns = (pending.get("trigger_receive_ns",0)+self.latency_ms*1_000_000) if pending and pending.get("kind")=="exit" else 0
            if position and pending and pending.get("kind") == "exit" and pending.get("trigger_event_id") != event.event_id and event.event_type == "book_snapshot" and event.receive_utc_ns >= exit_eligible_ns:
                fill = self.execution.fill(event, -position["side"], position["quantity"], "market")
                if fill["filled"]:
                    closed_quantity = int(fill["filled"])
                    gross = position["side"] * (float(fill["price"])-position["entry_price"]) * closed_quantity
                    costs_currency = (self.commission+self.exchange_fee)*2*closed_quantity
                    costs_points = costs_currency/self.point_value if self.point_value else 0.0
                    net = gross-costs_points
                    trade = {**position, "quantity": closed_quantity, "exit_price": fill["price"], "exit_receive_ns": event.receive_utc_ns,
                        "exit_event_id": event.event_id, "exit_reason": pending["reason"],
                        "gross_points": gross, "cost_points": costs_points, "net_points": net,
                        "gross_currency": gross*self.point_value if self.point_value is not None else None,
                        "cost_currency": costs_currency if self.cost_model_configured else None,
                        "net_currency": net*self.point_value if self.point_value is not None and self.cost_model_configured else None,
                        "cost_model_configured": self.cost_model_configured}
                    self.state["trades"].append(trade)
                    self.state["daily_net_points"][day] = self.state["daily_net_points"].get(day, 0.0)+net
                    peak = max(self.state.get("daily_peak_points", {}).get(day, 0.0), self.state["daily_net_points"][day])
                    self.state.setdefault("daily_peak_points", {})[day] = peak
                    drawdown = max(0.0, peak-self.state["daily_net_points"][day])
                    self.state["max_drawdown_points"] = max(self.state.get("max_drawdown_points", 0.0), drawdown)
                    position["quantity"] -= closed_quantity
                    pending["filled_quantity"] = int(pending.get("filled_quantity", 0))+closed_quantity
                    if position["quantity"] <= 0:
                        self.state["last_exit_receive_ns"] = event.receive_utc_ns
                        self.state["positions"] = []; self.state.pop("pending", None)
                        self.state["status"] = "OBSERVATION_ONLY"
                        self._record_decision(event, "CLOSED_SIMULATED", pending["reason"])
                    else:
                        self.state["status"] = "PAPER_EXIT_PARTIAL"
                        self._record_decision(event, "PARTIAL_EXIT_SIMULATED", pending["reason"])

        if signal is not None:
            if signal.get("state") in {"BUY", "SELL"}:
                daily = self.state.get("daily_net_points", {}).get(day, 0.0)
                peak = self.state.get("daily_peak_points", {}).get(day, max(0.0, daily))
                trades_today = self.state.get("trades_today", {}).get(day, 0)
                consecutive_losses = 0
                for closed in reversed(self.state["trades"]):
                    if time.strftime("%Y-%m-%d", time.gmtime(closed.get("exit_receive_ns", 0)/1e9)) != day:
                        continue
                    if closed.get("net_points", 0) >= 0: break
                    consecutive_losses += 1
                reasons = self.risk.check_entry(signal=signal, event=event, quality=quality, now_ns=now_ns,
                    open_quantity=sum(p["quantity"] for p in self.state["positions"]), daily_net_points=daily,
                    daily_drawdown_points=max(0.0, peak-daily), consecutive_losses=consecutive_losses,
                    trades_today=trades_today, last_exit_ns=self.state.get("last_exit_receive_ns"),
                    estimated_loss_points=(self.stop_ticks + 2*self.execution.config.max_slippage_ticks)*self.tick_size)
                if reasons:
                    self.state["rejected_signals"] += 1
                    counts = self.state["rejection_reasons"]
                    for reason in reasons: counts[reason] = counts.get(reason, 0)+1
                    self.state["status"] = "OBSERVATION_ONLY"
                    self._record_decision(event, "REJECTED", ";".join(reasons), signal)
                elif not self.state.get("pending") and not self.state["positions"]:
                    self.state["pending"] = {"kind": "entry", "side": 1 if signal["state"] == "BUY" else -1,
                        "state": signal["state"], "strategy_id": signal.get("strategy_id"), "signal_id": signal.get("signal_id"),
                        "waited_events": 0,"submitted_receive_ns":event.receive_utc_ns}
                    self.state["status"] = "PAPER_ENTRY_PENDING"
                    self._record_decision(event, "PENDING_SIMULATED", "awaiting_later_observed_book", signal)
        if persist: self.save()
        return self.snapshot()

    def snapshot(self) -> dict:
        return {**self.state, "open_position_count": len(self.state.get("positions", [])),
            "orders_enabled": False, "mode": "PAPER", "live_trading_enabled": False,
            "engine_version": ENGINE_VERSION, "recovery": "atomic state file; last event key checkpointed"}
