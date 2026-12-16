"""Pure, read-only metrics over normalized observed MBP and MqlTick rows."""
from __future__ import annotations

from collections import defaultdict
from decimal import Decimal, InvalidOperation, localcontext


FORMULAS = {
    "book_imbalance": "(sum bid volume at up to N visible levels - sum ask volume at up to N visible levels) / total displayed volume; N=5.",
    "order_flow_imbalance": "Best-level snapshot proxy: I(pb_n>=pb_prev)qb_n - I(pb_n<=pb_prev)qb_prev - I(pa_n<=pa_prev)qa_n + I(pa_n>=pa_prev)qa_prev.",
    "microprice": "(best_ask * best_bid_size + best_bid * best_ask_size) / (best_bid_size + best_ask_size).",
    "volume_delta": "Sum explicit buy-flag volume minus explicit sell-flag volume over last 100 observed trade rows; unknown side excluded.",
    "cumulative_volume_delta": "Running sum of signed observed trade volume over returned sample; resets at sample boundary.",
    "liquidity_concentration": "Largest displayed price-level volume / total displayed volume, computed separately per side.",
    "depth_variation": "Current visible side volume sum minus previous observed snapshot side volume sum.",
    "liquidity_persistence": "Consecutive observed snapshots with identical side, price, and displayed size; count and elapsed host-receive span.",
    "spread_dynamics": "Current observed best ask - best bid; change = current spread - prior same-session observed spread.",
    "liquidity_replenishment_proxy": "Sum positive size changes at price levels visible in both consecutive snapshots, separately per side.",
    "liquidity_withdrawal_proxy": "Absolute sum negative size changes at price levels visible in both consecutive snapshots, separately per side.",
    "volume_profile": "Sum observed trade-tick volume by raw traded price over the bounded returned sample; repeated rows retained.",
}

LIMITATIONS = [
    "Timeline uses bridge-local receive order and timestamp; raw MT5 source_time_msc is preserved without timezone conversion.",
    "The observed source-clock offset is session-specific and unvalidated; it is not applied to replay, session classification, or temporal indicators by this engine.",
    "MBP snapshots do not identify individual orders, queue position, iceberg, spoofing, or proven add/modify/cancel events.",
    "Depth differences and replenishment/withdrawal proxies compare only observed displayed sizes; they do not prove individual additions, cancellations, executions, or participant intent.",
    "Volume and delta are sums of observed tick rows; repeated observations are preserved and can repeat an underlying market state.",
    "Input is an incremental bounded tail. Rotation, truncation, oversized unread chunks, or ring limits mark the view incomplete; raw source rows remain unchanged.",
    "An interval without persisted events is marked as a local observation gap; it does not establish source silence or data loss.",
    "MBO/order-lifecycle data is unavailable in the captured schema. The adapter contract is prepared but inactive until a licensed source supplies order IDs and lifecycle events.",
]


def decimal(value) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return result if result.is_finite() else None


def fmt(value: Decimal | None) -> str | None:
    return format(value, "f") if value is not None else None


def book_imbalance(bids: list[dict], asks: list[dict], depth: int = 5) -> dict:
    bid_depth = sum((decimal(x.get("volume")) or Decimal(0) for x in bids[:depth]), Decimal(0))
    ask_depth = sum((decimal(x.get("volume")) or Decimal(0) for x in asks[:depth]), Decimal(0))
    total = bid_depth + ask_depth
    return {"bid_depth": fmt(bid_depth), "ask_depth": fmt(ask_depth),
            "value": float((bid_depth - ask_depth) / total) if total else None,
            "levels_per_side": depth}


def concentration(side: list[dict]) -> float | None:
    values = [decimal(x.get("volume")) for x in side]
    values = [x for x in values if x is not None and x > 0]
    total = sum(values, Decimal(0))
    return float(max(values) / total) if total else None


def microprice(bids: list[dict], asks: list[dict]) -> str | None:
    if not bids or not asks:
        return None
    bid_price, ask_price = decimal(bids[0].get("price")), decimal(asks[0].get("price"))
    bid_size, ask_size = decimal(bids[0].get("volume")), decimal(asks[0].get("volume"))
    if None in (bid_price, ask_price, bid_size, ask_size) or bid_size + ask_size == 0:
        return None
    with localcontext() as context:
        context.prec = 24
        return fmt((ask_price * bid_size + bid_price * ask_size) / (bid_size + ask_size))


def spread(bids: list[dict], asks: list[dict]) -> Decimal | None:
    if not bids or not asks:
        return None
    bid, ask = decimal(bids[0].get("price")), decimal(asks[0].get("price"))
    return ask - bid if bid is not None and ask is not None else None


def order_flow_imbalance(previous: dict | None, bids: list[dict], asks: list[dict]) -> Decimal | None:
    if not previous or not bids or not asks:
        return None
    old_bids, old_asks = previous.get("bids", []), previous.get("asks", [])
    if not old_bids or not old_asks:
        return None
    pb0, qb0 = decimal(old_bids[0].get("price")), decimal(old_bids[0].get("volume"))
    pa0, qa0 = decimal(old_asks[0].get("price")), decimal(old_asks[0].get("volume"))
    pb1, qb1 = decimal(bids[0].get("price")), decimal(bids[0].get("volume"))
    pa1, qa1 = decimal(asks[0].get("price")), decimal(asks[0].get("volume"))
    if None in (pb0, qb0, pa0, qa0, pb1, qb1, pa1, qa1):
        return None
    return ((qb1 if pb1 >= pb0 else Decimal(0)) - (qb0 if pb1 <= pb0 else Decimal(0))
            - (qa1 if pa1 <= pa0 else Decimal(0)) + (qa0 if pa1 >= pa0 else Decimal(0)))


def spread_dynamics(previous: dict | None, current_bids: list[dict], current_asks: list[dict]) -> dict:
    current = spread(current_bids, current_asks)
    prior = spread(previous.get("bids", []), previous.get("asks", [])) if previous else None
    return {"current": fmt(current), "previous": fmt(prior),
            "delta": fmt(current - prior) if current is not None and prior is not None else None}


def size_change_proxies(previous: dict | None, bids: list[dict], asks: list[dict]) -> dict:
    output = {"bid": {"replenishment_proxy": Decimal(0), "withdrawal_proxy": Decimal(0), "common_price_levels": 0},
              "ask": {"replenishment_proxy": Decimal(0), "withdrawal_proxy": Decimal(0), "common_price_levels": 0}}
    if not previous:
        return {side: {"replenishment_proxy": None, "withdrawal_proxy": None,
                       "common_price_levels": 0} for side in ("bid", "ask")}
    for name, before, after in (("bid", previous.get("bids", []), bids), ("ask", previous.get("asks", []), asks)):
        old = {str(x.get("price")): decimal(x.get("volume")) for x in before}
        new = {str(x.get("price")): decimal(x.get("volume")) for x in after}
        common = set(old) & set(new)
        for price in common:
            delta = new[price] - old[price]
            if delta > 0:
                output[name]["replenishment_proxy"] += delta
            elif delta < 0:
                output[name]["withdrawal_proxy"] -= delta
        output[name]["common_price_levels"] = len(common)
    return {side: {"replenishment_proxy": fmt(v["replenishment_proxy"]),
                   "withdrawal_proxy": fmt(v["withdrawal_proxy"]),
                   "common_price_levels": v["common_price_levels"]} for side, v in output.items()}


def trade_metrics(trades: list[dict], delta_window: int = 100) -> dict:
    buy = sell = cvd = Decimal(0)
    profile: dict[str, Decimal] = defaultdict(Decimal)
    unclassified = 0
    deltas = []
    for row in trades:
        volume = decimal(row.get("volume")) or Decimal(0)
        direction = row.get("direction")
        signed = volume if direction == "buy" else -volume if direction == "sell" else Decimal(0)
        if direction == "buy":
            buy += volume
        elif direction == "sell":
            sell += volume
        else:
            unclassified += 1
        cvd += signed
        deltas.append(signed)
        if row.get("price") is not None:
            profile[str(row["price"])] += volume
    return {"buy_volume": fmt(buy), "sell_volume": fmt(sell),
            "unclassified_trade_rows": unclassified,
            "volume_delta": fmt(sum(deltas[-delta_window:], Decimal(0))),
            "cumulative_volume_delta": fmt(cvd),
            "volume_delta_window_rows": delta_window,
            "volume_by_price": [{"price": price, "volume": fmt(volume)} for price, volume
                                in sorted(profile.items(), key=lambda x: Decimal(x[0]), reverse=True)[:40]]}


def persistence_metrics(snapshots: list[dict]) -> dict:
    active: dict[tuple, tuple[int, int | None, int | None, str]] = {}
    longest = longest_ms = 0.0
    current_keys: set[tuple] = set()
    for snapshot in snapshots:
        session = str(snapshot.get("collector_session") or "")
        stamp = snapshot.get("received_utc_ns")
        present = set()
        for side_name in ("bid", "ask"):
            side = snapshot.get("bids" if side_name == "bid" else "asks", [])
            for row in side:
                key = (side_name, str(row.get("price")), str(row.get("volume")))
                present.add(key)
                count, start, _, old_session = active.get(key, (0, stamp, stamp, session))
                if not count or old_session != session:
                    count, start = 0, stamp
                count += 1
                active[key] = (count, start, stamp, session)
                elapsed = ((stamp - start) / 1_000_000) if type(stamp) is int and type(start) is int else 0.0
                if count > longest:
                    longest = count
                if elapsed > longest_ms:
                    longest_ms = elapsed
        active = {key: value for key, value in active.items() if key in present}
        current_keys = present
    return {"longest_consecutive_snapshot_streak": longest,
            "longest_observed_span_ms": round(longest_ms, 3),
            "levels_in_current_streak": len(current_keys),
            "scope": "same side, price and displayed size across consecutive snapshots in one session"}
