"""Extension contracts only; V1 intentionally provides no trading strategies."""
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any, Protocol


@dataclass(frozen=True)
class MarketEvent:
    """Shared live/replay envelope; source time is raw and never normalized here."""

    schema_version: int
    event_id: str | None
    event_type: str
    symbol: str
    source_time_msc: int | None
    receive_utc_ns: int | None
    receive_monotonic_ns: int | None
    processing_monotonic_ns: int | None
    processing_utc_ns: int | None
    persistence_write_started_ns: int | None
    persistence_receipt_utc_ns: int | None
    collector_session: str | None
    collector_sequence: int | None
    producer_session: str | None
    producer_sequence: int | None
    source: str | None
    origin: str
    payload: dict[str, Any]
    # Replay-only monotonic timeline coordinate. Source and UTC receive clocks
    # stay intact and independently inspectable.
    replay_virtual_ns: int | None = None
    # True only when the replay adapter delivered the complete indexed prefix
    # through this event; this says nothing about feed/exchange completeness.
    replay_prefix_complete: bool = False

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def normalize_market_event(raw: dict[str, Any], *, event_type: str | None = None,
                           event_id: str | None = None, origin: str = "live",
                           replay_virtual_ns: int | None = None,
                           replay_prefix_complete: bool = False) -> MarketEvent:
    """Normalize transport metadata while retaining every original payload field.

    `source_time_msc` is deliberately copied as-is. No timezone or UTC offset is
    inferred. Replay and live adapters call this same function.
    """
    def integer(name: str) -> int | None:
        value = raw.get(name)
        return value if type(value) is int else None

    received = integer("bridge_received_utc_ns")
    if received is None:
        value = raw.get("collector_received_utc")
        try:
            parsed = datetime.fromisoformat(str(value))
            received = int(parsed.timestamp() * 1_000_000_000) if parsed.tzinfo else None
        except (TypeError, ValueError, OverflowError, OSError):
            received = None
    kind = event_type or str(raw.get("event_type") or "unknown")
    return MarketEvent(
        schema_version=1,
        event_id=event_id,
        event_type=kind,
        symbol=str(raw.get("symbol") or "unknown"),
        source_time_msc=integer("source_time_msc"),
        receive_utc_ns=received,
        receive_monotonic_ns=integer("collector_received_ns"),
        processing_monotonic_ns=integer("bridge_processed_ns"),
        processing_utc_ns=integer("bridge_processed_utc_ns"),
        persistence_write_started_ns=integer("collector_persisted_ns"),
        persistence_receipt_utc_ns=integer("bridge_flushed_utc_ns"),
        collector_session=(str(raw["collector_session"]) if raw.get("collector_session") is not None else None),
        collector_sequence=integer("collector_seq"),
        producer_session=(str(raw["producer_session"]) if raw.get("producer_session") is not None else None),
        producer_sequence=integer("producer_seq"),
        source=(str(raw["source"]) if raw.get("source") is not None else None),
        origin=origin,
        payload=dict(raw),
        replay_virtual_ns=(replay_virtual_ns if type(replay_virtual_ns) is int and replay_virtual_ns >= 0 else None),
        replay_prefix_complete=(origin == "replay" and replay_prefix_complete is True),
    )


class Engine(Protocol):
    """Read-only consumer contract for normalized market events."""

    def on_event(self, event: MarketEvent) -> None: ...


class LiquidityEngine(Engine, Protocol): ...
class OrderFlowEngine(Engine, Protocol): ...
class AbsorptionDetector(Engine, Protocol): ...
class IcebergProbabilityDetector(Engine, Protocol): ...
class OrderFlowImbalance(Engine, Protocol): ...
class MarketRegimeDetector(Engine, Protocol): ...
class StatisticalEngine(Engine, Protocol): ...
class MachineLearningEngine(Engine, Protocol): ...
class BacktestingEngine(Engine, Protocol): ...
class MarketReplayEngine(Engine, Protocol): ...
class SlippageAnalyzer(Engine, Protocol): ...
class ExecutionEngine(Engine, Protocol): ...
class RiskManagementEngine(Engine, Protocol): ...
