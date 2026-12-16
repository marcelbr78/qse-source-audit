"""Inactive adapter contract for a future licensed Market-by-Order feed.

No records are synthesized here. The current collector supplies observed MBP
snapshots only, so an MBO adapter must remain unavailable until its source
provides stable order identifiers and lifecycle semantics.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Protocol


MBOAction = Literal["add", "modify", "cancel", "execute"]
MBOSide = Literal["bid", "ask"]


@dataclass(frozen=True, slots=True)
class MBOEvent:
    order_id: str
    action: MBOAction
    side: MBOSide
    price: str
    size: str
    source_timestamp: str | None
    received_timestamp_ns: int
    sequence: int | None


class MBOAdapter(Protocol):
    @property
    def available(self) -> bool: ...

    def read_events(self, since_sequence: int | None = None) -> list[MBOEvent]: ...


@dataclass(frozen=True, slots=True)
class MBOCapability:
    available: bool = False
    model: str = "MBP"
    reason: str = "No stable order ID or order lifecycle fields observed in current source schema."


CURRENT_MBO_CAPABILITY = MBOCapability()
