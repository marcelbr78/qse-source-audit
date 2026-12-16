"""Contract-unit reference for the four futures families monitored by QSE.

Values are B3-published contract characteristics, independent of tick feed.
Review again when a contract rule changes. Broker margin/fees are not included.
"""
from __future__ import annotations

from dataclasses import dataclass

SPEC_VERSION = "B3-2026-12-11-v1"


@dataclass(frozen=True)
class InstrumentSpec:
    family: str
    tick_size: float
    point_value_brl: float
    tick_value_brl: float
    source_url: str


SPECS = {
    "WIN": InstrumentSpec("WIN", 5.0, 0.20, 1.0,
        "https://b3.com.br/pt_br/produtos-e-servicos/negociacao/renda-variavel/futuro-mini-de-ibovespa.htm"),
    "IND": InstrumentSpec("IND", 5.0, 1.0, 5.0,
        "https://www.b3.com.br/pt_br/produtos-e-servicos/negociacao/renda-variavel/futuro-de-ibovespa.htm"),
    "WDO": InstrumentSpec("WDO", 0.5, 10.0, 5.0,
        "https://b3.com.br/pt_br/produtos-e-servicos/negociacao/moedas/futuro-mini-de-taxa-de-cambio-de-reais-por-dolar-comercial.htm"),
    "DOL": InstrumentSpec("DOL", 0.5, 50.0, 25.0,
        "https://www.b3.com.br/pt_br/produtos-e-servicos/negociacao/moedas/futuro-de-taxa-de-cambio-de-reais-por-dolar-comercial.htm"),
}


def instrument_spec(symbol: str) -> InstrumentSpec:
    if not isinstance(symbol, str) or len(symbol) < 3:
        raise ValueError("instrument_spec_unavailable")
    try:
        return SPECS[symbol[:3].upper()]
    except KeyError as exc:
        raise ValueError("instrument_spec_unavailable") from exc
