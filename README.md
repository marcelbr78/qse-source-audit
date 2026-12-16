# QSE source audit export

Sanitized, read-only source export for independent review of QSE-0034.

Included components:

- `web/app.py` and `web/static/`: panel APIs and Backtesting Lab UI.
- `engine_interfaces.py`: shared MarketEvent contract and normalization.
- `auditor/backtesting.py`: replay backtest and execution simulator.
- `auditor/market_replay_engine.py`: immutable replay/index reader.
- `auditor/quant_microstructure.py`, `liquidity_metrics.py`: causal features and formulas.
- `auditor/liquidity_engine.py`: read-only liquidity/replay event helpers used by replay and features.
- `auditor/strategy_engine.py`, `strategy_profile.py`: strategy rules and profiles.
- `auditor/instrument_specs.py`: versioned WIN/WDO/IND/DOL contract specifications.
- `auditor/risk_paper.py`, `paper_runtime.py`: Paper/Risk read-only path.
- `auditor/quant_intelligence.py`: bounded causal intelligence inputs.
- `auditor/incremental_jsonl.py`, `mbo_contract.py`: direct liquidity-engine dependencies.
- `auditor/mt5_chart_live.py`: sanitized chart integration record helpers.
- `tests/`: focused replay, backtest, microstructure, strategy, contract and Paper/Risk tests.

This export intentionally excludes credentials, runtime state, SQLite indexes,
raw JSONL market data, deployment secrets and private configuration. The
following operational modules are intentionally omitted because they depend on
private deployment/runtime state or external broker/MT5 installation:

- `auditor/mt5_chart_overlay.py` (reads private persisted backtest artifacts).
- `auditor/real_time_quality.py`, `auditor/collector_runtime.py` and bridge/MT5
  launchers (live collector and host-specific runtime).
- `collector/` MQL5 sources and all `runtime/`, `data/`, `reports/` and private
  collaboration/publication stores.

The omitted modules are not replaced with stubs. Their public contracts are
visible where referenced by the included code, and the omission is a stated
audit limitation.

Version evidence:

- source project base commit: `7dc59cd98405e6a2750267805c81dbb6352e96e1`;
  the working tree contained later uncommitted QSE changes when this export
  was assembled;
- Plotfix backend reports `APP_VERSION=0.1.1` and runs the same `web.app`
  service from the working tree; no immutable deployment commit is exposed by
  the service, so the published-vs-source divergence is explicitly tracked
  rather than guessed;
- this repository commit records the exact sanitized export snapshot.

Official panel: https://plotfix.com.br/qse-panel/
