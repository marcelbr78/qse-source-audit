# QSE source audit export

Sanitized, read-only source export for independent review of QSE-0034.

Included components:

- `web/app.py` and `web/static/`: panel APIs and Backtesting Lab UI.
- `auditor/`: replay, backtest, strategy and microstructure engines.
- `tests/`: focused regression and web-platform tests.

This export intentionally excludes credentials, runtime state, SQLite indexes,
raw JSONL market data, deployment secrets and private configuration.

Official panel: https://plotfix.com.br/qse-panel/
