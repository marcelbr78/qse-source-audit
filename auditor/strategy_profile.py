"""Per-symbol, validated strategy configuration shared by the private site and Paper runtime."""
from __future__ import annotations

from dataclasses import asdict
import json
import os
from pathlib import Path
import tempfile

from auditor.strategy_engine import StrategyConfig

SCHEMA_VERSION = 1


def _profile_value(raw: object) -> dict:
    if not isinstance(raw, dict):
        raise ValueError("strategy_profile_must_be_object")
    allowed = set(asdict(StrategyConfig()))
    if set(raw) - allowed:
        raise ValueError("unknown_strategy_profile_field")
    values = dict(raw)
    if "disabled_strategy_ids" in values:
        value = values["disabled_strategy_ids"]
        if not isinstance(value, list) or any(not isinstance(x, str) or len(x) > 80 for x in value):
            raise ValueError("invalid_disabled_strategy_ids")
        values["disabled_strategy_ids"] = tuple(value)
    try:
        return asdict(StrategyConfig(**values))
    except (TypeError, OverflowError) as exc:
        raise ValueError("invalid_strategy_profile_value") from exc


def load_strategy_profile(path: Path, symbol: str) -> dict:
    default = asdict(StrategyConfig())
    try:
        raw_bytes = Path(path).read_bytes()
        if len(raw_bytes) > 64 * 1024:
            raise ValueError("strategy_profile_too_large")
        document = json.loads(raw_bytes)
        if (not isinstance(document, dict) or document.get("schema_version") != SCHEMA_VERSION
                or not isinstance(document.get("profiles"), dict)):
            raise ValueError("invalid_strategy_profile_document")
        raw = document["profiles"].get(symbol)
        return _profile_value(raw) if raw is not None else default
    except FileNotFoundError:
        return default


def save_strategy_profile(path: Path, symbol: str, profile: dict) -> dict:
    if not isinstance(symbol, str) or not symbol or len(symbol) > 32:
        raise ValueError("invalid_strategy_profile_symbol")
    checked = _profile_value(profile)
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if path.parent.is_symlink() or path.is_symlink():
        raise ValueError("strategy_profile_symlink_rejected")
    document = {"schema_version": SCHEMA_VERSION, "profiles": {}}
    try:
        existing = json.loads(path.read_text(encoding="utf-8"))
        if (isinstance(existing, dict) and existing.get("schema_version") == SCHEMA_VERSION
                and isinstance(existing.get("profiles"), dict)):
            document["profiles"] = {key: _profile_value(value)
                for key, value in existing["profiles"].items()
                if isinstance(key, str) and len(key) <= 32}
    except FileNotFoundError:
        pass
    except (OSError, json.JSONDecodeError, ValueError):
        raise ValueError("existing_strategy_profile_unreadable")
    document["profiles"][symbol] = checked
    fd, tmp_name = tempfile.mkstemp(prefix=".strategy-profile-", suffix=".tmp", dir=path.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(document, stream, sort_keys=True, separators=(",", ":"), allow_nan=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp_name, path)
        os.chmod(path, 0o600)
    finally:
        Path(tmp_name).unlink(missing_ok=True)
    return checked
