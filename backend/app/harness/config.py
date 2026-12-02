"""Environment-only configuration for the ACP harness.

The harness never reads ``backend/.env`` or ``config.local.toml``. TomatoDesk
owns configuration and injects it through the process environment; anything
else would let a developer machine silently change production behaviour.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from urllib.parse import urlparse

BASE_URL = "TOMATODESK_LLM_BASE_URL"
API_KEY = "TOMATODESK_LLM_API_KEY"
MODEL = "TOMATODESK_LLM_MODEL"
WIRE_API = "TOMATODESK_LLM_WIRE_API"
EXTRA_HEADERS = "TOMATODESK_LLM_EXTRA_HEADERS"
LOG_LEVEL = "TOMATODESK_LOG_LEVEL"

REQUIRED = (BASE_URL, API_KEY, MODEL)
_LOG_LEVELS = {"debug", "info", "warning", "error", "critical"}


class ConfigError(RuntimeError):
    """Configuration is missing or malformed; the CLI exits with code 2."""


@dataclass(frozen=True)
class HarnessConfig:
    base_url: str
    model: str
    # Never let the credential leak through repr(), logs or tracebacks.
    api_key: str = field(repr=False)
    wire_api: str = "chat"
    extra_headers: Mapping[str, str] = field(default_factory=dict)
    log_level: str = "info"

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "HarnessConfig":
        values = os.environ if env is None else env

        for name in REQUIRED:
            if not (values.get(name) or "").strip():
                raise ConfigError(f"missing config: {name}")

        base_url = values[BASE_URL].strip()
        parsed = urlparse(base_url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ConfigError(f"invalid config: {BASE_URL}")

        wire_api = (values.get(WIRE_API) or "chat").strip()
        if wire_api != "chat":
            raise ConfigError(f"unsupported config: {WIRE_API}={wire_api}")

        extra_headers = _parse_headers(values.get(EXTRA_HEADERS))
        log_level = (values.get(LOG_LEVEL) or "info").strip().lower()
        if log_level not in _LOG_LEVELS:
            raise ConfigError(f"invalid config: {LOG_LEVEL}")

        return cls(
            base_url=base_url,
            model=values[MODEL].strip(),
            api_key=values[API_KEY].strip(),
            wire_api=wire_api,
            extra_headers=extra_headers,
            log_level=log_level,
        )


def _parse_headers(raw: str | None) -> dict[str, str]:
    if not raw or not raw.strip():
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as error:
        raise ConfigError(f"invalid config: {EXTRA_HEADERS}") from error
    if not isinstance(parsed, dict):
        raise ConfigError(f"invalid config: {EXTRA_HEADERS}")
    headers: dict[str, str] = {}
    for key, value in parsed.items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise ConfigError(f"invalid config: {EXTRA_HEADERS}")
        headers[key] = value
    return headers
