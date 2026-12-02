import pytest

from app.harness.config import ConfigError, HarnessConfig

ENVIRONMENT = {
    "TOMATODESK_LLM_BASE_URL": "http://127.0.0.1:8787/v1",
    "TOMATODESK_LLM_API_KEY": "local-token",
    "TOMATODESK_LLM_MODEL": "tomatodesk-default",
}


def test_parses_required_values():
    config = HarnessConfig.from_env(ENVIRONMENT)

    assert config.base_url == "http://127.0.0.1:8787/v1"
    assert config.model == "tomatodesk-default"
    assert config.api_key == "local-token"
    assert config.wire_api == "chat"
    assert config.extra_headers == {}
    assert config.log_level == "info"


def test_repr_never_contains_the_api_key():
    config = HarnessConfig.from_env(ENVIRONMENT)

    assert "local-token" not in repr(config)


@pytest.mark.parametrize(
    "name",
    ["TOMATODESK_LLM_BASE_URL", "TOMATODESK_LLM_API_KEY", "TOMATODESK_LLM_MODEL"],
)
def test_missing_variable_names_the_variable(name):
    environment = dict(ENVIRONMENT)
    environment.pop(name)

    with pytest.raises(ConfigError, match=f"missing config: {name}"):
        HarnessConfig.from_env(environment)


def test_rejects_non_http_base_url():
    environment = {**ENVIRONMENT, "TOMATODESK_LLM_BASE_URL": "file:///tmp/router"}

    with pytest.raises(ConfigError, match="invalid config"):
        HarnessConfig.from_env(environment)


def test_rejects_unknown_wire_api():
    environment = {**ENVIRONMENT, "TOMATODESK_LLM_WIRE_API": "responses"}

    with pytest.raises(ConfigError, match="unsupported config"):
        HarnessConfig.from_env(environment)


def test_parses_extra_headers():
    environment = {
        **ENVIRONMENT,
        "TOMATODESK_LLM_EXTRA_HEADERS": '{"X-Workspace": "desk"}',
    }

    config = HarnessConfig.from_env(environment)

    assert config.extra_headers == {"X-Workspace": "desk"}


@pytest.mark.parametrize("raw", ["not-json", "[]", '{"X": 1}'])
def test_rejects_invalid_extra_headers(raw):
    environment = {**ENVIRONMENT, "TOMATODESK_LLM_EXTRA_HEADERS": raw}

    with pytest.raises(ConfigError, match="invalid config"):
        HarnessConfig.from_env(environment)


def test_rejects_unknown_log_level():
    environment = {**ENVIRONMENT, "TOMATODESK_LOG_LEVEL": "verbose"}

    with pytest.raises(ConfigError, match="invalid config"):
        HarnessConfig.from_env(environment)
