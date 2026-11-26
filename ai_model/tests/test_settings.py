"""conf/runtime.toml: nạp được, nhất quán version, và chỉ ghi đè được các giá trị phụ thuộc máy."""

import tomllib

import pytest
from pydantic import ValidationError

from src.prompt import PROMPT_VERSION
from src.settings import CONF_DIR, DEFAULT_RUNTIME_PATH, SettingsError, load_settings


def _write(tmp_path, text: str):
    """Chép conf/runtime.toml + taxonomy sang thư mục tạm, thay một đoạn để tạo lỗi."""
    (tmp_path / "taxonomy_v2.json").write_text((CONF_DIR / "taxonomy_v2.json").read_text(encoding="utf-8"))
    path = tmp_path / "runtime.toml"
    path.write_text(text, encoding="utf-8")
    return path


def _default_text() -> str:
    return DEFAULT_RUNTIME_PATH.read_text(encoding="utf-8")


def test_default_conf_loads_and_is_consistent():
    settings = load_settings(environ={})
    assert settings.source == DEFAULT_RUNTIME_PATH
    assert settings.prediction_set.prompt_version == PROMPT_VERSION
    assert settings.prediction_set.taxonomy_version == settings.taxonomy.version == "taxonomy_v2"
    assert settings.core.prediction_set_id == settings.prediction_set.prediction_set_id
    assert settings.prediction_set.model_name.startswith("Qwen/Qwen3.5-2B@")  # checkpoint chính hãng, có pin revision
    assert settings.llm.api_key is None


def test_core_and_llm_values_come_from_file():
    raw = tomllib.loads(_default_text())
    settings = load_settings(environ={})
    assert settings.llm.base_url == raw["llm"]["base_url"]
    assert settings.llm.max_attempts == raw["llm"]["max_attempts"]
    assert settings.core.max_tokens == raw["core"]["max_tokens"]
    assert settings.core.length_retry_max_tokens == raw["core"]["length_retry_max_tokens"]


def test_environment_overrides_machine_specific_values_only():
    env = {"ABSA_LLM_BASE_URL": "http://gpu-box:9000", "ABSA_LLM_MODEL": "other", "ABSA_LLM_API_KEY": "secret"}
    settings = load_settings(environ=env)
    assert (settings.llm.base_url, settings.llm.model, settings.llm.api_key) == (
        "http://gpu-box:9000",
        "other",
        "secret",
    )
    # version không đổi được qua biến môi trường
    assert load_settings(environ={"ABSA_PREDICTION_SET_ID": "x"}).prediction_set.prediction_set_id != "x"


def test_conf_path_from_environment(tmp_path):
    path = _write(tmp_path, _default_text().replace("max_chars = 1500", "max_chars = 900"))
    settings = load_settings(environ={"ABSA_CONF": str(path)})
    assert settings.source == path and settings.core.max_chars == 900


@pytest.mark.parametrize(
    ("old", "new", "error"),
    [
        ('prompt_version = "prompt_v1"', 'prompt_version = "prompt_v9"', SettingsError),
        ('taxonomy_version = "taxonomy_v2"', 'taxonomy_version = "taxonomy_v1"', SettingsError),
        ("length_retry_max_tokens = 768", "length_retry_max_tokens = 100", SettingsError),
        ('base_url = "http://127.0.0.1:8000"', 'base_url = "127.0.0.1:8000"', ValidationError),
        ("max_attempts = 3", "max_attempts = 0", ValidationError),
        ("[core]", "[core]\nunknown_key = 1", ValidationError),
        ('id = "qwen35_2b_prompt_v1_taxonomy_v2"', 'id = ""', ValidationError),
    ],
)
def test_invalid_conf_is_rejected(tmp_path, old, new, error):
    text = _default_text()
    assert old in text
    with pytest.raises(error):
        load_settings(_write(tmp_path, text.replace(old, new, 1)), environ={})
