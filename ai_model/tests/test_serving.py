"""Cấu hình serve (conf [serve]), kiểm tra weights, và scripts/serve_vllm.sh — không cần vLLM hay GPU."""

import json
import os
import subprocess

import pytest

from src.serving import WeightsError, check_weights, vllm_serve_args
from src.settings import AI_ROOT, CONF_DIR, DEFAULT_RUNTIME_PATH, SettingsError, load_settings

REVISION = "15852e8c16360a2fea060d615a32b45270f8a8fc"


def _flag(args: list[str], name: str) -> str:
    return args[args.index(name) + 1]


def test_production_conf_serves_the_e1_adapter_under_the_client_name():
    settings = load_settings(environ={})
    args = vllm_serve_args(settings)
    assert settings.serve.lora_adapter == AI_ROOT / "weights" / "absa_sft_v1"
    assert _flag(args, "--served-model-name") == "qwen3.5-2b-base"
    assert _flag(args, "--lora-modules") == f"qwen3.5-2b={settings.serve.lora_adapter}"
    assert settings.llm.model == "qwen3.5-2b"


def test_s1_baseline_args_from_conf():
    settings = load_settings(environ={"ABSA_SERVE_LORA_ADAPTER": ""})
    args = vllm_serve_args(settings)
    assert args[0] == str(AI_ROOT / "weights" / "Qwen3.5-2B")
    assert _flag(args, "--served-model-name") == settings.llm.model
    assert (_flag(args, "--host"), _flag(args, "--port")) == ("127.0.0.1", "8000")
    assert _flag(args, "--dtype") == "bfloat16"
    assert _flag(args, "--max-model-len") == "2048" and _flag(args, "--max-num-batched-tokens") == "2048"
    assert _flag(args, "--max-num-seqs") == "1" and _flag(args, "--gpu-memory-utilization") == "0.8"
    assert "--enforce-eager" in args and "--language-model-only" in args
    assert json.loads(_flag(args, "--default-chat-template-kwargs")) == {"enable_thinking": False}
    assert _flag(args, "--tensor-parallel-size") == "1" and _flag(args, "--cpu-offload-gb") == "0"
    assert "--quantization" not in args


def test_one_variable_override_via_environment():
    args = vllm_serve_args(load_settings(environ={"ABSA_SERVE_ENFORCE_EAGER": "false"}))
    assert "--no-enforce-eager" in args and "--enforce-eager" not in args
    args = vllm_serve_args(load_settings(environ={"ABSA_SERVE_QUANTIZATION": "fp8_per_tensor"}))
    assert _flag(args, "--quantization") == "fp8_per_tensor"


@pytest.mark.parametrize(
    "env",
    [
        {"ABSA_SERVE_LANGUAGE_MODEL_ONLY": "false"},  # khóa text-only
        {"ABSA_SERVE_ENABLE_THINKING": "true"},  # khóa non-thinking
        {"ABSA_SERVE_TENSOR_PARALLEL": "2"},  # khóa không tồn tại
    ],
)
def test_locked_or_unknown_serve_keys_rejected(env):
    with pytest.raises(SettingsError):
        load_settings(environ=env)


@pytest.mark.parametrize(
    "env",
    [
        {"ABSA_SERVE_QUANTIZATION": "awq"},  # chỉ quantize lúc load từ checkpoint chính hãng
        {"ABSA_SERVE_GPU_MEMORY_UTILIZATION": "0.99"},
        {"ABSA_SERVE_DTYPE": "float32"},
    ],
)
def test_invalid_serve_values_rejected(env):
    with pytest.raises(ValueError):
        load_settings(environ=env)


def test_port_mismatch_with_local_base_url_rejected():
    with pytest.raises(SettingsError, match="cổng"):
        vllm_serve_args(load_settings(environ={"ABSA_SERVE_PORT": "8001"}))


def test_model_name_must_pin_official_revision(tmp_path):
    text = DEFAULT_RUNTIME_PATH.read_text(encoding="utf-8").replace(f"@{REVISION}", "")
    (tmp_path / "taxonomy_v1.json").write_text((CONF_DIR / "taxonomy_v1.json").read_text(encoding="utf-8"))
    (tmp_path / "runtime.toml").write_text(text, encoding="utf-8")
    with pytest.raises(ValueError):
        load_settings(tmp_path / "runtime.toml", environ={})


# --- Weights / manifest --------------------------------------------------------


def _fake_weights(tmp_path, **manifest_overrides):
    model_dir = tmp_path / "weights"
    model_dir.mkdir()
    (model_dir / "config.json").write_text("{}")
    manifest = {
        "model_id": "Qwen/Qwen3.5-2B",
        "revision": REVISION,
        "all_verified": True,
        "files": [{"path": "config.json", "size": 2}],
        **manifest_overrides,
    }
    (model_dir / "MANIFEST.json").write_text(json.dumps(manifest))
    return model_dir


def _settings_for(model_dir):
    return load_settings(environ={"ABSA_SERVE_MODEL_DIR": str(model_dir)})


def test_check_weights_accepts_verified_manifest(tmp_path):
    assert check_weights(_settings_for(_fake_weights(tmp_path)))["revision"] == REVISION


@pytest.mark.parametrize(
    ("overrides", "match"),
    [
        ({"revision": "0" * 40}, "conf yêu cầu"),
        ({"model_id": "someone/Qwen3.5-2B-AWQ"}, "conf yêu cầu"),
        ({"all_verified": False}, "chưa verify"),
        ({"files": [{"path": "config.json", "size": 999}]}, "kích thước"),
    ],
)
def test_check_weights_rejects_bad_manifest(tmp_path, overrides, match):
    with pytest.raises(WeightsError, match=match):
        check_weights(_settings_for(_fake_weights(tmp_path, **overrides)))


def test_check_weights_requires_manifest(tmp_path):
    with pytest.raises(WeightsError, match="scripts.download_weights"):
        check_weights(_settings_for(tmp_path))


# --- scripts/serve_vllm.sh -----------------------------------------------------


def _run_script(env_extra: dict, *args: str) -> subprocess.CompletedProcess:
    env = {**os.environ, "ABSA_PYTHON": os.sys.executable, "ABSA_VLLM": "echo", **env_extra}
    return subprocess.run(
        ["bash", str(AI_ROOT / "scripts" / "serve_vllm.sh"), *args], capture_output=True, text=True, env=env
    )


def test_serve_script_builds_command_from_conf(tmp_path):
    proc = _run_script({"ABSA_SERVE_MODEL_DIR": str(_fake_weights(tmp_path))})
    assert proc.returncode == 0, proc.stderr
    assert "--language-model-only" in proc.stdout and "--served-model-name qwen3.5-2b" in proc.stdout


def test_serve_script_rejects_extra_arguments():
    proc = _run_script({}, "--max-model-len", "4096")
    assert proc.returncode == 2 and "không nhận tham số" in proc.stderr


def test_serve_script_refuses_unverified_weights(tmp_path):
    proc = _run_script({"ABSA_SERVE_MODEL_DIR": str(_fake_weights(tmp_path, all_verified=False))})
    assert proc.returncode != 0 and "chưa verify" in proc.stderr


def test_kv_cache_memory_is_optional_and_passed_in_bytes(tmp_path):
    from dataclasses import replace

    from src.serving import vllm_serve_args
    from src.settings import load_settings

    settings = load_settings(environ={})
    base = vllm_serve_args(replace(settings, serve=replace(settings.serve, kv_cache_memory_gib=None)))
    assert "--kv-cache-memory" not in base
    args = vllm_serve_args(replace(settings, serve=replace(settings.serve, kv_cache_memory_gib=0.25)))
    assert args[args.index("--kv-cache-memory") + 1] == str(int(0.25 * 2**30))
    env = load_settings(environ={"ABSA_SERVE_KV_CACHE_MEMORY_GIB": "0.5"})
    assert env.serve.kv_cache_memory_gib == 0.5


def _with_lora(tmp_path, sha=None):
    from dataclasses import replace

    from src.serving import adapter_sha256

    adapter = tmp_path / "adapter"
    adapter.mkdir()
    (adapter / "adapter_config.json").write_text("{}")
    (adapter / "adapter_model.safetensors").write_bytes(b"w")
    settings = load_settings(environ={})
    serve = replace(settings.serve, lora_adapter=adapter, lora_adapter_sha256=sha or adapter_sha256(adapter))
    return replace(settings, serve=serve), adapter


def test_production_lora_is_served_under_the_client_model_name(tmp_path):
    settings, adapter = _with_lora(tmp_path)
    args = vllm_serve_args(settings)
    assert _flag(args, "--served-model-name") == settings.serve.base_served_model_name != settings.llm.model
    assert "--enable-lora" in args and _flag(args, "--max-loras") == "1"
    assert _flag(args, "--max-lora-rank") == str(settings.serve.lora_max_rank)
    assert _flag(args, "--lora-modules") == f"{settings.llm.model}={adapter}"


def test_empty_lora_adapter_env_serves_the_base_model_only():
    settings = load_settings(environ={"ABSA_SERVE_LORA_ADAPTER": ""})
    args = vllm_serve_args(settings)
    assert settings.serve.lora_adapter is None and "--enable-lora" not in args
    assert _flag(args, "--served-model-name") == settings.llm.model
    assert load_settings(environ={"ABSA_SERVE_LORA_ADAPTER": "none"}).serve.lora_adapter is None


def test_lora_adapter_hash_must_match_conf(tmp_path):
    from src.serving import check_lora_adapter

    settings, _ = _with_lora(tmp_path)
    check_lora_adapter(settings)
    (tmp_path / "x").mkdir()
    bad, _ = _with_lora(tmp_path / "x", sha="0" * 64)
    with pytest.raises(WeightsError, match="sha256"):
        check_lora_adapter(bad)


def test_lora_needs_a_pinned_hash_and_a_distinct_base_name(tmp_path):
    adapter = tmp_path / "a"
    adapter.mkdir()
    with pytest.raises(SettingsError, match="lora_adapter_sha256"):
        load_settings(environ={"ABSA_SERVE_LORA_ADAPTER": str(adapter), "ABSA_SERVE_LORA_ADAPTER_SHA256": ""})
    with pytest.raises(SettingsError, match="base_served_model_name"):
        load_settings(environ={"ABSA_SERVE_BASE_SERVED_MODEL_NAME": load_settings(environ={}).llm.model})
