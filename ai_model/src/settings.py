"""Nạp cấu hình runtime từ conf/runtime.toml (stdlib tomllib) và kiểm tra tính nhất quán của version.

Ghi đè bằng biến môi trường:
- Phía client, chỉ các giá trị phụ thuộc máy: ABSA_LLM_BASE_URL, ABSA_LLM_MODEL, ABSA_LLM_API_KEY.
- Phía server (benchmark từng biến một): ABSA_SERVE_<KEY>, vd. ABSA_SERVE_ENFORCE_EAGER=false.
  Hai khóa cố định text-only và non-thinking KHÔNG ghi đè được.
Version (prediction_set, prompt, taxonomy) chỉ đổi bằng file, để không có hai nguồn version mâu thuẫn.
"""

# src/settings.py
import os
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .contracts import Identifier
from .core import CoreConfig
from .llm_client import LLMConfig
from .prompt import PROMPT_VERSION
from .taxonomy import Taxonomy, load_taxonomy

AI_ROOT = Path(__file__).resolve().parents[1]
CONF_DIR = AI_ROOT / "conf"
DEFAULT_RUNTIME_PATH = CONF_DIR / "runtime.toml"

ENV_CONF_PATH = "ABSA_CONF"
ENV_LLM_OVERRIDES = {"ABSA_LLM_BASE_URL": "base_url", "ABSA_LLM_MODEL": "model", "ABSA_LLM_API_KEY": "api_key"}
ENV_SERVE_PREFIX = "ABSA_SERVE_"
LOCKED_SERVE_KEYS = frozenset({"language_model_only", "enable_thinking"})


class _Section(BaseModel):
    model_config = ConfigDict(extra="forbid")


class _PredictionSet(_Section):
    id: Identifier
    model_name: str = Field(pattern=r"^Qwen/[^@\s]+@[0-9a-f]{40}$")  # checkpoint chính hãng + revision
    prompt_version: Identifier
    taxonomy_version: Identifier


class _TaxonomyRef(_Section):
    path: str = Field(min_length=1)


class _Llm(_Section):
    base_url: str = Field(pattern=r"^https?://")
    model: str = Field(min_length=1)
    timeout_s: float = Field(gt=0)
    temperature: float = Field(ge=0)
    max_attempts: int = Field(ge=1)
    backoff_s: float = Field(ge=0)
    backoff_max_s: float = Field(ge=0)
    api_key: str | None = None


class _Core(_Section):
    max_chars: int = Field(ge=1)
    max_tokens: int = Field(ge=1)
    length_retry_max_tokens: int = Field(ge=1)
    malformed_json_retries: int = Field(default=1, ge=0, le=3)


class _Serve(_Section):
    model_dir: str = Field(min_length=1)
    host: str = Field(min_length=1)
    port: int = Field(ge=1, le=65535)
    dtype: Literal["bfloat16", "float16", "auto"]
    max_model_len: int = Field(ge=256)
    max_num_batched_tokens: int = Field(ge=256)
    max_num_seqs: int = Field(ge=1)
    gpu_memory_utilization: float = Field(gt=0, le=0.95)
    enforce_eager: bool
    quantization: Literal["none", "fp8", "fp8_per_tensor", "bitsandbytes"]
    language_model_only: Literal[True]  # text-only: không load vision encoder
    enable_thinking: Literal[False]  # non-thinking
    # Cố định dung lượng KV cache (GiB) thay cho phần dư của gpu_memory_utilization. Trên GPU 6 GB dưới WSL/Windows,
    # để vLLM tự chiếm phần dư có thể vượt VRAM vật lý -> driver đẩy sang RAM hệ thống, chậm hàng chục lần.
    kv_cache_memory_gib: float | None = Field(default=None, gt=0, le=8)
    # Adapter LoRA phục vụ production (AI-SFT-02 E1). Khi đặt: vLLM phục vụ adapter dưới tên llm.model và model gốc
    # dưới base_served_model_name, nên mọi client vẫn gọi đúng tên cũ. Rỗng / "none" = chỉ model gốc (E0).
    lora_adapter: str | None = None
    lora_adapter_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    lora_max_rank: int = Field(default=16, ge=1, le=256)
    base_served_model_name: str = Field(default="qwen3.5-2b-base", min_length=1)

    @field_validator("lora_adapter", "lora_adapter_sha256", mode="before")
    @classmethod
    def _empty_adapter_is_none(cls, value):
        return None if value is None or str(value).strip().lower() in ("", "none") else value


class _RuntimeFile(_Section):
    prediction_set: _PredictionSet
    taxonomy: _TaxonomyRef
    llm: _Llm
    core: _Core
    serve: _Serve


@dataclass(frozen=True)
class PredictionSetInfo:
    """Đúng các cột của bảng prediction_set."""

    prediction_set_id: str
    model_name: str
    prompt_version: str
    taxonomy_version: str

    @property
    def model_id(self) -> str:
        return self.model_name.split("@", 1)[0]

    @property
    def revision(self) -> str:
        return self.model_name.split("@", 1)[1]


@dataclass(frozen=True)
class ServeConfig:
    model_dir: Path
    host: str
    port: int
    dtype: str
    max_model_len: int
    max_num_batched_tokens: int
    max_num_seqs: int
    gpu_memory_utilization: float
    enforce_eager: bool
    quantization: str
    language_model_only: bool
    enable_thinking: bool
    kv_cache_memory_gib: float | None = None
    lora_adapter: Path | None = None
    lora_adapter_sha256: str | None = None
    lora_max_rank: int = 16
    base_served_model_name: str = "qwen3.5-2b-base"


@dataclass(frozen=True)
class Settings:
    source: Path
    prediction_set: PredictionSetInfo
    taxonomy: Taxonomy
    llm: LLMConfig
    core: CoreConfig
    serve: ServeConfig


class SettingsError(ValueError):
    """File cấu hình không nhất quán với code (version prompt/taxonomy) hoặc giữa các phần với nhau."""


def _apply_env_overrides(data: dict, env: Mapping[str, str]) -> None:
    llm_section = data.get("llm")
    if isinstance(llm_section, dict):
        for env_name, key in ENV_LLM_OVERRIDES.items():
            if env.get(env_name):
                llm_section[key] = env[env_name]
    serve_section = data.get("serve")
    if isinstance(serve_section, dict):
        for env_name, value in env.items():
            if not env_name.startswith(ENV_SERVE_PREFIX):
                continue
            key = env_name[len(ENV_SERVE_PREFIX) :].lower()
            if key in LOCKED_SERVE_KEYS:
                raise SettingsError(f"{env_name}: {key} bị khóa (text-only, non-thinking), không ghi đè được")
            if key not in _Serve.model_fields:
                raise SettingsError(f"{env_name}: không có khóa serve.{key}")
            serve_section[key] = value


def load_settings(path: Path | str | None = None, environ: Mapping[str, str] | None = None) -> Settings:
    env = os.environ if environ is None else environ
    source = Path(path or env.get(ENV_CONF_PATH) or DEFAULT_RUNTIME_PATH).resolve()
    with source.open("rb") as fh:
        data = tomllib.load(fh)
    _apply_env_overrides(data, env)

    parsed = _RuntimeFile.model_validate(data)
    ps = parsed.prediction_set

    if ps.prompt_version != PROMPT_VERSION:
        raise SettingsError(f"prompt_version={ps.prompt_version!r} nhưng code đang dùng {PROMPT_VERSION!r}")
    taxonomy = load_taxonomy(source.parent / parsed.taxonomy.path)
    if ps.taxonomy_version != taxonomy.version:
        raise SettingsError(f"taxonomy_version={ps.taxonomy_version!r} nhưng file taxonomy là {taxonomy.version!r}")
    if parsed.core.length_retry_max_tokens < parsed.core.max_tokens:
        raise SettingsError("length_retry_max_tokens phải >= max_tokens")
    serve = parsed.serve
    if parsed.core.length_retry_max_tokens >= serve.max_model_len:
        raise SettingsError("length_retry_max_tokens phải nhỏ hơn serve.max_model_len (còn chỗ cho prompt)")
    if serve.max_num_batched_tokens < serve.max_model_len:
        raise SettingsError("serve.max_num_batched_tokens phải >= serve.max_model_len")

    if serve.lora_adapter is not None:
        if serve.lora_adapter_sha256 is None:
            raise SettingsError("serve.lora_adapter cần serve.lora_adapter_sha256 để biết đang phục vụ adapter nào")
        if serve.base_served_model_name == parsed.llm.model:
            raise SettingsError("serve.base_served_model_name phải khác llm.model (llm.model là tên của adapter)")

    def _resolve(p: str) -> Path:
        return Path(p) if Path(p).is_absolute() else AI_ROOT / p

    return Settings(
        source=source,
        prediction_set=PredictionSetInfo(ps.id, ps.model_name, ps.prompt_version, ps.taxonomy_version),
        taxonomy=taxonomy,
        llm=LLMConfig(**parsed.llm.model_dump()),
        core=CoreConfig(prediction_set_id=ps.id, **parsed.core.model_dump()),
        serve=ServeConfig(
            **{
                **serve.model_dump(),
                "model_dir": _resolve(serve.model_dir),
                "lora_adapter": _resolve(serve.lora_adapter) if serve.lora_adapter else None,
            }
        ),
    )
