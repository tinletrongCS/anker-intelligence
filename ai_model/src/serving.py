"""Dựng tham số `vllm serve` từ conf/runtime.toml và kiểm tra weights trước khi serve.

Không import vllm. scripts/serve_vllm.sh gọi:  python -m src.serving --print0
"""

# src/serving.py
import argparse
import hashlib
import json
import sys
from pathlib import Path
from urllib.parse import urlparse

from .settings import Settings, SettingsError, load_settings

MANIFEST_NAME = "MANIFEST.json"
LOCAL_HOSTS = {"127.0.0.1", "localhost", "::1", "0.0.0.0"}


class WeightsError(RuntimeError):
    """Weights thiếu, sai revision hoặc chưa được verify checksum."""


def check_weights(settings: Settings) -> dict:
    """Weights phải có MANIFEST.json đã verify, đúng model + revision trong conf, và kích thước file khớp."""
    model_dir = settings.serve.model_dir
    manifest_path = model_dir / MANIFEST_NAME
    if not manifest_path.is_file():
        raise WeightsError(f"thiếu {manifest_path}; chạy python -m scripts.download_weights")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    ps = settings.prediction_set
    if (manifest.get("model_id"), manifest.get("revision")) != (ps.model_id, ps.revision):
        raise WeightsError(
            f"manifest là {manifest.get('model_id')}@{manifest.get('revision')}, conf yêu cầu {ps.model_name}"
        )
    if not manifest.get("all_verified"):
        raise WeightsError("manifest chưa verify đủ checksum; chạy python -m scripts.download_weights --verify-only")
    for entry in manifest.get("files", []):
        path = model_dir / entry["path"]
        if not path.is_file() or path.stat().st_size != entry["size"]:
            raise WeightsError(f"{entry['path']} thiếu hoặc sai kích thước so với manifest")
    check_lora_adapter(settings)
    return manifest


def check_lora_adapter(settings: Settings) -> None:
    """Adapter production (nếu có) phải đúng sha256 ghi trong conf."""
    if settings.serve.lora_adapter is None:
        return
    sha = adapter_sha256(settings.serve.lora_adapter)
    if sha != settings.serve.lora_adapter_sha256:
        raise WeightsError(f"adapter {settings.serve.lora_adapter} có sha256 {sha[:12]}…, conf yêu cầu "
                           f"{settings.serve.lora_adapter_sha256[:12]}…")  # fmt: skip


def adapter_sha256(adapter_dir: Path) -> str:
    """Định danh adapter: sha256 trên các file adapter_* (config + weights), giống training/lora.py."""
    files = sorted(Path(adapter_dir).glob("adapter_*"))
    if not files:
        raise WeightsError(f"không có file adapter_* trong {adapter_dir}")
    digest = hashlib.sha256()
    for f in files:
        digest.update(f.name.encode() + b"\0" + f.read_bytes())
    return digest.hexdigest()


def vllm_serve_args(settings: Settings) -> list[str]:
    serve = settings.serve
    url = urlparse(settings.llm.base_url)
    if url.hostname in LOCAL_HOSTS and url.port not in (None, serve.port):
        raise SettingsError(f"llm.base_url dùng cổng {url.port} nhưng serve.port = {serve.port}")
    lora = serve.lora_adapter
    args = [
        str(serve.model_dir),
        "--served-model-name",
        serve.base_served_model_name if lora else settings.llm.model,
        "--host",
        serve.host,
        "--port",
        str(serve.port),
        "--dtype",
        serve.dtype,
        "--max-model-len",
        str(serve.max_model_len),
        "--max-num-batched-tokens",
        str(serve.max_num_batched_tokens),
        "--max-num-seqs",
        str(serve.max_num_seqs),
        "--gpu-memory-utilization",
        str(serve.gpu_memory_utilization),
        "--enforce-eager" if serve.enforce_eager else "--no-enforce-eager",
        "--language-model-only",
        "--default-chat-template-kwargs",
        json.dumps({"enable_thinking": serve.enable_thinking}),
        "--tensor-parallel-size",
        "1",
        "--cpu-offload-gb",
        "0",
    ]
    if serve.kv_cache_memory_gib is not None:
        args += ["--kv-cache-memory", str(int(serve.kv_cache_memory_gib * 2**30))]
    if serve.quantization != "none":
        args += ["--quantization", serve.quantization]
    if lora:  # adapter được phục vụ dưới đúng tên client đang gọi (llm.model)
        args += ["--enable-lora", "--max-loras", "1", "--max-lora-rank", str(serve.lora_max_rank),
                 "--lora-modules", f"{settings.llm.model}={lora}"]  # fmt: skip
    return args


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--print0", action="store_true", help="in tham số cách nhau bằng NUL (cho bash mapfile)")
    parser.add_argument("--skip-weights-check", action="store_true", help="chỉ dùng cho test")
    args = parser.parse_args(argv)
    try:
        settings = load_settings()
        if not args.skip_weights_check:
            check_weights(settings)
        serve_args = vllm_serve_args(settings)
    except (SettingsError, WeightsError, ValueError) as exc:
        print(f"serve config error: {exc}", file=sys.stderr)
        return 2
    if args.print0:
        sys.stdout.write("\0".join(serve_args) + "\0")
    else:
        print(json.dumps(serve_args))
    return 0


if __name__ == "__main__":
    sys.exit(main())
