"""LoRA target selection, freeze checks and adapter helpers for Qwen3.5-2B (language model only)."""

from __future__ import annotations

import json
import re
from pathlib import Path

LANGUAGE_PREFIX = "model.language_model."
VISION_MARKERS = ("model.visual.", ".visual.")


def target_modules(model, target_regex: str) -> list[str]:
    """Full names of the nn.Linear modules LoRA will adapt. Raises if a vision/projector module matches."""
    import torch

    pattern = re.compile(target_regex)
    names = [n for n, m in model.named_modules() if isinstance(m, torch.nn.Linear) and pattern.match(n)]
    bad = [n for n in names if not n.startswith(LANGUAGE_PREFIX) or any(v in n for v in VISION_MARKERS)]
    if bad:
        raise ValueError(f"LoRA target outside the language model: {bad[:3]}")
    return names


def expected_lora_parameters(model, names: list[str], r: int) -> int:
    modules = dict(model.named_modules())
    return sum(r * (modules[n].in_features + modules[n].out_features) for n in names)


def check_trainable(model, expected: int) -> dict:
    """After get_peft_model: only lora_A/lora_B of language-model layers may require grad."""
    trainable = [(n, p.numel()) for n, p in model.named_parameters() if p.requires_grad]
    wrong = [n for n, _ in trainable if "lora_" not in n or ".visual." in n or "language_model" not in n]
    total = sum(c for _, c in trainable)
    if wrong:
        raise ValueError(f"unexpected trainable parameters: {wrong[:5]}")
    if total != expected:
        raise ValueError(f"trainable LoRA parameters {total} != expected {expected}")
    return {"trainable_parameters": total, "trainable_tensors": len(trainable)}


def write_zero_adapter(model, names: list[str], r: int, alpha: int, out_dir: Path, base: str, revision: str) -> Path:
    """PEFT-format adapter with B = 0: numerically a no-op, used to probe vLLM LoRA serving and equivalence."""
    import torch
    from safetensors.torch import save_file

    modules = dict(model.named_modules())
    tensors = {}
    gen = torch.Generator().manual_seed(42)
    for n in names:
        m = modules[n]
        key = f"base_model.model.{n}"
        tensors[f"{key}.lora_A.weight"] = (torch.randn(r, m.in_features, generator=gen) * 0.01).to(torch.bfloat16)
        tensors[f"{key}.lora_B.weight"] = torch.zeros(m.out_features, r, dtype=torch.bfloat16)
    out_dir.mkdir(parents=True, exist_ok=True)
    save_file(tensors, str(out_dir / "adapter_model.safetensors"))
    (out_dir / "adapter_config.json").write_text(
        json.dumps(adapter_config(names, r, alpha, 0.0, base, revision), indent=2)
    )
    return out_dir


def adapter_config(names: list[str], r: int, alpha: int, dropout: float, base: str, revision: str) -> dict:
    suffixes = sorted({n.rsplit(".", 1)[1] for n in names})
    return {
        "peft_type": "LORA",
        "task_type": "CAUSAL_LM",
        "base_model_name_or_path": base,
        "revision": revision,
        "r": r,
        "lora_alpha": alpha,
        "lora_dropout": dropout,
        "target_modules": suffixes,
        "bias": "none",
        "fan_in_fan_out": False,
        "use_rslora": False,
        "use_dora": False,
        "modules_to_save": None,
        "inference_mode": True,
    }


def adapter_sha256(adapter_dir: Path) -> str:
    """Identity of an adapter: sha256 over its adapter_* files (config + weights), name-separated."""
    import hashlib

    digest = hashlib.sha256()
    for f in sorted(Path(adapter_dir).glob("adapter_*")):
        digest.update(f.name.encode() + b"\0" + f.read_bytes())
    return digest.hexdigest()
