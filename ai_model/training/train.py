"""LoRA SFT of the official Qwen3.5-2B (E1). Runs inside the Colab bundle (or any CUDA machine).

    python -m training.train --mode smoke --out outputs/E1_smoke     # 30 optimizer steps + gate checks
    python -m training.train --mode full  --out outputs/E1_full      # 2 epochs, fresh adapter, checkpoints

Smoke gate (smoke_report.json, exit code 1 on failure): real forward/backward, finite loss and LoRA grads,
token-level completion masking, exact trainable-parameter count with base/vision frozen, peak GPU memory,
adapter save + reload on a fresh base, real generation validated by the canonical validator.
Decreasing training loss is logged but is never treated as evidence of ABSA quality.
"""

from __future__ import annotations

import os

# Before torch is imported: fewer fragmentation failures for the large, short-lived fp32 logits tensors.
os.environ.setdefault("PYTORCH_CUDA_ALLOC_CONF", "expandable_segments:True")

import argparse
import hashlib
import json
import math
import platform
import sys
import time
from pathlib import Path

import yaml

from src.taxonomy import load_taxonomy
from training.data import IGNORE_INDEX, Collator, build_examples, encode_all, read_jsonl
from training.generate import generate, validated_records
from training.lora import adapter_sha256, check_trainable, expected_lora_parameters, target_modules

ROOT = Path(__file__).resolve().parents[1]


def load_cfg(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def verify_bundle_data(data_dir: Path, cfg: dict) -> dict:
    """train.jsonl / val.jsonl must match the bundle manifest (hashes + counts)."""
    manifest = json.loads((data_dir / "bundle_manifest.json").read_text(encoding="utf-8"))
    for name in ("train.jsonl", "val.jsonl"):
        digest = hashlib.sha256((data_dir / name).read_bytes()).hexdigest()
        if digest != manifest["files"][f"data/{name}"]:
            raise ValueError(f"{name} hash mismatch with bundle_manifest.json")
    counts = cfg["dataset"]["expected_counts"]
    if manifest["counts"]["train"] != counts["train"] or manifest["counts"]["val"] != counts["val"]:
        raise ValueError(f"bundle counts {manifest['counts']} != expected {counts}")
    return manifest


def versions() -> dict:
    import importlib.metadata as md

    out = {"python": platform.python_version()}
    for pkg in ("torch", "transformers", "peft", "accelerate", "safetensors"):
        try:
            out[pkg] = md.version(pkg)
        except md.PackageNotFoundError:
            out[pkg] = None
    import torch

    out["cuda"] = torch.version.cuda
    out["gpu"] = torch.cuda.get_device_name(0) if torch.cuda.is_available() else None
    return out


def load_base(cfg: dict):
    import torch
    from transformers import AutoModelForImageTextToText

    b = cfg["base_model"]
    model = AutoModelForImageTextToText.from_pretrained(
        b["repo_id"],
        revision=b["revision"],
        dtype=getattr(torch, b["dtype"]),
        attn_implementation=b["attn_implementation"],
    )
    model.config.use_cache = False
    for p in model.parameters():
        p.requires_grad = False
    return model.to("cuda")


def mask_check(encoded, n: int = 8) -> dict:
    """Token-level: prompt labels are -100; completion + <|im_end|> labels equal the input ids."""
    for e in encoded[:n]:
        p = e.prompt_len
        if any(lbl != IGNORE_INDEX for lbl in e.labels[:p]):
            raise AssertionError(f"{e.review_key}: prompt token supervised")
        if e.labels[p:] != e.input_ids[p:] or e.completion_len < 2:
            raise AssertionError(f"{e.review_key}: completion labels differ from input ids")
    return {"checked_examples": min(n, len(encoded)), "passed": True}


def main(argv: list[str] | None = None) -> int:  # noqa: C901 - linear training script
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=["smoke", "full"], required=True)
    parser.add_argument("--conf", default=str(ROOT / "conf" / "sft_train_v1.yaml"))
    parser.add_argument("--data-dir", default=str(ROOT / "data"))
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)

    import torch
    from peft import LoraConfig, PeftModel, get_peft_model
    from transformers import AutoTokenizer, Trainer, TrainerCallback, TrainingArguments, set_seed

    cfg = load_cfg(Path(args.conf))
    t, lc = cfg["training"], cfg["lora"]
    out = Path(args.out)
    if out.exists() and any(out.iterdir()):
        raise FileExistsError(f"{out} is not empty; every run starts from a fresh adapter in a new directory")
    out.mkdir(parents=True, exist_ok=True)
    set_seed(t["seed"])
    data_dir = Path(args.data_dir)
    bundle = verify_bundle_data(data_dir, cfg)
    taxonomy = load_taxonomy()
    train_records, val_records = read_jsonl(data_dir / "train.jsonl"), read_jsonl(data_dir / "val.jsonl")
    if any(r["split"] != "train" for r in train_records) or any(r["split"] != "val" for r in val_records):
        raise ValueError("bundle data contains a record from another split")

    b = cfg["base_model"]
    tokenizer = AutoTokenizer.from_pretrained(b["repo_id"], revision=b["revision"])
    train_ex = build_examples(train_records, taxonomy, cfg["dataset"]["max_chars"])
    val_ex = build_examples(val_records, taxonomy, cfg["dataset"]["max_chars"])
    train_enc, train_lengths = encode_all(tokenizer, train_ex, t["max_seq_len"])
    val_enc, val_lengths = encode_all(tokenizer, val_ex, t["max_seq_len"])
    masking = mask_check(train_enc)

    model = load_base(cfg)
    names = target_modules(model, lc["target_regex"])
    if len(names) != lc["expected_target_modules"]:
        raise ValueError(f"{len(names)} LoRA targets != expected {lc['expected_target_modules']}")
    expected = expected_lora_parameters(model, names, lc["r"])
    model = get_peft_model(
        model,
        LoraConfig(r=lc["r"], lora_alpha=lc["alpha"], lora_dropout=lc["dropout"], target_modules=names, bias="none"),
    )
    trainable = check_trainable(model, expected)
    if t["gradient_checkpointing"]:
        model.gradient_checkpointing_enable(gradient_checkpointing_kwargs={"use_reentrant": False})
        model.enable_input_require_grads()

    grad_state = {"steps": 0, "non_finite": 0}

    class Monitor(TrainerCallback):
        def on_pre_optimizer_step(self, args_, state, control, **kw):
            grads = [p.grad for n, p in kw["model"].named_parameters() if p.requires_grad and p.grad is not None]
            grad_state["steps"] += 1
            if not grads or any(not torch.isfinite(g).all() for g in grads):
                grad_state["non_finite"] += 1

        def on_log(self, args_, state, control, logs=None, **kw):
            if logs is not None and torch.cuda.is_available():
                logs["gpu_peak_allocated_gib"] = round(torch.cuda.max_memory_allocated() / 2**30, 3)

    smoke = args.mode == "smoke"
    targs = TrainingArguments(
        output_dir=str(out / "checkpoints"),
        per_device_train_batch_size=t["per_device_batch_size"],
        per_device_eval_batch_size=t["eval_batch_size"],
        gradient_accumulation_steps=t["gradient_accumulation_steps"],
        learning_rate=t["learning_rate"],
        num_train_epochs=t["epochs"],
        max_steps=cfg["smoke"]["max_steps"] if smoke else -1,
        lr_scheduler_type=t["lr_scheduler"],
        warmup_steps=t["warmup_ratio"],  # transformers 5: a float in [0, 1) is a ratio of total steps
        weight_decay=t["weight_decay"],
        max_grad_norm=t["max_grad_norm"],
        bf16=True,
        logging_steps=t["logging_steps"],
        eval_strategy="no" if smoke else "steps",
        eval_steps=None if smoke else t["eval_loss_steps"],
        save_strategy="no" if smoke else "steps",
        save_steps=t["save_steps"],
        save_only_model=True,
        seed=t["seed"],
        data_seed=t["seed"],
        report_to="none",
        remove_unused_columns=False,
        dataloader_num_workers=2,
    )
    trainer = Trainer(
        model=model,
        args=targs,
        train_dataset=train_enc,
        eval_dataset=None if smoke else val_enc,
        data_collator=Collator(tokenizer.pad_token_id),
        callbacks=[Monitor()],
    )
    torch.cuda.reset_peak_memory_stats()
    started = time.time()
    result = trainer.train()
    wall = time.time() - started
    adapter_dir = out / "adapter"
    model.save_pretrained(str(adapter_dir))  # adapter only
    losses = [h["loss"] for h in trainer.state.log_history if "loss" in h]
    meta = {
        "mode": args.mode,
        "config": cfg,
        "bundle_manifest_sha256": hashlib.sha256((data_dir / "bundle_manifest.json").read_bytes()).hexdigest(),
        "dataset_hashes": bundle["dataset_sha256"],
        "versions": versions(),
        "lora_targets": len(names),
        **trainable,
        "masking": masking,
        "lengths": {"train": train_lengths, "val": val_lengths},
        "optimizer_steps": trainer.state.global_step,
        "train_runtime_s": round(wall, 1),
        "train_metrics": result.metrics,
        "gpu_peak_allocated_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3),
        "grad_checks": grad_state,
        "log_history": trainer.state.log_history,
        "adapter_sha256": adapter_sha256(adapter_dir),
    }
    (out / "run_meta.json").write_text(json.dumps(meta, indent=2, default=str) + "\n", encoding="utf-8")
    if not smoke:
        print(
            json.dumps(
                {
                    k: meta[k]
                    for k in ("optimizer_steps", "trainable_parameters", "gpu_peak_allocated_gib", "adapter_sha256")
                }
            )
        )
        return 0

    # ---- smoke gate: reload the saved adapter on a fresh base and generate real ABSA JSON ----
    del trainer, model
    torch.cuda.empty_cache()
    reloaded = PeftModel.from_pretrained(load_base(cfg), str(adapter_dir))
    n = cfg["smoke"]["generate_examples"]
    gen_records = train_records[:n]
    outputs = generate(reloaded, tokenizer, train_ex[:n], cfg["selection"]["max_new_tokens"], n)
    validated = validated_records(train_ex[:n], gen_records, outputs, taxonomy)
    ok = sum(1 for r in validated if r["status"] == "ok")
    gate = {
        "optimizer_steps_30": trainer_steps_ok(meta["optimizer_steps"], cfg["smoke"]["max_steps"]),
        "finite_loss": bool(losses) and all(math.isfinite(x) for x in losses),
        "finite_grads": grad_state["steps"] > 0 and grad_state["non_finite"] == 0,
        "completion_masking": masking["passed"],
        "trainable_parameters_exact": meta["trainable_parameters"] == expected,
        "adapter_saved": (adapter_dir / "adapter_model.safetensors").exists(),
        "adapter_reloaded": True,
        "valid_generations": ok >= cfg["smoke"]["min_valid_generations"],
    }
    report = {
        "gate": gate,
        "passed": all(gate.values()),
        "losses": losses,
        "generations": [
            {"review_key": r["review_key"], "status": r["status"], "raw": r["calls"][0]["raw_content"]}
            for r in validated
        ],
        "valid_generations": f"{ok}/{n}",
        "gpu_peak_allocated_gib": meta["gpu_peak_allocated_gib"],
        "trainable_parameters": meta["trainable_parameters"],
        "note": "training loss is an engineering signal only, not evidence of ABSA quality",
    }
    (out / "smoke_report.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(
        json.dumps({k: report[k] for k in ("gate", "passed", "valid_generations", "gpu_peak_allocated_gib")}, indent=2)
    )
    return 0 if report["passed"] else 1


def trainer_steps_ok(steps: int, expected: int) -> bool:
    return steps == expected


if __name__ == "__main__":
    sys.exit(main())
