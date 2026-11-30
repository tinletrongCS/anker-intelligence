"""E1 checkpoint selection on VALIDATION only, then freeze the selected adapter.

    python -m training.select --run outputs/E1_full

For every saved checkpoint (and the final adapter): greedy HF generation on the 500 validation reviews, canonical
validation, Joint Aspect-Sentiment micro-F1 against the teacher proxy labels. Highest joint F1 wins (ties: earlier
step). The winner is copied to <run>/selected_adapter (read-only) and <run>/selection.json records its sha256; the
E1 test run refuses any adapter whose sha differs. No test file is read here (none exists in the bundle).
"""

from __future__ import annotations

import argparse
import json
import shutil
import stat
import sys
from datetime import UTC, datetime
from pathlib import Path

from eval.sft_metrics import score
from src.taxonomy import load_taxonomy
from training.data import build_examples, read_jsonl
from training.generate import generate, validated_records
from training.lora import adapter_sha256
from training.train import ROOT, load_base, load_cfg


def candidates(run: Path) -> list[tuple[int, Path]]:
    found = []
    for d in sorted((run / "checkpoints").glob("checkpoint-*")):
        if (d / "adapter_model.safetensors").exists():
            found.append((int(d.name.split("-")[1]), d))
    meta = json.loads((run / "run_meta.json").read_text(encoding="utf-8"))
    final = run / "adapter"
    if not any(step == meta["optimizer_steps"] for step, _ in found):
        found.append((meta["optimizer_steps"], final))
    return sorted(found)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run", required=True)
    parser.add_argument("--conf", default=str(ROOT / "conf" / "sft_train_v1.yaml"))
    parser.add_argument("--data-dir", default=str(ROOT / "data"))
    args = parser.parse_args(argv)

    from peft import PeftModel
    from transformers import AutoTokenizer

    cfg = load_cfg(Path(args.conf))
    run = Path(args.run)
    if (run / "selection.json").exists():
        raise FileExistsError("selection.json exists: the selected adapter is frozen")
    taxonomy = load_taxonomy()
    val = read_jsonl(Path(args.data_dir) / "val.jsonl")
    if any(r["split"] != "val" for r in val):
        raise ValueError("selection data must be validation only")
    gold = {r["review_key"]: r["predictions"] or [] for r in val}
    keys = sorted(gold)
    examples = build_examples(val, taxonomy, cfg["dataset"]["max_chars"])
    b, s = cfg["base_model"], cfg["selection"]
    tokenizer = AutoTokenizer.from_pretrained(b["repo_id"], revision=b["revision"])
    base = load_base(cfg)
    results = []
    for step, ckpt in candidates(run):
        model = PeftModel.from_pretrained(base, str(ckpt))
        outputs = generate(model, tokenizer, examples, s["max_new_tokens"], s["batch_size"])
        records = validated_records(examples, val, outputs, taxonomy)
        (run / f"val_predictions_step{step}.jsonl").write_text(
            "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in records), encoding="utf-8"
        )
        m = score(gold, {r["review_key"]: r for r in records}, keys)
        results.append({"step": step, "path": str(ckpt), "adapter_sha256": adapter_sha256(ckpt), **m})
        print(
            json.dumps({"step": step, "joint_f1": m["joint_f1"], "aspect_f1": m["aspect_f1"], "ok_rate": m["ok_rate"]})
        )
        base = model.unload()
    best = max(results, key=lambda r: (r[s["metric"]] or -1, -r["step"]))
    selected = run / "selected_adapter"
    shutil.copytree(
        best["path"],
        selected,
        ignore=shutil.ignore_patterns("optimizer*", "scheduler*", "rng_state*", "trainer_state*", "training_args*"),
    )
    for f in selected.iterdir():
        f.chmod(stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)
    sha = adapter_sha256(selected)
    if sha != best["adapter_sha256"]:
        raise RuntimeError("selected adapter copy differs from the evaluated checkpoint")
    selection = {
        "metric": s["metric"],
        "selected_step": best["step"],
        "adapter_sha256": sha,
        "frozen_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "checkpoints": results,
        "base_model": b,
        "note": "validation teacher-proxy only; HF greedy generation without guided JSON (selection proxy). "
        "Final E1 evaluation uses the shared vLLM runner identical to E0.",
    }
    (run / "selection.json").write_text(json.dumps(selection, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"selected_step": best["step"], "adapter_sha256": sha}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
