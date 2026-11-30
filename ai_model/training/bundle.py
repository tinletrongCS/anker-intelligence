"""Build the minimal Colab upload bundle (train + validation only). Runs locally.

    python -m training.bundle            # -> outputs/absa_sft_v1/colab_bundle/ + colab_bundle.zip

Checks the final AI-SFT-01 artifact hashes first. Training labels come exclusively from
``eval.teacher_label.load_training_labels()`` (3,960 teacher_pseudo + 40 human_reviewed). The bundle is built from an
allowlist: required code, the YAML config, taxonomy, train.jsonl (4,000), val.jsonl (500), a train/val-only
manifest and requirements-colab.txt. Test inputs, labels, predictions and test-containing manifests are never
copied, and the result is scanned for any test review_key or test text before it is zipped.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
import zipfile
from datetime import UTC, datetime
from pathlib import Path

import yaml

from eval.sft_dataset import read_preview
from eval.teacher_label import load_training_labels

AI_ROOT = Path(__file__).resolve().parents[1]
CODE_FILES = (
    "src/__init__.py", "src/contracts.py", "src/preprocess.py", "src/prompt.py", "src/taxonomy.py",
    "src/validator.py", "eval/__init__.py", "eval/sft_metrics.py", "training/__init__.py", "training/data.py",
    "training/generate.py", "training/lora.py", "training/select.py", "training/train.py",
    "conf/taxonomy_v2.json", "conf/sft_train_v1.yaml",
)  # fmt: skip
DATA_FILES = ("data/train.jsonl", "data/val.jsonl", "data/bundle_manifest.json")
ALLOWED = set(CODE_FILES) | set(DATA_FILES) | {"requirements-colab.txt", "README_COLAB.md"}
FORBIDDEN_MARKERS = (
    "test_teacher_proxy",
    "human_test_locked",
    "zero_shot_test",
    "e1_test",
    "candidate_preview",
    "split_manifest",
)


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify_dataset(data_dir: Path, cfg: dict) -> dict:
    bad = {
        n: sha256(data_dir / n) for n, want in cfg["dataset"]["expected_sha256"].items() if sha256(data_dir / n) != want
    }
    if bad:
        raise ValueError(f"final AI-SFT-01 artifact hash mismatch: {sorted(bad)}")
    return dict(cfg["dataset"]["expected_sha256"])


def build_records(data_dir: Path, cfg: dict) -> tuple[list[dict], list[dict], set[str], list[str]]:
    rows = {r["review_key"]: r for r in read_preview(data_dir / "candidate_preview.csv")}
    test_keys = {k for k, r in rows.items() if r["split"] == "test"}
    test_texts = [r["review_text_clean"] for r in rows.values() if r["split"] == "test"]

    def rec(label: dict, split: str) -> dict:
        r = rows[label["review_key"]]
        if (
            r["split"] != split
            or label["category_id"] != r["category_id"]
            or label["model_text_sha256"] != r["model_text_sha256"]
        ):
            raise ValueError(f"{label['review_key']}: split/category/text mismatch with candidate_preview.csv")
        return {
            "review_key": r["review_key"], "split": split, "category_id": r["category_id"],
            "model_text_sha256": r["model_text_sha256"], "text": r["review_text_clean"],
            "predictions": label["predictions"] or [], "label_source": label["label_source"],
        }  # fmt: skip

    train = sorted((rec(x, "train") for x in load_training_labels(data_dir)), key=lambda r: r["review_key"])
    val_labels = [json.loads(x) for x in (data_dir / "val_teacher.jsonl").read_text(encoding="utf-8").splitlines() if x]
    val = sorted((rec(x, "val") for x in val_labels), key=lambda r: r["review_key"])
    exp = cfg["dataset"]["expected_counts"]
    sources = {s: sum(1 for r in train if r["label_source"] == s) for s in ("teacher_pseudo", "human_reviewed")}
    if (len(train), len(val), sources["teacher_pseudo"], sources["human_reviewed"]) != (
        exp["train"],
        exp["val"],
        exp["train_teacher_pseudo"],
        exp["train_human_reviewed"],
    ):
        raise ValueError(f"unexpected counts train={len(train)} val={len(val)} sources={sources}")
    if test_keys & {r["review_key"] for r in train + val}:
        raise ValueError("test review in the bundle data")
    return train, val, test_keys, test_texts


def scan_for_test_content(bundle: Path, test_keys: set[str], test_texts: list[str]) -> None:
    long_texts = [t for t in test_texts if len(t) >= 40]
    for f in bundle.rglob("*"):
        if not f.is_file():
            continue
        rel = f.relative_to(bundle).as_posix()
        if rel not in ALLOWED or any(m in rel for m in FORBIDDEN_MARKERS):
            raise ValueError(f"file not allowed in the bundle: {rel}")
        if f.suffix in (".jsonl", ".json"):
            body = f.read_text(encoding="utf-8")
            if any(k in body for k in test_keys) or any(t in body for t in long_texts):
                raise ValueError(f"{rel} contains test content")


def build(out: Path, cfg_path: Path, data_dir: Path) -> dict:
    cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    hashes = verify_dataset(data_dir, cfg)
    train, val, test_keys, test_texts = build_records(data_dir, cfg)
    if out.exists():
        shutil.rmtree(out)
    (out / "data").mkdir(parents=True)
    for rel in CODE_FILES:
        (out / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(AI_ROOT / rel, out / rel)
    for name, records in (("train.jsonl", train), ("val.jsonl", val)):
        (out / "data" / name).write_text(
            "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in records), encoding="utf-8"
        )
    (out / "requirements-colab.txt").write_text("\n".join(cfg["dependencies"]) + "\n", encoding="utf-8")
    (out / "README_COLAB.md").write_text(
        "Upload colab_bundle.zip with 'Upload to Colab', then run scripts/finetune_lora.ipynb cells in order.\n"
        "Contains train/validation only. The base model is downloaded from the Hub inside Colab.\n",
        encoding="utf-8",
    )
    sources = {s: sum(1 for r in train if r["label_source"] == s) for s in ("teacher_pseudo", "human_reviewed")}
    train_val_hashes = ("train_teacher.jsonl", "train_human.jsonl", "val_teacher.jsonl")
    manifest = {
        "built_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "counts": {"train": len(train), "val": len(val), "train_label_source": sources},
        # train/validation provenance only: no test artifact names or hashes
        "dataset_sha256": {k: v for k, v in hashes.items() if k in train_val_hashes},
        "base_model": cfg["base_model"],
        "files": {
            rel: sha256(out / rel) for rel in sorted(ALLOWED - {"data/bundle_manifest.json"}) if (out / rel).exists()
        },
    }
    (out / "data" / "bundle_manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    scan_for_test_content(out, test_keys, test_texts)
    zip_path = out.with_suffix(".zip")
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for f in sorted(out.rglob("*")):
            if f.is_file():
                zf.write(f, f.relative_to(out).as_posix())
    return {"bundle": str(out), "zip": str(zip_path), "zip_sha256": sha256(zip_path), "counts": manifest["counts"]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", default=str(AI_ROOT / "outputs" / "absa_sft_v1" / "colab_bundle"))
    parser.add_argument("--conf", default=str(AI_ROOT / "conf" / "sft_train_v1.yaml"))
    parser.add_argument("--data-dir", default=str(AI_ROOT / "data" / "absa_sft_v1"))
    args = parser.parse_args(argv)
    print(json.dumps(build(Path(args.out), Path(args.conf), Path(args.data_dir)), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
