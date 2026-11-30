"""ABSA metrics for E0/E1 (and checkpoint selection) + paired bootstrap of E1 - E0.

A prediction record is the runner format (``eval/zero_shot.py``): ``status`` (ok / invalid_output / model_error /
runtime_error / exception) and ``predictions`` (list or None). Failed requests are never excluded: they count as
"no prediction" for P/R/F1 (false negatives) and are reported separately as failure rates.
Gold is a list of {aspect_id, sentiment, evidence_text} per review (teacher proxy or adjudicated labels).

    python -m eval.sft_metrics compare --set human_test --e0 data/absa_sft_v1/zero_shot_test_frozen.jsonl \\
        --e1 data/absa_sft_v1/e1_test_frozen.jsonl --out outputs/absa_sft_v1/compare_human_test.json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from pydantic import ValidationError

from src.contracts import ModelOutput

FAILURE_STATUSES = ("model_error", "runtime_error", "exception")
COUNT_KEYS = (
    "a_tp", "a_fp", "a_fn", "j_tp", "j_fp", "j_fn", "n_tp", "n_fp", "n_fn",
    "multi_tp", "multi_gold", "empty_gold", "empty_hit", "exact", "reviews",
    "ok", "invalid", "failed", "json_valid", "preds", "grounded",
)  # fmt: skip


def _sets(preds: list[dict] | None) -> tuple[set, set, set]:
    preds = preds or []
    return (
        {p["aspect_id"] for p in preds},
        {(p["aspect_id"], p["sentiment"]) for p in preds},
        {p["aspect_id"] for p in preds if p["sentiment"] == "negative"},
    )


def _json_valid(record: dict) -> bool:
    calls = record.get("calls") or []
    if not calls or calls[-1].get("raw_content") is None:
        return False
    try:
        ModelOutput.model_validate_json(calls[-1]["raw_content"])
        return True
    except ValidationError:
        return False


def review_counts(gold: list[dict] | None, record: dict | None) -> dict:
    ga, gj, gn = _sets(gold)
    status = (record or {}).get("status", "runtime_error")
    ok = status == "ok"
    pa, pj, pn = _sets(record.get("predictions") if ok else None)
    c = dict.fromkeys(COUNT_KEYS, 0)
    c.update(
        a_tp=len(ga & pa), a_fp=len(pa - ga), a_fn=len(ga - pa),
        j_tp=len(gj & pj), j_fp=len(pj - gj), j_fn=len(gj - pj),
        n_tp=len(gn & pn), n_fp=len(pn - gn), n_fn=len(gn - pn),
        multi_tp=len(ga & pa) if len(ga) >= 2 else 0, multi_gold=len(ga) if len(ga) >= 2 else 0,
        empty_gold=int(not gj), empty_hit=int(not gj and ok and not pj),
        exact=int(ok and pj == gj), reviews=1,
        ok=int(ok), invalid=int(status == "invalid_output"), failed=int(status in FAILURE_STATUSES),
        json_valid=int(_json_valid(record or {})),
    )  # fmt: skip
    if ok:
        preds = record.get("predictions") or []
        c["preds"] = len(preds)
        c["grounded"] = sum(1 for p in preds if p.get("evidence_grounded"))
    return c


def _div(a: float, b: float) -> float | None:
    return a / b if b else None


def _f1(tp: float, fp: float, fn: float) -> tuple[float | None, float | None, float | None]:
    p, r = _div(tp, tp + fp), _div(tp, tp + fn)
    f = 2 * p * r / (p + r) if p is not None and r is not None and p + r else (0.0 if tp + fp + fn else None)
    return p, r, f


def metrics_from_counts(c: dict) -> dict:
    ap, ar, af = _f1(c["a_tp"], c["a_fp"], c["a_fn"])
    jp, jr, jf = _f1(c["j_tp"], c["j_fp"], c["j_fn"])
    np_, nr, _ = _f1(c["n_tp"], c["n_fp"], c["n_fn"])
    return {
        "reviews": c["reviews"],
        "aspect_precision": ap, "aspect_recall": ar, "aspect_f1": af,
        "joint_precision": jp, "joint_recall": jr, "joint_f1": jf,
        "negative_precision": np_, "negative_recall": nr,
        "multi_aspect_recall": _div(c["multi_tp"], c["multi_gold"]),
        "empty_accuracy": _div(c["empty_hit"], c["empty_gold"]),
        "exact_match": _div(c["exact"], c["reviews"]),
        "json_validity": _div(c["json_valid"], c["reviews"]),
        "ok_rate": _div(c["ok"], c["reviews"]),
        "invalid_output_rate": _div(c["invalid"], c["reviews"]),
        "runtime_error_rate": _div(c["failed"], c["reviews"]),
        "evidence_grounding": _div(c["grounded"], c["preds"]),
        "gold_empty_reviews": c["empty_gold"],
        "multi_aspect_gold_aspects": c["multi_gold"],
    }  # fmt: skip


def per_review(gold: dict[str, list], preds: dict[str, dict], keys: list[str]) -> list[dict]:
    missing = [k for k in keys if k not in gold]
    if missing:
        raise ValueError(f"{len(missing)} keys without gold labels")
    return [review_counts(gold[k], preds.get(k)) for k in keys]


def score(gold: dict[str, list], preds: dict[str, dict], keys: list[str]) -> dict:
    rows = per_review(gold, preds, keys)
    total = {k: sum(r[k] for r in rows) for k in COUNT_KEYS}
    return metrics_from_counts(total)


def paired_bootstrap(
    gold: dict[str, list], e0: dict[str, dict], e1: dict[str, dict], keys: list[str],
    metrics: tuple[str, ...] = ("aspect_f1", "joint_f1", "negative_precision", "negative_recall", "exact_match"),
    n: int = 10_000, seed: int = 42,
) -> dict:  # fmt: skip
    """Resample reviews with replacement (same indices for E0 and E1); CI of E1 - E0 per metric."""
    import numpy as np

    r0, r1 = per_review(gold, e0, keys), per_review(gold, e1, keys)
    a0 = np.array([[r[k] for k in COUNT_KEYS] for r in r0], dtype=float)
    a1 = np.array([[r[k] for k in COUNT_KEYS] for r in r1], dtype=float)
    rng = np.random.default_rng(seed)
    idx = rng.integers(0, len(keys), size=(n, len(keys)))
    s0, s1 = a0[idx].sum(axis=1), a1[idx].sum(axis=1)
    out = {}
    for m in metrics:
        diffs = []
        for i in range(n):
            v0 = metrics_from_counts(dict(zip(COUNT_KEYS, s0[i], strict=True)))[m]
            v1 = metrics_from_counts(dict(zip(COUNT_KEYS, s1[i], strict=True)))[m]
            if v0 is not None and v1 is not None:
                diffs.append(v1 - v0)
        point0, point1 = score(gold, e0, keys)[m], score(gold, e1, keys)[m]
        lo, hi = np.percentile(diffs, [2.5, 97.5]).tolist() if diffs else (None, None)
        out[m] = {
            "e0": point0, "e1": point1,
            "diff": None if point0 is None or point1 is None else point1 - point0,
            "ci95": [lo, hi], "resamples_used": len(diffs),
            "verdict": None if lo is None else ("improved" if lo > 0 else "worse" if hi < 0 else "inconclusive"),
        }  # fmt: skip
    return {"n_resamples": n, "seed": seed, "reviews": len(keys), "metrics": out}


def _jsonl(path: Path) -> dict[str, dict]:
    return {r["review_key"]: r for r in (json.loads(x) for x in path.read_text(encoding="utf-8").splitlines() if x)}


GOLD_FILES = {
    "human_test": "human_test_locked.jsonl",
    "val_proxy": "val_teacher.jsonl",
    "test_proxy": "test_teacher_proxy.jsonl",
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["score", "compare"])
    parser.add_argument("--set", required=True, choices=sorted(GOLD_FILES))
    parser.add_argument("--data-dir", default="data/absa_sft_v1")
    parser.add_argument("--e0", required=True)
    parser.add_argument("--e1")
    parser.add_argument("--out")
    args = parser.parse_args(argv)
    gold_records = _jsonl(Path(args.data_dir) / GOLD_FILES[args.set])
    gold = {k: r["predictions"] or [] for k, r in gold_records.items()}
    keys = sorted(gold)
    e0 = _jsonl(Path(args.e0))
    result: dict = {"set": args.set, "gold_file": GOLD_FILES[args.set], "E0": score(gold, e0, keys)}
    if args.command == "compare":
        if not args.e1:
            parser.error("compare needs --e1")
        e1 = _jsonl(Path(args.e1))
        result["E1"] = score(gold, e1, keys)
        result["paired_bootstrap"] = paired_bootstrap(gold, e0, e1, keys)
    text = json.dumps(result, indent=2)
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
