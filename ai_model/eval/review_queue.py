"""AI-SFT-01 owner review queue: one CSV of at most 100 rows, plus a validated import of the owner's edits.

Rows:
- 60 ``test_audit``: the sealed-test IDs frozen in split_manifest.json at split time, before any model output.
- 40 ``train_uncertain``: train rows ranked by transparent signals (teacher vs E0 disagreement, empty vs
  non-empty, rare aspect, safety, negation, mixed, multi-aspect, teacher rejection), at most 10 per category.

Import rules: the review-key set must equal the exported set; category and text come from the dataset, never from
the CSV; ``accept`` takes the teacher label from the teacher export (not the CSV column); ``correct`` must pass
the same deterministic validation as teacher labels (schema, category, sentiment, unique aspect, exact evidence).
Test corrections go ONLY to human_test_locked.jsonl (read-only); train corrections go to train_human.jsonl.
Nothing is written if any row fails.

    python -m eval.review_queue candidates    # train keys for the E0 disagreement signal
    python -m eval.review_queue export
    python -m eval.review_queue import --csv data/absa_sft_v1/review_queue.csv
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import stat
import sys
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

from eval.sft_dataset import CATEGORIES, CUE_PATTERNS, DEFAULT_CONF, order_key
from eval.teacher_label import ACCEPTED, Context, validate_response

QUEUE_COLUMNS = [
    "review_bucket",
    "split",
    "review_key",
    "parent_asin",
    "category_id",
    "review_text_clean",
    "teacher_predictions_json",
    "student_zeroshot_predictions_json",
    "uncertainty_reason",
    "reviewer_predictions_json",
    "review_decision",
    "reviewer_notes",
]
DECISIONS = ("", "accept", "correct")
QUEUE_MANIFEST = "review_queue_manifest.json"
CANDIDATES_FILE = "review_queue_e0_candidates.txt"


def _read_jsonl(path: Path) -> dict[str, dict]:
    if not path.exists():
        return {}
    return {
        r["review_key"]: r for r in (json.loads(x) for x in path.read_text(encoding="utf-8").splitlines() if x.strip())
    }


def _read_jsonl_by(path: Path, field: str) -> dict[str, dict]:
    if not path.exists():
        return {}
    return {r[field]: r for r in (json.loads(x) for x in path.read_text(encoding="utf-8").splitlines() if x.strip())}


def _preds_json(preds: list[dict] | None) -> str:
    if preds is None:
        return ""
    return json.dumps(
        {"predictions": [{k: p[k] for k in ("aspect_id", "sentiment", "evidence_text")} for p in preds]},
        ensure_ascii=False,
    )


def _aspects(preds: list[dict] | None) -> set[str]:
    return {p["aspect_id"] for p in preds or []}


def uncertainty(
    teacher: dict | None, e0: dict | None, text: str, aspect_counts: Counter, rare_threshold: int
) -> tuple[float, list[str]]:
    """Transparent score: every signal adds a fixed weight and a reason string."""
    score, reasons = 0.0, []
    if teacher is None:
        return 0.0, ["teacher_label_missing"]
    t_preds = teacher.get("predictions") if teacher["label_status"] in ACCEPTED else None
    if teacher["label_status"] not in ACCEPTED:
        score += 3
        reasons.append(f"teacher_{teacher['label_status']}:{(teacher.get('reject_reason') or '').split(':')[0]}")
    if e0 is not None:
        e_preds = e0.get("predictions") if e0.get("status") == "ok" else None
        if e_preds is None:
            score += 1
            reasons.append(f"e0_{e0.get('status')}")
        elif t_preds is not None:
            a, b = _aspects(t_preds), _aspects(e_preds)
            if a != b:
                jac = len(a & b) / len(a | b)
                score += 3 * (1 - jac)
                reasons.append(f"aspect_disagreement(teacher={sorted(a)},e0={sorted(b)})")
            if bool(a) != bool(b):
                score += 2
                reasons.append("empty_vs_nonempty")
    if t_preds:
        rare = sorted(a for a in _aspects(t_preds) if aspect_counts[a] < rare_threshold)
        if rare:
            score += 2
            reasons.append(f"rare_aspect({','.join(rare)})")
        if any(p["sentiment"] == "mixed" for p in t_preds):
            score += 1.5
            reasons.append("mixed_sentiment")
        if len(t_preds) >= 3:
            score += 1
            reasons.append(f"multi_aspect({len(t_preds)})")
    if "safety_hazard" in _aspects(t_preds) or CUE_PATTERNS["safety"].search(text):
        score += 2
        reasons.append("safety")
    if CUE_PATTERNS["negation"].search(text):
        score += 1
        reasons.append("negation")
    return score, reasons


def rank_train(
    ctx: Context, e0_train: dict[str, dict], n: int, per_category_max: int
) -> list[tuple[str, float, list[str]]]:
    cfg = ctx.cfg
    teacher = _read_jsonl(ctx.data_dir / "train_teacher.jsonl")
    counts: Counter = Counter(
        a for r in teacher.values() if r["label_status"] in ACCEPTED for a in _aspects(r["predictions"])
    )
    # Subagents sometimes report a defect in their own output instead of fixing it (one Write per batch).
    # The label is kept as is (never repaired); the row is pushed up the owner review queue instead.
    defects_path = ctx.store.root / "self_reported_defects.jsonl"
    self_reported = set(_read_jsonl_by(defects_path, "custom_id"))
    scored = []
    for key, row in ctx.rows.items():
        if row["split"] != "train":
            continue
        score, reasons = uncertainty(
            teacher.get(key),
            e0_train.get(key),
            row["review_text_clean"],
            counts,
            cfg["review_queue"]["rare_aspect_threshold"],
        )
        if ctx.cid(key) in self_reported:
            score += 4
            reasons.append("teacher_self_reported_defect")
        if score > 0:
            scored.append((key, score, reasons))
    seed = cfg["dataset"]["seed"]
    scored.sort(key=lambda x: (-x[1], order_key(seed, "queue", x[0])))
    picked, per_cat = [], Counter()
    for key, score, reasons in scored:
        cat = ctx.rows[key]["category_id"]
        if per_cat[cat] >= per_category_max:
            continue
        picked.append((key, score, reasons))
        per_cat[cat] += 1
        if len(picked) == n:
            break
    return picked


def candidates(ctx: Context) -> dict:
    """Teacher-only ranking -> top pool of train keys to run through E0 (phase train)."""
    pool = ctx.cfg["review_queue"]["e0_candidate_pool"]
    ranked = rank_train(ctx, {}, pool, pool)
    path = ctx.data_dir / CANDIDATES_FILE
    path.write_text("".join(k + "\n" for k, _, _ in ranked), encoding="utf-8")
    return {"file": str(path), "keys": len(ranked)}


REVIEW_GUIDE_RULES = """## How to review a row

1. Read `review_text_clean` first, before looking at any model prediction.
2. Decide which allowed aspects the review explicitly talks about (allowed aspects per category are listed below).
3. Compare with `teacher_predictions_json`:
   - all correct: set `review_decision` to `accept` and leave `reviewer_predictions_json` empty;
   - anything wrong or missing: set `review_decision` to `correct` and write the full corrected label in
     `reviewer_predictions_json`, e.g.
     `{"predictions": [{"aspect_id": "charging_speed", "sentiment": "positive", "evidence_text": "charges fast"}]}`;
   - not reviewed: leave `review_decision` empty.
4. `student_zeroshot_predictions_json` is shown only for comparison; never copy it without checking.

## Label rules

- One prediction per aspect. `sentiment` is one of `positive`, `negative`, `neutral`, `mixed`.
- `neutral`: the aspect is mentioned without a clear opinion. `mixed`: both a positive and a negative opinion about
  the same aspect, and the evidence span must contain both.
- `evidence_text`: the shortest contiguous span copied character for character from the review.
- Multi-aspect reviews: list every aspect that is explicitly mentioned ("X, but Y" usually has two).
- Empty: if no allowed aspect is mentioned (generic praise such as "great product"), the label is `{"predictions": []}`.
- Boundaries: fire, smoke, sparks, melting, swelling or device damage = `safety_hazard` (merely warm/hot =
  `thermal_behavior`); physical looseness in a port = `connector_fit`, device/standard rejection = `compatibility`,
  failing or fraying = `durability`; recharge time of a power bank = `recharge_time`, speed of charging a phone =
  `charging_speed`; delivery speed alone is not `customer_support` (warranty, replacement, refund, seller contact are).
- Judge only from the text. The rating is not shown and must not be guessed.

## Sealed test rows

`test_audit` rows become locked human test labels. They are used only for the final E0/E1 comparison, never for
prompt changes, training, checkpoint selection or teacher calibration.

## Opening the file

Use LibreOffice Calc or VS Code. Excel may turn long hex keys or quotes into something else; if a key changes, the
import fails loudly instead of matching the wrong review.
"""


def review_guide(ctx: Context) -> str:
    parts = ["# REVIEW_GUIDE — AI-SFT-01 review_queue.csv\n", REVIEW_GUIDE_RULES, "\n## Allowed aspects by category\n"]
    for cat in CATEGORIES:
        parts.append(f"\n### {cat}\n")
        for a in ctx.taxonomy.applicable(cat):
            parts.append(f"- `{a.aspect_id}`: {a.definition}\n")
    return "".join(parts)


def export(ctx: Context, keys: list[str] | None = None, name: str = "review_queue") -> dict:
    """Full queue (60 test_audit + 40 train_uncertain), or with ``keys`` a re-review queue for exactly those
    rows (e.g. human labels made stale by a dataset patch)."""
    cfg = ctx.cfg["review_queue"]
    manifest = json.loads((ctx.data_dir / "split_manifest.json").read_text(encoding="utf-8"))
    audit_ids = manifest["test_audit"]["ids"]
    if keys is None and len(audit_ids) != cfg["test_audit_rows"]:
        raise ValueError(f"manifest has {len(audit_ids)} test_audit ids, expected {cfg['test_audit_rows']}")
    teacher_test = _read_jsonl(ctx.data_dir / "test_teacher_proxy.jsonl")
    teacher_train = _read_jsonl(ctx.data_dir / "train_teacher.jsonl")
    e0_test = _read_jsonl(ctx.data_dir / "zero_shot_test_frozen.jsonl")
    e0_train = _read_jsonl(ctx.data_dir / "zero_shot_train_candidates.jsonl")

    def row(bucket: str, key: str, teacher: dict | None, e0: dict | None, reason: str) -> dict:
        r = ctx.rows[key]
        t_preds = teacher["predictions"] if teacher and teacher["label_status"] in ACCEPTED else None
        e_preds = e0["predictions"] if e0 and e0.get("status") == "ok" else None
        return {
            "review_bucket": bucket,
            "split": r["split"],
            "review_key": key,
            "parent_asin": r["parent_asin"],
            "category_id": r["category_id"],
            "review_text_clean": r["review_text_clean"],
            "teacher_predictions_json": _preds_json(t_preds),
            "student_zeroshot_predictions_json": _preds_json(e_preds),
            "uncertainty_reason": reason,
            "reviewer_predictions_json": "",
            "review_decision": "",
            "reviewer_notes": "",
        }

    rows = []
    if keys is not None:
        changes = _read_jsonl(ctx.data_dir / "patch_changes.jsonl")
        for key in sorted(keys):
            split = ctx.rows[key]["split"]
            reason = "patch_rereview:" + (changes.get(key, {}).get("change") or "changed")
            if split == "test":
                rows.append(row("test_audit", key, teacher_test.get(key), e0_test.get(key), reason))
            elif split == "train":
                rows.append(row("train_uncertain", key, teacher_train.get(key), e0_train.get(key), reason))
            else:
                raise ValueError(f"{key}: only train/test rows have human labels")
        audit_ids = []
    for key in audit_ids:
        t, e = teacher_test.get(key), e0_test.get(key)
        notes = ["test_audit_random_frozen_at_split"]
        if t is None or t["label_status"] not in ACCEPTED:
            notes.append(f"teacher_{t['label_status'] if t else 'missing'}")
        if e is None or e.get("status") != "ok":
            notes.append(f"e0_{e.get('status') if e else 'missing'}")
        rows.append(row("test_audit", key, t, e, ";".join(notes)))
    ranked = (
        []
        if keys is not None
        else rank_train(ctx, e0_train, cfg["train_uncertain_rows"], cfg["train_uncertain_per_category_max"])
    )
    for key, score, reasons in ranked:
        rows.append(
            row(
                "train_uncertain",
                key,
                teacher_train.get(key),
                e0_train.get(key),
                f"score={score:.2f};" + ";".join(reasons),
            )
        )
    if len(rows) > cfg["max_rows"]:
        raise ValueError(f"{len(rows)} rows > max {cfg['max_rows']}")

    path = ctx.data_dir / f"{name}.csv"
    with path.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=QUEUE_COLUMNS, quoting=csv.QUOTE_ALL)
        writer.writeheader()
        writer.writerows(rows)
    (ctx.data_dir / "REVIEW_GUIDE.md").write_text(review_guide(ctx), encoding="utf-8")
    qm = {
        "exported_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "rows": {r["review_key"]: r["review_bucket"] for r in rows},
        "counts": dict(Counter(r["review_bucket"] for r in rows)),
        "e0_train_signal_rows": len(e0_train),
        "csv_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
    }
    (ctx.data_dir / f"{name}_manifest.json").write_text(json.dumps(qm, indent=2) + "\n", encoding="utf-8")
    return {"file": str(path), "counts": qm["counts"], "csv_sha256": qm["csv_sha256"]}


class ImportError_(ValueError):
    pass


def parse_reviewer_predictions(value: str) -> list | None:
    value = (value or "").strip()
    if not value:
        return None
    obj = json.loads(value)
    if isinstance(obj, dict) and set(obj) == {"predictions"}:
        return obj["predictions"]
    if isinstance(obj, list):
        return obj
    raise ValueError('must be {"predictions": [...]} or a list')


def import_reviews(ctx: Context, csv_path: Path, replace: bool = False, name: str = "review_queue") -> dict:
    """Validated rows are merged into the human label files: records of reviews in this CSV are replaced,
    records of other reviews (from earlier imports) are kept."""
    qm = json.loads((ctx.data_dir / f"{name}_manifest.json").read_text(encoding="utf-8"))
    teacher = {
        **_read_jsonl(ctx.data_dir / "train_teacher.jsonl"),
        **_read_jsonl(ctx.data_dir / "test_teacher_proxy.jsonl"),
    }
    with csv_path.open(encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        if reader.fieldnames != QUEUE_COLUMNS:
            raise ImportError_(f"header mismatch: {reader.fieldnames}")
        rows = list(reader)
    errors: list[str] = []
    if len(rows) > ctx.cfg["review_queue"]["max_rows"]:
        errors.append(f"{len(rows)} rows > max")
    keys = [r["review_key"] for r in rows]
    if sorted(keys) != sorted(qm["rows"]):
        errors.append("review_key set differs from the exported queue (edited, added or removed rows)")
    warnings: list[str] = []
    out = {"test": [], "train": []}
    for n, r in enumerate(rows, 2):
        key = r["review_key"]
        src = ctx.rows.get(key)
        if src is None or key not in qm["rows"]:
            errors.append(f"row {n}: unknown review_key")
            continue
        if (
            r["review_bucket"] != qm["rows"][key]
            or r["split"] != src["split"]
            or r["category_id"] != src["category_id"]
        ):
            errors.append(f"row {n}: bucket/split/category changed")
            continue
        if r["review_text_clean"] != src["review_text_clean"]:
            warnings.append(f"row {n}: review_text_clean edited in CSV; the dataset text is used")
        decision = (r["review_decision"] or "").strip().lower()
        if decision not in DECISIONS:
            errors.append(f"row {n}: review_decision must be empty, accept or correct")
            continue
        if not decision:
            continue
        t = teacher.get(key)
        if decision == "accept":
            if t is None or t["label_status"] not in ACCEPTED:
                errors.append(f"row {n}: accept but there is no accepted teacher label; use correct")
                continue
            preds = t["predictions"]
        else:
            try:
                preds = parse_reviewer_predictions(r["reviewer_predictions_json"])
            except (json.JSONDecodeError, ValueError) as exc:
                errors.append(f"row {n}: reviewer_predictions_json invalid: {exc}")
                continue
            if preds is None:
                errors.append(f"row {n}: correct needs reviewer_predictions_json")
                continue
        status, reason, valid = validate_response(
            {"custom_id": "human", "predictions": preds}, ctx.model_text[key], src["category_id"], ctx.taxonomy
        )
        if status not in ACCEPTED:
            errors.append(f"row {n}: {reason}")
            continue
        out["test" if src["split"] == "test" else "train"].append(
            {
                "review_key": key,
                "split": src["split"],
                "category_id": src["category_id"],
                "model_text_sha256": src["model_text_sha256"],
                "label_source": "human_reviewed",
                "label_status": status,
                "review_decision": decision,
                "predictions": valid,
                "teacher_label": t,
                "reviewer_notes": r["reviewer_notes"],
            }
        )
    if errors:
        return {"status": "REJECTED", "errors": errors, "warnings": warnings}

    written = {}
    for split, name in (("test", "human_test_locked.jsonl"), ("train", "train_human.jsonl")):
        path = ctx.data_dir / name
        in_csv = set(keys)
        kept = []
        if path.exists():
            kept = [json.loads(x) for x in path.read_text(encoding="utf-8").splitlines() if x.strip()]
            kept = [r for r in kept if r["review_key"] not in in_csv]
        content = "".join(
            json.dumps(x, ensure_ascii=False) + "\n" for x in sorted(kept + out[split], key=lambda x: x["review_key"])
        )
        if path.exists():
            old = path.read_text(encoding="utf-8")
            if old == content:
                written[name] = {"rows": len(out[split]), "changed": False}
                continue
            if not replace:
                diff = ctx.data_dir / f"{name}.diff.json"
                old_keys = {json.loads(x)["review_key"]: x for x in old.splitlines()}
                new_keys = {json.loads(x)["review_key"]: x for x in content.splitlines()}
                diff.write_text(
                    json.dumps(
                        {
                            "added": sorted(new_keys.keys() - old_keys.keys()),
                            "removed": sorted(old_keys.keys() - new_keys.keys()),
                            "changed": sorted(
                                k for k in new_keys.keys() & old_keys.keys() if new_keys[k] != old_keys[k]
                            ),
                        },
                        indent=2,
                    )
                    + "\n",
                    encoding="utf-8",
                )
                return {
                    "status": "REJECTED",
                    "errors": [f"{name} exists with different content; see {diff.name}, rerun with --replace"],
                    "warnings": warnings,
                }
            path.chmod(stat.S_IRUSR | stat.S_IWUSR | stat.S_IRGRP | stat.S_IROTH)
        path.write_text(content, encoding="utf-8")
        if split == "test":
            path.chmod(stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)
        written[name] = {
            "rows": len(out[split]),
            "sha256": hashlib.sha256(content.encode()).hexdigest(),
            "changed": True,
        }
    return {"status": "IMPORTED", "written": written, "warnings": warnings}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["candidates", "export", "import"])
    parser.add_argument("--csv")
    parser.add_argument("--keys-file", help="export: re-review queue for exactly these review_keys")
    parser.add_argument("--name", default="review_queue", help="queue file/manifest name")
    parser.add_argument("--replace", action="store_true", help="overwrite existing human label files after review")
    parser.add_argument("--conf", default=str(DEFAULT_CONF))
    args = parser.parse_args(argv)
    ctx = Context.load(Path(args.conf))
    if args.command == "candidates":
        result = candidates(ctx)
    elif args.command == "export":
        keys = Path(args.keys_file).read_text(encoding="utf-8").split() if args.keys_file else None
        result = export(ctx, keys, args.name)
    else:
        if not args.csv:
            parser.error("import needs --csv")
        result = import_reviews(ctx, Path(args.csv), args.replace, args.name)
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0 if result.get("status") != "REJECTED" else 1


if __name__ == "__main__":
    sys.exit(main())
