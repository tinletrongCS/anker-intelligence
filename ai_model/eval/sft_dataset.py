"""AI-SFT-01 dataset curation: DI Amazon/Anker reviews -> 4,000 train / 500 val / 500 sealed test.

Pipeline (all deterministic, seed from conf/sft_v1.yaml):
1. Eligibility: DE category mapping (eval/sft_category_map.py), brand, is_test, empty text, Latin script,
   length bounds on ``review_text_clean``. ``full_text_for_nlp``, rating and titles are never read as model input.
2. Global dedup on normalized text: one canonical row per text (lowest sha256(review_key)); the rest are excluded.
3. Product families: ``parent_asin`` merged only when the normalized title is identical within a category.
   Shared review text never links families (one user copies the same review across unrelated products).
4. Families are split per category BEFORE sampling: test, then val, then the rest to train.
5. Sampling in seeded order: test, val (per-family cap), then train. A candidate that is a near duplicate of a row
   already selected in another split is skipped, so no near-duplicate crosses splits.
6. 60 sealed-test audit IDs are frozen here, before any model output exists.

Outputs in ``data/absa_sft_v1/`` (gitignored): candidate_preview.csv, split_manifest.json, family_map.csv,
exclusions.jsonl. ``model_text_sha256`` is sha256 of the model-visible text (``prepare_text``); it is NOT DE's
``review_revision.content_hash`` (md5 of full_text_for_nlp).

    python -m eval.sft_dataset audit     # funnel + split capacity, writes nothing
    python -m eval.sft_dataset build     # writes the artifacts
"""

from __future__ import annotations

import argparse
import copy
import csv
import hashlib
import json
import math
import random
import re
import shutil
import stat
import subprocess
import sys
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import yaml

from eval.sft_category_map import SOURCE_REVISION, VALID_CATEGORIES, map_category
from src.contracts import CategoryId
from src.preprocess import prepare_text

AI_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONF = AI_ROOT / "conf" / "sft_v1.yaml"
CATEGORIES = tuple(sorted(c.value for c in CategoryId))
SPLITS = ("train", "val", "test")
PREVIEW_COLUMNS = [
    "split",
    "review_key",
    "parent_asin",
    "product_key",
    "category_id",
    "review_text_clean",
    "model_text_sha256",
    "source",
]
REVIEW_COLUMNS = {"review_id", "parent_asin", "user_id", "brand_normalized", "review_text_clean", "is_test"}
PRODUCT_COLUMNS = {"parent_asin", "title", "product_category", "categories_json"}
CUE_PATTERNS = {
    "negation": re.compile(r"\b(not|no|never|none|nothing|without|n't)\b|n't\b", re.I),
    "contrast": re.compile(r"\b(but|however|although|though|except)\b", re.I),
    "safety": re.compile(r"\b(fire|smoke|smoking|spark\w*|melt\w*|burn\w*|swell\w*|swollen|explod\w*)\b", re.I),
    "support": re.compile(r"customer service|warranty|refund|replacement|support|contacted", re.I),
    "thermal": re.compile(r"\b(hot|heat\w*|warm\w*|overheat\w*)\b", re.I),
}
_TITLE_NOISE = re.compile(
    r"\b\d+(\.\d+)?\s*(ft|feet|foot|m|cm|inch|in|pack|pk|count|ct)\b"
    r"|\b(black|white|blue|red|gray|grey|silver|gold|pink|green|purple|navy|rose)\b"
)


class FeasibilityError(RuntimeError):
    """The requested split cannot be produced under the leakage rules; nothing is written."""


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def order_key(seed: int, *parts: str) -> str:
    """Seeded, platform-independent sort key (no dependence on PYTHONHASHSEED)."""
    return sha256_text("|".join([str(seed), *parts]))


def parse_bool(value: str | None) -> bool:
    v = (value or "").strip().lower()
    if v in ("t", "true", "1", "yes"):
        return True
    if v in ("f", "false", "0", "no", ""):
        return False
    raise ValueError(f"not a boolean: {value!r}")


def normalize_for_dedup(text: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9 ]", " ", text.lower())).strip()


# Language check without new dependencies. Latin script alone is not English (Spanish, Portuguese, French,
# German, Italian and unaccented Vietnamese all pass it). Words that are also common in English reviews
# ("a", "no", "me", "die", "hang", "also", "con", "e", "o", "so") are deliberately not foreign markers.
ENGLISH_MARKERS = frozenset(
    "the and is it to of i this for was my in with but not that on very works work worked great good have it's its "
    "are be so they product phone charge charges charger charging cable case battery use one does did after just "
    "love fast well would will like all no at as from had has me you can than more really perfect nice recommend "
    "bought these them when what quality price easy".split()
)
FOREIGN_MARKERS = frozenset(
    # Spanish
    "el la los las del que y en por para con una un su sus lo al se es muy pero sin esta este como más mas también "
    "producto excelente bueno buena buenos funciona carga cargador tengo bien hace trabajo calidad precio todo "
    "rápido rapido llegó llego cumple recomiendo "
    # Portuguese / Italian / French / German
    "muito bom boa não nao com uma é molto buono prodotto il che per non le les des est et pas très tres avec "
    "pour produit bon bien der das und ist nicht sehr gut ich mit ein eine für auf "
    # Vietnamese without diacritics
    "rat tot san pham sac nhanh giao khong duoc nhung cua cho nay mua dung lam".split()
)
_WORDS = re.compile(r"[^\W\d_]+(?:'[^\W\d_]+)?", re.UNICODE)


def language_markers(text: str) -> tuple[int, int]:
    """(english_marker_hits, foreign_marker_hits) over lowercase word tokens."""
    words = _WORDS.findall(text.lower())
    return sum(w in ENGLISH_MARKERS for w in words), sum(w in FOREIGN_MARKERS for w in words)


_FOREIGN_CHARS = frozenset("ñ¿¡áíóúãõçàèìòùâêîôûäöüß")


def is_non_english(text: str, min_foreign_hits: int) -> bool:
    """Foreign function words outnumber English ones, or a short text has foreign letters and no English marker."""
    en, fo = language_markers(text)
    if fo >= min_foreign_hits and fo > en:
        return True
    return en == 0 and fo >= 1 and any(c in _FOREIGN_CHARS for c in text.lower())


def ascii_letter_ratio(text: str) -> float:
    letters = [c for c in text if c.isalpha()]
    return sum(c.isascii() for c in letters) / len(letters) if letters else 0.0


def title_family_key(title: str | None) -> str:
    t = (title or "").lower()
    t = re.sub(r"\(.*?\)|\[.*?\]", " ", t)
    t = _TITLE_NOISE.sub(" ", t)
    return " ".join(re.findall(r"[a-z0-9]+", t))


def cue_flags(text: str) -> list[str]:
    return sorted(name for name, pattern in CUE_PATTERNS.items() if pattern.search(text))


def shingles(norm_text: str, long_text_min_words: int) -> frozenset:
    words = norm_text.split()
    if len(words) >= long_text_min_words:
        return frozenset(tuple(words[i : i + 3]) for i in range(len(words) - 2))
    return frozenset(words)


def jaccard(a: frozenset, b: frozenset) -> float:
    if not a and not b:
        return 1.0
    return len(a & b) / len(a | b)


class NearDupIndex:
    """Inverted index over shingles; ``match`` returns a key whose Jaccard with the query is >= threshold."""

    def __init__(self, threshold: float):
        self.threshold = threshold
        self._sets: dict[str, frozenset] = {}
        self._postings: dict[object, list[str]] = defaultdict(list)

    def add(self, key: str, sh: frozenset) -> None:
        self._sets[key] = sh
        for s in sh:
            self._postings[s].append(key)

    def match(self, sh: frozenset) -> str | None:
        """Prefix filter: J(A,B) >= t implies |A & B| >= t|A|, so B must contain one of A's
        |A| - ceil(t|A|) + 1 rarest shingles. Exact Jaccard is computed only for those candidates."""
        if not sh:
            return None
        need = math.ceil(self.threshold * len(sh) - 1e-9)
        prefix = sorted(sh, key=lambda s: (len(self._postings.get(s, ())), repr(s)))[: len(sh) - need + 1]
        seen: set[str] = set()
        for s in prefix:
            for key in self._postings.get(s, ()):
                if key in seen:
                    continue
                seen.add(key)
                other = self._sets[key]
                if self.threshold * len(other) <= len(sh) <= len(other) / self.threshold and (
                    jaccard(sh, other) >= self.threshold
                ):
                    return key
        return None


# ---------------------------------------------------------------------------
# Config and source reading
# ---------------------------------------------------------------------------


def load_config(path: Path = DEFAULT_CONF) -> tuple[dict, str]:
    raw = path.read_bytes()
    return yaml.safe_load(raw.decode("utf-8")), hashlib.sha256(raw).hexdigest()


def _read_csv(path: Path, required: set[str]) -> Iterator[dict]:
    csv.field_size_limit(sys.maxsize)
    with path.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        missing = required - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"{path.name}: missing columns {sorted(missing)}")
        yield from reader


@dataclass(frozen=True)
class Candidate:
    review_key: str
    parent_asin: str
    family_key: str
    category_id: str
    text: str  # review_text_clean, verbatim
    model_text_sha256: str
    source_text_sha256: str
    norm_text: str
    user_id: str  # internal only (overlap audit); never exported
    order: str


@dataclass
class Pool:
    candidates: list[Candidate]
    exclusions: list[dict]
    funnel: Counter
    family_rows: list[dict]
    total_reviews: int


def load_category_overrides(path: str | None) -> dict[str, str]:
    """Product-level corrections adjudicated from metadata (conf/category_overrides_sft_v1.csv). They are
    local research corrections, not a change to the DE source files; report them upstream separately."""
    if not path:
        return {}
    with (AI_ROOT / path).open(encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    bad = [r["parent_asin"] for r in rows if r["category_id"] not in VALID_CATEGORIES]
    if bad:
        raise ValueError(f"category override with invalid category: {bad}")
    return {r["parent_asin"]: r["category_id"] for r in rows}


def product_category(asin: str, p: dict, overrides: dict[str, str] | None = None) -> tuple[str | None, str | None]:
    """Category of a product: adjudicated override > DE ``category_id`` (DI v2 exports) > frozen keyword map."""
    if overrides and asin in overrides:
        return overrides[asin], None
    if "category_id" in p:
        cat = (p.get("category_id") or "").strip().lower()
        if cat in VALID_CATEGORIES:
            return cat, None
        return None, "out_of_scope_category" if cat else "no_de_category"
    return map_category(asin, p.get("product_category"), p.get("title"), p.get("categories_json"))


def build_families(
    products: dict[str, dict], overrides: dict[str, str] | None = None
) -> tuple[dict[str, tuple[str, str]], list[dict]]:
    """parent_asin -> (category_id, family_key) for in-scope products, plus family_map rows."""
    by_key: dict[tuple[str, str], list[str]] = defaultdict(list)
    category_of: dict[str, str] = {}
    for asin, p in products.items():
        cat, _ = product_category(asin, p, overrides)
        if cat is None:
            continue
        category_of[asin] = cat
        by_key[(cat, title_family_key(p.get("title")) or asin)].append(asin)
    family_of: dict[str, tuple[str, str]] = {}
    rows: list[dict] = []
    for (cat, _), members in sorted(by_key.items()):
        family_key = f"{cat}:{min(members)}"
        for asin in sorted(members):
            family_of[asin] = (cat, family_key)
            rows.append(
                {
                    "family_key": family_key,
                    "category_id": cat,
                    "parent_asin": asin,
                    "family_size": len(members),
                    "title": products[asin].get("title") or "",
                }
            )
    return family_of, rows


def build_pool(cfg: dict) -> Pool:
    ds = cfg["dataset"]
    products = {p["parent_asin"]: p for p in _read_csv(AI_ROOT / ds["source_products"], PRODUCT_COLUMNS)}
    overrides = load_category_overrides(ds.get("category_overrides"))
    family_of, family_rows = build_families(products, overrides)
    product_reason = {asin: product_category(asin, p, overrides)[1] for asin, p in products.items()}
    seed = ds["seed"]
    funnel: Counter = Counter()
    exclusions: list[dict] = []
    kept: list[Candidate] = []
    total = 0

    def exclude(r: dict, reason: str, **extra) -> None:
        funnel[reason] += 1
        exclusions.append({"review_key": r["review_id"], "parent_asin": r["parent_asin"], "reason": reason, **extra})

    for r in _read_csv(AI_ROOT / ds["source_reviews"], REVIEW_COLUMNS):
        total += 1
        asin = r["parent_asin"]
        text = r["review_text_clean"] or ""
        if asin not in products:
            exclude(r, "product_missing")
        elif asin not in family_of:
            exclude(r, product_reason.get(asin) or "out_of_scope_category")
        elif r["brand_normalized"] != ds["brand"]:
            exclude(r, "brand_not_in_scope")
        elif parse_bool(r["is_test"]):
            exclude(r, "is_test")
        elif not text.strip():
            exclude(r, "empty_text")
        elif ascii_letter_ratio(text) < ds["min_ascii_letter_ratio"]:
            exclude(r, "non_english_script")
        elif is_non_english(text, ds["min_foreign_marker_hits"]):
            exclude(r, "non_english_language")
        elif len(text) < ds["min_chars"]:
            exclude(r, "too_short")
        elif len(text) > ds["max_chars"]:
            exclude(r, "too_long")
        else:
            cat, family_key = family_of[asin]
            model_text = prepare_text(text, ds["max_chars"]).text
            kept.append(
                Candidate(
                    review_key=r["review_id"],
                    parent_asin=asin,
                    family_key=family_key,
                    category_id=cat,
                    text=text,
                    model_text_sha256=sha256_text(model_text),
                    source_text_sha256=sha256_text(text),
                    norm_text=normalize_for_dedup(text),
                    user_id=r["user_id"],
                    order=order_key(seed, r["review_id"]),
                )
            )
    funnel["eligible_before_dedup"] = len(kept)

    canonical: dict[str, Candidate] = {}
    for c in kept:
        best = canonical.get(c.norm_text)
        if best is None or sha256_text(c.review_key) < sha256_text(best.review_key):
            canonical[c.norm_text] = c
    unique: list[Candidate] = []
    for c in kept:
        keeper = canonical[c.norm_text]
        if keeper.review_key == c.review_key:
            unique.append(c)
        else:
            funnel["duplicate_text"] += 1
            exclusions.append(
                {
                    "review_key": c.review_key,
                    "parent_asin": c.parent_asin,
                    "reason": "duplicate_text",
                    "dup_of": keeper.review_key,
                }
            )
    funnel["eligible_unique"] = len(unique)
    return Pool(unique, exclusions, funnel, family_rows, total)


# ---------------------------------------------------------------------------
# Split
# ---------------------------------------------------------------------------


def assign_families(pool: list[Candidate], cfg: dict) -> dict[str, str]:
    """family_key -> split. Per category, seeded family order: test first, then val, rest train."""
    sp = cfg["split"]
    rng = random.Random(cfg["dataset"]["seed"])
    cap = int(sp["max_family_share_eval"] * sp["test_per_category"])
    sizes: dict[str, Counter] = defaultdict(Counter)
    for c in pool:
        sizes[c.category_id][c.family_key] += 1
    assignment: dict[str, str] = {}
    for cat in CATEGORIES:
        families = sorted(sizes[cat])
        rng.shuffle(families)
        queue = list(families)
        for split, quota in (("test", sp["test_per_category"]), ("val", sp["val_per_category"])):
            taken: list[str] = []
            capacity = 0
            while queue and (len(taken) < sp["min_eval_families"] or capacity < sp["eval_capacity_factor"] * quota):
                fam = queue.pop(0)
                taken.append(fam)
                capacity += min(sizes[cat][fam], cap)
            if capacity < quota:
                raise FeasibilityError(f"{cat}/{split}: capacity {capacity} < quota {quota} with {len(taken)} families")
            for fam in taken:
                assignment[fam] = split
        if not queue:
            raise FeasibilityError(f"{cat}: no families left for train")
        for fam in queue:
            assignment[fam] = "train"
    return assignment


@dataclass
class Selection:
    rows: dict[str, list[Candidate]]  # split -> rows
    reason: dict[str, str]  # review_key -> selection reason
    skipped_near_dup: Counter
    train_quota: dict[str, int]


def select(pool: list[Candidate], assignment: dict[str, str], cfg: dict) -> Selection:
    sp, nd = cfg["split"], cfg["near_dup"]
    by: dict[tuple[str, str], list[Candidate]] = defaultdict(list)
    for c in pool:
        by[(assignment[c.family_key], c.category_id)].append(c)
    for rows in by.values():
        rows.sort(key=lambda c: c.order)

    indexes = {s: NearDupIndex(nd["jaccard_threshold"]) for s in SPLITS}
    sh_cache: dict[str, frozenset] = {}

    def sh(c: Candidate) -> frozenset:
        if c.review_key not in sh_cache:
            sh_cache[c.review_key] = shingles(c.norm_text, nd["long_text_min_words"])
        return sh_cache[c.review_key]

    def leaks(c: Candidate, split: str) -> bool:
        return any(indexes[o].match(sh(c)) for o in SPLITS if o != split)

    selected: dict[str, list[Candidate]] = {s: [] for s in SPLITS}
    reason: dict[str, str] = {}
    skipped: Counter = Counter()
    cap = int(sp["max_family_share_eval"] * sp["test_per_category"])

    for split, quota in (("test", sp["test_per_category"]), ("val", sp["val_per_category"])):
        for cat in CATEGORIES:
            per_family: Counter = Counter()
            picked = 0
            for c in by[(split, cat)]:
                if picked == quota:
                    break
                if per_family[c.family_key] >= cap:
                    continue
                if leaks(c, split):
                    skipped[f"{split}:{cat}"] += 1
                    continue
                selected[split].append(c)
                indexes[split].add(c.review_key, sh(c))
                reason[c.review_key] = "random"
                per_family[c.family_key] += 1
                picked += 1
            if picked < quota:
                raise FeasibilityError(f"{split}/{cat}: only {picked} of {quota} rows under family cap {cap}")

    # Train: drop near-duplicates of eval rows first, then size quotas from what is actually available.
    # A category never needs more than train_total clean rows, so the scan stops there.
    clean: dict[str, list[Candidate]] = {}
    for cat in CATEGORIES:
        clean[cat] = []
        for c in by[("train", cat)]:
            if len(clean[cat]) >= sp["train_total"]:
                break
            if leaks(c, "train"):
                skipped[f"train:{cat}"] += 1
            else:
                clean[cat].append(c)
    quota = _train_quotas({cat: len(rows) for cat, rows in clean.items()}, sp["train_total"])
    for cat in CATEGORIES:
        q = quota[cat]
        cue_cap = int(sp["train_enrich_max_share"] * q)
        cue_rows = [c for c in clean[cat] if cue_flags(c.text)][:cue_cap]
        chosen = {c.review_key for c in cue_rows}
        rest = [c for c in clean[cat] if c.review_key not in chosen][: q - len(cue_rows)]
        for c in cue_rows:
            reason[c.review_key] = "enriched_cue"
        for c in rest:
            reason[c.review_key] = "random"
        rows = cue_rows + rest
        if len(rows) != q:
            raise FeasibilityError(f"train/{cat}: {len(rows)} rows for quota {q}")
        selected["train"].extend(rows)
        for c in rows:
            indexes["train"].add(c.review_key, sh(c))
    return Selection(selected, reason, skipped, quota)


def _train_quotas(available: dict[str, int], total: int) -> dict[str, int]:
    """Equal share per category; a category with fewer rows gives all it has and the rest is spread evenly."""
    quota: dict[str, int] = {}
    remaining_cats = sorted(available)
    remaining = total
    while remaining_cats:
        share = remaining // len(remaining_cats)
        short = [c for c in remaining_cats if available[c] < share]
        if not short:
            extra = remaining - share * len(remaining_cats)
            for i, cat in enumerate(remaining_cats):
                quota[cat] = share + (1 if i < extra else 0)
            break
        for cat in short:
            quota[cat] = available[cat]
            remaining -= available[cat]
            remaining_cats.remove(cat)
    if sum(quota.values()) != total or any(quota[c] > available[c] for c in quota):
        raise FeasibilityError(f"train quota infeasible: available={available}, total={total}")
    return quota


def freeze_test_audit(test_rows: list[Candidate], cfg: dict) -> list[str]:
    seed, n = cfg["dataset"]["seed"], cfg["split"]["test_audit_per_category"]
    ids: list[str] = []
    for cat in CATEGORIES:
        rows = sorted(
            (c for c in test_rows if c.category_id == cat), key=lambda c: order_key(seed, "audit", c.review_key)
        )
        if len(rows) < n:
            raise FeasibilityError(f"test_audit/{cat}: {len(rows)} test rows < {n}")
        ids.extend(c.review_key for c in rows[:n])
    return sorted(ids)


def leak_audit(rows: dict[str, list[Candidate]], cfg: dict) -> dict:
    """Independent re-check of every cross-split invariant on the final selection."""
    nd = cfg["near_dup"]
    out: dict = {}
    for attr in ("family_key", "parent_asin", "norm_text", "model_text_sha256", "review_key"):
        sets = {s: {getattr(c, attr) for c in rows[s]} for s in SPLITS}
        out[f"{attr}_overlap"] = sum(
            len(sets[a] & sets[b]) for a, b in (("train", "val"), ("train", "test"), ("val", "test"))
        )
    pairs = 0
    for a, b in (("train", "val"), ("train", "test"), ("val", "test")):
        index = NearDupIndex(nd["jaccard_threshold"])
        for c in rows[a]:
            index.add(c.review_key, shingles(c.norm_text, nd["long_text_min_words"]))
        pairs += sum(1 for c in rows[b] if index.match(shingles(c.norm_text, nd["long_text_min_words"])))
    out["near_dup_cross_split"] = pairs
    users = {s: {c.user_id for c in rows[s]} for s in SPLITS}
    out["user_id_overlap_count"] = {
        f"{a}-{b}": len(users[a] & users[b]) for a, b in (("train", "val"), ("train", "test"), ("val", "test"))
    }
    out["passed"] = all(out[k] == 0 for k in out if k.endswith("_overlap")) and pairs == 0
    return out


def membership_sha256_keys(keys: Iterable[str]) -> str:
    return sha256_text("\n".join(sorted(keys)) + "\n")


def membership_sha256(rows: Iterable[Candidate]) -> str:
    return membership_sha256_keys(c.review_key for c in rows)


# ---------------------------------------------------------------------------
# Writing
# ---------------------------------------------------------------------------


def preview_rows(selection: Selection, source_label: str) -> list[dict]:
    out = []
    for split in SPLITS:
        for c in sorted(selection.rows[split], key=lambda c: (c.category_id, c.order)):
            out.append(
                {
                    "split": split,
                    "review_key": c.review_key,
                    "parent_asin": c.parent_asin,
                    "product_key": f"amazon:{c.parent_asin}",
                    "category_id": c.category_id,
                    "review_text_clean": c.text,
                    "model_text_sha256": c.model_text_sha256,
                    "source": source_label,
                }
            )
    return out


def write_csv(path: Path, rows: list[dict], columns: list[str]) -> None:
    with path.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=columns, quoting=csv.QUOTE_ALL)
        writer.writeheader()
        writer.writerows(rows)


def read_preview(path: Path) -> list[dict]:
    csv.field_size_limit(sys.maxsize)
    with path.open(encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        if reader.fieldnames != PREVIEW_COLUMNS:
            raise ValueError(f"{path.name}: unexpected header {reader.fieldnames}")
        return list(reader)


def _git_state() -> dict:
    try:
        head = subprocess.run(
            ["git", "-C", str(AI_ROOT), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
        ).stdout.strip()
        dirty = bool(
            subprocess.run(
                ["git", "-C", str(AI_ROOT), "status", "--porcelain", "--", "."],
                capture_output=True,
                text=True,
                check=True,
            ).stdout.strip()
        )
    except (OSError, subprocess.SubprocessError):
        return {"head": None, "dirty": None}
    return {"head": head, "dirty": dirty}


def build(cfg: dict, config_sha256: str, write: bool = True, force: bool = False) -> dict:
    ds = cfg["dataset"]
    out_dir = AI_ROOT / ds["output_dir"]
    pool = build_pool(cfg)
    assignment = assign_families(pool.candidates, cfg)
    selection = select(pool.candidates, assignment, cfg)
    audit_ids = freeze_test_audit(selection.rows["test"], cfg)
    leaks = leak_audit(selection.rows, cfg)
    if not leaks["passed"]:
        raise FeasibilityError(f"leak audit failed: {leaks}")

    counts = {
        split: {
            cat: {
                "rows": sum(1 for c in selection.rows[split] if c.category_id == cat),
                "families": len({c.family_key for c in selection.rows[split] if c.category_id == cat}),
                "families_assigned": sum(1 for f, s in assignment.items() if s == split and f.startswith(cat + ":")),
                "available_rows": sum(
                    1 for c in pool.candidates if c.category_id == cat and assignment[c.family_key] == split
                ),
            }
            for cat in CATEGORIES
        }
        for split in SPLITS
    }
    sizes = {s: len(selection.rows[s]) for s in SPLITS}
    expected = {
        "train": cfg["split"]["train_total"],
        "val": cfg["split"]["val_per_category"] * len(CATEGORIES),
        "test": cfg["split"]["test_per_category"] * len(CATEGORIES),
    }
    if sizes != expected:
        raise FeasibilityError(f"split sizes {sizes} != {expected}")

    manifest = {
        "dataset_version": ds["version"],
        "created_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "git": _git_state(),
        "config": {"path": "conf/sft_v1.yaml", "sha256": config_sha256, "values": cfg},
        "seed": ds["seed"],
        "category_map_source": SOURCE_REVISION,
        "sources": {
            "reviews": {
                "path": ds["source_reviews"],
                "sha256": sha256_file(AI_ROOT / ds["source_reviews"]),
                "rows": pool.total_reviews,
            },
            "products": {"path": ds["source_products"], "sha256": sha256_file(AI_ROOT / ds["source_products"])},
        },
        "model_visible_text": "prepare_text(review_text_clean, max_chars); model_text_sha256 = its sha256",
        "hash_semantics": "model_text_sha256 is local, NOT DE review_revision.content_hash (md5 of full_text_for_nlp)",
        "grouping_rule": "family = parent_asin; parents merged only on identical normalized title within one category",
        "funnel": dict(pool.funnel),
        "split_sizes": sizes,
        "train_quota": selection.train_quota,
        "selection_reason_counts": {
            split: dict(Counter(selection.reason[c.review_key] for c in selection.rows[split])) for split in SPLITS
        },
        "near_dup_skipped": dict(selection.skipped_near_dup),
        "counts": counts,
        "families_by_split": {split: sorted({c.family_key for c in selection.rows[split]}) for split in SPLITS},
        "membership_sha256": {split: membership_sha256(selection.rows[split]) for split in SPLITS},
        "leak_audit": leaks,
        "test_audit": {"ids": audit_ids, "sha256": sha256_text("\n".join(audit_ids) + "\n"), "count": len(audit_ids)},
    }
    if not write:
        return manifest

    out_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = out_dir / "split_manifest.json"
    if manifest_path.exists() and not force:
        previous = json.loads(manifest_path.read_text(encoding="utf-8"))
        if previous.get("membership_sha256") != manifest["membership_sha256"]:
            raise FeasibilityError(
                "existing split_manifest.json has different membership; refusing to overwrite (use --force)"
            )
    rows = preview_rows(selection, ds["source_label"])
    write_csv(out_dir / "candidate_preview.csv", rows, PREVIEW_COLUMNS)
    split_of = {f: s for f, s in assignment.items()}
    family_rows = [r | {"split": split_of.get(r["family_key"], "no_eligible_reviews")} for r in pool.family_rows]
    write_csv(
        out_dir / "family_map.csv",
        family_rows,
        ["family_key", "category_id", "parent_asin", "family_size", "split", "title"],
    )
    with (out_dir / "exclusions.jsonl").open("w", encoding="utf-8") as fh:
        for e in pool.exclusions:
            fh.write(json.dumps(e, ensure_ascii=False) + "\n")
    manifest["artifacts"] = {
        name: sha256_file(out_dir / name) for name in ("candidate_preview.csv", "family_map.csv", "exclusions.jsonl")
    }
    manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return manifest


# ---------------------------------------------------------------------------
# Patch: apply a newer DI export to the frozen selection without re-sampling
# ---------------------------------------------------------------------------

HUMAN_LABEL_FILES = ("human_test_locked.jsonl", "train_human.jsonl")


def patch(cfg: dict, config_sha256: str, source_dir: str, write: bool = True) -> dict:
    """Keep the 5,000-row membership and split; take category and text from the newer export.

    - Row still eligible in the new export: kept, with the new category/text (changes logged).
    - Row missing or no longer eligible: dropped and replaced by the next eligible row (seeded order) whose
      parent_asin already belongs to the same split, preferring the same category, skipping cross-split
      near duplicates. No re-sampling of anything else, so teacher labels and E0 outputs of untouched rows stay.
    - Human labels of changed rows no longer match their text/category: moved to a stale file for re-review.
    """
    ds = cfg["dataset"]
    out_dir = AI_ROOT / ds["output_dir"]
    old_rows = read_preview(out_dir / "candidate_preview.csv")
    old_manifest = json.loads((out_dir / "split_manifest.json").read_text(encoding="utf-8"))
    cfg2 = copy.deepcopy(cfg)
    cfg2["dataset"]["source_reviews"] = f"{source_dir}/prod_cleaned_reviews.csv"
    cfg2["dataset"]["source_products"] = f"{source_dir}/dim_products.csv"
    pool = build_pool(cfg2)
    by_key = {c.review_key: c for c in pool.candidates}
    excluded = {e["review_key"]: e["reason"] for e in pool.exclusions}
    split_of_asin = {r["parent_asin"]: r["split"] for r in old_rows}
    nd, seed = cfg["near_dup"], ds["seed"]

    rows: dict[str, list[Candidate]] = {s: [] for s in SPLITS}
    changes: list[dict] = []
    dropped: list[dict] = []
    for r in old_rows:
        c = by_key.get(r["review_key"])
        if c is None:
            reason = excluded.get(r["review_key"], "missing_in_source")
            d = {
                "review_key": r["review_key"],
                "split": r["split"],
                "change": "dropped",
                "reason": reason,
                "old_category": r["category_id"],
            }
            dropped.append(d)
            changes.append(d)
            continue
        kinds = [
            k
            for k, differs in (
                ("category", c.category_id != r["category_id"]),
                ("text", c.model_text_sha256 != r["model_text_sha256"]),
            )
            if differs
        ]
        if kinds:
            changes.append(
                {
                    "review_key": c.review_key,
                    "split": r["split"],
                    "change": "+".join(kinds),
                    "old_category": r["category_id"],
                    "new_category": c.category_id,
                    "old_model_text_sha256": r["model_text_sha256"],
                    "new_model_text_sha256": c.model_text_sha256,
                }
            )
        rows[r["split"]].append(c)

    indexes = {s: NearDupIndex(nd["jaccard_threshold"]) for s in SPLITS}
    for s in SPLITS:
        for c in rows[s]:
            indexes[s].add(c.review_key, shingles(c.norm_text, nd["long_text_min_words"]))
    selected = {c.review_key for s in SPLITS for c in rows[s]}
    norms = {c.norm_text for s in SPLITS for c in rows[s]}
    for d in dropped:
        s = d["split"]
        candidates = sorted(
            (c for c in pool.candidates if split_of_asin.get(c.parent_asin) == s),
            key=lambda c: order_key(seed, "patch", c.review_key),
        )
        pick = None
        for want in (d["old_category"], None):
            for c in candidates:
                if c.review_key in selected or c.norm_text in norms or (want and c.category_id != want):
                    continue
                sh = shingles(c.norm_text, nd["long_text_min_words"])
                if any(indexes[o].match(sh) for o in SPLITS if o != s):
                    continue
                pick = c
                break
            if pick:
                break
        if pick is None:
            raise FeasibilityError(f"no replacement for {d['review_key']} in {s}")
        rows[s].append(pick)
        indexes[s].add(pick.review_key, shingles(pick.norm_text, nd["long_text_min_words"]))
        selected.add(pick.review_key)
        norms.add(pick.norm_text)
        changes.append(
            {
                "review_key": pick.review_key,
                "split": s,
                "change": "replacement",
                "replaces": d["review_key"],
                "new_category": pick.category_id,
            }
        )

    leaks = leak_audit(rows, cfg)
    if not leaks["passed"]:
        raise FeasibilityError(f"leak audit failed after patch: {leaks}")
    audit_ids = old_manifest["test_audit"]["ids"]
    if not set(audit_ids) <= {c.review_key for c in rows["test"]}:
        raise FeasibilityError("a frozen test_audit row was dropped; test_audit must be re-frozen by the owner")
    changed_keys = {c["review_key"] for c in changes if c["change"] != "replacement"}
    summary = {
        "source_dir": source_dir,
        "applied_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "counts": dict(Counter(f"{c['split']}:{c['change']}" for c in changes)),
        "split_sizes": {s: len(rows[s]) for s in SPLITS},
        "per_category": {s: dict(sorted(Counter(c.category_id for c in rows[s]).items())) for s in SPLITS},
        "test_audit_changed": sorted(k for k in audit_ids if k in changed_keys),
        "leak_audit": leaks,
    }
    if not write:
        return summary

    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    archive = out_dir / "_superseded" / f"{stamp}_before_patch"
    archive.mkdir(parents=True)
    for name in (
        "candidate_preview.csv",
        "split_manifest.json",
        "family_map.csv",
        "exclusions.jsonl",
        *HUMAN_LABEL_FILES,
    ):
        if (out_dir / name).exists():
            shutil.copy2(out_dir / name, archive / name)
    selection = Selection(rows, {}, Counter(), {})
    write_csv(out_dir / "candidate_preview.csv", preview_rows(selection, ds["source_label"]), PREVIEW_COLUMNS)
    with (out_dir / "patch_changes.jsonl").open("a", encoding="utf-8") as fh:
        for c in changes:
            fh.write(json.dumps(c | {"patch": stamp}, ensure_ascii=False) + "\n")
    stale: list[dict] = []
    for name in HUMAN_LABEL_FILES:
        path = out_dir / name
        if not path.exists():
            continue
        records = [json.loads(x) for x in path.read_text(encoding="utf-8").splitlines() if x.strip()]
        keep = [r for r in records if r["review_key"] not in changed_keys]
        stale += [
            r | {"stale_reason": "text/category changed by patch " + stamp}
            for r in records
            if r["review_key"] in changed_keys
        ]
        path.chmod(stat.S_IRUSR | stat.S_IWUSR | stat.S_IRGRP | stat.S_IROTH)
        path.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in keep), encoding="utf-8")
        if name == "human_test_locked.jsonl":
            path.chmod(stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)
    if stale:
        with (out_dir / "human_labels_stale.jsonl").open("a", encoding="utf-8") as fh:
            for r in stale:
                fh.write(json.dumps(r, ensure_ascii=False) + "\n")
    (out_dir / "patch_review_keys.txt").write_text("".join(r["review_key"] + "\n" for r in stale), encoding="utf-8")

    manifest = old_manifest
    manifest.setdefault("patches", []).append(summary | {"id": stamp, "stale_human_labels": len(stale)})
    manifest["sources"] = {
        "reviews": {
            "path": cfg2["dataset"]["source_reviews"],
            "sha256": sha256_file(AI_ROOT / cfg2["dataset"]["source_reviews"]),
            "rows": pool.total_reviews,
        },
        "products": {
            "path": cfg2["dataset"]["source_products"],
            "sha256": sha256_file(AI_ROOT / cfg2["dataset"]["source_products"]),
        },
    }
    manifest["config"]["sha256"] = config_sha256
    manifest["git"] = _git_state()
    manifest["membership_sha256"] = {s: membership_sha256(rows[s]) for s in SPLITS}
    manifest["split_sizes"] = summary["split_sizes"]
    manifest["per_category"] = summary["per_category"]
    manifest["families_by_split"] = {s: sorted({c.family_key for c in rows[s]}) for s in SPLITS}
    manifest["leak_audit"] = leaks
    manifest["artifacts"] = {name: sha256_file(out_dir / name) for name in ("candidate_preview.csv",)}
    (out_dir / "split_manifest.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    return summary | {"archive": str(archive.relative_to(AI_ROOT)), "stale_human_labels": len(stale)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["audit", "build", "patch-check", "patch"])
    parser.add_argument("--conf", default=str(DEFAULT_CONF))
    parser.add_argument("--force", action="store_true", help="overwrite a manifest with different membership")
    parser.add_argument("--source-dir", help="patch: newer DI export dir (prod_cleaned_reviews.csv, dim_products.csv)")
    args = parser.parse_args(argv)
    cfg, config_sha = load_config(Path(args.conf))
    if args.command.startswith("patch"):
        if not args.source_dir:
            parser.error("patch needs --source-dir")
        try:
            result = patch(cfg, config_sha, args.source_dir, write=args.command == "patch")
        except FeasibilityError as exc:
            print(json.dumps({"status": "BLOCKED", "error": str(exc)}, ensure_ascii=False))
            return 2
        print(json.dumps(result, indent=2, ensure_ascii=False))
        return 0
    try:
        manifest = build(cfg, config_sha, write=args.command == "build", force=args.force)
    except FeasibilityError as exc:
        print(json.dumps({"status": "BLOCKED", "error": str(exc)}, ensure_ascii=False))
        return 2
    keys = ("funnel", "split_sizes", "train_quota", "near_dup_skipped", "leak_audit", "membership_sha256")
    print(
        json.dumps({k: manifest[k] for k in keys} | {"test_audit_sha256": manifest["test_audit"]["sha256"]}, indent=2)
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
