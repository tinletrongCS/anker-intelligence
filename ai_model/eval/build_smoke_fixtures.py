"""Dựng tập review smoke cho benchmark serving (S1–S4) từ dữ liệu MINH HỌA của backend.

Nguồn: backend/scripts/fixtures/seed_data.py (REVIEWS + EDITED_REVIEW), đọc bằng AST, không import backend.
Đây là review viết tay để dev, KHÔNG phải dữ liệu thật và KHÔNG có nhãn gold: chỉ dùng đo VRAM, latency,
throughput, JSON validity. Không dùng để kết luận chất lượng ABSA (G2).

Seed của backend trong worktree này còn dùng category taxonomy_v1: ``charger`` được đổi thành ``wired_charger``
(taxonomy_v2), review ``earphones`` bị bỏ vì taxonomy_v2 không có ngành tai nghe.

    python -m eval.build_smoke_fixtures   # ghi lại eval/fixtures/smoke_reviews.jsonl (tất định)
"""

from __future__ import annotations

import ast
import hashlib
import json
from pathlib import Path

from src.contracts import REQUEST_SCHEMA_VERSION, ReviewInput

AI_ROOT = Path(__file__).resolve().parents[1]
SEED_DATA = AI_ROOT.parent / "backend" / "scripts" / "fixtures" / "seed_data.py"
OUTPUT = AI_ROOT / "eval" / "fixtures" / "smoke_reviews.jsonl"
# category taxonomy_v1 trong seed -> taxonomy_v2; None = không có ngành tương ứng, bỏ review
LEGACY_CATEGORY = {"charger": "wired_charger", "earphones": None}


def _seed_tree() -> dict[str, ast.AST]:
    tree = ast.parse(SEED_DATA.read_text(encoding="utf-8"))
    return {
        node.targets[0].id: node.value
        for node in tree.body
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
    }


def build_requests() -> list[ReviewInput]:
    nodes = _seed_tree()
    products = ast.literal_eval(nodes["PRODUCTS"])  # [(category_id, product_name), ...]
    texts: list[tuple[int, int, str]] = []  # (review_no, product_no, text)
    for n, call in enumerate(nodes["REVIEWS"].elts, start=1):
        assert isinstance(call, ast.Call) and call.func.id == "R"
        texts.append((n, ast.literal_eval(call.args[0]), ast.literal_eval(call.args[3])))
    # EDITED_REVIEW chứa tên biến (P, N...) trong nhãn, nên chỉ đọc các phần là hằng số
    edited = dict(
        zip((ast.literal_eval(k) for k in nodes["EDITED_REVIEW"].keys), nodes["EDITED_REVIEW"].values, strict=True)
    )
    product_no = ast.literal_eval(edited["product"])
    n = len(texts) + 1
    for revision in ("first", "second"):  # hai revision của cùng một review (nội dung bị sửa)
        texts.append((n, product_no, ast.literal_eval(edited[revision].elts[1])))

    requests = []
    for review_no, product_no, text in texts:
        if not text.strip():
            continue  # review không có text không được gửi cho AI
        category = products[product_no - 1][0]
        category = LEGACY_CATEGORY.get(category, category)
        if category is None:
            continue
        requests.append(
            ReviewInput(
                schema_version=REQUEST_SCHEMA_VERSION,
                review_key=f"seed:shop:rv_{review_no:03d}",
                content_hash="sha256:" + hashlib.sha256(text.encode()).hexdigest(),
                category_id=category,
                text=text,
            )
        )
    return requests


def main() -> None:
    lines = [r.model_dump_json(exclude_none=True) for r in build_requests()]
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(json.dumps({"output": str(OUTPUT.relative_to(AI_ROOT)), "reviews": len(lines)}))


if __name__ == "__main__":
    main()
