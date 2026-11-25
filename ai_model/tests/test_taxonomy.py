"""Taxonomy v1 phải trùng aspect ID và ma trận áp dụng đang có trong backend (không tự thêm aspect)."""

import ast
import json

import pytest
from pydantic import ValidationError

from src.contracts import CategoryId
from src.taxonomy import DEFAULT_TAXONOMY_PATH, parse_taxonomy
from tests.conftest import SEED_DATA


def _seed_literals() -> dict:
    """Đọc ASPECTS và APPLICABLE trong seed_data.py bằng AST (không import backend)."""
    tree = ast.parse(SEED_DATA.read_text(encoding="utf-8"))
    values = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            if name in {"ASPECTS", "APPLICABLE"}:
                values[name] = ast.literal_eval(node.value)
    return values


def _raw() -> dict:
    return json.loads(DEFAULT_TAXONOMY_PATH.read_text(encoding="utf-8"))


def test_taxonomy_loads_with_version(taxonomy):
    assert taxonomy.version == "taxonomy_v1"
    assert set(taxonomy.categories) == set(CategoryId)


def test_aspects_match_backend_seed(taxonomy):
    seed = _seed_literals()
    assert [(a.aspect_id, a.display_name, a.description) for a in taxonomy.aspects.values()] == seed["ASPECTS"]


def test_applicability_matches_backend_seed(taxonomy):
    seed = _seed_literals()
    assert {c.value: set(ids) for c, ids in taxonomy.categories.items()} == seed["APPLICABLE"]


def test_every_aspect_has_definition(taxonomy):
    for aspect in taxonomy.aspects.values():
        assert aspect.definition.strip() and aspect.description.strip() and aspect.display_name.strip()


@pytest.mark.parametrize(
    ("category", "aspect_id", "expected"),
    [
        ("charger", "thermal_behavior", True),
        ("charger", "sound_quality", False),
        ("cable", "thermal_behavior", False),
        ("earphones", "connectivity", True),
        ("power_bank", "battery_capacity", True),
        ("earphones", "charging_speed", False),
    ],
)
def test_is_applicable(taxonomy, category, aspect_id, expected):
    assert taxonomy.is_applicable(category, aspect_id) is expected


def test_applicability_matrix_is_explicit_true_false(taxonomy):
    matrix = taxonomy.applicability_matrix()
    assert len(matrix) == len(CategoryId) * len(taxonomy.aspects)
    assert ("cable", "battery_capacity", False) in matrix
    assert ("earphones", "comfort", True) in matrix


def _mutate(fn) -> dict:
    data = _raw()
    fn(data)
    return data


@pytest.mark.parametrize(
    "mutation",
    [
        lambda d: d["categories"]["cable"].append("noise_level"),  # aspect lạ
        lambda d: d["aspects"].append(dict(d["aspects"][0])),  # trùng aspect_id
        lambda d: d["categories"].pop("earphones"),  # thiếu category
        lambda d: d["categories"].update({"laptop": ["price_value"]}),  # category ngoài DB
        lambda d: d["aspects"][0].update({"definition": "  "}),  # định nghĩa rỗng
        lambda d: d["categories"].update({"cable": []}),  # category không có aspect
        lambda d: d["aspects"][0].update({"aspect_id": "Charging Speed"}),  # ID sai định dạng
    ],
)
def test_invalid_taxonomy_is_rejected(mutation):
    with pytest.raises(ValidationError):
        parse_taxonomy(_mutate(mutation))


# --- taxonomy_v2 (5 ngành, đã duyệt 2026-11-24; chưa nối runtime vì CategoryId vẫn là 4 ngành của DB) ---
TAXONOMY_V2_PATH = DEFAULT_TAXONOMY_PATH.with_name("taxonomy_v2.json")
V2_CORE = {"durability", "build_quality", "compatibility", "price_value", "customer_support", "safety_hazard"}


def test_taxonomy_v2_is_consistent():
    import re

    data = json.loads(TAXONOMY_V2_PATH.read_text(encoding="utf-8"))
    assert data["taxonomy_version"] == "taxonomy_v2"
    ids = [a["aspect_id"] for a in data["aspects"]]
    assert len(ids) == len(set(ids)) == 22
    assert all(re.fullmatch(r"[a-z][a-z0-9_]*", i) for i in ids)
    assert all(a[k].strip() for a in data["aspects"] for k in ("display_name", "definition"))
    cats = data["categories"]
    assert set(cats) == {"wired_charger", "wireless_charger", "power_bank", "cable", "phone_case"}
    used = set()
    for category, aspect_ids in cats.items():
        assert 1 <= len(aspect_ids) <= 10 and len(aspect_ids) == len(set(aspect_ids)), category
        assert set(aspect_ids) <= set(ids), category
        used |= set(aspect_ids)
    assert used == set(ids)  # mọi aspect đều được dùng
    assert V2_CORE - {"customer_support", "safety_hazard"} <= set(cats["phone_case"])
    assert not {"customer_support", "safety_hazard"} & set(cats["phone_case"])
    for category in cats.keys() - {"phone_case"}:
        assert V2_CORE - {"build_quality"} <= set(cats[category]), category
