"""Taxonomy v2 (5 ngành, đã duyệt 2026-11-24): nhất quán nội bộ và trùng với bản backend đang dùng.

Backend (origin/main) đọc docs/taxonomy_v2.json và nạp DB bằng migration 004_taxonomy_v2.sql. Hai file đó chưa có
trong worktree của nhánh ai_model, nên các test đối chiếu sẽ skip khi thiếu file (không tự kéo nhánh khác về).
"""

import json
import re

import pytest
from pydantic import ValidationError

from src.contracts import CategoryId
from src.taxonomy import DEFAULT_TAXONOMY_PATH, parse_taxonomy
from tests.conftest import BACKEND_TAXONOMY, MIGRATION_TAXONOMY_V2

CORE = {"durability", "build_quality", "compatibility", "price_value", "customer_support", "safety_hazard"}


def _raw() -> dict:
    return json.loads(DEFAULT_TAXONOMY_PATH.read_text(encoding="utf-8"))


def test_taxonomy_loads_with_version(taxonomy):
    assert DEFAULT_TAXONOMY_PATH.name == "taxonomy_v2.json"
    assert taxonomy.version == "taxonomy_v2"
    assert set(taxonomy.categories) == set(CategoryId)


def test_taxonomy_v2_shape():
    data = _raw()
    ids = [a["aspect_id"] for a in data["aspects"]]
    assert len(ids) == len(set(ids)) == 22
    cats = data["categories"]
    assert set(cats) == {"wired_charger", "wireless_charger", "power_bank", "cable", "phone_case"}
    for category, aspect_ids in cats.items():
        assert 1 <= len(aspect_ids) <= 10 and len(aspect_ids) == len(set(aspect_ids)), category
    assert {a for ids_ in cats.values() for a in ids_} == set(ids)  # mọi aspect đều được dùng
    assert not {"customer_support", "safety_hazard"} & set(cats["phone_case"])
    for category in cats.keys() - {"phone_case"}:
        assert CORE - {"build_quality"} <= set(cats[category]), category


def test_every_aspect_has_definition(taxonomy):
    for aspect in taxonomy.aspects.values():
        assert aspect.definition.strip() and aspect.display_name.strip()
        assert aspect.description == aspect.definition  # = dim_aspect.description trong migration 004


@pytest.mark.skipif(not BACKEND_TAXONOMY.exists(), reason="docs/taxonomy_v2.json chưa có trong worktree")
def test_matches_backend_taxonomy_file():
    assert json.loads(BACKEND_TAXONOMY.read_text(encoding="utf-8")) == _raw()


@pytest.mark.skipif(not MIGRATION_TAXONOMY_V2.exists(), reason="004_taxonomy_v2.sql chưa có trong worktree")
def test_matches_migration_004(taxonomy):
    sql = MIGRATION_TAXONOMY_V2.read_text(encoding="utf-8")
    aspects = re.findall(r"\('([a-z_]+)', '[^']*', '(?:[^']|'')*', 'taxonomy_v2'\)", sql)
    assert aspects == list(taxonomy.aspects)
    for category, aspect_ids in taxonomy.categories.items():
        block = re.search(rf"WHEN '{category.value}' THEN a\.aspect_id IN \(([^)]*)\)", sql)
        assert block, category
        assert re.findall(r"'([a-z_]+)'", block.group(1)) == list(aspect_ids)


@pytest.mark.parametrize(
    ("category", "aspect_id", "expected"),
    [
        ("wired_charger", "thermal_behavior", True),
        ("wired_charger", "protection", False),
        ("cable", "thermal_behavior", False),
        ("wireless_charger", "placement_alignment", True),
        ("power_bank", "battery_capacity", True),
        ("phone_case", "safety_hazard", False),
    ],
)
def test_is_applicable(taxonomy, category, aspect_id, expected):
    assert taxonomy.is_applicable(category, aspect_id) is expected


def test_applicability_matrix_is_explicit_true_false(taxonomy):
    matrix = taxonomy.applicability_matrix()
    assert len(matrix) == len(CategoryId) * len(taxonomy.aspects)
    assert ("cable", "battery_capacity", False) in matrix
    assert ("phone_case", "grip_feel", True) in matrix


def _mutate(fn) -> dict:
    data = _raw()
    fn(data)
    return data


@pytest.mark.parametrize(
    "mutation",
    [
        lambda d: d["categories"]["cable"].append("noise_level"),  # aspect lạ
        lambda d: d["aspects"].append(dict(d["aspects"][0])),  # trùng aspect_id
        lambda d: d["categories"].pop("phone_case"),  # thiếu category
        lambda d: d["categories"].update({"laptop": ["price_value"]}),  # category ngoài DB
        lambda d: d["categories"].update({"wall_car_charger": ["price_value"]}),  # tên cũ đã đổi
        lambda d: d["aspects"][0].update({"definition": "  "}),  # định nghĩa rỗng
        lambda d: d["categories"].update({"cable": []}),  # category không có aspect
        lambda d: d["aspects"][0].update({"aspect_id": "Charging Speed"}),  # ID sai định dạng
        lambda d: d["aspects"][0].update({"confidence": 0.9}),  # field lạ
    ],
)
def test_invalid_taxonomy_is_rejected(mutation):
    with pytest.raises(ValidationError):
        parse_taxonomy(_mutate(mutation))
