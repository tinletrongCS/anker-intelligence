"""Taxonomy aspect theo category: nạp từ conf/taxonomy_v2.json và kiểm tra tính nhất quán.

ID aspect phải trùng dim_aspect.aspect_id và aspect_applicability trong DB (004_taxonomy_v2.sql).
File giống hệt docs/taxonomy_v2.json mà backend đọc (backend/core/taxonomy.py).
Module này chỉ đọc file, không ghi DB.
"""

# src/taxonomy.py
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated

from pydantic import BaseModel, ConfigDict, StringConstraints, model_validator

from .contracts import AspectId, CategoryId

DEFAULT_TAXONOMY_PATH = Path(__file__).resolve().parents[1] / "conf" / "taxonomy_v2.json"

NonBlank = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class _AspectEntry(BaseModel):
    model_config = ConfigDict(extra="forbid")

    aspect_id: AspectId
    display_name: NonBlank
    description: NonBlank | None = None  # taxonomy_v2 không có; dim_aspect.description = definition (migration 004)
    definition: NonBlank


class _TaxonomyFile(BaseModel):
    model_config = ConfigDict(extra="forbid")

    taxonomy_version: NonBlank
    status: NonBlank | None = None
    source: NonBlank | None = None
    aspects: list[_AspectEntry]
    categories: dict[CategoryId, list[AspectId]]

    @model_validator(mode="after")
    def _consistent(self) -> _TaxonomyFile:
        ids = [a.aspect_id for a in self.aspects]
        duplicates = sorted({i for i in ids if ids.count(i) > 1})
        if duplicates:
            raise ValueError(f"aspect_id bị trùng: {duplicates}")
        missing_categories = set(CategoryId) - set(self.categories)
        if missing_categories:
            raise ValueError(f"thiếu category: {sorted(missing_categories)}")
        known = set(ids)
        used: set[str] = set()
        for category, aspect_ids in self.categories.items():
            if not aspect_ids:
                raise ValueError(f"category {category} không có aspect nào")
            if len(aspect_ids) != len(set(aspect_ids)):
                raise ValueError(f"category {category} có aspect trùng")
            unknown = set(aspect_ids) - known
            if unknown:
                raise ValueError(f"category {category} dùng aspect không có trong danh sách: {sorted(unknown)}")
            used.update(aspect_ids)
        unused = known - used
        if unused:
            raise ValueError(f"aspect không áp dụng cho category nào: {sorted(unused)}")
        return self


@dataclass(frozen=True)
class Aspect:
    aspect_id: str
    display_name: str
    description: str  # = dim_aspect.description
    definition: str  # hướng dẫn cho prompt và người gán nhãn


@dataclass(frozen=True)
class Taxonomy:
    version: str
    aspects: dict[str, Aspect]
    categories: dict[CategoryId, tuple[str, ...]]

    def applicable(self, category: CategoryId | str) -> tuple[Aspect, ...]:
        """Các aspect áp dụng cho category, theo thứ tự trong file."""
        return tuple(self.aspects[a] for a in self.categories[CategoryId(category)])

    def applicable_ids(self, category: CategoryId | str) -> tuple[str, ...]:
        return self.categories[CategoryId(category)]

    def is_known(self, aspect_id: str) -> bool:
        return aspect_id in self.aspects

    def is_applicable(self, category: CategoryId | str, aspect_id: str) -> bool:
        return aspect_id in self.categories[CategoryId(category)]

    def applicability_matrix(self) -> list[tuple[str, str, bool]]:
        """(category_id, aspect_id, applicable) cho MỌI cặp, đúng dạng bảng aspect_applicability (TRUE/FALSE rõ)."""
        return [
            (category.value, aspect_id, aspect_id in self.categories[category])
            for category in CategoryId
            for aspect_id in self.aspects
        ]


def parse_taxonomy(data: dict) -> Taxonomy:
    parsed = _TaxonomyFile.model_validate(data)
    aspects = {
        a.aspect_id: Aspect(a.aspect_id, a.display_name, a.description or a.definition, a.definition)
        for a in parsed.aspects
    }
    categories = {category: tuple(ids) for category, ids in parsed.categories.items()}
    return Taxonomy(version=parsed.taxonomy_version, aspects=aspects, categories=categories)


def load_taxonomy(path: Path | str = DEFAULT_TAXONOMY_PATH) -> Taxonomy:
    return parse_taxonomy(json.loads(Path(path).read_text(encoding="utf-8")))
