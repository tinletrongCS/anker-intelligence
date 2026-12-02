from pydantic import BaseModel

from schemas.base_schema import ORMModel


class CategoryItem(ORMModel):
    category_id: str
    display_name: str


class AspectItem(ORMModel):
    aspect_id: str
    display_name: str
    description: str | None


class ApplicabilityItem(BaseModel):
    category_id: str
    aspect_ids: list[str]


class TaxonomyData(BaseModel):
    categories: list[CategoryItem]
    aspects: list[AspectItem]
    applicability: list[ApplicabilityItem]


class CategoryActivity(BaseModel):
    category_id: str
    review_count: int
    pending_count: int


class AspectActivity(BaseModel):
    category_id: str
    aspect_id: str
    mention_count: int
    positive_count: int
    negative_count: int


class TaxonomyActivity(BaseModel):
    categories: list[CategoryActivity]
    mentions: list[AspectActivity]
