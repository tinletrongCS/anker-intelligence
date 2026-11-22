from pydantic import BaseModel

from schemas.base_schema import ORMModel


class AspectMatrixItem(ORMModel):
    category_id: str
    aspect_id: str
    mention_count: int
    negative_count: int
    negative_rate: float | None


class AspectMatrixData(BaseModel):
    items: list[AspectMatrixItem]
