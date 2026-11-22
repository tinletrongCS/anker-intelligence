from collections import defaultdict

from sqlalchemy.orm import Session

from repositories import catalog_repository
from schemas.base_schema import ApiResponse, Meta
from schemas.taxonomy_schema import ApplicabilityItem, AspectItem, CategoryItem, TaxonomyData


def get_taxonomy(db: Session, prediction_set_id: str | None) -> ApiResponse[TaxonomyData]:
    categories = catalog_repository.list_categories(db)
    by_category: dict[str, list[str]] = defaultdict(list)
    for category_id, aspect_id in catalog_repository.list_applicable_pairs(db):
        by_category[category_id].append(aspect_id)

    data = TaxonomyData(
        categories=[CategoryItem.model_validate(row) for row in categories],
        aspects=[AspectItem.model_validate(row) for row in catalog_repository.list_aspects(db)],
        applicability=[
            ApplicabilityItem(category_id=row.category_id, aspect_ids=by_category.get(row.category_id, []))
            for row in categories
        ],
    )
    return ApiResponse[TaxonomyData](data=data, meta=Meta(prediction_set_id=prediction_set_id))
