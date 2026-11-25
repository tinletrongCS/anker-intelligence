import json

from core.config import PROJECT_ROOT

_taxonomy = json.loads((PROJECT_ROOT / "docs" / "taxonomy_v2.json").read_text(encoding="utf-8"))
TAXONOMY_VERSION = _taxonomy["taxonomy_version"]
CATEGORY_ASPECTS = _taxonomy["categories"]
