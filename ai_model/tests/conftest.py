import json
from pathlib import Path

import pytest

from src.core import CoreConfig
from src.llm_client import LLMConfig
from src.taxonomy import Taxonomy, load_taxonomy

AI_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = AI_ROOT.parent
MIGRATIONS = REPO_ROOT / "database" / "migrations"
SEED_DATA = REPO_ROOT / "backend" / "scripts" / "fixtures" / "seed_data.py"
# Backend đọc docs/taxonomy_v2.json và migration 004 (có trên origin/main). Worktree có thể chưa có hai file này.
BACKEND_TAXONOMY = REPO_ROOT / "docs" / "taxonomy_v2.json"
MIGRATION_TAXONOMY_V2 = MIGRATIONS / "004_taxonomy_v2.sql"

# Cấu hình tường minh cho unit test, không phụ thuộc giá trị đang đặt trong conf/runtime.toml
TEST_LLM = LLMConfig(
    base_url="http://vllm.test",
    model="qwen3.5-2b",
    timeout_s=5.0,
    temperature=0.0,
    max_attempts=3,
    backoff_s=1.0,
    backoff_max_s=8.0,
)
TEST_CORE = CoreConfig(
    prediction_set_id="qwen35_2b_prompt_v1_taxonomy_v2", max_chars=1500, max_tokens=384, length_retry_max_tokens=768
)


@pytest.fixture(scope="session")
def taxonomy() -> Taxonomy:
    return load_taxonomy()


@pytest.fixture
def request_payload() -> dict:
    return {
        "schema_version": "absa_request_v1",
        "review_key": "source:shop:rv_123",
        "content_hash": "sha256:9f2c",
        "category_id": "wired_charger",
        "text": "Sạc nhanh nhưng nóng.",
    }


def model_json(*predictions: tuple[str, str, str]) -> str:
    """Chuỗi JSON giống output của model."""
    return json.dumps(
        {"predictions": [{"aspect_id": a, "sentiment": s, "evidence_text": e} for a, s, e in predictions]},
        ensure_ascii=False,
    )
