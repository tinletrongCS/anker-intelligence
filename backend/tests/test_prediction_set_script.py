"""scripts.prediction_set: chỉ nhận taxonomy hiện hành và luôn giữ đúng một set active."""

import pytest
from sqlalchemy import func, select

from core.taxonomy import TAXONOMY_VERSION
from models.absa_model import PredictionSet
from scripts.prediction_set import activate, list_sets, register

MODEL = "Qwen/Qwen3.5-2B@abc"


def _active_ids(db):
    return db.scalars(select(PredictionSet.prediction_set_id).where(PredictionSet.is_active)).all()


def test_register_is_idempotent_and_inactive_by_default(db):
    assert register(db, "ps_new", MODEL, "prompt_v1", TAXONOMY_VERSION) is True
    assert register(db, "ps_new", MODEL, "prompt_v1", TAXONOMY_VERSION) is False
    assert db.get(PredictionSet, "ps_new").is_active is False
    assert _active_ids(db) == ["ps_seed_v2"]


def test_register_rejects_changed_components_and_other_taxonomy(db):
    register(db, "ps_new", MODEL, "prompt_v1", TAXONOMY_VERSION)
    with pytest.raises(ValueError, match="phải đổi id"):
        register(db, "ps_new", MODEL, "prompt_v2", TAXONOMY_VERSION)
    with pytest.raises(ValueError, match="taxonomy"):
        register(db, "ps_old_tax", MODEL, "prompt_v1", "taxonomy_v1")


def test_activate_switches_the_single_active_set(db):
    register(db, "ps_new", MODEL, "prompt_v1", TAXONOMY_VERSION)
    activate(db, "ps_new")
    db.commit()
    assert _active_ids(db) == ["ps_new"]
    assert db.scalar(select(func.count()).select_from(PredictionSet).where(PredictionSet.is_active)) == 1


def test_activate_refuses_unknown_or_wrong_taxonomy(db):
    with pytest.raises(ValueError, match="Không có"):
        activate(db, "ps_missing")
    db.add(PredictionSet(prediction_set_id="ps_v1", model_name=MODEL, prompt_version="p", taxonomy_version="t_v1"))
    db.flush()
    with pytest.raises(ValueError, match="API chỉ nhận"):
        activate(db, "ps_v1")
    assert _active_ids(db) == ["ps_seed_v2"]


def test_list_reports_predictions_and_gold_per_set(db):
    register(db, "ps_new", MODEL, "prompt_v1", TAXONOMY_VERSION)
    sets = {s["id"]: s for s in list_sets(db)}
    assert sets["ps_seed_v2"]["active"] and sets["ps_seed_v2"]["gold_rows"] > 0
    assert sets["ps_seed_v2"]["predictions"] > 0
    assert sets["ps_new"] == sets["ps_new"] | {"active": False, "predictions": 0, "gold_rows": 0}
