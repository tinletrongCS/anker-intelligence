import inspect

from src.contracts import Sentiment
from src.preprocess import prepare_text
from src.prompt import SYSTEM_PROMPT, build_messages, build_output_schema, build_response_format


def test_messages_contain_category_aspects_with_definitions(taxonomy):
    messages = build_messages(prepare_text("Pin trâu, đeo êm tai"), "earphones", taxonomy)
    assert [m["role"] for m in messages] == ["system", "user"]
    user = messages[1]["content"]
    for aspect in taxonomy.applicable("earphones"):
        assert aspect.aspect_id in user and aspect.definition in user
    assert "thermal_behavior" not in user  # không áp dụng cho tai nghe
    assert "<review>\nPin trâu, đeo êm tai\n</review>" in user


def test_rules_cover_required_behaviour():
    text = SYSTEM_PROMPT.lower()
    assert '{"predictions": []}' in SYSTEM_PROMPT
    assert "explicitly" in text and "copied exactly" in text
    assert "no confidence" in text


def test_prompt_has_no_rating_input():
    assert "rating" not in inspect.signature(build_messages).parameters
    assert "rating" not in SYSTEM_PROMPT.lower()


def test_schema_restricts_aspects_per_category(taxonomy):
    schema = build_output_schema("cable", taxonomy)
    item = schema["properties"]["predictions"]["items"]
    assert item["properties"]["aspect_id"]["enum"] == list(taxonomy.applicable_ids("cable"))
    assert item["properties"]["sentiment"]["enum"] == [s.value for s in Sentiment]
    assert item["required"] == ["aspect_id", "sentiment", "evidence_text"]
    assert item["additionalProperties"] is False and schema["additionalProperties"] is False
    assert "confidence" not in str(schema)


def test_response_format_uses_json_schema(taxonomy):
    fmt = build_response_format("charger", taxonomy)
    assert fmt["type"] == "json_schema"
    assert fmt["json_schema"]["strict"] is True
    assert fmt["json_schema"]["schema"] == build_output_schema("charger", taxonomy)
