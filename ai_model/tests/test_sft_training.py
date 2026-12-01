"""AI-SFT-02: data/masking, LoRA targets, metrics, bootstrap, bundle isolation, prediction-set isolation."""

import json
from argparse import Namespace

import pytest

from eval.sft_metrics import paired_bootstrap, review_counts, score
from src.preprocess import prepare_text
from src.prompt import build_messages
from tests.conftest import AI_ROOT

WEIGHTS = AI_ROOT / "weights" / "Qwen3.5-2B"
CONF = AI_ROOT / "conf" / "sft_train_v1.yaml"


def P(*t):
    return [{"aspect_id": a, "sentiment": s, "evidence_text": e} for a, s, e in t]


def rec(status, preds=None, raw='{"predictions": []}'):
    return {"status": status, "predictions": preds, "calls": [{"raw_content": raw}]}


# ---------------------------------------------------------------- data, prompt parity, masking


def test_completion_is_canonical_json_only():
    from training.data import target_json

    out = target_json(
        P(("durability", "negative", "broke"))
        + [{"aspect_id": "x", "sentiment": "neutral", "evidence_text": "y", "extra": 1}][:0]
    )
    assert json.loads(out) == {
        "predictions": [{"aspect_id": "durability", "sentiment": "negative", "evidence_text": "broke"}]
    }
    assert list(json.loads(out)["predictions"][0]) == ["aspect_id", "sentiment", "evidence_text"]


def test_examples_use_canonical_messages(taxonomy):
    from training.data import build_examples

    r = {"review_key": "k", "category_id": "cable", "text": "  Frayed  after a week. ", "predictions": []}
    (ex,) = build_examples([r], taxonomy, 1500)
    assert ex["messages"] == build_messages(prepare_text(r["text"], 1500), "cable", taxonomy)
    assert "rating" not in json.dumps(ex) and ex["completion"] == '{"predictions": []}'


@pytest.fixture(scope="module")
def tokenizer():
    transformers = pytest.importorskip("transformers")
    if not (WEIGHTS / "tokenizer.json").exists():
        pytest.skip("local Qwen3.5-2B tokenizer not available")
    return transformers.AutoTokenizer.from_pretrained(str(WEIGHTS))


def test_prompt_tokens_equal_inference_prompt_and_mask(tokenizer, taxonomy):
    from training.data import IGNORE_INDEX, encode, generation_prompt

    msgs = build_messages(prepare_text("Charges fast but gets hot.", 1500), "wired_charger", taxonomy)
    completion = json.dumps({"predictions": P(("charging_speed", "positive", "Charges fast"))})
    e = encode(tokenizer, "k", msgs, completion)
    infer = tokenizer(generation_prompt(tokenizer, msgs), add_special_tokens=False)["input_ids"]
    assert e.input_ids[: e.prompt_len] == infer  # training prompt == the prompt vLLM/HF generate from
    assert all(x == IGNORE_INDEX for x in e.labels[: e.prompt_len])
    assert e.labels[e.prompt_len :] == e.input_ids[e.prompt_len :]
    assert e.labels[-1] == tokenizer.convert_tokens_to_ids("<|im_end|>")
    full = tokenizer.apply_chat_template(
        msgs + [{"role": "assistant", "content": completion}], tokenize=False, enable_thinking=False
    )
    assert tokenizer.decode(e.input_ids) == full.rstrip("\n")


def test_too_long_examples_raise_instead_of_truncating(tokenizer, taxonomy):
    from training.data import SequenceTooLong, build_examples, encode_all

    ex = build_examples(
        [{"review_key": "k", "category_id": "cable", "text": "word " * 200, "predictions": []}], taxonomy, 1500
    )
    with pytest.raises(SequenceTooLong):
        encode_all(tokenizer, ex, 64)
    enc, stats = encode_all(tokenizer, ex, 4096)
    assert stats["examples"] == 1 and stats["supervised_tokens"] == enc[0].completion_len


def test_collator_pads_labels_with_ignore_index():
    pytest.importorskip("torch")
    from training.data import IGNORE_INDEX, Collator, Encoded

    b = Collator(0)([Encoded("a", [1, 2, 3], [-100, 2, 3], 1, 2), Encoded("b", [4], [4], 0, 1)])
    assert b["labels"][1].tolist() == [4, IGNORE_INDEX, IGNORE_INDEX] and b["attention_mask"][1].tolist() == [1, 0, 0]


# ---------------------------------------------------------------- LoRA targets / frozen params


@pytest.fixture(scope="module")
def meta_model():
    torch = pytest.importorskip("torch")
    transformers = pytest.importorskip("transformers")
    if not (WEIGHTS / "config.json").exists():
        pytest.skip("local Qwen3.5-2B config not available")
    cfg = transformers.AutoConfig.from_pretrained(str(WEIGHTS))
    with torch.device("meta"):
        return transformers.AutoModelForImageTextToText.from_config(cfg, dtype=torch.bfloat16)


def test_lora_targets_are_language_model_only(meta_model):
    import yaml

    from training.lora import expected_lora_parameters, target_modules

    cfg = yaml.safe_load(CONF.read_text())
    names = target_modules(meta_model, cfg["lora"]["target_regex"])
    assert len(names) == cfg["lora"]["expected_target_modules"] == 186
    assert all(n.startswith("model.language_model.layers.") for n in names)
    assert not [n for n in names if "visual" in n or n.endswith("lm_head")]
    assert {n.rsplit(".", 1)[1] for n in names} == {
        "q_proj", "k_proj", "v_proj", "o_proj", "in_proj_qkv", "in_proj_z", "in_proj_b", "in_proj_a", "out_proj",
        "gate_proj", "up_proj", "down_proj",
    }  # fmt: skip
    assert expected_lora_parameters(meta_model, names, 16) == 16_819_200
    with pytest.raises(ValueError, match="outside the language model"):
        target_modules(meta_model, r"^model\.visual\.blocks\.0\.attn\.qkv$")


def test_check_trainable_rejects_base_or_vision_params():
    torch = pytest.importorskip("torch")
    from training.lora import check_trainable

    class M(torch.nn.Module):
        def __init__(self):
            super().__init__()
            self.language_model = torch.nn.ModuleDict({"lora_A": torch.nn.Linear(2, 2, bias=False)})
            self.visual = torch.nn.Linear(2, 2, bias=False)

    m = M()
    m.visual.weight.requires_grad = False
    assert check_trainable(m, 4)["trainable_parameters"] == 4
    m.visual.weight.requires_grad = True
    with pytest.raises(ValueError, match="unexpected trainable"):
        check_trainable(m, 8)


# ---------------------------------------------------------------- metrics + bootstrap


def test_metric_counts_and_failures_are_not_excluded():
    gold = {
        "a": P(("durability", "negative", "x"), ("price_value", "positive", "y")),
        "b": [],
        "c": P(("noise", "negative", "z")),
    }
    pred = {
        "a": rec("ok", P(("durability", "negative", "x"), ("price_value", "negative", "y"))),
        "b": rec("ok", []),
        "c": rec("runtime_error", None, raw=None),
    }
    m = score(gold, pred, ["a", "b", "c"])
    assert (m["aspect_precision"], m["aspect_recall"]) == (1.0, 2 / 3)
    assert (m["joint_precision"], m["joint_recall"]) == (0.5, 1 / 3)
    assert m["negative_precision"] == 0.5 and m["negative_recall"] == 0.5
    assert m["empty_accuracy"] == 1.0 and m["exact_match"] == 1 / 3 and m["multi_aspect_recall"] == 1.0
    assert m["runtime_error_rate"] == 1 / 3 and m["json_validity"] == 2 / 3
    assert review_counts([], rec("invalid_output", None))["invalid"] == 1


def test_paired_bootstrap_is_reproducible_and_signed():
    pytest.importorskip("numpy")
    keys = [f"k{i}" for i in range(40)]
    gold = {k: P(("durability", "negative", "x")) for k in keys}
    e0 = {k: rec("ok", [] if i % 2 else P(("durability", "negative", "x"))) for i, k in enumerate(keys)}
    e1 = {k: rec("ok", P(("durability", "negative", "x"))) for k in keys}
    a = paired_bootstrap(gold, e0, e1, keys, metrics=("joint_f1",), n=500, seed=42)
    b = paired_bootstrap(gold, e0, e1, keys, metrics=("joint_f1",), n=500, seed=42)
    assert a == b and a["metrics"]["joint_f1"]["diff"] > 0 and a["metrics"]["joint_f1"]["verdict"] == "improved"


# ---------------------------------------------------------------- bundle isolation


BUNDLE = AI_ROOT / "outputs" / "absa_sft_v1" / "colab_bundle"


def test_bundle_scan_rejects_test_content_and_unlisted_files(tmp_path):
    from training.bundle import scan_for_test_content

    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "train.jsonl").write_text('{"review_key": "TESTKEY"}\n')
    with pytest.raises(ValueError, match="test content"):
        scan_for_test_content(tmp_path, {"TESTKEY"}, [])
    (tmp_path / "data" / "train.jsonl").write_text('{"review_key": "ok"}\n')
    (tmp_path / "data" / "test_teacher_proxy.jsonl").write_text("{}\n")
    with pytest.raises(ValueError, match="not allowed"):
        scan_for_test_content(tmp_path, set(), [])


@pytest.mark.skipif(not (BUNDLE / "data" / "bundle_manifest.json").exists(), reason="bundle not built")
def test_real_bundle_is_train_val_only():
    from eval.sft_dataset import read_preview
    from training.bundle import ALLOWED

    files = {f.relative_to(BUNDLE).as_posix() for f in BUNDLE.rglob("*") if f.is_file()}
    assert files <= ALLOWED
    rows = read_preview(AI_ROOT / "data" / "absa_sft_v1" / "candidate_preview.csv")
    test_keys = {r["review_key"] for r in rows if r["split"] == "test"}
    train = [json.loads(x) for x in (BUNDLE / "data" / "train.jsonl").read_text().splitlines()]
    val = [json.loads(x) for x in (BUNDLE / "data" / "val.jsonl").read_text().splitlines()]
    assert (len(train), len(val)) == (4000, 500)
    assert {r["split"] for r in train} == {"train"} and {r["split"] for r in val} == {"val"}
    assert not test_keys & {r["review_key"] for r in train + val}
    manifest = json.loads((BUNDLE / "data" / "bundle_manifest.json").read_text())
    assert "test" not in json.dumps(manifest["dataset_sha256"])


# ---------------------------------------------------------------- prediction-set isolation


def test_e1_uses_its_own_outputs_and_prediction_set():
    import tomllib

    from eval.zero_shot import E1_OUTPUT_NAMES, OUTPUT_NAMES

    assert not set(E1_OUTPUT_NAMES.values()) & set(OUTPUT_NAMES.values())
    runtime = tomllib.loads((AI_ROOT / "conf" / "runtime.toml").read_text())
    assert runtime["prediction_set"]["id"] == "qwen35_2b_prompt_v1_taxonomy_v2"  # active set untouched


def test_e1_test_requires_frozen_selection(tmp_path):
    from eval.zero_shot import run

    args = Namespace(conf=str(AI_ROOT / "conf" / "sft_v1.yaml"), phases="test", lora_adapter=str(tmp_path),
                     selection_frozen=None, keys_file=None, replace_frozen=False)  # fmt: skip
    with pytest.raises(PermissionError, match="frozen"):
        run(args)


def test_training_arguments_match_installed_transformers():
    """Every keyword train.py passes to TrainingArguments must exist in the pinned transformers (5.19)."""
    import inspect
    import re

    transformers = pytest.importorskip("transformers")
    src = (AI_ROOT / "training" / "train.py").read_text()
    block = src[src.index("targs = TrainingArguments(") : src.index("trainer = Trainer(")]
    used = set(re.findall(r"\n\s+(\w+)=", block))
    accepted = set(inspect.signature(transformers.TrainingArguments.__init__).parameters)
    assert used <= accepted, used - accepted


def test_training_config_keeps_the_locked_scientific_settings():
    import yaml

    t = yaml.safe_load(CONF.read_text())
    tr, lora = t["training"], t["lora"]
    assert tr["per_device_batch_size"] * tr["gradient_accumulation_steps"] == 16
    assert (tr["epochs"], tr["learning_rate"], tr["max_seq_len"], tr["seed"]) == (2, 1e-4, 1536, 42)
    assert (lora["r"], lora["alpha"], lora["dropout"]) == (16, 32, 0.05)
    assert tr["gradient_checkpointing"] is True and tr["packing"] is False
    assert tr["save_steps"] % tr["eval_loss_steps"] == 0
