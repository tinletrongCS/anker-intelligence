"""SFT examples from the canonical ABSA prompt. Nothing here re-implements prompt, taxonomy or preprocessing:
messages come from ``src.prompt.build_messages(prepare_text(text), category, taxonomy)`` and the chat template is
the official one with ``enable_thinking=False`` (the same call vLLM makes for E0/E1).

Encoding = prompt tokens (exactly the inference generation prompt) + completion tokens + ``<|im_end|>``.
Loss is computed on the completion and ``<|im_end|>`` only (prompt labels = -100). Too-long examples raise;
they are never truncated or dropped.
"""

from __future__ import annotations

import json
import statistics
from dataclasses import dataclass
from pathlib import Path

from src.preprocess import prepare_text
from src.prompt import build_messages
from src.taxonomy import Taxonomy

IGNORE_INDEX = -100
TARGET_KEYS = ("aspect_id", "sentiment", "evidence_text")
END_TOKEN = "<|im_end|>"


class SequenceTooLong(ValueError):
    """At least one example exceeds max_seq_len; nothing is truncated or silently dropped."""


def read_jsonl(path: Path) -> list[dict]:
    return [json.loads(x) for x in Path(path).read_text(encoding="utf-8").splitlines() if x.strip()]


def target_json(predictions: list[dict]) -> str:
    """The completion: canonical ABSA JSON only (same key order as the response schema)."""
    return json.dumps({"predictions": [{k: p[k] for k in TARGET_KEYS} for p in predictions]}, ensure_ascii=False)


def canonical_messages(text: str, category: str, taxonomy: Taxonomy, max_chars: int) -> list[dict[str, str]]:
    return build_messages(prepare_text(text, max_chars), category, taxonomy)


def generation_prompt(tokenizer, messages: list[dict[str, str]]) -> str:
    return tokenizer.apply_chat_template(messages, tokenize=False, add_generation_prompt=True, enable_thinking=False)


def end_token_id(tokenizer) -> int:
    token_id = tokenizer.convert_tokens_to_ids(END_TOKEN)
    if not isinstance(token_id, int) or token_id == tokenizer.unk_token_id:
        raise ValueError(f"tokenizer has no {END_TOKEN} token")
    return token_id


@dataclass(frozen=True)
class Encoded:
    review_key: str
    input_ids: list[int]
    labels: list[int]
    prompt_len: int
    completion_len: int


def encode(tokenizer, review_key: str, messages: list[dict], completion: str) -> Encoded:
    prompt_ids = tokenizer(generation_prompt(tokenizer, messages), add_special_tokens=False)["input_ids"]
    completion_ids = tokenizer(completion, add_special_tokens=False)["input_ids"] + [end_token_id(tokenizer)]
    return Encoded(
        review_key=review_key,
        input_ids=prompt_ids + completion_ids,
        labels=[IGNORE_INDEX] * len(prompt_ids) + completion_ids,
        prompt_len=len(prompt_ids),
        completion_len=len(completion_ids),
    )


def build_examples(records: list[dict], taxonomy: Taxonomy, max_chars: int) -> list[dict]:
    """records: {review_key, category_id, text, predictions}. Returns messages + completion per review."""
    return [
        {
            "review_key": r["review_key"],
            "messages": canonical_messages(r["text"], r["category_id"], taxonomy, max_chars),
            "completion": target_json(r["predictions"] or []),
        }
        for r in records
    ]


def encode_all(tokenizer, examples: list[dict], max_seq_len: int) -> tuple[list[Encoded], dict]:
    encoded = [encode(tokenizer, e["review_key"], e["messages"], e["completion"]) for e in examples]
    too_long = [e.review_key for e in encoded if len(e.input_ids) > max_seq_len]
    if too_long:
        raise SequenceTooLong(f"{len(too_long)} examples > {max_seq_len} tokens: {too_long[:5]}")
    return encoded, length_stats(encoded)


def length_stats(encoded: list[Encoded]) -> dict:
    def dist(values: list[int]) -> dict:
        values = sorted(values)
        q = lambda p: values[min(len(values) - 1, int(p * len(values)))]  # noqa: E731
        return {"min": values[0], "p50": statistics.median(values), "p95": q(0.95), "p99": q(0.99), "max": values[-1]}

    return {
        "examples": len(encoded),
        "total_tokens": dist([len(e.input_ids) for e in encoded]),
        "prompt_tokens": dist([e.prompt_len for e in encoded]),
        "completion_tokens": dist([e.completion_len for e in encoded]),
        "supervised_tokens": sum(e.completion_len for e in encoded),
    }


class Collator:
    """Right padding; padded labels are -100 so they never contribute to the loss."""

    def __init__(self, pad_token_id: int):
        self.pad_token_id = pad_token_id

    def __call__(self, batch: list[Encoded]) -> dict:
        import torch

        width = max(len(e.input_ids) for e in batch)
        ids = [e.input_ids + [self.pad_token_id] * (width - len(e.input_ids)) for e in batch]
        labels = [e.labels + [IGNORE_INDEX] * (width - len(e.labels)) for e in batch]
        mask = [[1] * len(e.input_ids) + [0] * (width - len(e.input_ids)) for e in batch]
        return {"input_ids": torch.tensor(ids), "labels": torch.tensor(labels), "attention_mask": torch.tensor(mask)}
