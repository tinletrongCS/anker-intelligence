"""Greedy HF generation + canonical validation, for the smoke gate and validation checkpoint selection.

This is a selection proxy only (HF ``generate`` without guided JSON). Final E0/E1 numbers come from the shared
vLLM runner (eval/zero_shot.py), identical for both.
"""

from __future__ import annotations

from src.taxonomy import Taxonomy
from src.validator import validate_model_output
from training.data import end_token_id, generation_prompt


def generate(model, tokenizer, examples: list[dict], max_new_tokens: int, batch_size: int) -> list[str]:
    import torch

    tokenizer.padding_side = "left"
    eos = end_token_id(tokenizer)
    out: list[str] = []
    model.eval()
    for i in range(0, len(examples), batch_size):
        chunk = examples[i : i + batch_size]
        prompts = [generation_prompt(tokenizer, e["messages"]) for e in chunk]
        enc = tokenizer(prompts, return_tensors="pt", padding=True, add_special_tokens=False).to(model.device)
        with torch.no_grad():
            gen = model.generate(
                **enc, max_new_tokens=max_new_tokens, do_sample=False, eos_token_id=eos, use_cache=True,
                pad_token_id=tokenizer.pad_token_id,
            )  # fmt: skip
        new = gen[:, enc["input_ids"].shape[1] :]
        out.extend(tokenizer.batch_decode(new, skip_special_tokens=True))
    tokenizer.padding_side = "right"
    return out


def validated_records(examples: list[dict], records: list[dict], outputs: list[str], taxonomy: Taxonomy) -> list[dict]:
    """Runner-shaped records (status, predictions, calls[raw_content]) using the canonical validator."""
    result = []
    for e, r, content in zip(examples, records, outputs, strict=True):
        outcome = validate_model_output(content, raw_text=r["text"], category=r["category_id"], taxonomy=taxonomy)
        result.append(
            {
                "review_key": e["review_key"],
                "status": outcome.status.value,
                "error_message": outcome.error_message,
                "predictions": [
                    {"aspect_id": p.aspect_id, "sentiment": p.sentiment.value, "evidence_text": p.evidence_text,
                     "evidence_grounded": p.evidence_grounded}
                    for p in outcome.predictions
                ],
                "calls": [{"raw_content": content}],
            }
        )  # fmt: skip
    return result
