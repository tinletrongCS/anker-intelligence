"""E0: frozen zero-shot baseline of the official Qwen/Qwen3.5-2B on the AI-SFT-01 dataset.

Runs the canonical AI Core unchanged (``AbsaCore`` + prompt_v1 + taxonomy_v2 + ``ChatClient`` + validator,
non-thinking, temperature 0) against ``scripts/serve_vllm.sh`` with ``conf/runtime.toml`` as is.

Phases (one server launch, in this order; a failed smoke stops the run before val/test):
  smoke  20 TRAIN rows (4 per category), never val/test
  val    the 500 validation rows   -> data/absa_sft_v1/zero_shot_val.jsonl
  test   the 500 sealed-test rows  -> data/absa_sft_v1/zero_shot_test_frozen.jsonl (written once, read-only)
  train  only the rows in --keys-file (review-queue disagreement signal) -> zero_shot_train_candidates.jsonl

Per run: data/absa_sft_v1/e0/<UTC>_<RUN_ID>/{meta.json, <phase>.jsonl, gpu.csv, server.log, summary.json}.
Only aggregate counts are printed; sealed-test rows are never shown. JSON validity / grounding / latency are
pipeline metrics, not ABSA accuracy.

    python -m eval.zero_shot --run-id E0 --phases smoke,val,test --launch
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import stat
import subprocess
import sys
import time
from collections import Counter
from dataclasses import asdict, replace
from datetime import UTC, datetime
from pathlib import Path

from eval.bench_serving import (
    GpuSampler,
    RecordingBackend,
    ServerProcess,
    classify_server_failure,
    git_state,
    gpu_static,
    percentile,
    runtime_versions,
)
from eval.sft_dataset import CATEGORIES, DEFAULT_CONF, load_config, membership_sha256_keys, order_key, read_preview
from src.contracts import REQUEST_SCHEMA_VERSION, ReviewInput
from src.core import AbsaCore
from src.llm_client import ChatClient, Completion, LLMTransientError
from src.prompt import PROMPT_VERSION, SYSTEM_PROMPT
from src.serving import check_weights, vllm_serve_args
from src.settings import AI_ROOT, load_settings
from training.lora import adapter_sha256

PHASES = ("smoke", "val", "test", "train")
SMOKE_PER_CATEGORY = 4
MAX_CONSECUTIVE_TRANSIENT = 5
E1_OUTPUT_NAMES = {
    "val": "e1_val.jsonl",
    "test": "e1_test_frozen.jsonl",
    "train": "e1_train_candidates.jsonl",
}
OUTPUT_NAMES = {
    "val": "zero_shot_val.jsonl",
    "test": "zero_shot_test_frozen.jsonl",
    "train": "zero_shot_train_candidates.jsonl",
}


class LoraServerProcess(ServerProcess):
    """``vllm serve`` with the same args as scripts/serve_vllm.sh plus native LoRA flags (E1 only).
    The base checkpoint, serve settings, prompt, decoding and validator stay identical to E0."""

    def __init__(self, log_path: Path, env: dict[str, str], command: list[str]):
        super().__init__(log_path, env)
        self.command = command

    def start(self) -> None:
        self._log = self.log_path.open("w", encoding="utf-8")
        env = {**self.env, "HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1"}
        self.proc = subprocess.Popen(
            self.command, cwd=AI_ROOT, env=env, stdout=self._log, stderr=subprocess.STDOUT, start_new_session=True
        )


def lora_serve_command(serve_args: list[str], adapter_dir: Path, lora_name: str, max_rank: int) -> list[str]:
    vllm = os.environ.get("ABSA_VLLM", "vllm")
    return [
        vllm,
        "serve",
        *serve_args,
        "--enable-lora",
        "--max-loras",
        "1",
        "--max-lora-rank",
        str(max_rank),
        "--lora-modules",
        f"{lora_name}={adapter_dir}",
    ]


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def phase_rows(rows: list[dict], phase: str, seed: int, keys: set[str] | None = None) -> list[dict]:
    """Rows of one phase in a fixed order. smoke = 4 train rows per category, chosen by seeded order."""
    if phase == "smoke":
        out: list[dict] = []
        for cat in CATEGORIES:
            train = sorted(
                (r for r in rows if r["split"] == "train" and r["category_id"] == cat),
                key=lambda r: order_key(seed, "smoke", r["review_key"]),
            )
            out.extend(train[:SMOKE_PER_CATEGORY])
        return out
    if phase == "train":
        if not keys:
            raise ValueError("phase train needs --keys-file")
        selected = [r for r in rows if r["split"] == "train" and r["review_key"] in keys]
        if len(selected) != len(keys):
            raise ValueError("--keys-file contains keys that are not train rows")
        return sorted(selected, key=lambda r: r["review_key"])
    selected = [r for r in rows if r["split"] == phase and (keys is None or r["review_key"] in keys)]
    if keys is not None and phase in ("val", "test") and not selected:
        raise ValueError(f"--keys-file has no {phase} rows")
    return sorted(selected, key=lambda r: (r["category_id"], r["review_key"]))


def merge_patch(base_path: Path, patch_records: list[dict], split_keys: set[str]) -> list[dict]:
    """Published phase file after a dataset patch: patched rows replace their old records, rows no longer in
    the split are dropped, untouched rows keep their original E0 output. The result must cover the split."""
    base = {}
    if base_path.exists():
        base = {r["review_key"]: r for r in map(json.loads, base_path.read_text(encoding="utf-8").splitlines())}
    merged = {k: r for k, r in base.items() if k in split_keys} | {r["review_key"]: r for r in patch_records}
    if set(merged) != split_keys:
        raise ValueError(f"merged E0 file covers {len(merged)} rows, split has {len(split_keys)}")
    return [merged[k] for k in sorted(merged)]


def to_review_input(row: dict) -> ReviewInput:
    """Same request shape as the worker. content_hash is a LOCAL sha256 of the text (not DE's md5 hash)."""
    text = row["review_text_clean"]
    return ReviewInput(
        schema_version=REQUEST_SCHEMA_VERSION,
        review_key=row["review_key"],
        content_hash="sha256:" + sha256_text(text),
        category_id=row["category_id"],
        text=text,
    )


def row_record(row: dict, phase: str, calls: list[Completion], latency_s: float, result=None, error=None) -> dict:
    record = {
        "review_key": row["review_key"],
        "split": row["split"],
        "phase": phase,
        "model_text_sha256": row["model_text_sha256"],
        "category_id": row["category_id"],
        "source": row["source"],
        "latency_s": round(latency_s, 4),
        "n_calls": len(calls),
        "calls": [
            {
                "raw_content": c.content,
                "finish_reason": c.finish_reason,
                "prompt_tokens": c.prompt_tokens,
                "completion_tokens": c.completion_tokens,
                "latency_s": round(c.latency_s, 4),
                "http_attempts": c.attempts,
                "served_model": c.model,
            }
            for c in calls
        ],
    }
    if result is not None:
        record.update(
            status=result.status.value,
            is_empty=result.status.value == "ok" and not result.predictions,
            error_message=result.error_message,
            predictions=[
                {
                    "aspect_id": p.aspect_id,
                    "sentiment": p.sentiment.value,
                    "evidence_text": p.evidence_text,
                    "evidence_grounded": p.evidence_grounded,
                }
                for p in result.predictions
            ],
        )
    else:
        # Inference failure: never recorded as predictions=[]
        record.update(status=error[0], is_empty=False, error_message=error[1], predictions=None)
    return record


def summarize_phase(records: list[dict], wall_s: float) -> dict:
    statuses = Counter(r["status"] for r in records)
    ok = [r for r in records if r["status"] == "ok"]
    preds = [p for r in ok for p in r["predictions"]]
    latencies = [r["latency_s"] for r in records if r["status"] in ("ok", "invalid_output", "model_error")]
    tokens = [c["completion_tokens"] for r in records for c in r["calls"] if c["completion_tokens"] is not None]
    return {
        "rows": len(records),
        "status": dict(statuses),
        "ok_empty": sum(1 for r in ok if r["is_empty"]),
        "predictions": len(preds),
        "grounded_rate": round(sum(p["evidence_grounded"] for p in preds) / len(preds), 4) if preds else None,
        "by_category_status": {
            cat: dict(Counter(r["status"] for r in records if r["category_id"] == cat)) for cat in CATEGORIES
        },
        "latency_s": {"p50": percentile(latencies, 50), "p95": percentile(latencies, 95)},
        "completion_tokens_total": sum(tokens),
        "length_retries": sum(1 for r in records if r["n_calls"] > 1),
        "wall_s": round(wall_s, 2),
    }


def run_phase(
    core: AbsaCore, backend: RecordingBackend, rows: list[dict], phase: str, out_path: Path
) -> tuple[list[dict], bool]:
    records: list[dict] = []
    consecutive_transient = 0
    with out_path.open("w", encoding="utf-8") as out:
        for row in rows:
            started = time.perf_counter()
            try:
                result = core.analyze(to_review_input(row))
                record = row_record(row, phase, backend.take(), time.perf_counter() - started, result=result)
                consecutive_transient = 0
            except LLMTransientError as exc:
                record = row_record(
                    row, phase, backend.take(), time.perf_counter() - started, error=("runtime_error", str(exc))
                )
                consecutive_transient += 1
            except Exception as exc:  # recorded, the run continues
                record = row_record(
                    row, phase, backend.take(), time.perf_counter() - started, error=("exception", repr(exc))
                )
            records.append(record)
            out.write(json.dumps(record, ensure_ascii=False) + "\n")
            out.flush()
            if consecutive_transient >= MAX_CONSECUTIVE_TRANSIENT:
                return records, False  # server is down: stop, do not freeze a broken run
    return records, True


def publish(src: Path, dest: Path, freeze: bool) -> str:
    """Copy a completed phase file to the dataset dir. A frozen file is never overwritten and is made read-only."""
    if freeze and dest.exists():
        raise FileExistsError(f"{dest.name} is frozen; refusing to overwrite")
    data = src.read_bytes()
    if dest.exists():
        dest.chmod(stat.S_IWUSR | stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)
    dest.write_bytes(data)
    if freeze:
        dest.chmod(stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)
    return hashlib.sha256(data).hexdigest()


def update_runtime_manifest(path: Path, entry: dict) -> None:
    manifest = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"runs": []}
    manifest["runs"].append(entry)
    path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def run(args: argparse.Namespace) -> dict:
    cfg, config_sha = load_config(Path(args.conf))
    data_dir = AI_ROOT / cfg["dataset"]["output_dir"]
    seed = cfg["dataset"]["seed"]
    phases = [p.strip() for p in args.phases.split(",") if p.strip()]
    if any(p not in PHASES for p in phases):
        raise ValueError(f"unknown phase in {phases}")
    lora = Path(args.lora_adapter).resolve() if args.lora_adapter else None
    names = E1_OUTPUT_NAMES if lora else OUTPUT_NAMES
    if lora and "test" in phases and not args.selection_frozen:
        raise PermissionError("E1 test needs --selection-frozen <selection.json>: select and freeze the adapter first")
    patching = bool(args.keys_file) and any(p in ("val", "test") for p in phases)
    if "test" in phases and (data_dir / names["test"]).exists() and not (patching and args.replace_frozen):
        raise FileExistsError(
            f"{names['test']} already exists; the sealed-test run happens once "
            "(after a dataset patch: --keys-file <patched test keys> --replace-frozen)"
        )

    rows = read_preview(data_dir / "candidate_preview.csv")
    manifest = json.loads((data_dir / "split_manifest.json").read_text(encoding="utf-8"))
    for split in ("train", "val", "test"):
        keys = [r["review_key"] for r in rows if r["split"] == split]
        if membership_sha256_keys(keys) != manifest["membership_sha256"][split]:
            raise ValueError(f"candidate_preview.csv {split} membership does not match split_manifest.json")
    keys = set(Path(args.keys_file).read_text(encoding="utf-8").split()) if args.keys_file else None
    plan = {p: phase_rows(rows, p, seed, keys) for p in phases}

    # E0/E1 luôn dựng từ model gốc; adapter production trong runtime.toml bị tắt ở đây (E1 tự thêm --lora-adapter).
    env = {**os.environ, "ABSA_SERVE_LORA_ADAPTER": ""}
    settings = load_settings(environ=env)
    weights = check_weights(settings)
    serve_args = vllm_serve_args(settings)
    lora_meta = None
    if lora:
        sha = adapter_sha256(lora)
        if args.selection_frozen:
            frozen = json.loads(Path(args.selection_frozen).read_text(encoding="utf-8"))
            if frozen["adapter_sha256"] != sha:
                raise ValueError("adapter differs from the frozen selection (adapter_sha256 mismatch)")
        settings = replace(
            settings,
            llm=replace(settings.llm, model=args.lora_name),
            core=replace(settings.core, prediction_set_id=args.prediction_set_id),
        )
        lora_meta = {
            "adapter_dir": str(lora),
            "adapter_sha256": sha,
            "lora_name": args.lora_name,
            "prediction_set_id": args.prediction_set_id,
            "selection_frozen": args.selection_frozen,
        }
    run_dir = data_dir / ("e1" if lora else "e0") / f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{args.run_id}"
    run_dir.mkdir(parents=True, exist_ok=False)
    meta = {
        "run_id": args.run_id,
        "started_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "command": sys.argv,
        "phases": {p: len(r) for p, r in plan.items()},
        "lora": lora_meta,
        "model": {
            "model_id": settings.prediction_set.model_id,
            "revision": settings.prediction_set.revision,
            "manifest_verified": weights.get("all_verified"),
        },
        "prediction_set": asdict(settings.prediction_set),
        "prompt_version": PROMPT_VERSION,
        "system_prompt_sha256": sha256_text(SYSTEM_PROMPT),
        "taxonomy_version": settings.taxonomy.version,
        "serve": {**asdict(settings.serve), "model_dir": str(settings.serve.model_dir)},
        "vllm_serve_args": serve_args,
        "llm": {k: v for k, v in asdict(settings.llm).items() if k != "api_key"},
        "core": asdict(settings.core),
        "dataset": {"membership_sha256": manifest["membership_sha256"], "config_sha256": config_sha},
        "versions": runtime_versions(),
        "gpu_before": gpu_static(),
        "git": git_state(),
    }
    (run_dir / "meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    sampler = GpuSampler(run_dir / "gpu.csv", interval_s=args.gpu_interval)
    sampler.start()
    client = ChatClient(settings.llm)
    if not args.launch:
        server = None
    elif lora:
        command = lora_serve_command(serve_args, lora, args.lora_name, args.max_lora_rank)
        meta["vllm_command"] = command
        (run_dir / "meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        server = LoraServerProcess(run_dir / "server.log", env, command)
    else:
        server = ServerProcess(run_dir / "server.log", env)
    summary: dict = {"run_id": args.run_id, "run_dir": str(run_dir.relative_to(AI_ROOT)), "phases": {}}
    try:
        if server:
            server.start()
            ready, startup_s = server.wait_ready(client.health, args.startup_timeout)
            summary["startup_s"] = round(startup_s, 1)
            if not ready:
                server.stop()
                log_text = (run_dir / "server.log").read_text(encoding="utf-8", errors="replace")
                summary["status"] = classify_server_failure(log_text) if server.proc.poll() is not None else "TIMEOUT"
                return summary
        elif not client.health():
            summary["status"] = "SERVER_UNAVAILABLE"
            return summary

        backend = RecordingBackend(client)
        core = AbsaCore(settings.taxonomy, backend, settings.core)
        for phase in phases:
            started = time.perf_counter()
            records, completed = run_phase(core, backend, plan[phase], phase, run_dir / f"{phase}.jsonl")
            phase_summary = summarize_phase(records, time.perf_counter() - started)
            phase_summary["completed"] = completed
            summary["phases"][phase] = phase_summary
            failures = sum(phase_summary["status"].get(s, 0) for s in ("runtime_error", "exception"))
            if not completed or (phase == "smoke" and failures):
                summary["status"] = f"ABORTED_IN_{phase.upper()}"
                return summary
            if phase in names and patching and phase in ("val", "test"):
                dest = data_dir / names[phase]
                split_keys = {r["review_key"] for r in rows if r["split"] == phase}
                merged = merge_patch(dest, records, split_keys)
                merged_path = run_dir / f"{phase}.merged.jsonl"
                merged_path.write_text(
                    "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in merged), encoding="utf-8"
                )
                previous = None
                if dest.exists():
                    previous = hashlib.sha256(dest.read_bytes()).hexdigest()
                    archive = data_dir / "_superseded" / f"{run_dir.name}_{dest.name}"
                    archive.parent.mkdir(parents=True, exist_ok=True)
                    archive.write_bytes(dest.read_bytes())
                    dest.chmod(stat.S_IRUSR | stat.S_IWUSR | stat.S_IRGRP | stat.S_IROTH)
                    dest.unlink()
                digest = publish(merged_path, dest, freeze=phase == "test")
                phase_summary["published"] = {
                    "file": names[phase],
                    "sha256": digest,
                    "frozen": phase == "test",
                    "patched_rows": len(records),
                    "previous_sha256": previous,
                }
            elif phase in names:
                digest = publish(run_dir / f"{phase}.jsonl", data_dir / names[phase], freeze=phase == "test")
                phase_summary["published"] = {"file": names[phase], "sha256": digest, "frozen": phase == "test"}
        summary["status"] = "COMPLETED"
        return summary
    finally:
        if server and server.proc and server.proc.poll() is None:
            summary["server_exit_code"] = server.stop()
        sampler.stop()
        client.close()
        summary["vram_mib"] = {"before_run": meta["gpu_before"].get("memory_used_mib"), "peak_total": sampler.peak_mib}
        summary["finished_at"] = datetime.now(UTC).isoformat(timespec="seconds")
        (run_dir / "summary.json").write_text(
            json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
        )
        update_runtime_manifest(
            data_dir / "model_runtime_manifest.json",
            {
                "run_id": args.run_id,
                "run_dir": summary["run_dir"],
                "status": summary.get("status"),
                "model": meta["model"],
                "prediction_set_id": settings.core.prediction_set_id,
                "lora": lora_meta,
                "prompt_version": PROMPT_VERSION,
                "system_prompt_sha256": meta["system_prompt_sha256"],
                "taxonomy_version": meta["taxonomy_version"],
                "vllm_serve_args": serve_args,
                "llm": meta["llm"],
                "core": meta["core"],
                "versions": meta["versions"],
                "gpu_before": meta["gpu_before"],
                "vram_peak_mib": sampler.peak_mib,
                "published": {p: s.get("published") for p, s in summary["phases"].items() if s.get("published")},
                "finished_at": summary["finished_at"],
            },
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--phases", default="smoke,val,test")
    parser.add_argument("--keys-file", help="review_keys (one per line): phase train, or patched val/test rows")
    parser.add_argument("--replace-frozen", action="store_true", help="patch only: re-freeze the merged test file")
    parser.add_argument("--lora-adapter", help="E1: PEFT adapter dir served natively by vLLM (--enable-lora)")
    parser.add_argument("--lora-name", default="absa_sft_v1")
    parser.add_argument("--max-lora-rank", type=int, default=16)
    parser.add_argument("--prediction-set-id", default="qwen35_2b_absa_sft_v1_prompt_v1_taxonomy_v2")
    parser.add_argument("--selection-frozen", help="E1: selection.json whose adapter_sha256 must match")
    parser.add_argument("--launch", action="store_true", help="start scripts/serve_vllm.sh and stop it afterwards")
    parser.add_argument("--startup-timeout", type=float, default=900)
    parser.add_argument("--gpu-interval", type=float, default=1.0)
    parser.add_argument("--conf", default=str(DEFAULT_CONF))
    args = parser.parse_args(argv)
    summary = run(args)
    # Aggregates only: no per-row output, so sealed-test rows are never displayed
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0 if summary.get("status") == "COMPLETED" else 1


if __name__ == "__main__":
    sys.exit(main())
