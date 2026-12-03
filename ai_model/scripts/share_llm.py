"""Share the stable zero-shot model (E0: official Qwen/Qwen3.5-2B, conf/runtime.toml) through an ngrok URL.

    python -m scripts.share_llm        # reuse or start vLLM, open ngrok, print URL and key; Ctrl+C stops both

- A vLLM already serving 127.0.0.1:<port> is reused only if it serves the E0 model AND enforces the key given in
  ``ABSA_SHARE_API_KEY`` (401 without it, 200 with it). An unprotected server, or one with an unknown key, is
  stopped and restarted with a key: exposing it as is would let anyone with the URL use the GPU.
- On exit (Ctrl+C, ngrok or vLLM dying) vLLM is always stopped, whether this script started it or not.

- vLLM is started by scripts/serve_vllm.sh exactly as for E0 (same model, revision, flags), still bound to
  127.0.0.1; only ngrok reaches it. ``VLLM_API_KEY`` turns on vLLM's bearer-token check for every /v1 route.
- The key comes from ``ABSA_SHARE_API_KEY`` or is generated; it is printed once and never written to disk.
- A real ABSA request (AbsaCore + canonical validator) is sent through the public URL before it is announced.
- ngrok needs a one-time ``ngrok config add-authtoken <token>`` by the owner.

Teammates use the existing client unchanged:
    ABSA_LLM_BASE_URL=<url>  ABSA_LLM_API_KEY=<key>  ABSA_LLM_MODEL=qwen3.5-2b
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import shutil
import signal
import subprocess
import sys
import time
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import httpx
import yaml

from eval.bench_serving import ServerProcess
from src.contracts import REQUEST_SCHEMA_VERSION, ReviewInput
from src.core import AbsaCore
from src.llm_client import ChatClient
from src.settings import AI_ROOT, load_settings

NGROK_API = "http://127.0.0.1:4040/api/tunnels"
# Serving profile for shared/production use (benchmark 2026-12-01, RTX 4050 6 GB, 100 val reviews through the worker):
# max_num_seqs=1: 0.09 rev/s; max_num_seqs=4 + fixed 0.25 GiB KV cache + worker --concurrency 4: 0.44 rev/s (x4.9),
# 95/100 outputs identical to sequential decoding. A fixed KV size keeps vLLM under physical VRAM (WSL/Windows spills
# to system RAM otherwise). CUDA graphs need nvcc (not installed) -> eager. runtime.toml keeps the frozen E0 profile.
# 2026-12-03, E1, 50 requests, sliding-window worker: max_num_seqs=8 + 0.35 GiB: 1.04 rev/s (VRAM 5.09 GB);
# max_num_seqs=16 + 0.6 GiB KV (19,660 tokens): 1.64 rev/s, VRAM peak 5.34 GB (spill seen at ~5.7 GB), KV peak 75%.
# The profile itself lives in conf/llm_targets.yaml (target "local") so --launch, share and the worker agree.
_LOCAL_TARGET = yaml.safe_load((AI_ROOT / "conf" / "llm_targets.yaml").read_text(encoding="utf-8"))["targets"]["local"]
SHARE_SERVE_ENV = {k: str(v) for k, v in _LOCAL_TARGET["serve_env"].items()}
WORKER_CONCURRENCY = int(_LOCAL_TARGET["concurrency"])
SAMPLE = "Charges my phone really fast, but the cable started fraying after two weeks."


def wait_for(fn, timeout_s: float, every_s: float = 1.0):
    started = time.monotonic()
    while time.monotonic() - started < timeout_s:
        value = fn()
        if value:
            return value
        time.sleep(every_s)
    return None


def public_url() -> str | None:
    try:
        tunnels = httpx.get(NGROK_API, timeout=2).json().get("tunnels", [])
    except (httpx.HTTPError, ValueError):
        return None
    return next((t["public_url"] for t in tunnels if t.get("public_url", "").startswith("https://")), None)


def auth_check(base_url: str, key: str) -> dict:
    """Without the key /v1 must be refused; with it /v1/models must answer."""
    headers = {"ngrok-skip-browser-warning": "1"}
    anon = httpx.get(f"{base_url}/v1/models", headers=headers, timeout=20).status_code
    ok = httpx.get(f"{base_url}/v1/models", headers=headers | {"Authorization": f"Bearer {key}"}, timeout=20)
    return {"without_key": anon, "with_key": ok.status_code, "models": [m["id"] for m in ok.json().get("data", [])]}


def absa_smoke(settings, base_url: str, key: str) -> dict:
    client = ChatClient(replace(settings.llm, base_url=base_url, api_key=key))
    try:
        review = ReviewInput(
            schema_version=REQUEST_SCHEMA_VERSION, review_key="share:smoke", content_hash="sha256:smoke",
            category_id="cable", text=SAMPLE,
        )  # fmt: skip
        started = time.perf_counter()
        result = AbsaCore(settings.taxonomy, client, settings.core).analyze(review)
        return {
            "status": result.status.value,
            "predictions": [(p.aspect_id, p.sentiment.value, p.evidence_text) for p in result.predictions],
            "latency_s": round(time.perf_counter() - started, 2),
        }
    finally:
        client.close()


def vllm_pids(port: int) -> list[int]:
    found = subprocess.run(["pgrep", "-f", f"vllm serve .*--port {port}"], capture_output=True, text=True).stdout
    return [int(x) for x in found.split() if int(x) != os.getpid()]


def stop_vllm(port: int, timeout_s: float = 60) -> None:
    """Graceful SIGINT to every `vllm serve --port <port>` process, SIGKILL after the timeout."""
    for sig in (signal.SIGINT, signal.SIGKILL):
        for pid in vllm_pids(port):
            try:
                os.kill(pid, sig)
            except ProcessLookupError:
                pass
        if wait_for(lambda: not vllm_pids(port), timeout_s):
            return


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--startup-timeout", type=float, default=900)
    args = parser.parse_args(argv)

    ngrok = shutil.which("ngrok") or str(Path.home() / ".local" / "bin" / "ngrok")
    if not Path(ngrok).exists():
        print("ngrok not found: install it to ~/.local/bin (see agents report) and run `ngrok config add-authtoken`")
        return 2
    settings = load_settings()
    port = settings.serve.port
    key = os.environ.get("ABSA_SHARE_API_KEY") or os.environ.get("VLLM_API_KEY") or secrets.token_urlsafe(32)
    log_dir = AI_ROOT / "outputs" / "share" / datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    log_dir.mkdir(parents=True, exist_ok=True)

    if public_url() or subprocess.run(["pgrep", "-x", "ngrok"], capture_output=True).returncode == 0:
        print("another ngrok agent is already running (free plan = one endpoint). Stop it first: pkill -x ngrok")
        return 2
    server = None
    local = ChatClient(settings.llm)
    reused = False
    if local.health():
        checks = auth_check(f"http://127.0.0.1:{port}", key)
        if checks["without_key"] == 401 and checks["with_key"] == 200 and settings.llm.model in checks["models"]:
            reused = True
            print(f"reusing the vLLM already serving 127.0.0.1:{port} (E0, key verified)")
        else:
            print("the running vLLM is unprotected, uses another key or another model -> restarting it with a key")
            stop_vllm(port)
    if not reused:
        serve_env = {**SHARE_SERVE_ENV, **os.environ, "VLLM_API_KEY": key}  # explicit ABSA_SERVE_* env wins
        server = ServerProcess(log_dir / "server.log", serve_env)
        server.start()
        print(f"starting vLLM (E0, {settings.prediction_set.model_name}) ... log: {log_dir / 'server.log'}")
        if not server.wait_ready(local.health, args.startup_timeout)[0]:
            print("vLLM did not become healthy; see server.log")
            server.stop()
            return 1

    tunnel = subprocess.Popen(
        [ngrok, "http", str(port), "--log", str(log_dir / "ngrok.log"), "--log-format", "logfmt"],
        stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT, start_new_session=True,
    )  # fmt: skip
    try:
        url = wait_for(public_url, 30)
        time.sleep(2)
        if tunnel.poll() is not None:
            print(f"ngrok exited at start-up; see {log_dir / 'ngrok.log'}")
            return 1
        if not url:
            print(f"ngrok gave no public URL (authtoken missing?). See {log_dir / 'ngrok.log'}")
            return 1
        checks = auth_check(url, key)
        if checks["without_key"] != 401 or checks["with_key"] != 200:
            print(f"refusing to share: auth check failed {checks}")
            return 1
        smoke = absa_smoke(settings, url, key)
        print(json.dumps({"public_url": url, "auth": checks, "absa_smoke": smoke}, indent=2, ensure_ascii=False))
        print(
            "\nShare with teammates (keep the key private):\n"
            f"  ABSA_LLM_BASE_URL={url}\n  ABSA_LLM_API_KEY={key}\n  ABSA_LLM_MODEL={settings.llm.model}\n"
            f"  worker: --concurrency {WORKER_CONCURRENCY}\n"
            f"Prediction set: {settings.prediction_set.prediction_set_id} (zero-shot E0, unchanged runtime.toml)\n"
            f"Server batches up to {SHARE_SERVE_ENV['ABSA_SERVE_MAX_NUM_SEQS']} requests.\nCtrl+C stops ngrok and vLLM."
        )
        while tunnel.poll() is None and (server.proc.poll() is None if server else local.health()):
            time.sleep(5)
        print("ngrok or vLLM exited; shutting down")
    except KeyboardInterrupt:
        pass
    finally:
        try:
            os.killpg(tunnel.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        if server:
            server.stop()
        stop_vllm(port)  # also a reused server, and any leftover engine process
        local.close()
        print("stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
