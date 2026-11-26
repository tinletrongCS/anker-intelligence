#!/usr/bin/env bash
# Script serve DUY NHẤT cho Qwen/Qwen3.5-2B (chính hãng) bằng vLLM, OpenAI-compatible API.
#
#   bash scripts/serve_vllm.sh                              # baseline S1 theo conf/runtime.toml [serve]
#   ABSA_SERVE_ENFORCE_EAGER=false bash scripts/serve_vllm.sh   # đổi đúng một biến (S2)
#
# Mọi tham số lấy từ conf/runtime.toml qua `python -m src.serving` (kiểm tra MANIFEST/revision trước).
# Không nhận tham số dòng lệnh thêm, để cấu hình luôn tái lập được từ conf + biến môi trường ABSA_SERVE_*.
set -euo pipefail

if [[ $# -gt 0 ]]; then
  echo "serve_vllm.sh không nhận tham số; đổi cấu hình bằng conf/runtime.toml hoặc ABSA_SERVE_<KEY>" >&2
  exit 2
fi

AI_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$AI_ROOT"
PYTHON="${ABSA_PYTHON:-python}"
VLLM="${ABSA_VLLM:-vllm}"

mapfile -d '' ARGS < <("$PYTHON" -m src.serving --print0)
if [[ ${#ARGS[@]} -eq 0 ]]; then
  echo "Không dựng được tham số vllm serve (xem lỗi ở trên)" >&2
  exit 2
fi

# Chỉ dùng weights local đã verify; không gọi mạng lúc serve
export HF_HUB_OFFLINE=1
export TRANSFORMERS_OFFLINE=1

echo "[serve_vllm] $(printf '%q ' "$VLLM" serve "${ARGS[@]}")"
exec "$VLLM" serve "${ARGS[@]}"
