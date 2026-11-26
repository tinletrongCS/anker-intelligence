"""Tải checkpoint CHÍNH HÃNG theo revision đã pin trong conf/runtime.toml, kiểm tra checksum, ghi MANIFEST.json.

    python -m scripts.download_weights                # tải file còn thiếu/sai rồi verify
    python -m scripts.download_weights --verify-only  # chỉ verify, không tải

- Model và revision lấy từ [prediction_set].model_name (vd. Qwen/Qwen3.5-2B@<sha40>), thư mục đích từ
  [serve].model_dir: một nguồn cấu hình duy nhất với scripts/serve_vllm.sh.
- Danh sách file + checksum lấy từ HF REST API tại đúng revision: file LFS kiểm sha256, file thường kiểm git blob sha1.
- File đã đúng checksum thì không tải lại; file tải dở (.part) được tải tiếp bằng HTTP Range.
- Chỉ dùng httpx (có trong requirements.txt và requirements-dev.txt), không cần huggingface_hub.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import httpx

from src.settings import load_settings

HF_BASE = "https://huggingface.co"
MANIFEST_NAME = "MANIFEST.json"
CHUNK = 8 * 1024 * 1024


class DownloadError(RuntimeError):
    pass


def require_official(model_id: str, revision: str) -> None:
    if not model_id.startswith("Qwen/") or "/" in model_id[len("Qwen/") :]:
        raise DownloadError(f"chỉ cho phép checkpoint chính hãng Qwen/<tên>, nhận được {model_id!r}")
    if len(revision) != 40 or any(c not in "0123456789abcdef" for c in revision):
        raise DownloadError("revision phải là commit SHA 40 ký tự hex")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(CHUNK), b""):
            digest.update(chunk)
    return digest.hexdigest()


def git_blob_sha1(path: Path) -> str:
    """oid mà Hugging Face (git) dùng cho file không phải LFS."""
    data = path.read_bytes()
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


def check_entry(dest: Path, entry: dict) -> tuple[bool, str]:
    path = dest / entry["path"]
    if not path.is_file():
        return False, "missing"
    size = path.stat().st_size
    if size != entry["size"]:
        return False, f"size {size} != {entry['size']}"
    lfs = entry.get("lfs")
    if lfs:
        return (True, "sha256 ok") if sha256_file(path) == lfs["oid"] else (False, "sha256 mismatch")
    return (True, "git-sha1 ok") if git_blob_sha1(path) == entry["oid"] else (False, "git-sha1 mismatch")


def fetch_tree(client: httpx.Client, model_id: str, revision: str) -> list[dict]:
    response = client.get(f"{HF_BASE}/api/models/{model_id}/tree/{revision}", params={"recursive": "true"})
    response.raise_for_status()
    return [e for e in response.json() if e["type"] == "file"]


def download_entry(client: httpx.Client, model_id: str, revision: str, entry: dict, dest: Path) -> None:
    """Tải vào <file>.part (tiếp tục nếu đã có một phần), rồi đổi tên khi đủ kích thước."""
    target = dest / entry["path"]
    part = target.with_name(target.name + ".part")
    target.parent.mkdir(parents=True, exist_ok=True)
    have = part.stat().st_size if part.exists() else 0
    if have > entry["size"]:
        part.unlink()
        have = 0
    headers = {"Range": f"bytes={have}-"} if have else {}
    url = f"{HF_BASE}/{model_id}/resolve/{revision}/{entry['path']}"
    with client.stream("GET", url, headers=headers, follow_redirects=True) as response:
        if have and response.status_code == 200:  # server bỏ qua Range: tải lại từ đầu
            have = 0
        elif response.status_code not in (200, 206):
            response.raise_for_status()
        with part.open("ab" if have else "wb") as fh:
            for chunk in response.iter_bytes(CHUNK):
                fh.write(chunk)
    if part.stat().st_size != entry["size"]:
        raise DownloadError(f"{entry['path']}: tải được {part.stat().st_size}/{entry['size']} byte")
    part.replace(target)


def sync_weights(
    client: httpx.Client,
    model_id: str,
    revision: str,
    dest: Path,
    verify_only: bool = False,
    log: Callable[[str], None] = print,
) -> dict:
    require_official(model_id, revision)
    dest.mkdir(parents=True, exist_ok=True)
    entries = fetch_tree(client, model_id, revision)
    files, failed = [], []
    for entry in entries:
        ok, why = check_entry(dest, entry)
        if not ok and not verify_only:
            log(f"[download] {entry['path']} ({entry['size']} B): {why}")
            download_entry(client, model_id, revision, entry, dest)
            ok, why = check_entry(dest, entry)
        log(f"[{'ok' if ok else 'FAIL'}] {entry['path']}: {why}")
        if not ok:
            failed.append(entry["path"])
        lfs = entry.get("lfs")
        files.append(
            {
                "path": entry["path"],
                "size": entry["size"],
                "sha256": lfs["oid"] if lfs else None,
                "git_blob_sha1": None if lfs else entry["oid"],
                "verified": ok,
            }
        )
    manifest = {
        "model_id": model_id,
        "revision": revision,
        "source": f"{HF_BASE}/{model_id}/tree/{revision}",
        "verified_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "all_verified": not failed,
        "files": files,
    }
    (dest / MANIFEST_NAME).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    if failed:
        raise DownloadError(f"checksum/kích thước sai: {failed}")
    return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--verify-only", action="store_true", help="chỉ kiểm tra checksum, không tải")
    args = parser.parse_args(argv)
    settings = load_settings()
    ps = settings.prediction_set
    try:
        with httpx.Client(timeout=httpx.Timeout(60.0, connect=20.0)) as client:
            manifest = sync_weights(client, ps.model_id, ps.revision, settings.serve.model_dir, args.verify_only)
    except (DownloadError, httpx.HTTPError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    print(f"OK: {len(manifest['files'])} file khớp {ps.model_id}@{ps.revision} → {settings.serve.model_dir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
