"""scripts/download_weights.py với Hugging Face giả lập (httpx.MockTransport): không cần mạng."""

import hashlib
import json

import httpx
import pytest

from scripts.download_weights import (
    DownloadError,
    check_entry,
    git_blob_sha1,
    require_official,
    sync_weights,
)

MODEL = "Qwen/Qwen3.5-2B"
REV = "15852e8c16360a2fea060d615a32b45270f8a8fc"
CONFIG = b'{"architectures": ["Qwen3_5ForConditionalGeneration"]}\n'
WEIGHTS = bytes(range(256)) * 64  # file "LFS" 16 KiB


def _git_oid(data: bytes) -> str:
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


TREE = [
    {"type": "file", "path": "config.json", "size": len(CONFIG), "oid": _git_oid(CONFIG)},
    {
        "type": "file",
        "path": "model.safetensors",
        "size": len(WEIGHTS),
        "oid": "x",
        "lfs": {"oid": hashlib.sha256(WEIGHTS).hexdigest(), "size": len(WEIGHTS)},
    },
    {"type": "directory", "path": "sub", "oid": "y"},
]
FILES = {"config.json": CONFIG, "model.safetensors": WEIGHTS}


class FakeHub:
    def __init__(self, files=FILES, honor_range=True):
        self.files = files
        self.honor_range = honor_range
        self.downloads: list[tuple[str, str | None]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == f"/api/models/{MODEL}/tree/{REV}":
            assert request.url.params["recursive"] == "true"
            return httpx.Response(200, json=TREE)
        prefix = f"/{MODEL}/resolve/{REV}/"
        assert path.startswith(prefix), path
        name = path[len(prefix) :]
        data = self.files[name]
        range_header = request.headers.get("range")
        self.downloads.append((name, range_header))
        if range_header and self.honor_range:
            start = int(range_header.split("=")[1].rstrip("-"))
            return httpx.Response(206, content=data[start:])
        return httpx.Response(200, content=data)


def _client(hub: FakeHub) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(hub))


def test_git_blob_sha1_matches_git():
    # `printf 'hello\n' | git hash-object --stdin`
    assert _git_oid(b"hello\n") == "ce013625030ba8dba906f756967f9e9ca394464a"


def test_download_verifies_and_writes_manifest(tmp_path):
    hub = FakeHub()
    manifest = sync_weights(_client(hub), MODEL, REV, tmp_path, log=lambda _: None)
    assert manifest["all_verified"] and manifest["revision"] == REV
    assert (tmp_path / "model.safetensors").read_bytes() == WEIGHTS
    saved = json.loads((tmp_path / "MANIFEST.json").read_text())
    assert [f["path"] for f in saved["files"]] == ["config.json", "model.safetensors"]
    assert saved["files"][1]["sha256"] == hashlib.sha256(WEIGHTS).hexdigest()
    assert saved["files"][0]["git_blob_sha1"] == git_blob_sha1(tmp_path / "config.json")


def test_valid_files_are_not_downloaded_again(tmp_path):
    sync_weights(_client(FakeHub()), MODEL, REV, tmp_path, log=lambda _: None)
    hub = FakeHub()
    sync_weights(_client(hub), MODEL, REV, tmp_path, log=lambda _: None)
    assert hub.downloads == []


def test_partial_download_resumes_with_range(tmp_path):
    (tmp_path / "model.safetensors.part").write_bytes(WEIGHTS[:1000])
    hub = FakeHub()
    sync_weights(_client(hub), MODEL, REV, tmp_path, log=lambda _: None)
    assert ("model.safetensors", "bytes=1000-") in hub.downloads
    assert (tmp_path / "model.safetensors").read_bytes() == WEIGHTS
    assert not (tmp_path / "model.safetensors.part").exists()


def test_resume_falls_back_when_server_ignores_range(tmp_path):
    (tmp_path / "model.safetensors.part").write_bytes(WEIGHTS[:1000])
    sync_weights(_client(FakeHub(honor_range=False)), MODEL, REV, tmp_path, log=lambda _: None)
    assert (tmp_path / "model.safetensors").read_bytes() == WEIGHTS


def test_corrupted_download_fails_and_manifest_marks_unverified(tmp_path):
    bad = FakeHub(files={**FILES, "model.safetensors": b"\0" * len(WEIGHTS)})
    with pytest.raises(DownloadError, match="model.safetensors"):
        sync_weights(_client(bad), MODEL, REV, tmp_path, log=lambda _: None)
    assert json.loads((tmp_path / "MANIFEST.json").read_text())["all_verified"] is False


def test_verify_only_never_downloads(tmp_path):
    hub = FakeHub()
    with pytest.raises(DownloadError):
        sync_weights(_client(hub), MODEL, REV, tmp_path, verify_only=True, log=lambda _: None)
    assert hub.downloads == []


def test_check_entry_detects_size_and_hash_mismatch(tmp_path):
    (tmp_path / "config.json").write_bytes(CONFIG[:-1] + b"X")
    assert check_entry(tmp_path, TREE[0]) == (False, "git-sha1 mismatch")
    (tmp_path / "config.json").write_bytes(b"short")
    assert check_entry(tmp_path, TREE[0])[1].startswith("size")


@pytest.mark.parametrize(
    ("model", "rev"),
    [("someone/Qwen3.5-2B-AWQ", REV), ("Qwen/Qwen3.5-2B/extra", REV), (MODEL, "main"), (MODEL, "G" * 40)],
)
def test_only_official_pinned_checkpoints(model, rev):
    with pytest.raises(DownloadError):
        require_official(model, rev)
