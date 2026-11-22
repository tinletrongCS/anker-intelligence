"""Tạo file .env từ .env.example cho mọi thư mục trong project (backend/, frontend/, ...).

File .env đã có thì giữ nguyên, không ghi đè. Chỉ dùng thư viện chuẩn của Python.
Chạy từ thư mục gốc của repo:

    python scripts/setup_env.py
"""

import argparse
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SKIP_DIRS = {".git", ".venv", "venv", "node_modules", "dist"}


def find_examples(root: Path) -> list[Path]:
    return sorted(
        path for path in root.rglob(".env.example") if not SKIP_DIRS.intersection(path.relative_to(root).parts)
    )


def setup_env(root: Path) -> tuple[list[Path], list[Path]]:
    created, kept = [], []
    for example in find_examples(root):
        target = example.with_name(".env")
        if target.exists():
            kept.append(target)
        else:
            shutil.copyfile(example, target)
            created.append(target)
    return created, kept


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, default=ROOT, help="thư mục gốc của project (mặc định: tự xác định)")
    root = parser.parse_args().root.resolve()

    created, kept = setup_env(root)
    for path in created:
        print(f"Đã tạo   {path.relative_to(root)}")
    for path in kept:
        print(f"Giữ nguyên {path.relative_to(root)} (đã có)")
    if not created and not kept:
        print("Không tìm thấy file .env.example nào.")
    elif created:
        print("Mở file .env vừa tạo để điền giá trị thật (mật khẩu DB, URL Supabase...). Không commit file .env.")


if __name__ == "__main__":
    main()
