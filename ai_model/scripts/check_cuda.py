"""Kiểm tra driver NVIDIA có chạy được CUDA runtime mà wheel vLLM cần hay không. Không cài gì, không cần torch.

    python -m scripts.check_cuda                    # mặc định yêu cầu CUDA 13.0 (vllm==0.34.0, wheel cu130)
    python -m scripts.check_cuda --require 12.9     # vd. cho vllm==0.32.0 (cu129)
    python -m scripts.check_cuda --cudart <path/to/libcudart.so.13>   # thử thật một runtime cụ thể

Driver trả về phiên bản CUDA tối đa nó hỗ trợ (cuDriverGetVersion, vd. 12060 = 12.6). Trong WSL2, libcuda
do driver Windows cung cấp (/usr/lib/wsl/lib), nên chỉ nâng driver trên Windows mới tăng được con số này.
CUDA minor-version compatibility cho phép runtime 12.x chạy trên driver 12.y (y < x, driver >= 525) nhưng có
giới hạn (không JIT PTX); khác major (13 trên driver 12.x) thì không chạy được.
Exit code: 0 = đạt, 1 = không đạt, 2 = không đọc được driver.
"""

from __future__ import annotations

import argparse
import ctypes
import json
import sys
from dataclasses import asdict, dataclass

LIBCUDA_CANDIDATES = ("/usr/lib/wsl/lib/libcuda.so.1", "libcuda.so.1")


def parse_version(text: str) -> int:
    """'13.0' -> 13000, '12.9' -> 12090 (định dạng của CUDA API)."""
    major, minor = text.split(".")
    return int(major) * 1000 + int(minor) * 10


def format_version(value: int) -> str:
    return f"{value // 1000}.{(value % 1000) // 10}"


@dataclass(frozen=True)
class Verdict:
    driver_cuda: str
    required_cuda: str
    supported: bool
    mode: str  # native | minor_version_compat | unsupported
    note: str


def evaluate(driver_cuda: int, required_cuda: int) -> Verdict:
    if driver_cuda >= required_cuda:
        return Verdict(format_version(driver_cuda), format_version(required_cuda), True, "native", "driver đủ mới")
    if driver_cuda // 1000 == required_cuda // 1000:
        return Verdict(
            format_version(driver_cuda),
            format_version(required_cuda),
            True,
            "minor_version_compat",
            "cùng major: chạy được nhưng không JIT PTX, có thể gặp cudaErrorCallRequiresNewerDriver",
        )
    return Verdict(
        format_version(driver_cuda),
        format_version(required_cuda),
        False,
        "unsupported",
        f"cần nâng driver Windows lên bản hỗ trợ CUDA {format_version(required_cuda)}",
    )


def driver_cuda_version(candidates: tuple[str, ...] = LIBCUDA_CANDIDATES) -> int:
    last_error: OSError | None = None
    for name in candidates:
        try:
            lib = ctypes.CDLL(name)
        except OSError as exc:
            last_error = exc
            continue
        version = ctypes.c_int()
        rc = lib.cuDriverGetVersion(ctypes.byref(version))
        if rc != 0:
            raise RuntimeError(f"cuDriverGetVersion trả mã lỗi {rc}")
        return version.value
    raise OSError(f"không load được libcuda: {last_error}")


def probe_cudart(path: str) -> dict:
    """Gọi thật một libcudart: version + đếm GPU + cấp phát 1 MiB."""
    lib = ctypes.CDLL(path)
    lib.cudaGetErrorString.restype = ctypes.c_char_p

    def call(name: str, *args) -> dict:
        rc = getattr(lib, name)(*args)
        return {"rc": rc, "message": lib.cudaGetErrorString(rc).decode()}

    runtime, count, ptr = ctypes.c_int(), ctypes.c_int(), ctypes.c_void_p()
    result = {
        "cudart": path,
        "runtime_version": call("cudaRuntimeGetVersion", ctypes.byref(runtime)) | {"value": runtime.value},
        "device_count": call("cudaGetDeviceCount", ctypes.byref(count)) | {"value": count.value},
        "malloc_1mib": call("cudaMalloc", ctypes.byref(ptr), ctypes.c_size_t(1 << 20)),
    }
    if ptr.value:
        call("cudaFree", ptr)
    result["ok"] = result["device_count"]["rc"] == 0 and result["malloc_1mib"]["rc"] == 0
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--require", default="13.0", help="CUDA runtime mà wheel vLLM cần (mặc định 13.0)")
    parser.add_argument("--cudart", help="đường dẫn libcudart.so.* để thử gọi thật")
    args = parser.parse_args(argv)
    try:
        driver = driver_cuda_version()
    except (OSError, RuntimeError) as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False))
        return 2
    report = asdict(evaluate(driver, parse_version(args.require)))
    ok = report["supported"]
    if args.cudart:
        report["probe"] = probe_cudart(args.cudart)
        ok = ok and report["probe"]["ok"]
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
