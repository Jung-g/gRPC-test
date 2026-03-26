from __future__ import annotations

from pathlib import Path
import re
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[2]
PROTO_DIR = ROOT / "proto"
OUT_DIR = ROOT / "src" / "video_grpc_test" / "generated"


def patch_generated_imports() -> None:
    grpc_modules = OUT_DIR.glob("*_pb2_grpc.py")
    for module_path in grpc_modules:
        original = module_path.read_text(encoding="utf-8")
        patched = re.sub(
            r"^import (\w+_pb2) as ",
            r"from . import \1 as ",
            original,
            flags=re.MULTILINE,
        )
        if patched != original:
            module_path.write_text(patched, encoding="utf-8")


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    proto_files = sorted(str(path) for path in PROTO_DIR.glob("*.proto"))
    if not proto_files:
        raise SystemExit("No .proto files found under ./proto")

    command = [
        sys.executable,
        "-m",
        "grpc_tools.protoc",
        f"-I{PROTO_DIR}",
        f"--python_out={OUT_DIR}",
        f"--grpc_python_out={OUT_DIR}",
        *proto_files,
    ]
    subprocess.run(command, check=True)
    patch_generated_imports()
    print(f"Generated protobuf modules into: {OUT_DIR}")


if __name__ == "__main__":
    main()
