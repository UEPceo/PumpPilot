"""Generate pinned Yellowstone gRPC Python bindings from checked-in upstream protos."""
from __future__ import annotations

from pathlib import Path

import grpc_tools
from grpc_tools import protoc


ROOT = Path(__file__).resolve().parent
PROTO_DIR = ROOT / "yellowstone_proto"
OUTPUT_DIR = ROOT / "yellowstone_generated"


def generate() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    include_dir = Path(grpc_tools.__file__).resolve().parent / "_proto"
    result = protoc.main([
        "grpc_tools.protoc",
        f"-I{PROTO_DIR}",
        f"-I{include_dir}",
        f"--python_out={OUTPUT_DIR}",
        f"--grpc_python_out={OUTPUT_DIR}",
        str(PROTO_DIR / "geyser.proto"),
        str(PROTO_DIR / "solana-storage.proto"),
    ])
    if result != 0:
        raise SystemExit(result)

    # protoc emits top-level imports; make them package-relative for
    # collector.yellowstone_generated imports.
    replacements = {
        "geyser_pb2.py": (
            (
                "from solana_storage_pb2 import *",
                "import solana_storage_pb2 as solana__storage__pb2",
            ),
            (
                "from .solana_storage_pb2 import *",
                "from . import solana_storage_pb2 as solana__storage__pb2",
            ),
        ),
        "geyser_pb2_grpc.py": (
            ("import geyser_pb2 as geyser__pb2",),
            ("from . import geyser_pb2 as geyser__pb2",),
        ),
    }
    for filename, (before_options, after_options) in replacements.items():
        path = OUTPUT_DIR / filename
        source = path.read_text(encoding="utf-8")
        matched = False
        for before, after in zip(before_options, after_options):
            if before in source:
                source = source.replace(before, after)
                matched = True
        if not matched and not any(after in source for after in after_options):
            raise RuntimeError(f"yellowstone_generated_import_anchor_missing:{filename}")
        path.write_text(source, encoding="utf-8")

    required = ("geyser_pb2.py", "geyser_pb2_grpc.py", "solana_storage_pb2.py")
    missing = [name for name in required if not (OUTPUT_DIR / name).is_file()]
    if missing:
        raise RuntimeError("yellowstone_generated_files_missing:" + ",".join(missing))


if __name__ == "__main__":
    generate()
