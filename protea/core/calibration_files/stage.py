"""The calibration fits' cluster stage: one export fitted, its folder written with a record.

Run as ``python -m protea.core.calibration_files.stage --export DIR --manifest-sha256 SHA
--out DIR --revision REV`` (``deploy/cluster/calibration_fit.sh`` runs it): the export a fit
wrote with ``export_inputs`` (:mod:`~protea.core.calibration_files.inputs`), copied to
``DIR``, is read only when its manifest hashes to ``SHA`` and every file to what the
manifest records, and fitted by its kind's core, the platform's own: a regime calibration
source by source, a calibrated maximum or a stratum mixture over every window at once. The
folder ``OUT`` receives the results, a copy of the manifest and the record, last
(:mod:`~protea.core.calibration_files.fits`); the record names the export, every file, the
revision, the code the stage ran (``code_closure``: every ``protea/`` file it loaded, its
import closure, with its sha256, and one sha256 over them, which the platform's read holds
to its own checkout), the environment (with numpy's BLAS build) and the seconds.

Exits 0 once the record is written; 2 when the export or the folder is refused, before any
fit and with nothing written (a manifest that does not hash as named, is not complete, names
a window that ends after cut 211 or a file that is not its own, or a folder that already
holds a record); 1 when the fit fails.
"""

from __future__ import annotations

import argparse
import os
import platform
import shutil
import socket
import sys
import time
import traceback
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import scipy

from protea.core.calibration_files.fits import KERNEL_VARIABLES, RECORD, fit_export
from protea.core.calibration_files.inputs import MANIFEST, read_export
from protea.core.fit_files import (
    FilesRefused,
    code_closure,
    entry_of,
    sha256_of,
    write_record_last,
)


def numpy_blas() -> dict[str, str]:
    """The BLAS numpy was built with, as numpy names it: its name, version and configuration."""
    try:
        found: dict[str, Any] = dict(np.show_config(mode="dicts")["Build Dependencies"]["blas"])
    except (KeyError, TypeError, ValueError):
        return {}
    named = {"name": "name", "version": "version", "configuration": "openblas configuration"}
    return {key: str(found[field]) for key, field in named.items() if field in found}


def processor() -> str:
    """The node's processor, as its kernel names it."""
    try:
        with open("/proc/cpuinfo", encoding="utf-8") as handle:
            for line in handle:
                if line.startswith("model name"):
                    return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"


def environment() -> dict[str, Any]:
    """What a fit's numbers depend on: the packages, the processor, the C library, the kernels."""
    library, version = platform.libc_ver()
    return {
        "host": socket.gethostname(),
        "processor": processor(),
        "c_library": f"{library} {version}".strip(),
        "python": platform.python_version(),
        "numpy": np.__version__,
        "numpy_blas": numpy_blas(),
        "scipy": scipy.__version__,
        "pyarrow": pa.__version__,
        "variables": {name: os.environ.get(name) for name in KERNEL_VARIABLES},
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--export", type=Path, required=True)
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--revision", required=True)
    args = parser.parse_args(argv)
    out: Path = args.out
    try:
        manifest, paths = read_export(args.export, args.manifest_sha256)
        if (out / RECORD).exists() or (out / MANIFEST).exists():
            raise FilesRefused(f"{out} already holds a fit: a fit's folder is written once")
    except FilesRefused as refused:
        print(f"REFUSED: {refused}", file=sys.stderr, flush=True)
        return 2
    started = time.monotonic()
    kind = manifest["kind"]
    print(f"fit {kind} of export {args.manifest_sha256[:12]}", flush=True)
    try:
        out.mkdir(parents=True, exist_ok=True)
        written = fit_export(manifest, paths, out, progress=lambda line: print(line, flush=True))
        shutil.copyfile(args.export / MANIFEST, out / MANIFEST)
        record = {
            "status": "complete",
            "export": {
                "manifest_sha256": args.manifest_sha256,
                "kind": kind,
                "payload_digest": manifest["payload_digest"],
                "units": [
                    {"file": unit["file"], "sha256": unit["sha256"], "rows": unit["rows"]}
                    for unit in manifest["units"]
                ],
            },
            "revision": args.revision,
            "code_closure": code_closure(),
            "environment": environment(),
            "seconds": round(time.monotonic() - started, 1),
            "files": {name: entry_of(out / name) for name in (*written, MANIFEST)},
        }
        write_record_last(out / RECORD, record)
    except Exception as error:  # noqa: BLE001 - every failure of a fit is the exit code 1
        traceback.print_exc()
        print(f"FAILED: {error!r}", file=sys.stderr, flush=True)
        return 1
    print(f"record {out / RECORD} sha256 {sha256_of(out / RECORD)}", flush=True)
    return 0


if __name__ == "__main__":  # pragma: no cover - the cluster's entry point
    raise SystemExit(main())
