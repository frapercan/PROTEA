"""Fit the trees over the sources on a copy of an export, away from the platform.

The cluster stage of the trees (``deploy/cluster/reranker_over_sources_fit.sh``):
reads the export a folder holds (:data:`~protea.core.reranker_sources.files.MANIFEST`
and its window files, each verified against the manifest, the manifest against the
sha256 its prefix names), fits one objective with the platform's search
(:data:`~protea.core.reranker_sources.trainer.SEARCH`) and writes the fit's folder
(:func:`~protea.core.reranker_sources.files.write_fitted`). Each step the trainer
reports is printed as it ends.

Exit codes: 0 when the fit's record is written, 2 when an input does not hold (nothing
is written), 1 when the fit fails.

Usage::

    python -m protea.core.reranker_sources.train --export DIR --manifest-sha256 SHA \\
        --objective binary --out DIR --revision REV
"""

from __future__ import annotations

import argparse
import hashlib
import json
import platform
import sys
import time
from pathlib import Path
from typing import Any

import lightgbm as lgb

from protea.core.code_revision import dependency_revisions
from protea.core.reranker_sources.files import (
    FITTED_RECORD,
    TREES_READ,
    FilesRefused,
    export_paths,
    read_export_manifest,
    tree_rows,
    write_fitted,
)
from protea.core.reranker_sources.trainer import OBJECTIVES, SEARCH, fit_trees


def _arguments(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--export", type=Path, required=True, help="the export's folder")
    parser.add_argument("--manifest-sha256", required=True, help="the export prefix's sha256")
    parser.add_argument("--objective", choices=OBJECTIVES, required=True)
    parser.add_argument("--out", type=Path, required=True, help="the fit's folder")
    parser.add_argument("--revision", required=True, help="the platform revision shipped")
    return parser.parse_args(argv)


def _say(message: str) -> None:
    print(f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} {message}", flush=True)


def _progress(name: str, fields: dict[str, Any]) -> None:
    shown = {k: v for k, v in fields.items() if k not in ("step", "steps")}
    _say(f"step {fields['step']} of {fields['steps']}: {name} {json.dumps(shown, sort_keys=True)}")


def run(argv: list[str] | None = None) -> int:
    """The stage's work; its exit code."""
    args = _arguments(argv)
    out: Path = args.out
    if (out / FITTED_RECORD).exists():
        _say(f"REFUSED: {out} already holds a fit's record")
        return 2
    try:
        manifest = read_export_manifest(args.export, args.manifest_sha256)
        paths = export_paths(args.export, manifest)
    except FilesRefused as refused:
        _say(f"REFUSED: {refused}")
        return 2
    count = int(manifest["fold_assignment"]["count"])
    rows = tree_rows(paths, TREES_READ)[0]
    _say(f"fitting {args.objective} on {rows.size:,} rows, {count} folds, {len(paths)} windows")
    started = time.time()
    fitted = fit_trees(rows, args.objective, count, SEARCH, _progress)
    seconds = round(time.time() - started, 1)
    record = write_fitted(
        fitted,
        out,
        {
            "export": {
                "manifest_sha256": args.manifest_sha256,
                "fold_assignment": manifest["fold_assignment"],
                "fitting_windows": sorted(manifest["fitting_windows"]),
            },
            "revision": args.revision,
            "environment": {
                "host": platform.node(),
                "python": platform.python_version(),
                "lightgbm": lgb.__version__,
                "sibling_revisions": dependency_revisions(),
            },
            "seconds": seconds,
        },
    )
    sha = hashlib.sha256((out / FITTED_RECORD).read_bytes()).hexdigest()
    _say(f"fitted in {seconds} s, {record['rows']:,} rows scored out of fold")
    _say(f"record {out / FITTED_RECORD} sha256 {sha}")
    return 0


def main(argv: list[str] | None = None) -> None:
    sys.exit(run(argv))


if __name__ == "__main__":
    main()
