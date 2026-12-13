"""The cluster stage of a supervised head: fit it, nested, from an exported training set.

``python -m protea.core.heads.train`` runs on a cluster's card, from a checkout of
PROTEA at the merged revision shipped by ``send_builder_code.sh``, and reads only files:

1. the training set ``export_head_training_set`` wrote on the platform
   (:mod:`protea.core.heads.files`): its manifest alone first, which refuses the head by
   the name of the label rule it names when the head is not fitted on that rule
   (:func:`label_rule_of`; the per-term logistic stays on the experimental rule), before
   any table, vector or folder is read or made; then every table, checked against the
   manifest;
2. the members' vectors from the embedding bank already on the cluster, by sequence md5:
   the bank's manifest must hash to the sha256 the training set records, and every shard
   read to the sha256 that manifest records (the bank is the one the platform loaded);
3. the nested fit of the head (:mod:`protea.core.heads.fit`);
4. into the head's folder (``--out``, written once: a folder that holds a ``head.json``
   is refused), ``models.npz`` (the five fold models and the full model, in float32), the check
   (``check-scores.npz``: the vectors of the first
   :data:`~protea.core.heads.definitions.CHECK_MEMBERS_PER_FOLD` members of each fold, by
   accession, and the scores the stored models give them on the card, by their fold model
   and by the full model, which the platform's apply must reproduce) and ``head.json``,
   written last: the training set's manifest digest, the vocabulary (how many terms, how
   many of them a member holds, and its digest, the one the training set's manifest
   records), the fold assignment, the nested record, the constants (with the training
   set's label rule and that rule's vocabulary rule), the seed, the device, the code
   revision and each output's sha256.

With ``--outer-folds`` below the fold count it measures instead: the inner fits and the
fold model of that many outer folds, timed, with the card's and the process's peaks and
the full fit's projected time; its ``head.json`` says ``measurement``, it writes no
weights, and the platform never loads it.

Exit status: 0 written (``complete`` or ``measurement``), 2 inputs refused before
anything is written (a label rule the head is not fitted on, a table, the bank or a fold
that does not hold), 1 a failure.
Deterministic on one device: every training starts from the same seed, and the
deterministic algorithms are required.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import resource
import sys
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import torch

from protea.core.embedding_bank.vector_storage import refuse_sparse_bank
from protea.core.file_stage import environment, file_sha256, read_record, write_record
from protea.core.heads import definitions as d
from protea.core.heads.files import (
    CHECK_FILE,
    HEAD_RECORD,
    MODELS_FILE,
    TRAINING_MANIFEST,
    CheckScores,
    HeadArrays,
    HeadInputsRefused,
    TrainingSet,
    check_bytes,
    models_bytes,
    read_json,
    read_training_set,
    terms_digest,
)
from protea.core.heads.fit import HeadData, HeadFit, HeadFitRefused, fit_head, measure_head
from protea.core.heads.networks import arrays_of, from_arrays, scores

#: The packages whose versions the record names.
_SOFTWARE = ("torch", "numpy", "pyarrow")
#: How the refusal of a bank that stores its vectors sparse names this reader (ADR-D72).
TRAINING_READER = "a supervised head's training (protea.core.heads.train)"


def bank_vectors(bank: Path, manifest: dict[str, Any], md5s: Sequence[str]) -> np.ndarray:
    """The bank's vector of each md5, in their order, as float16 rows.

    Refused unless the bank's manifest hashes to the sha256 the training set records and
    is complete, every shard read hashes to its record, and every md5 has a vector; and
    refused by name when the bank stores its vectors sparse (ADR-D72), whose shards hold no
    ``vector`` column.
    """
    named = manifest["embedding"]
    config = str(named["embedding_config_id"])
    path = bank / f"bank-{config}.json"
    if not path.is_file() or file_sha256(path) != named["bank"]["manifest_sha256"]:
        raise HeadInputsRefused(
            f"{path} is not the bank the training set names ({named['bank']['manifest_sha256']})"
        )
    record = read_record(path)
    refuse_sparse_bank(record, TRAINING_READER, HeadInputsRefused)
    if record.get("status") != "complete" or int(record["dim"]) != int(named["bank"]["dim"]):
        raise HeadInputsRefused(f"the bank {path.name} is not complete at {named['bank']['dim']}")
    wanted = pa.array(sorted(set(md5s)), pa.string())
    found: dict[str, np.ndarray] = {}
    for shard in record["shards"]:
        file = bank / "vectors" / config / f"shard-{int(shard['shard']):05d}.parquet"
        if not file.is_file() or file_sha256(file) != shard["sha256"]:
            raise HeadInputsRefused(f"{file} does not hash to what the bank's manifest records")
        table = pq.read_table(file)
        table = table.filter(pc.is_in(table.column("md5"), value_set=wanted))
        if table.num_rows == 0:
            continue
        flat = table.column("vector").combine_chunks().flatten().to_numpy(zero_copy_only=False)
        matrix = np.asarray(flat, dtype=np.float16).reshape(table.num_rows, -1)
        for i, md5 in enumerate(table.column("md5").to_pylist()):
            found[str(md5)] = matrix[i]
    missing = sorted(set(md5s) - set(found))
    if missing:
        raise HeadInputsRefused(
            f"{len(missing)} members' sequences have no vector in the bank (first {missing[:3]})"
        )
    return np.stack([found[m] for m in md5s])


def check_members(training: TrainingSet) -> list[int]:
    """The members whose scores the check holds: the first of each fold by accession."""
    picked: list[int] = []
    for fold in range(training.count):
        rows = [i for i in range(training.members) if int(training.folds[i]) == fold]
        picked += rows[: d.CHECK_MEMBERS_PER_FOLD]
    return sorted(picked)


def head_arrays(fitted: HeadFit, training: TrainingSet, document: dict[str, Any]) -> HeadArrays:
    """The fit's six models as the float32 arrays the weights file holds."""
    return HeadArrays(
        document=document,
        terms=training.terms,
        aspects=training.aspects,
        members=training.accessions,
        member_folds=training.folds,
        models={name: arrays_of(fitted.kind, module) for name, module in fitted.models.items()},
        groups=training.groups,
    )


def cluster_check(
    head: HeadArrays, training: TrainingSet, vectors: np.ndarray, device: torch.device
) -> CheckScores:
    """The check members' scores by the stored models, on the card, in float64."""
    rows = check_members(training)
    picked = vectors[rows]
    folds = training.folds[rows]
    full = from_arrays(head.kind, head.models[d.FULL_MODEL], device=device)
    by_fold = np.empty((len(rows), len(head.terms)), dtype=np.float64)
    for fold in sorted(set(folds.tolist())):
        at = np.flatnonzero(folds == fold)
        module = from_arrays(head.kind, head.models[d.fold_model(int(fold))], device=device)
        by_fold[at] = scores(module, picked[at], device=device)
    return CheckScores(
        accessions=tuple(training.accessions[r] for r in rows),
        md5s=tuple(training.md5s[r] for r in rows),
        folds=folds,
        vectors=picked,
        fold_scores=by_fold,
        full_scores=scores(full, picked, device=device),
    )


def _peaks(device: torch.device) -> dict[str, Any]:
    card = int(torch.cuda.max_memory_allocated(device)) if device.type == "cuda" else None
    process = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {"card_bytes": card, "process_kilobytes": int(process)}


def _record_head(
    training_dir: Path, manifest: dict[str, Any], training: TrainingSet
) -> dict[str, Any]:
    labelled = training.labelled.sum(axis=0).tolist()
    return {
        "training_set": {
            "manifest_sha256": file_sha256(training_dir / TRAINING_MANIFEST),
            "cut_release": int(manifest["photo"]["cut_release"]),
            "photo": manifest["photo"],
            "files": manifest["files"],
            "label_rule": manifest["label_rule"],
        },
        "terms": {
            "count": len(training.terms),
            "held": int(np.unique(training.positive_columns).size),
            "sha256": terms_digest(training.terms, training.aspects, training.groups),
        },
        "folds": manifest["folds"],
        "members": {
            "count": training.members,
            "per_fold": np.bincount(training.folds, minlength=training.count).tolist(),
            "labelled": {
                name: int(n) for name, n in zip(training.mask_names, labelled, strict=True)
            },
        },
        "embedding": manifest["embedding"],
    }


def label_rule_of(kind: str, training: Path) -> str:
    """The label rule the training set's manifest names, read before any table, vector or
    folder: refused by its name when the head ``kind`` is not fitted on it
    (:data:`~protea.core.heads.definitions.LABEL_RULES_OF`: the per-term logistic stays on
    the experimental rule), or when the manifest's vocabulary rule is not that rule's."""
    manifest = read_json(training / TRAINING_MANIFEST)
    rule = manifest.get("label_rule")
    rules = d.LABEL_RULES_OF[kind]
    if rule not in rules:
        raise HeadInputsRefused(
            f"the training set names the label rule {rule!r}, and {kind} is fitted on "
            f"{', '.join(rules)} only: nothing else was read"
        )
    recorded = (manifest.get("vocabulary") or {}).get("rule")
    if recorded != d.VOCABULARY_RULE_OF[rule]:
        raise HeadInputsRefused(
            f"the training set's vocabulary rule is {recorded!r}, not "
            f"{d.VOCABULARY_RULE_OF[rule]!r}: export it again with this revision"
        )
    return str(rule)


def run(args: argparse.Namespace) -> dict[str, Any]:
    """Read, fit or measure, and write; the record written as ``head.json``."""
    started, at = time.monotonic(), datetime.now(UTC).isoformat(timespec="seconds")
    out: Path = args.out
    if (out / HEAD_RECORD).exists():
        raise HeadInputsRefused(f"{out / HEAD_RECORD} exists: a head is written once")
    label_rule = label_rule_of(args.kind, args.training)
    manifest, training = read_training_set(args.training)
    vectors = bank_vectors(args.bank, manifest, training.md5s)
    device = torch.device(args.device)
    data = HeadData.of(training, vectors, device)
    out.mkdir(parents=True, exist_ok=True)
    record: dict[str, Any] = {
        "kind": args.kind,
        **_record_head(args.training, manifest, training),
        "constants": d.constants(args.kind, epoch_bound=args.epoch_bound, label_rule=label_rule),
        "seed": d.SEED,
        "device": str(device),
        "environment": environment(str(device), _SOFTWARE),
        "revision": args.revision,
        "started_at": at,
    }
    if args.outer_folds is not None and args.outer_folds < training.count:
        record["measurement"] = measure_head(
            args.kind, data, training.count, args.outer_folds, args.epoch_bound
        )
        record["status"] = "measurement"
    else:
        fitted = fit_head(args.kind, data, training.count, args.epoch_bound)
        document = {
            "kind": args.kind,
            "count": training.count,
            "dimension": data.dimension,
            "cut_release": record["training_set"]["cut_release"],
            "training_set_sha256": record["training_set"]["manifest_sha256"],
            "terms_sha256": record["terms"]["sha256"],
            "fold_assignment_digest": manifest["folds"]["digest"],
            "embedding_config_id": manifest["embedding"]["embedding_config_id"],
            "embedding_transform": manifest["embedding"].get("embedding_transform"),
            "models": list(d.model_names(training.count)),
            "revision": args.revision,
        }
        head = head_arrays(fitted, training, document)
        outputs = {
            MODELS_FILE: models_bytes(head),
            CHECK_FILE: check_bytes(cluster_check(head, training, vectors, device)),
        }
        for name, blob in outputs.items():
            (out / name).write_bytes(blob)
        record["nested"] = fitted.record
        record["outputs"] = {
            name: {"sha256": hashlib.sha256(blob).hexdigest(), "bytes": len(blob)}
            for name, blob in outputs.items()
        }
        record["status"] = "complete"
    record["peaks"] = _peaks(device)
    record["seconds"] = round(time.monotonic() - started, 1)
    write_record(out / HEAD_RECORD, record)
    return record


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m protea.core.heads.train",
        description="Fit a supervised head, nested in the shared folds, from a training set.",
    )
    parser.add_argument("--training", type=Path, required=True, help="the training set's folder")
    parser.add_argument("--bank", type=Path, required=True, help="the embedding bank's folder")
    parser.add_argument("--kind", choices=d.HEAD_KINDS, required=True)
    parser.add_argument("--out", type=Path, required=True, help="the head's folder, written once")
    parser.add_argument("--revision", required=True, help="the code revision this runs")
    parser.add_argument("--device", default="cuda" if torch.cuda.is_available() else "cpu")
    parser.add_argument("--outer-folds", type=int, default=None, help="measure this many folds")
    parser.add_argument("--epoch-bound", type=int, default=d.EPOCH_BOUND)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    os.environ.setdefault("CUBLAS_WORKSPACE_CONFIG", ":4096:8")
    torch.use_deterministic_algorithms(True)
    try:
        record = run(args)
    except (HeadInputsRefused, HeadFitRefused) as refused:
        print(f"REFUSED: {refused}", file=sys.stderr, flush=True)
        return 2
    cut = record["training_set"]["cut_release"]
    print(f"{record['status']} {args.kind} at cut {cut}", flush=True)
    return 0


__all__ = [
    "bank_vectors",
    "check_members",
    "cluster_check",
    "head_arrays",
    "label_rule_of",
    "main",
    "run",
]


if __name__ == "__main__":
    raise SystemExit(main())
