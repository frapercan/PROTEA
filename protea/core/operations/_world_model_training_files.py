"""The files of a world model's training set, written from rows already read.

:func:`write_training_files` turns what ``export_world_model_training_set`` read (the cut's
ontology, its information accretion, the experimental rows of the members and the targets,
the members' folds) into the files :mod:`protea.core.world_model.files` names, and returns
each file's sha256, the counts and the calibration record the manifest carries. The states
are :func:`protea.core.world_model.cut_states.cut_states`; the pseudo-gains are counted on
the graph the cluster stage reads back (:func:`protea.core.world_model.files.ontology`), so
the record holds the numbers the cluster's calibration starts from. No database here.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from protea.core._end_ontology import EndOntology
from protea.core.evidence_codes import ECO_TO_CODE
from protea.core.operations._evaluate_prediction_set_artifacts import download_tsv
from protea.core.operations._method_node import scratch_root
from protea.core.operations.predict_go_terms._ia_feature import load_ia_map
from protea.core.source_guards import SourceGuardError
from protea.core.world_model import files
from protea.core.world_model.cut_states import (
    CALIBRATION_RULE,
    CutStates,
    DatedRow,
    cut_states,
    earlier_date,
)
from protea.core.world_model.examples.calibration import gain_categories
from protea.infrastructure.orm.models.annotation.information_accretion_set import (
    InformationAccretionSet,
)

#: The pseudo-gain kinds in the order of the calibration's counts.
KIND_NAMES: tuple[str, ...] = ("no_knowledge", "limited_knowledge", "partial_knowledge")


@dataclass(frozen=True)
class TrainingInputs:
    """What one export read: the ontology, the accretion, the rows, the members, the targets.

    ``rows`` are (accession, GO id, evidence code, annotation date, denied) of every
    experimental row of a member or a target; ``members`` maps an accession to its
    sequence md5 and its fold, ``targets`` to its sequence md5.
    """

    ontology: EndOntology
    accretion: dict[str, float]
    rows: list[tuple[str, str, str, Any, bool]]
    members: dict[str, tuple[str, int]]
    targets: dict[str, str]
    cut_date: date
    span_days: int


def information_accretion_table(row: InformationAccretionSet) -> dict[str, float]:
    """The set's table of information accretion per GO id, its bytes checked by sha256."""
    with tempfile.TemporaryDirectory(prefix="protea-ia-", dir=scratch_root()) as scratch:
        path = os.path.join(scratch, "ia.tsv")
        download_tsv(row.artifact_uri, path)
        digest = hashlib.sha256(Path(path).read_bytes()).hexdigest()
        if digest != row.content_sha256:
            raise SourceGuardError(
                f"information accretion set {row.id}: the stored table hashes to {digest}, "
                f"the set records {row.content_sha256}"
            )
        return load_ia_map(path)


def _date(value: Any) -> str | None:
    return None if value in (None, "") else str(value)


def states_of(inputs: TrainingInputs) -> CutStates:
    """The members' and targets' states at the cut and in the rebuilt past."""
    positives, negations = [], defaultdict(set)
    for accession, go_id, code, when, denied in inputs.rows:
        if denied:
            negations[accession].add(go_id)
        else:
            positives.append(DatedRow(accession, go_id, ECO_TO_CODE.get(code, code), _date(when)))
    last = earlier_date(inputs.cut_date, inputs.span_days)
    return cut_states(inputs.ontology, positives, negations, last)


def terms_table(inputs: TrainingInputs) -> pa.Table:
    """``terms.parquet``: every live term ascending, its aspect, parents and accretion."""
    ontology = inputs.ontology
    ids = sorted(ontology.live)
    return pa.table(
        {
            "go_id": ids,
            "aspect": [ontology.live[g] for g in ids],
            "parents": [sorted(ontology.parents.get(g, ())) for g in ids],
            "information_accretion": [float(inputs.accretion.get(g, 0.0)) for g in ids],
        }
    )


def _pairs_table(found: dict[str, frozenset[str]], keep: set[str]) -> pa.Table:
    pairs = sorted((a, t) for a, terms in found.items() if a in keep for t in terms)
    return pa.table({"accession": [a for a, _ in pairs], "go_id": [t for _, t in pairs]})


def _tables(inputs: TrainingInputs, states: CutStates) -> dict[str, pa.Table]:
    members, targets = sorted(inputs.members), sorted(inputs.targets)
    flagged = states.binding_only_function
    everyone = set(members) | set(targets)
    rows = [r for r in states.rows if r.accession in everyone]
    return {
        files.MEMBERS: pa.table(
            {
                "accession": members,
                "sequence_md5": [inputs.members[a][0] for a in members],
                "fold": pa.array([inputs.members[a][1] for a in members], pa.int16()),
                "binding_only_function": [a in flagged for a in members],
            }
        ),
        files.TARGETS: pa.table(
            {
                "accession": targets,
                "sequence_md5": [inputs.targets[a] for a in targets],
                "binding_only_function": [a in flagged for a in targets],
            }
        ),
        files.STATES: _pairs_table(states.closed, everyone),
        files.DENIALS: _pairs_table(states.denials, everyone),
        files.DATED_ROWS: pa.table(
            {
                "accession": [r.accession for r in rows],
                "go_id": [r.go_id for r in rows],
                "code": [r.code for r in rows],
                "annotation_date": pa.array([r.annotation_date for r in rows], pa.string()),
            }
        ),
        files.TERMS: terms_table(inputs),
    }


def pseudo_gain_counts(terms: pa.Table, states: CutStates, members: list[str]) -> dict[str, int]:
    """The members' pseudo-gains by kind, on the graph the cluster stage reads back."""
    go_ids, graph, _ = files.ontology(terms)
    index = {g: i for i, g in enumerate(go_ids)}

    def pairs(found: dict[str, frozenset[str]]) -> tuple[np.ndarray, np.ndarray]:
        flat = [(r, index[t]) for r, a in enumerate(members) for t in found.get(a, ())]
        rows = np.asarray([r for r, _ in flat], dtype=np.int64)
        return rows, np.asarray([t for _, t in flat], dtype=np.int64)

    gains = gain_categories(pairs(states.closed), pairs(states.earlier), graph, len(members))
    return {name: count for name, count in zip(KIND_NAMES, gains.counts(), strict=True)}


def write_training_files(folder: Path, inputs: TrainingInputs) -> dict[str, Any]:
    """Write every file but the manifest; returns their sha256, the counts and the calibration."""
    states = states_of(inputs)
    tables = _tables(inputs, states)
    for name, table in tables.items():
        pq.write_table(table, folder / name, compression="zstd")
    members = sorted(inputs.members)
    calibration = {
        "rule": CALIBRATION_RULE,
        "span_days": int(inputs.span_days),
        "cut_date": inputs.cut_date.isoformat(),
        "earlier_date": earlier_date(inputs.cut_date, inputs.span_days),
        "undated_rows": int(states.counts.get("undated_rows", 0)),
        "pseudo_gains": pseudo_gain_counts(tables[files.TERMS], states, members),
    }
    (folder / files.CALIBRATION).write_text(json.dumps(calibration, indent=1, sort_keys=True))
    per_fold: dict[int, int] = defaultdict(int)
    for _, fold in inputs.members.values():
        per_fold[int(fold)] += 1
    counts = {
        "terms": tables[files.TERMS].num_rows,
        "state_pairs": tables[files.STATES].num_rows,
        "denials": tables[files.DENIALS].num_rows,
        "dated_rows": tables[files.DATED_ROWS].num_rows,
        "members_per_fold": [per_fold.get(f, 0) for f in range(max(per_fold, default=-1) + 1)],
        "build": dict(sorted(states.counts.items())),
    }
    digests = {
        name: hashlib.sha256((folder / name).read_bytes()).hexdigest()
        for name in (*tables, files.CALIBRATION)
    }
    return {"files": digests, "counts": counts, "calibration": calibration}


__all__ = [
    "KIND_NAMES",
    "TrainingInputs",
    "information_accretion_table",
    "pseudo_gain_counts",
    "states_of",
    "terms_table",
    "write_training_files",
]
