"""The calibration fits through a cluster stage against Postgres, on the calibration world.

On the world of ``tests/helpers/calibration_world.py`` (three fitting windows and the
selection window), a homology vote and term frequency written on every window: each of
``fit_regime_calibration``, ``fit_calibrated_maximum`` and ``fit_stratum_mixture``

- exports its inputs to the store and fits nothing (``export_inputs``);
- is fitted from that export by the stage's entry point, as a cluster job runs it;
- is read back (``fit_dir`` and ``record_sha256``) as the fit made on the platform, to the
  byte: the read registers its weights, recording the cluster run, and the platform's fit
  of the same payload is the same weights row; a read held to that fit
  (``reproduces_weights_id``) is accepted, and one held to another fit is refused,
  registering nothing;
- refuses a cluster fit of another payload's export.

A calibrated maximum's and a stratum mixture's windows are read in batches of whole
proteins: their export in batches of one protein each, at least three a window, each
label's rows read seven at a time, is the export of each window read whole, to the byte,
as it was written before batches; and their read in such batches is held to the
platform's fit as the read in one batch is. An export
refuses a fitting window that ends after cut 211, writing nothing.
"""

from __future__ import annotations

import hashlib
import sys
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core.calibration_files import fits, stage
from protea.core.calibration_files.inputs import FEATURE_RULES, maximum_table
from protea.core.operations import _calibration_records, _window_batches
from protea.core.operations import fit_calibrated_maximum as maximum
from protea.core.operations import fit_stratum_mixture as mixture
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_stage import InputsExport, Stage, row_folds
from protea.core.operations._mixture_leaves import LeafPaths
from protea.core.operations.fit_calibrated_maximum import FitCalibratedMaximumOperation
from protea.core.operations.fit_regime_calibration import FitRegimeCalibrationOperation
from protea.core.operations.fit_stratum_mixture import FitStratumMixtureOperation
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from tests.helpers.calibration_world import SEED, CalibrationWorld
from tests.helpers.cut_photos import make_job
from tests.test_build_method_bundle import pg  # noqa: F401
from tests.test_stratum_mixture_operations import MEMBERS, _raw, _reading, world  # noqa: F401

OPERATIONS = {
    "fit_regime_calibration": FitRegimeCalibrationOperation,
    "fit_calibrated_maximum": FitCalibratedMaximumOperation,
    "fit_stratum_mixture": FitStratumMixtureOperation,
}
#: Per operation, a payload that fits something else on the same rows.
ANOTHER_FIT: dict[str, dict[str, Any]] = {
    "fit_regime_calibration": {"keep_raw_order_within_blocks": True},
    "fit_calibrated_maximum": {"rule": "consensus"},
    "fit_stratum_mixture": {"weighting": "one_member_per_stratum"},
}


class _Events:
    """Every event a job emits, by name."""

    def __init__(self) -> None:
        self.found: dict[str, list[Any]] = {}

    def __call__(self, name: str, _message: Any, fields: Any, _level: str) -> None:
        self.found.setdefault(name, []).append(fields)


def _run(
    session: Session, operation: str, payload: dict[str, Any], events: Any = None
) -> dict[str, Any]:
    body = {**payload, "_job_id": str(make_job(session, operation))}
    result = OPERATIONS[operation]().execute(session, body, emit=events or _Events()).result
    session.commit()
    return result


def _weights(session: Session) -> int:
    return int(session.scalar(select(func.count()).select_from(ModelWeights)) or 0)


def _on_the_cluster(
    found: CalibrationWorld, exported: dict[str, Any], root: Path
) -> tuple[str, str]:
    """The export copied from the store as a cluster job finds it and fitted by the stage's
    entry point; the fit's folder and its record's sha256."""
    export = root / "export"
    export.mkdir(parents=True)
    for name in exported["files"]:
        (export / name).write_bytes(found.store.get(f"{exported['prefix']}/{name}"))
    out = root / "fit"
    arguments = ["--export", str(export), "--manifest-sha256", exported["manifest_sha256"]]
    assert stage.main([*arguments, "--out", str(out), "--revision", "toy"]) == 0
    return str(out), hashlib.sha256((out / fits.RECORD).read_bytes()).hexdigest()


def _base(found: CalibrationWorld, name: str) -> dict[str, Any]:
    return {
        "name": name,
        "fitting_windows": found.fit_window_ids(),
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_ids": found.fit_accretion(),
    }


def _sources(found: CalibrationWorld, raw: dict[str, dict[str, str]]) -> list[dict[str, Any]]:
    kinds = {"homology-truth": "homology_vote", "term-frequency": "prior"}
    fitting = found.fit_window_ids()
    return [
        {
            "label": label,
            "kind": kinds[label],
            "fit_inputs": {"prediction_sets": {w: raw[label][w] for w in fitting}},
        }
        for label in MEMBERS
    ]


def _payloads(
    session: Session,
    found: CalibrationWorld,
) -> dict[str, dict[str, Any]]:
    """One payload per operation over the two members, the lower levels fitted first."""
    raw = _raw(session, found)
    readings = {label: _reading(session, found, raw[label], label) for label in MEMBERS}
    regime = {
        **_base(found, "toy-regime"),
        "sources": _sources(found, raw),
        "strata": ["cell", "source", "route", "identity_band"],
    }
    maximum = {
        **_base(found, "toy-maximum"),
        "sub_sources": [
            {
                "label": label,
                "kind": "prior",
                "fit_inputs": {"out_of_fold_weights_id": weights, "label_in_weights": label},
            }
            for label, weights in readings.items()
        ],
        "rule": "calibrated_maximum",
    }
    mixture = {
        **_base(found, "toy-stratum-mixture"),
        "members": [
            {"label": label, "out_of_fold_weights_id": weights, "label_in_weights": label}
            for label, weights in readings.items()
        ],
        "weighting": "simplex",
    }
    return {
        "fit_regime_calibration": regime,
        "fit_calibrated_maximum": maximum,
        "fit_stratum_mixture": mixture,
        "_reading": {"weights_id": readings[MEMBERS[0]]},
    }


@pytest.mark.integration
@pytest.mark.parametrize("operation", sorted(OPERATIONS))
def test_a_fit_through_the_cluster_stage_is_the_fit_made_on_the_platform(
    operation: str,
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    tmp_path: Path,
) -> None:
    payloads = _payloads(pg, world)
    payload = payloads[operation]
    other = payloads["_reading"]["weights_id"]

    before = _weights(pg)
    exported = _run(pg, operation, {**payload, "export_inputs": True})
    assert _weights(pg) == before
    assert exported["rows"] > 0 and len(exported["windows"]) == 3
    assert exported["prefix"].endswith(exported["manifest_sha256"])
    fit_dir, record = _on_the_cluster(world, exported, tmp_path / "cluster")

    # Read back first: the cluster's fit is registered, recording the run it came from.
    events = _Events()
    stage_fields = {"fit_dir": fit_dir, "record_sha256": record}
    read = _run(pg, operation, {**payload, "name": "toy-on-the-cluster", **stage_fields}, events)
    run = events.found[f"{operation}.cluster_fit"][0]
    assert run["record_sha256"] == record and run["revision"] == "toy"
    weights = pg.get(ModelWeights, uuid.UUID(read["weights_id"]))
    assert weights is not None and weights.description.endswith("held to the export.")

    # The platform's fit of the same payload is that fit: the same weights row.
    made = _run(pg, operation, payload)
    assert made["weights_id"] == read["weights_id"]
    held = {**stage_fields, "reproduces_weights_id": made["weights_id"]}
    assert _run(pg, operation, {**payload, **held})["weights_id"] == made["weights_id"]

    # Held to another fit, or read as another payload's, it is refused and nothing is added.
    count = _weights(pg)
    with pytest.raises(CalibrationRefused, match="does not reproduce"):
        _run(pg, operation, {**payload, **stage_fields, "reproduces_weights_id": other})
    pg.rollback()
    with pytest.raises(CalibrationRefused, match="is not this export's"):
        _run(pg, operation, {**payload, **stage_fields, **ANOTHER_FIT[operation]})
    pg.rollback()
    assert _weights(pg) == count


@pytest.mark.integration
@pytest.mark.parametrize("operation", sorted(OPERATIONS))
def test_an_export_refuses_a_window_that_ends_after_cut_211_and_writes_nothing(
    operation: str,
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
) -> None:
    # The selection window (211 to 227) declared a fitting window: an export refuses it
    # before reading anything of it.
    selection = str(world.selection.id)
    pg.execute(
        update(EvaluationSet)
        .where(EvaluationSet.id == world.selection.id)
        .values(window_role="training")
    )
    pg.commit()
    windows = [*world.fit_window_ids(), selection]
    late = {
        "name": "toy-late",
        "fitting_windows": windows,
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_ids": {w: world.accretion[w] for w in windows},
        "export_inputs": True,
    }
    unread = str(uuid.uuid4())
    bodies = {
        "fit_regime_calibration": {
            "sources": [
                {
                    "label": "term-frequency",
                    "kind": "prior",
                    "fit_inputs": {"prediction_sets": dict.fromkeys(windows, unread)},
                }
            ],
            "strata": ["cell"],
        },
        "fit_calibrated_maximum": {
            "sub_sources": [
                {
                    "label": label,
                    "kind": "prior",
                    "fit_inputs": {"out_of_fold_weights_id": unread, "label_in_weights": label},
                }
                for label in MEMBERS
            ],
        },
        "fit_stratum_mixture": {
            "members": [
                {"label": label, "out_of_fold_weights_id": unread, "label_in_weights": label}
                for label in MEMBERS
            ],
        },
    }
    with pytest.raises(CalibrationRefused, match="211 to 227"):
        _run(pg, operation, {**late, **bodies[operation]})
    assert not (world.store.root / "fit-inputs").exists()


# ------------------------------------------------------------------ windows read in batches


def _maximum_read_whole(session: Session, ctx: Any, root: Path, found: Stage) -> dict[str, Any]:
    """A calibrated maximum's export as it was written before batches: each window whole."""
    export = InputsExport(root / "export")
    features = ctx.p.rule in FEATURE_RULES
    start = 0
    for index, fit in enumerate(ctx.fits):
        kept, label, fitting, part = maximum.window_part(session, ctx, fit, start)
        folds = row_folds(ctx.instance, ctx.codes.proteins.values, kept.proteins)
        table = maximum_table(kept.rows, (label, folds, fitting), features)
        export.add(table, f"window-{index}.parquet", {"window": str(fit.window.id)})
        start = part.stop
    return export.finish(ctx.store, ctx.p, found.expected, ctx.instance)


def _mixture_read_whole(session: Session, ctx: Any, root: Path, found: Stage) -> dict[str, Any]:
    """A stratum mixture's export as it was written before batches: each window whole."""
    export = InputsExport(root / "export")
    paths = LeafPaths()
    start = 0
    for index, fit in enumerate(ctx.fits):
        window, part = mixture.window_part(session, ctx, fit, start, paths)
        table = mixture.window_table(ctx, window)
        export.add(table, f"window-{index}.parquet", {"window": str(fit.window.id)})
        start = part.stop
    leaves = {"paths": [list(path) for path in paths.paths]}
    return export.finish(ctx.store, ctx.p, found.expected, ctx.instance, leaves)


READ_WHOLE: dict[str, Callable[..., dict[str, Any]]] = {
    "fit_calibrated_maximum": _maximum_read_whole,
    "fit_stratum_mixture": _mixture_read_whole,
}


def _with_features(session: Session, found: CalibrationWorld) -> dict[str, Any]:
    """The calibrated maximum's payload under a rule that reads the comparator features: the
    homology vote and, declared the neighbour the rule combines it with, the term frequency,
    each calibrated as that kind first."""
    raw = _raw(session, found)
    kinds = {"homology-truth": "homology_vote", "term-frequency": "nearest_neighbour"}
    sub_sources = []
    for label, kind in kinds.items():
        reading = {
            **_base(found, f"toy-reading-{label}-as-{kind}"),
            "sources": [
                {
                    "label": label,
                    "kind": kind,
                    "fit_inputs": {
                        "prediction_sets": {w: raw[label][w] for w in found.fit_window_ids()}
                    },
                }
            ],
            "strata": ["cell"],
        }
        weights = _run(session, "fit_regime_calibration", reading)["weights_id"]
        sub_sources.append(
            {
                "label": label,
                "kind": kind,
                "fit_inputs": {"out_of_fold_weights_id": weights, "label_in_weights": label},
            }
        )
    return {
        **_base(found, "toy-maximum-with-features"),
        "sub_sources": sub_sources,
        "rule": "identity_weighted_mix",
    }


@pytest.mark.integration
@pytest.mark.parametrize(
    ("operation", "features"),
    [
        ("fit_calibrated_maximum", False),
        ("fit_calibrated_maximum", True),
        ("fit_stratum_mixture", False),
    ],
    ids=["calibrated-maximum", "calibrated-maximum-with-features", "stratum-mixture"],
)
def test_a_window_read_in_batches_of_proteins_is_the_window_read_whole(
    operation: str,
    features: bool,
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = _with_features(pg, world) if features else _payloads(pg, world)[operation]
    module = sys.modules[OPERATIONS[operation].__module__]
    exported = {**payload, "export_inputs": True}
    with monkeypatch.context() as patch:
        patch.setattr(module, "export_windows", READ_WHOLE[operation])
        whole = _run(pg, operation, exported)

    # A batch past one byte holds one protein: every window comes in at least three; and
    # each label's rows are read seven at a time.
    counts: list[int] = []
    batches_of = _window_batches.window_batches

    def counted(*arguments: Any) -> _window_batches.WindowBatches:
        found = batches_of(*arguments)
        counts.append(found.count)
        return found

    monkeypatch.setattr(_window_batches, "BATCH_BYTES", 1)
    monkeypatch.setattr(_calibration_records, "READ_ROWS", 7)
    monkeypatch.setattr(module, "window_batches", counted)
    batched = _run(pg, operation, exported)
    assert len(counts) == 3 and min(counts) >= 3
    assert batched["manifest_sha256"] == whole["manifest_sha256"]
    assert batched["files"] == whole["files"]

    # Read back in such batches, the cluster's fit is held to the platform's as in one batch:
    # the same rows reproduced, and the platform's fit, to the byte.
    fit_dir, record = _on_the_cluster(world, batched, tmp_path / "cluster")
    made = _run(pg, operation, payload)
    held = {
        "fit_dir": fit_dir,
        "record_sha256": record,
        "reproduces_weights_id": made["weights_id"],
    }
    counts.clear()
    in_batches = _Events()
    assert _run(pg, operation, {**payload, **held}, in_batches)["weights_id"] == made["weights_id"]
    assert len(counts) == 3 and min(counts) >= 3
    monkeypatch.setattr(_window_batches, "BATCH_BYTES", 1 << 30)
    in_one = _Events()
    assert _run(pg, operation, {**payload, **held}, in_one)["weights_id"] == made["weights_id"]
    assert max(counts[3:]) == 1
    run_in_batches = in_batches.found[f"{operation}.cluster_fit"][0]
    run_in_one = in_one.found[f"{operation}.cluster_fit"][0]
    assert run_in_batches["reproduced_rows"] == run_in_one["reproduced_rows"] > 0
