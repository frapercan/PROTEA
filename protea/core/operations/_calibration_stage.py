"""A calibration fit through a cluster stage, the platform's side: export, read back, hold.

``fit_regime_calibration``, ``fit_calibrated_maximum`` and ``fit_stratum_mixture`` share
it (:mod:`protea.core.calibration_files` says the whole path):

- **the export** (``export_inputs``): :func:`exported_windows` refuses, before any truth is
  read, a window that ends after cut 211; :class:`InputsExport` writes the files the fit
  hands it, one at a time, and its manifest, and puts them in the store under
  ``fit-inputs/<kind>/<instance release>/<manifest sha256>/``;
- **the read** (``fit_dir`` and ``record_sha256``): :func:`read_cluster_fit` reads the
  folder, refuses it when its export names a window that ends after cut 211, and holds it
  to the export the platform would write now (the kind, the payload's digest, the windows,
  the fold assignment, the options), to the platform's numpy and scipy and to the code of
  the platform's checkout (every ``protea/`` file the stage loaded); :class:`RowsCheck`
  holds each file the fit read to the rows the platform reads now, by writing them again a
  batch at a time and hashing them; :func:`cluster_fit_record` is what the document
  records of the run;
- **the parity** (``reproduces_weights_id``): :func:`refuse_unless_reproduces` refuses a
  read, before anything is registered, unless its document and out-of-fold artifact are a
  fit's made on the platform, to the byte.

An operation runs these through a :class:`Stage`, its way through the cluster stage (none
for a fit made here), and :func:`stage_cuts`, read first. Every refusal is a
:class:`CalibrationRefused`.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import scipy
from sqlalchemy.orm import Session

from protea.core._evaluation_leakage import frame_of
from protea.core.calibration_files.fits import (
    ClusterFit,
    code_held,
    held_to_the_export,
    read_fit,
)
from protea.core.calibration_files.inputs import (
    MANIFEST,
    Sha256Sink,
    TableStream,
    refuse_late_truth,
    write_manifest,
    write_table,
)
from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.fit_files import FilesRefused, sha256_of
from protea.core.operations._calibration_frame import CalibrationRefused, Instance
from protea.core.operations._calibration_payload import _StagedFitPayload
from protea.core.operations._calibration_records import content_digest, with_out_of_fold_artifact
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights

#: Where an export's files live in the store, under the kind, the instance and the manifest.
PREFIX = "fit-inputs"


def window_cuts(session: Session, windows: Sequence[EvaluationSet]) -> list[dict[str, Any]]:
    """Each window by its id with the cuts it opens (``start``) and closes (``end``) at."""
    found = []
    for window in windows:
        frame = frame_of(session, window)
        if frame is None:
            raise CalibrationRefused(f"window {window.id} names no cut it opens or closes at")
        found.append({"id": str(window.id), "start": int(frame.start), "end": int(frame.end)})
    return found


def exported_windows(session: Session, windows: Sequence[EvaluationSet]) -> list[dict[str, Any]]:
    """The windows an export may carry the truth of, with their cuts: every one, or none.

    Read before any of their truth: a window that ends after cut 211 is refused, so nothing
    of it is written or read.
    """
    cuts = window_cuts(session, windows)
    try:
        refuse_late_truth(cuts)
    except FilesRefused as refused:
        raise CalibrationRefused(str(refused)) from refused
    return cuts


def stage_cuts(
    session: Session, p: _StagedFitPayload, windows: Sequence[EvaluationSet]
) -> list[dict[str, Any]] | None:
    """The fitting windows with their cuts for a fit through a cluster stage; None for a fit
    made here. Read first: an export refuses a window that ends after cut 211 before any of
    its truth is read."""
    if p.export_inputs:
        return exported_windows(session, windows)
    return window_cuts(session, windows) if p.fit_dir is not None else None


def platform_numerics() -> dict[str, str]:
    """The versions of the packages that compute a fit's numbers here."""
    return {"numpy": np.__version__, "scipy": scipy.__version__}


def expected_export(
    kind: str,
    p: _StagedFitPayload,
    cuts: list[dict[str, Any]],
    instance: Instance,
    options: Mapping[str, Any],
) -> dict[str, Any]:
    """What an export's manifest names of the fit, as the platform computes it now."""
    return {
        "kind": kind,
        "payload_digest": p.stage_digest(),
        "windows": cuts,
        "fold_assignment": instance.folds.record(),
        "options": dict(options),
    }


def row_folds(instance: Instance, words: Sequence[str], proteins: np.ndarray) -> np.ndarray:
    """Each row's fold, its protein's (``words`` spells each protein code), read once per
    protein: what the in-memory fit reads, a window at a time."""
    distinct, at = np.unique(proteins, return_inverse=True)
    found = instance.folds.folds_of([words[int(code)] for code in distinct.tolist()])
    return found[np.asarray(at).reshape(-1)]


class InputsExport:
    """An export being written: its files in a scratch folder, its manifest last.

    Each file is written as soon as the fit hands it its rows (:meth:`add`), so the
    platform holds one unit's rows at a time; :meth:`finish` writes the manifest and puts
    every file in the store.
    """

    def __init__(self, folder: Path) -> None:
        folder.mkdir(parents=True, exist_ok=True)
        self.folder = folder
        self.units: list[dict[str, Any]] = []

    def add(self, table: pa.Table, name: str, entry: Mapping[str, Any]) -> dict[str, Any]:
        """One file, written from ``table``; its manifest entry (``entry`` with its file,
        rows and sha256)."""
        sha = write_table(table, self.folder / name)
        unit = {**entry, "file": name, "rows": int(table.num_rows), "sha256": sha}
        self.units.append(unit)
        return unit

    def stream(self, name: str) -> TableStream:
        """One file, to be written a batch of rows at a time and closed by :meth:`written`."""
        return TableStream(self.folder / name)

    def written(self, stream: TableStream, name: str, entry: Mapping[str, Any]) -> dict[str, Any]:
        """The file ``stream`` wrote, closed; its manifest entry, as :meth:`add` makes it."""
        rows = stream.close()
        unit = {**entry, "file": name, "rows": rows, "sha256": sha256_of(self.folder / name)}
        self.units.append(unit)
        return unit

    def finish(
        self,
        store: Any,
        p: _StagedFitPayload,
        expected: Mapping[str, Any],
        instance: Instance,
        extra: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """The manifest written and every file put in the store; the job's result."""
        manifest = {
            "status": "complete",
            "name": p.name,
            **expected,
            "instance": {
                "release": instance.cut.release,
                "ontology_snapshot_id": str(instance.cut.ontology_snapshot_id),
            },
            "units": self.units,
            **(extra or {}),
        }
        sha = write_manifest(self.folder / MANIFEST, manifest)
        prefix = f"{PREFIX}/{expected['kind']}/{int(instance.cut.release)}/{sha}"
        files = {}
        for name in (*(unit["file"] for unit in self.units), MANIFEST):
            path = self.folder / name
            files[name] = {
                "uri": str(store.put(f"{prefix}/{name}", path)),
                "sha256": sha256_of(path),
            }
        return {
            "kind": expected["kind"],
            "manifest_sha256": sha,
            "prefix": prefix,
            "files": files,
            "rows": sum(unit["rows"] for unit in self.units),
            "windows": [w["id"] for w in expected["windows"]],
            "fold_assignment_digest": instance.folds.digest,
        }


def read_cluster_fit(p: _StagedFitPayload, expected: Mapping[str, Any]) -> ClusterFit:
    """The cluster's fit the payload names, held to the export the platform would write now,
    to the platform's numerics and to the code of the platform's checkout.

    Refused first when the export it read names a window that ends after cut 211, whatever
    the payload names: no fit of such an export is read.
    """
    if p.fit_dir is None or p.record_sha256 is None:
        raise CalibrationRefused("a cluster's fit is named by fit_dir and record_sha256")
    try:
        fit = read_fit(Path(p.fit_dir), p.record_sha256)
        refuse_late_truth(fit.manifest.get("windows") or [])
        held_to_the_export(fit, expected, platform_numerics())
        code_held(fit)
    except FilesRefused as refused:
        raise CalibrationRefused(f"the cluster fit in {p.fit_dir}: {refused}") from refused
    return fit


class RowsCheck:
    """A cluster fit's ``index``-th file held to the rows the platform reads now.

    The rows are written again, a batch at a time, the one way an export writes them, and
    hashed without a file (:class:`~protea.core.calibration_files.inputs.Sha256Sink`);
    :meth:`close` refuses unless they hash to the sha256 the export's manifest records and
    the fit's record says it read.
    """

    def __init__(self, fit: ClusterFit, index: int) -> None:
        self.fit = fit
        self.index = index
        self._sink = Sha256Sink()
        self._stream = TableStream(self._sink)

    def add(self, table: pa.Table) -> None:
        """A batch of the file's rows as the platform reads them now, after those before it."""
        self._stream.add(table)

    def close(self) -> None:
        """Refuse unless the rows added hash as the export's file."""
        self._stream.close()
        unit = self.fit.manifest["units"][self.index]
        read = self.fit.record["export"]["units"][self.index]
        if self._sink.hexdigest() != unit["sha256"] or read.get("sha256") != unit["sha256"]:
            raise CalibrationRefused(
                f"the cluster fit in {self.fit.folder} read {unit['file']} as rows the platform "
                "does not read now (the rows written again hash otherwise): it is not this "
                "payload's fit of the store as it is"
            )


def refuse_other_rows(fit: ClusterFit, index: int, table: pa.Table) -> None:
    """Refuse a fit whose ``index``-th file is not ``table``, the rows the platform reads now
    (:class:`RowsCheck`, the rows in one batch)."""
    check = RowsCheck(fit, index)
    check.add(table)
    check.close()


def cluster_fit_record(
    fit: ClusterFit, record_sha256: str, checked: Mapping[str, Any]
) -> dict[str, Any]:
    """What a fit's document records of the cluster run it was read from (``cluster_fit``)."""
    return {
        "record_sha256": record_sha256,
        "export_manifest_sha256": fit.record["export"]["manifest_sha256"],
        **fit.run(),
        **checked,
    }


#: What a cluster fit's description adds to the description of a fit made here.
READ_BACK = " Fitted by a cluster stage and read back, held to the export."


def refuse_unless_reproduces(
    session: Session, kind: str, weights_id: str, document: Mapping[str, Any], artifact: bytes
) -> None:
    """Refuse a read, before anything is registered, unless its document and artifact are
    the fit ``weights_id``, made on the platform: the same content digest, which covers the
    document (but its name, description and run) and the artifact's sha256."""
    weights = session.get(ModelWeights, uuid.UUID(str(weights_id)))
    if weights is None or weights.kind != kind:
        raise CalibrationRefused(
            f"the cluster's fit does not reproduce weights {weights_id}: they are not a stored "
            f"{kind} fit; nothing was registered"
        )
    found = content_digest(with_out_of_fold_artifact(kind, document, artifact))
    made = (weights.meta or {}).get("content_digest")
    if found != made:
        raise CalibrationRefused(
            f"the cluster's fit does not reproduce weights {weights_id}, the fit made on the "
            f"platform: its content digest is {found[:12]}, the platform's {str(made)[:12]}; "
            "nothing was registered"
        )


@dataclass(frozen=True)
class ScoredWindows:
    """What a fit's windows are restored from, made here or read back: each row's protein and
    term codes, each window's span, the rows' out-of-fold scores, the fit's records and, for
    a mixture, its table."""

    proteins: np.ndarray
    terms: np.ndarray
    parts: list[Any]
    out_of_fold: np.ndarray
    record: dict[str, Any]
    table: Any = None


@dataclass
class Stage:
    """A fit's way through a cluster stage, as its operation runs it.

    ``expected`` is the export the platform would write now (empty for a fit made here),
    ``cluster`` the cluster's fit the payload names, read back and held to that export, and
    ``checked`` what the read held its models and rows to, which the document records.
    """

    operation: str
    kind: str
    p: _StagedFitPayload
    expected: dict[str, Any] = field(default_factory=dict)
    cluster: ClusterFit | None = None
    checked: dict[str, Any] = field(default_factory=dict)

    def holding(
        self,
        cuts: list[dict[str, Any]] | None,
        instance: Instance,
        options: Callable[[Any], Mapping[str, Any]],
    ) -> Stage:
        """The stage held to the export the platform would write now, from the windows' cuts
        (:func:`stage_cuts`) and the options the fit reads besides the rows (``options`` of
        the payload), and its cluster's fit read back when the payload names one. A fit made
        here holds to nothing."""
        if cuts is not None:
            self.expected = expected_export(self.kind, self.p, cuts, instance, options(self.p))
            if self.p.fit_dir is not None:
                self.cluster = read_cluster_fit(self.p, self.expected)
        return self

    def exported(self, result: dict[str, Any], emit: EmitFn) -> OperationResult:
        """An export's job result, announced as ``<operation>.exported``."""
        emit(f"{self.operation}.exported", None, result, "info")
        return OperationResult(result=result)

    def document(
        self, session: Session, written: dict[str, Any], artifact: bytes, emit: EmitFn
    ) -> dict[str, Any]:
        """The document the fit registers. A cluster's fit records its run (``cluster_fit``,
        announced as ``<operation>.cluster_fit``) and says in its description that it was
        read back; held to a platform fit (``reproduces_weights_id``), it is refused before
        anything is registered unless it is that fit, to the byte."""
        if self.cluster is not None:
            run = cluster_fit_record(self.cluster, str(self.p.record_sha256), self.checked)
            emit(f"{self.operation}.cluster_fit", None, run, "info")
            description = written["description"] + READ_BACK
            written = {**written, "description": description, "cluster_fit": run}
        if self.p.reproduces_weights_id is not None:
            weights = self.p.reproduces_weights_id
            refuse_unless_reproduces(session, self.kind, weights, written, artifact)
        return written


__all__ = [
    "PREFIX",
    "READ_BACK",
    "InputsExport",
    "RowsCheck",
    "ScoredWindows",
    "Stage",
    "cluster_fit_record",
    "expected_export",
    "exported_windows",
    "platform_numerics",
    "read_cluster_fit",
    "refuse_other_rows",
    "refuse_unless_reproduces",
    "row_folds",
    "stage_cuts",
    "window_cuts",
]
