"""What a calibration fit registers and what an apply writes: weights, methods, thresholds, sets.

**A fit** registers one ``model_weights`` row whose artifact is a JSON document (the
declared-threshold block every reader reads, per source, plus the fit's recipe, its
instance, its windows, its fold assignment, its maps and its records) and keeps its
out-of-fold artifact beside it, named by its sha256 inside the document. The weights
are registered as fitted on the latest fitting window's t1 corpus, once per content:
the same calibration under another name is the row already registered. The fitted
method is derived from the document: a code fixed per weights kind with the fit's
content digest, its recipe, its instance, and its pins (its own weights and every
weights row it read), all dated at or before the instance's cut; it names the
fitting windows (role ``fit``) and never the windows it is applied to.

**The declared threshold** of a source is its fit's: the out-of-fold calibrated
scores of every fitting window, restored, rendered and evaluated by the evaluator's
own code (:func:`protea.core.operating_point.grid.evaluate_to_grid`), pooled per cell
as (protein, window) units into the grid argmax of ``f_micro_w``.

**An apply** writes a compact set per output, named by the fitted method, recording
its window (``evaluation_set_id``), what it applied the method to (``input_identities``,
the sha256 of each input's method identity, and ``input_sets``, their ids) and what it
wrote (``written_counts``), with the window's declared target set as its population.
"""

from __future__ import annotations

import hashlib
import io
import json
import uuid
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.calibration.artifacts import read_artifact, read_artifact_schema
from protea.core.contracts.method import Family, InstanceCut, MethodSpec, Pin, TrainingWindow
from protea.core.declared_coverage import covered_settings, declaration, declaration_of_the_union
from protea.core.method_seal import identity_digest
from protea.core.method_write import (
    DeclaredTargets,
    ReuseDecision,
    SetContext,
    artifact_store,
    copy_scores,
    decide_reuse_on_window,
    ensure_method,
    new_prediction_set,
)
from protea.core.operating_point import CELLS, canonical_document, declared_block
from protea.core.operating_point.grid import (
    PooledThreshold,
    cell_panels,
    evaluate_batches_to_grid,
    pooled_threshold,
)
from protea.core.operations._calibration_frame import CalibrationRefused, FitWindow, WindowSide
from protea.core.operations._evaluate_prediction_set_grid_artifact import tau_grid_for
from protea.core.operations.run_count_map import term_ids
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.method.method import Method, method_short_name
from protea.services import model_weights_service as weights_service

#: The grid step every fit declares its thresholds on: the evaluator's.
TH_STEP = 0.01


def calibration_store() -> Any:
    """The artifact store the calibration operations read and write: weights, artifacts, evidence."""
    return artifact_store()


#: The keys of a fit's document that say how it is named and described and where it was
#: computed, not what it computed: a cluster stage's run (``cluster_fit``) is provenance.
_NOT_COMPUTED = ("name", "description", "cluster_fit")


def content_digest(document: Mapping[str, Any]) -> str:
    """The sha256 of what a fit computed: its document without its name, its description
    and the cluster run it was read from."""
    body = {key: value for key, value in document.items() if key not in _NOT_COMPUTED}
    return hashlib.sha256(canonical_document(body)).hexdigest()


#: The weights kinds whose fitted method is named apart from the kind: the stratum
#: mixture's weights are a table, and the method they make is the mixture.
METHOD_NAME_OF_KIND: dict[str, str] = {
    "stratum_mixture_weights": "stratum-mixture",
    # The router's weights are boosters, and the method they make is the router.
    "stratum_router_weights": "stratum-router",
    # The world model's image-run method pins its weights under the native method's role.
    "world_model": "world-model-weights",
}
#: The weights kinds whose fitted method explains each row it writes (ADR-D60, decision 3).
EXPLAINING_KINDS: frozenset[str] = frozenset({"stratum_mixture_weights", "stratum_router_weights"})


def method_name_of_kind(kind: str) -> str:
    """The name a kind's fitted method and its pin of the weights carry: the kind's, as a slug."""
    return METHOD_NAME_OF_KIND.get(kind, kind.replace("_", "-"))


def method_code(kind: str, digest: str) -> str:
    """A fitted method's code: fixed per weights kind, with the fit's content digest.

    The pinned weights carry the method's identity and the code only names it, so the
    same calibration fitted under two names is one method; the digest keeps two
    calibrations at one instance apart, as the short name requires.
    """
    return f"{method_name_of_kind(kind)}-{digest[:12]}"


# ---------------------------------------------------------------------------
# Thresholds
# ---------------------------------------------------------------------------


def declared_thresholds(
    windows: Sequence[FitWindow], scores: Mapping[str, pa.Table], workdir: Path
) -> dict[str, PooledThreshold]:
    """Each cell's declared threshold over the windows' out-of-fold scores, restored and rendered.

    ``scores`` holds each window's restored scores by window id; the evaluator
    restores again (a no-op on a consistent set), renders and grids them.
    """
    return pooled_thresholds(
        {
            str(fit.window.id): window_panels(fit, [scores[str(fit.window.id)]], workdir)
            for fit in windows
        }
    )


def window_panels(fit: FitWindow, batches: Iterable[pa.Table], workdir: Path) -> dict[str, Any]:
    """One window's per-cell panels of its out-of-fold scores, given in batches of whole proteins.

    The scores are restored again by the evaluator (a no-op on a consistent set),
    rendered and gridded under ``workdir / <window>``
    (:func:`~protea.core.operating_point.grid.evaluate_batches_to_grid`); the prediction
    file is removed once read, since the grid is all a declared threshold reads.
    """
    key = str(fit.window.id)
    evaluation = evaluate_batches_to_grid(
        batches, fit.inputs, workdir / key, ancestry=fit.side.ancestry
    )
    (workdir / key / "predictions" / "predictions.tsv").unlink(missing_ok=True)
    return cell_panels(evaluation)


def pooled_thresholds(panels: Mapping[str, Mapping[str, Any]]) -> dict[str, PooledThreshold]:
    """Each cell's declared threshold pooled over the windows' panels (window id to cell panels)."""
    by_cell: dict[str, dict[str, Any]] = {}
    for key, cells in panels.items():
        for cell, arrays in cells.items():
            by_cell.setdefault(cell, {})[key] = arrays
    grid = tau_grid_for(TH_STEP)
    return {cell: pooled_threshold(by_cell[cell], grid) for cell in CELLS if cell in by_cell}


def threshold_document(pooled: Mapping[str, PooledThreshold]) -> dict[str, Any]:
    """A source's declared block and, per cell, what the threshold was read from."""
    block = declared_block(
        TH_STEP,
        {cell: found.tau for cell, found in pooled.items()},
        {cell: found.at_grid_edge for cell, found in pooled.items()},
    )
    block["cells"] = {
        cell: {
            "tau": found.tau,
            "tau_index": found.index,
            "f_micro_w": found.value,
            "f_micro_w_rendered": float(f"{found.value:.4f}"),
            "half_f_micro_w": found.half_value,
            "distance_from_half": abs(found.tau - found.half_value),
            "units": found.units,
            "at_grid_edge": found.at_grid_edge,
            "curve": list(found.curve),
            "windows": {w: {"tau": t, "f_micro_w": v} for w, (t, v) in found.window_taus.items()},
        }
        for cell, found in pooled.items()
    }
    block["absent_cells"] = [cell for cell in CELLS if cell not in pooled]
    return block


# ---------------------------------------------------------------------------
# Weights
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Registered:
    """A fit's weights row and its document."""

    weights: ModelWeights
    document: dict[str, Any]


def with_out_of_fold_artifact(
    kind: str, document: Mapping[str, Any], artifact: bytes
) -> dict[str, Any]:
    """A fit's document with what it records of its out-of-fold artifact: where the store
    keeps it (under the kind, by its sha256), its sha256 and its bytes."""
    sha = hashlib.sha256(artifact).hexdigest()
    return {
        **document,
        "out_of_fold_artifact": {
            "uri": f"model-weights/{kind}/out-of-fold-{sha}.parquet",
            "sha256": sha,
            "bytes": len(artifact),
        },
    }


def register_fit(
    session: Session,
    store: Any,
    kind: str,
    document: dict[str, Any],
    artifact: bytes,
) -> Registered:
    """Put the out-of-fold artifact and the document in the store; register the document.

    A fit is registered once per content (:func:`content_digest`, kept in the weights'
    ``meta``): the same calibration asked again, under its name or another, returns the
    first row registered for it and the document stored with it, so it is one method; two
    registrations that raced each other leave two rows and every later one reads the first.
    """
    document = with_out_of_fold_artifact(kind, document, artifact)
    store.put(document["out_of_fold_artifact"]["uri"], artifact)
    digest = content_digest(document)
    existing = (
        session.execute(
            select(ModelWeights)
            .where(ModelWeights.kind == kind, ModelWeights.meta["content_digest"].astext == digest)
            .order_by(ModelWeights.created_at, ModelWeights.id)
            .limit(1)
        )
        .scalars()
        .first()
    )
    if existing is not None:
        return Registered(existing, json.loads(store.get(existing.uri)))
    name = str(document["name"])
    blob = canonical_document(document)
    sha = hashlib.sha256(blob).hexdigest()
    key = weights_service.content_key(kind, name, sha, ".json")
    store.put(key, blob)
    info = weights_service.WeightsInfo(
        kind=kind,
        name=name,
        description=str(document["description"]),
        meta={
            "declared_thresholds": document.get("declared_thresholds") or {},
            "content_digest": digest,
        },
        trained_on_annotation_set_id=uuid.UUID(str(document["trained_on_annotation_set_id"])),
    )
    return Registered(
        weights_service.register_by_reference(session, store, info, key, sha), document
    )


def document_labels(document: Mapping[str, Any]) -> list[str]:
    """The labels a fit's out-of-fold artifact holds: a regime calibration's sources, or the
    identity gate's one output, labelled by its weights kind (never by the fit's name, which
    nothing hashed carries)."""
    sources = document.get("sources")
    if isinstance(sources, Mapping):
        return sorted(sources)
    return [str(document["kind"])]


def read_fit(session: Session, store: Any, weights_id: str, kinds: Iterable[str]) -> Registered:
    """A fit's weights row and its document, its bytes checked against the registered sha256."""
    weights = session.get(ModelWeights, uuid.UUID(str(weights_id)))
    if weights is None:
        raise CalibrationRefused(f"no model_weights row {weights_id}")
    allowed = tuple(kinds)
    if weights.kind not in allowed:
        raise CalibrationRefused(
            f"weights {weights_id} are of kind {weights.kind!r}; this step reads {list(allowed)}"
        )
    blob = store.get(weights.uri)
    if hashlib.sha256(blob).hexdigest() != weights.sha256:
        raise CalibrationRefused(
            f"weights {weights_id}: {weights.uri} does not hash to the registered sha256"
        )
    return Registered(weights, json.loads(blob))


def _checked_artifact(store: Any, registered: Registered) -> bytes:
    named = registered.document.get("out_of_fold_artifact") or {}
    blob = store.get(named["uri"])
    if hashlib.sha256(blob).hexdigest() != named.get("sha256"):
        raise CalibrationRefused(
            f"the out-of-fold artifact of weights {registered.weights.id} does not hash to the "
            "sha256 its document names"
        )
    return blob


def out_of_fold_rows(store: Any, registered: Registered) -> pa.Table:
    """A fit's out-of-fold artifact, its bytes checked against the sha256 its document names."""
    return read_artifact(_checked_artifact(store, registered))


@dataclass(frozen=True)
class OutOfFoldRows:
    """A fit's out-of-fold artifact, its checked bytes or the file they were streamed to
    (``path``), read one source and window at a time.

    The artifact is ordered by source and window, so a read of one (source, window)
    decompresses only the row groups that hold it; read from a file, it is never held.
    """

    blob: bytes
    path: Path | None = None

    def _file(self) -> Any:
        return str(self.path) if self.path is not None else io.BytesIO(self.blob)

    def sources(self) -> list[str]:
        """The source labels the artifact holds, read one row group at a time.

        Only the source column of one row group is read at a time, as a dictionary (each
        label once, and a small code per row), so the column is never held whole.
        """
        parquet = pq.ParquetFile(self._file(), read_dictionary=["source"])
        held: set[str] = set()
        for group in range(parquet.num_row_groups):
            column = parquet.read_row_group(group, columns=["source"]).column("source")
            for chunk in column.chunks:
                held.update(
                    str(v) for v in chunk.dictionary.take(pc.unique(chunk.indices)).to_pylist()
                )
        return sorted(held)

    def rows(
        self,
        source: str,
        window: str,
        columns: Sequence[str] | None = None,
        dictionary: Sequence[str] = (),
    ) -> pa.Table:
        """The artifact's rows of ``source`` on ``window``, in the artifact's order: every
        column, or ``columns``, those in ``dictionary`` read as dictionaries."""
        return pq.read_table(
            self._file(),
            columns=None if columns is None else list(columns),
            filters=[("source", "=", source), ("window", "=", window)],
            read_dictionary=list(dictionary) or None,
        )

    def batches(
        self,
        source: str,
        window: str,
        columns: Sequence[str],
        dictionary: Sequence[str] = (),
        rows: int | None = None,
    ) -> Iterator[pa.Table]:
        """:meth:`rows` of ``source`` on ``window`` read a run of the file at a time: tables of
        at most ``rows`` rows (:data:`READ_ROWS` unless given), one after the other the rows
        :meth:`rows` reads, in its order.

        Only the row groups whose statistics may hold the source on the window are read,
        their source and window read as dictionaries, so no column is ever held whole.
        """
        keys = {"source": source, "window": window}
        parquet = pq.ParquetFile(self._file(), read_dictionary=[*dictionary, *keys])
        groups = [
            group for group in range(parquet.num_row_groups) if _may_hold(parquet, group, keys)
        ]
        wanted = list(columns)
        read = [*wanted, *(key for key in keys if key not in wanted)]
        size = rows or READ_ROWS
        for batch in parquet.iter_batches(batch_size=size, row_groups=groups, columns=read):
            keep = np.ones(batch.num_rows, dtype=bool)
            for key, value in keys.items():
                keep &= _equal_to(batch.column(key), value)
            if keep.any():
                yield pa.Table.from_batches([batch]).filter(pa.array(keep)).select(wanted)

    def refuse_unless_held(self, source: str) -> None:
        """Refuse a source the artifact holds no row of (as :func:`rows_of` does)."""
        held = self.sources()
        if source not in held:
            raise ValueError(
                f"the out-of-fold artifact holds no source {source!r}; it holds {held}"
            )


#: The rows a read of an out-of-fold artifact holds at a time (:meth:`OutOfFoldRows.batches`).
READ_ROWS = 1 << 20


def _may_hold(parquet: pq.ParquetFile, group: int, keys: Mapping[str, str]) -> bool:
    """Whether row group ``group`` may hold rows with every column of ``keys`` at its value:
    not unless each value is within the column's statistics, where it has them."""
    found = parquet.metadata.row_group(group)
    for key, value in keys.items():
        statistics = found.column(parquet.schema_arrow.get_field_index(key)).statistics
        if statistics is not None and statistics.has_min_max:
            if not str(statistics.min) <= value <= str(statistics.max):
                return False
    return True


def _equal_to(column: pa.Array, value: str) -> np.ndarray:
    """Which rows of a string column, read as a dictionary, are ``value``."""
    if not pa.types.is_dictionary(column.type):
        return np.asarray(pc.equal(column, value).fill_null(False).to_numpy(zero_copy_only=False))
    at = [i for i, word in enumerate(column.dictionary.to_pylist()) if word == value]
    indices = column.indices.fill_null(-1).to_numpy(zero_copy_only=False)
    return np.isin(indices, np.asarray(at, dtype=indices.dtype))


def out_of_fold_artifact(
    store: Any, registered: Registered, folder: Path | None = None
) -> OutOfFoldRows:
    """A fit's out-of-fold artifact as :class:`OutOfFoldRows`, its bytes checked first.

    With ``folder`` the artifact is streamed from the store into ``folder`` a chunk at a time,
    hashed as it is written, under its sha256: refused unless it hashes to the sha256 its
    document names, and fetched once however many levels read it, so no artifact is ever
    held whole. Without, its bytes are read whole.
    """
    if folder is None:
        blob = _checked_artifact(store, registered)
        read_artifact_schema(blob)
        return OutOfFoldRows(blob)
    named = registered.document.get("out_of_fold_artifact") or {}
    sha = str(named.get("sha256") or "")
    path = folder / f"{sha}.parquet"
    if not sha or not path.is_file():
        folder.mkdir(parents=True, exist_ok=True)
        partial = folder / f"{registered.weights.id}.partial"
        digest = hashlib.sha256()
        with partial.open("wb") as handle:
            for chunk in store.iter_chunks(named["uri"]):
                digest.update(chunk)
                handle.write(chunk)
        if not sha or digest.hexdigest() != sha:
            partial.unlink()
            raise CalibrationRefused(
                f"the out-of-fold artifact of weights {registered.weights.id} does not hash to "
                "the sha256 its document names"
            )
        partial.replace(path)
    read_artifact_schema(path)
    return OutOfFoldRows(b"", path)


# ---------------------------------------------------------------------------
# The fitted method
# ---------------------------------------------------------------------------


def fitted_spec(registered: Registered) -> MethodSpec:
    """The method a fit is: its recipe at its instance, pinned to its weights and what it read."""
    document = registered.document
    weights = registered.weights
    instance = document["instance"]
    pins = [
        Pin(
            method_name_of_kind(str(document["kind"])),
            weights.sha256,
            (f"model_weights:{weights.id}",),
        )
    ]
    for read in document.get("read_weights") or ():
        pins.append(Pin("calibration-input", read["sha256"], (f"model_weights:{read['id']}",)))
    return MethodSpec(
        family=Family.EMBEDDING_RERANKER,
        code=method_code(str(document["kind"]), content_digest(document)),
        instance=InstanceCut(int(instance["release"]), uuid.UUID(instance["ontology_snapshot_id"])),
        recipe=document["recipe"],
        pins=tuple(_distinct_pins(pins)),
        runtime="native",
        explains=str(document["kind"]) in EXPLAINING_KINDS,
    )


def _distinct_pins(pins: list[Pin]) -> list[Pin]:
    seen: set[tuple[str, str]] = set()
    out: list[Pin] = []
    for pin in pins:
        if (pin.role, pin.sha256) not in seen:
            seen.add((pin.role, pin.sha256))
            out.append(pin)
    return out


def named_method(
    session: Session, spec: MethodSpec, windows: Sequence[TrainingWindow] = ()
) -> Method:
    """The method row of ``spec``, refusing a short name another method already holds.

    A method's short name is its code at its instance; a name another fit already
    took for a different method is refused rather than stored twice.
    """
    clash = session.execute(
        select(Method).where(Method.short_name == method_short_name(spec))
    ).scalar_one_or_none()
    if clash is not None and clash.id != spec.method_id:
        raise CalibrationRefused(
            f"the method name {clash.short_name} is already another method's ({clash.id}); "
            "give this fit a name of its own"
        )
    return ensure_method(session, spec, windows)


def fitted_method(session: Session, registered: Registered) -> Method:
    """The fit's method row, created with its fitting windows (role ``fit``) on first use."""
    windows = [TrainingWindow(uuid.UUID(w), "fit") for w in registered.document["fitting_windows"]]
    return named_method(session, fitted_spec(registered), windows)


# ---------------------------------------------------------------------------
# Applied sets
# ---------------------------------------------------------------------------


def input_record(rows: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    """``input_identities`` and ``input_sets`` of an applied set, from its inputs' rows by label."""
    return {
        "input_identities": {
            label: identity_digest(row, name=str(row["id"])) for label, row in sorted(rows.items())
        },
        "input_sets": {label: str(row["id"]) for label, row in sorted(rows.items())},
    }


def coverage_record(rows: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    """The declared coverage of a set applied from ``rows``: what any of its inputs covers.

    A set applied from one input carries that input's declaration on, and one combining
    several covers every knowledge category one of them covers. Nothing when that is
    all three, as for every input written before the declaration existed
    (:mod:`protea.core.declared_coverage`).
    """
    return declaration_of_the_union(row.get("meta") for _, row in sorted(rows.items()))


def guaranteed_coverage(completed: Mapping[str, Any], taus: Mapping[str, float]) -> dict[str, Any]:
    """The declared coverage of a set the coverage guarantee completed.

    The guarantee forces a term on every pair whose cell declares a threshold and leaves
    the others as the completed set wrote them, so the delivered set covers what the
    completed set covers and every setting a declared threshold names: all three, and
    nothing declared, when the thresholds name every setting, as a stack's final arm's do.
    """
    covered = set(covered_settings(completed.get("meta"), owner=f"set {completed['id']}"))
    return declaration(covered | {cell.split(":")[0] for cell in taus})


def already_applied(
    session: Session,
    method: Method,
    window_id: str,
    declared: DeclaredTargets,
    inputs: Mapping[str, str],
) -> ReuseDecision:
    """What this method already wrote on this window's declared targets from these inputs,
    as a reuse.

    A stored set is handed back only when the running code wrote it; a set another
    code wrote is named in the decision, and the apply writes a new one
    (:func:`protea.core.method_write.decide_reuse`).
    """
    return decide_reuse_on_window(
        session,
        method.id,
        window_id,
        declared,
        lambda pset: dict((pset.meta or {}).get("input_sets") or {}) == dict(inputs),
    )


@dataclass(frozen=True)
class AppliedRows:
    """What one applied set holds: its targets' rows and what to say about them."""

    proteins: Sequence[str]
    terms: Sequence[str]
    scores: Sequence[float]
    description: str
    meta: dict[str, Any]


def write_applied(
    session: Session,
    method: Method,
    side: WindowSide,
    declared: DeclaredTargets,
    applied: AppliedRows,
    job_id: uuid.UUID | None,
) -> PredictionSet:
    """One compact set on the apply window, its terms checked against the window's pivot."""
    eset = side.window
    ids = term_ids(session, eset.pivot_snapshot_id)
    unknown = sorted({t for t in applied.terms if t not in ids})
    if unknown:
        raise CalibrationRefused(
            f"{len(unknown)} terms are not terms of the window's pivot (first {unknown[:5]}); an "
            "applied set is written on the pivot"
        )
    per_target: dict[str, int] = {}
    for protein in applied.proteins:
        per_target[protein] = per_target.get(protein, 0) + 1
    pset = new_prediction_set(
        session,
        method,
        SetContext(
            annotation_set_id=eset.old_annotation_set_id,
            ontology_snapshot_id=eset.pivot_snapshot_id,
            limit_per_entry=max(per_target.values(), default=1),
            description=applied.description,
            meta={"evaluation_set_id": str(eset.id), **applied.meta},
            job_id=job_id,
            query_set_id=declared.query_set_id,
        ),
    )
    copy_scores(
        session,
        pset,
        (
            (p, ids[t], min(max(float(s), 0.0), 1.0))
            for p, t, s in zip(applied.proteins, applied.terms, applied.scores, strict=True)
        ),
    )
    return pset


__all__ = [
    "EXPLAINING_KINDS",
    "METHOD_NAME_OF_KIND",
    "READ_ROWS",
    "TH_STEP",
    "AppliedRows",
    "Registered",
    "already_applied",
    "calibration_store",
    "content_digest",
    "coverage_record",
    "declared_thresholds",
    "document_labels",
    "fitted_method",
    "fitted_spec",
    "guaranteed_coverage",
    "input_record",
    "method_code",
    "method_name_of_kind",
    "named_method",
    "OutOfFoldRows",
    "out_of_fold_artifact",
    "out_of_fold_rows",
    "pooled_thresholds",
    "read_fit",
    "register_fit",
    "with_out_of_fold_artifact",
    "threshold_document",
    "window_panels",
    "write_applied",
]
