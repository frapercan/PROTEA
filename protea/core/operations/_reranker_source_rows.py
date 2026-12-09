"""A window's candidates for the trees over the sources, and what each sub-source stored about them.

The candidates are a calibrated maximum's rows (rung 8's reader,
:func:`protea.core.operations.fit_calibrated_maximum.window_rows`): on a fitting window,
the union of the sub-sources' rows inside the window's benchmark pairs, each sub-source's
calibrated probability read from the out-of-fold artifact of the calibration adopted for
it. Each sub-source's raw set on the window, the set its calibration recorded for the
window, is then read and restored as the calibration read it, batch by batch of whole
targets: its raw score; for a homology vote, its evidence's best voter; for a homology
vote or a nearest neighbour, the admission route and identity band of each row's donor
(the reads of the regime calibration's strata, :class:`WindowAttributes`). A row the
restoration added takes the evidence and the donor of its highest-scoring descendant
(:func:`inheriting_rows`). With each protein's placement band and each term's
information accretion on the window, they are the stack's
:class:`~protea.core.reranker_sources.features.SourceRows`, whose columns
:func:`~protea.core.reranker_sources.features.source_features` computes.

A window's rows are ordered by protein, aspect and term (their strings), so the
candidates of one (protein, aspect) are contiguous: the group ``lambdarank`` ranks.
"""

from __future__ import annotations

import io
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from sqlalchemy.orm import Session

from protea.core._artifact_identity import fetch_and_verify
from protea.core.calibration.calibration_stratum import SOURCE_KINDS
from protea.core.cut_photo.channels import CHANNELS
from protea.core.homology.transfer import global_identity
from protea.core.operating_point.hierarchy import restore_with_counts
from protea.core.operations._calibration_attribute_columns import (
    WindowAttributes,
    _lookup,
    inheriting_rows,
)
from protea.core.operations._calibration_fit import (
    ASPECT_CODES,
    WindowLookups,
    _pair_keys,
    row_targets,
    scoring_columns,
)
from protea.core.operations._calibration_frame import CalibrationRefused, FitWindow
from protea.core.operations._calibration_payload import SourceDeclaration
from protea.core.operations._calibration_rows import AttributeReader, set_row, stored_score_batches
from protea.core.operations.fit_calibrated_maximum import MaximumContext, window_rows
from protea.core.operations.predict_go_terms._ia_feature import load_ia_map
from protea.core.reranker_sources.features import (
    BANDS,
    ROUTES,
    SEVERAL_CHANNELS,
    DonorColumns,
    HomologyColumns,
    SourceRows,
    SubSource,
    source_features,
)

#: The contract's sources a sub-source of each kind may feed; the first is the default,
#: but for a kind in :data:`DECLARED_KINDS`.
KIND_SOURCES: Mapping[str, tuple[str, ...]] = MappingProxyType(
    {
        "own_annotations": ("own_annotations",),
        "homology_vote": ("homology_vote",),
        "nearest_neighbour": (
            "neighbor",
            "own_encoder_neighbor",
            "residue_words_neighbor",
            "theme_mass_neighbor",
        ),
        "prior": ("term_frequency",),
        "own_annotations_ranked": ("own_annotations_ranked",),
        "supervised_head": ("head_per_term_logistic", "head_multilayer_perceptron"),
        "count_map": ("count_map", "theme_count_map"),
        "co_annotation": ("co_annotation",),
    }
)
assert tuple(KIND_SOURCES) == SOURCE_KINDS
#: The kinds whose sub-sources name the source they feed: no source of theirs is the default.
DECLARED_KINDS: frozenset[str] = frozenset({"supervised_head"})
#: The kinds whose rows name a donor, read for the donor's route and band.
DONOR_KINDS: frozenset[str] = frozenset({"homology_vote", "nearest_neighbour"})
#: The evidence columns of a homology vote the source columns read.
_EVIDENCE_COLUMNS = (
    "accession",
    "go_id",
    "best_donor_md5",
    "best_fident",
    "best_alnlen",
    "best_bits",
    "best_evalue",
    "best_is_twin",
    "total_weight",
    "voters_carrying",
)


def stack_sub_sources(
    declared: Sequence[SourceDeclaration], named: Mapping[str, str]
) -> tuple[SubSource, ...]:
    """The stack's sub-sources in their declared order, each with the source it feeds.

    ``named`` maps a label to the contract's source it feeds; a label it leaves out feeds
    its kind's first source, which a kind in :data:`DECLARED_KINDS` does not have.
    """
    labels = {s.label for s in declared}
    unknown = sorted(set(named) - labels)
    if unknown:
        raise CalibrationRefused(f"feature_sources names labels no sub-source has: {unknown}")
    found: list[SubSource] = []
    for s in declared:
        admissible = KIND_SOURCES[s.kind]
        source = named.get(s.label)
        if source is None and s.kind in DECLARED_KINDS:
            raise CalibrationRefused(
                f"sub-source {s.label!r} of kind {s.kind!r} names no source it feeds: declare "
                f"one of {list(admissible)} in feature_sources"
            )
        if source is not None and source not in admissible:
            raise CalibrationRefused(
                f"sub-source {s.label!r} of kind {s.kind!r} cannot feed {source!r}: it feeds "
                f"one of {list(admissible)}"
            )
        channel = s.channel if s.channel in CHANNELS else SEVERAL_CHANNELS
        found.append(SubSource(s.label, source or admissible[0], channel))
    return tuple(found)


def raw_set(ctx: MaximumContext, label: str, window: str) -> str:
    """The raw set a sub-source's calibration read on a fitting window."""
    declared = next(s for s in ctx.p.sub_sources if s.label == label)
    inner = str(declared.fit_inputs.label_in_weights)
    document = ctx.subs[label].registered.document
    inputs = ((document.get("sources") or {}).get(inner, {}).get("fit_inputs") or {}).get(
        "prediction_sets"
    )
    if not inputs or window not in inputs:
        raise CalibrationRefused(
            f"the calibration of {label!r} read no raw set on window {window}, so its raw "
            "scores, evidence and donors cannot be read"
        )
    return str(inputs[window])


@dataclass(frozen=True)
class _Evidence:
    """A homology vote's best voter per (target, term), by sorted pair key."""

    keys: np.ndarray
    columns: dict[str, np.ndarray]


def _float_column(table: pa.Table, name: str) -> np.ndarray:
    return np.asarray(
        pc.fill_null(table[name].cast(pa.float64()), np.nan).to_numpy(zero_copy_only=False),
        dtype=np.float64,
    )


def evidence_of(reader: AttributeReader, row: dict[str, Any], ctx: MaximumContext) -> _Evidence:
    """A homology vote's evidence artifact on its window: the best voter's columns by pair.

    A repeated pair keeps its last row, as a mapping of the rows keeps it. The global
    identity is read over the two sequences' lengths; a twin reads 1.0 for both
    identities.
    """
    evidence = (row.get("meta") or {}).get("evidence_artifact") or {}
    if not evidence.get("uri"):
        raise CalibrationRefused(
            f"homology set {row['id']} records no evidence artifact, so its best voters "
            "cannot be read"
        )
    blob = fetch_and_verify(
        reader.store, evidence["uri"], evidence.get("sha256"), f"evidence of set {row['id']}"
    )
    table = pq.read_table(io.BytesIO(blob), columns=list(_EVIDENCE_COLUMNS))
    del blob
    keys = _pair_keys(
        ctx.codes.proteins.codes(table["accession"]), ctx.codes.terms.codes(table["go_id"])
    )
    order = np.argsort(keys, kind="stable")
    ordered = keys[order]
    last = np.r_[ordered[1:] != ordered[:-1], True] if ordered.size else np.zeros(0, bool)
    picked = table.take(pa.array(order[last]))
    twin = np.asarray(
        pc.fill_null(picked["best_is_twin"].cast(pa.bool_()), False).to_numpy(zero_copy_only=False),
        dtype=bool,
    )
    fident = _float_column(picked, "best_fident")
    alnlen = _float_column(picked, "best_alnlen")
    accessions = [str(a) for a in picked["accession"].to_pylist()]
    donors = picked["best_donor_md5"].to_pylist()
    queries = reader.members(sorted(set(accessions))).md5
    lengths = reader.lengths([m for m in {*queries.values(), *donors} if m])
    identity = np.full(twin.size, np.nan, dtype=np.float64)
    for i, (accession, donor) in enumerate(zip(accessions, donors, strict=True)):
        query = queries.get(accession)
        if query in lengths and donor in lengths and np.isfinite(fident[i]):
            identity[i] = global_identity(
                float(fident[i]), int(alnlen[i]), lengths[query], lengths[donor]
            )
    return _Evidence(
        keys=ordered[last],
        columns={
            "identity_local": np.where(twin, 1.0, fident),
            "identity_global": np.where(twin, 1.0, identity),
            "bits": _float_column(picked, "best_bits"),
            "evalue": _float_column(picked, "best_evalue"),
            "twin": twin.astype(np.float64),
            "total_weight": _float_column(picked, "total_weight"),
            "hits_carrying": _float_column(picked, "voters_carrying"),
        },
    )


@dataclass(frozen=True)
class RawReading:
    """One sub-source's restored raw rows on a window, by sorted pair key, with what they name.

    ``evidence`` holds, per row, the index of its evidence row (its own or its
    descendant's; -1 for none) for a homology vote; ``route`` and ``band`` the codes of
    its donor's route and band into :data:`ROUTES` and :data:`BANDS` for a donor kind.
    """

    keys: np.ndarray
    raw: np.ndarray
    evidence: _Evidence | None = None
    evidence_rows: np.ndarray | None = None
    route: np.ndarray | None = None
    band: np.ndarray | None = None


def _codes_into(words: Sequence[str], codes: np.ndarray, declared: Sequence[str]) -> np.ndarray:
    index = {value: at for at, value in enumerate(declared)}
    table = np.array([index.get(str(w), -1) for w in words], dtype=np.int64)
    return table[np.asarray(codes, dtype=np.int64)] if table.size else np.full(codes.size, -1)


def read_raw(
    session: Session,
    ctx: MaximumContext,
    fit: FitWindow,
    reader: AttributeReader,
    declared: SourceDeclaration,
) -> RawReading:
    """One sub-source's raw set on a fitting window, restored, kept on the benchmark pairs."""
    codes = ctx.codes
    set_id = raw_set(ctx, declared.label, str(fit.window.id))
    row = set_row(session, set_id)
    lookups = WindowLookups(fit, codes, codes.categories)
    donors = declared.kind in DONOR_KINDS
    attributes = WindowAttributes(
        reader,
        (declared.kind, row, ("route", "identity_band") if donors else ()),
        (codes.proteins, codes.terms),
        codes.words,
    )
    evidence = evidence_of(reader, row, ctx) if declared.kind == "homology_vote" else None
    parts: dict[str, list[np.ndarray]] = {"keys": [], "raw": [], "ev": [], "route": [], "band": []}
    for batch in stored_score_batches(session, set_id, fit.side.targets):
        restored, _ = restore_with_counts(batch, fit.side.ancestry)
        found = scoring_columns(lookups, restored)
        del restored
        keys = _pair_keys(found.proteins, found.terms)
        parts["keys"].append(keys)
        parts["raw"].append(found.scores)
        if evidence is not None:
            own = _lookup(evidence.keys, np.arange(evidence.keys.size), keys)
            source = inheriting_rows(
                (found.proteins, found.terms, found.scores),
                own >= 0,
                codes.terms,
                fit.side.ancestry,
            )
            parts["ev"].append(np.where(source >= 0, own[np.maximum(source, 0)], -1))
        if donors:
            routes, bands = attributes.columns((found.proteins, found.terms, found.scores))
            parts["route"].append(_codes_into(codes.words.routes.values, routes, ROUTES))
            parts["band"].append(_codes_into(codes.words.bands.values, bands, BANDS))
    attributes.finish()
    keys = np.concatenate(parts["keys"]) if parts["keys"] else np.zeros(0, np.int64)
    order = np.argsort(keys, kind="stable")

    def joined(name: str) -> np.ndarray | None:
        return np.concatenate(parts[name])[order] if parts[name] else None

    raw = joined("raw")
    return RawReading(
        keys=keys[order],
        raw=raw if raw is not None else np.zeros(0),
        evidence=evidence,
        evidence_rows=joined("ev") if evidence is not None else None,
        route=joined("route") if donors else None,
        band=joined("band") if donors else None,
    )


def _at(reading: RawReading, values: np.ndarray, keys: np.ndarray, missing: float) -> np.ndarray:
    """``values`` (one per raw row) at each of ``keys``, ``missing`` where the raw set has none."""
    at = _lookup(reading.keys, np.arange(reading.keys.size), keys)
    return np.where(at >= 0, values[np.maximum(at, 0)] if values.size else missing, missing)


def homology_columns(reading: RawReading, keys: np.ndarray) -> HomologyColumns:
    """A homology vote's evidence at the window's rows, NaN where it names no best voter."""
    assert reading.evidence is not None and reading.evidence_rows is not None
    rows = _at(reading, reading.evidence_rows.astype(np.float64), keys, -1.0).astype(np.int64)
    columns = {
        name: np.where(rows >= 0, values[np.maximum(rows, 0)], np.nan)
        if values.size
        else np.full(keys.size, np.nan)
        for name, values in reading.evidence.columns.items()
    }
    return HomologyColumns(**columns)


def donor_columns(reading: RawReading, keys: np.ndarray) -> DonorColumns:
    """A donor sub-source's route and band codes at the window's rows, -1 where none."""
    assert reading.route is not None and reading.band is not None
    return DonorColumns(
        route=_at(reading, reading.route, keys, -1).astype(np.int64),
        band=_at(reading, reading.band, keys, -1).astype(np.int64),
    )


@dataclass(frozen=True)
class WindowCandidates:
    """One fitting window's candidates, ordered by protein, aspect and term, and their columns."""

    window: str
    accessions: np.ndarray
    aspects: np.ndarray
    terms: np.ndarray
    cells: np.ndarray
    labels: np.ndarray
    fitting: np.ndarray
    folds: np.ndarray
    features: dict[str, np.ndarray]


def _order(
    ctx: MaximumContext, proteins: np.ndarray, aspects: np.ndarray, terms: np.ndarray
) -> np.ndarray:
    """Rows by protein, aspect and term, each by its string: a canonical order of the window."""

    def rank(codes: np.ndarray, words: Sequence[str]) -> np.ndarray:
        distinct, at = np.unique(codes, return_inverse=True)
        order = sorted(range(distinct.size), key=lambda i: words[int(distinct[i])])
        ranks = np.empty(distinct.size, dtype=np.int64)
        ranks[order] = np.arange(distinct.size)
        return ranks[np.asarray(at).reshape(-1)]

    return np.lexsort(
        (rank(terms, ctx.codes.terms.values), aspects, rank(proteins, ctx.codes.proteins.values))
    )


def sub_source_readings(
    session: Session,
    frame: tuple[MaximumContext, FitWindow, AttributeReader],
    stack: tuple[SubSource, ...],
    keys: np.ndarray,
) -> tuple[np.ndarray, dict[str, HomologyColumns], dict[str, DonorColumns]]:
    """Each sub-source's raw score at the window's rows, its evidence and its donors."""
    ctx, fit, reader = frame
    raw = np.full((keys.size, len(stack)), np.nan, dtype=np.float64)
    homology: dict[str, HomologyColumns] = {}
    donors: dict[str, DonorColumns] = {}
    declared = {s.label: s for s in ctx.p.sub_sources}
    for j, sub in enumerate(stack):
        reading = read_raw(session, ctx, fit, reader, declared[sub.label])
        raw[:, j] = _at(reading, reading.raw, keys, np.nan)
        if reading.evidence is not None:
            homology[sub.label] = homology_columns(reading, keys)
        if reading.route is not None:
            donors[sub.label] = donor_columns(reading, keys)
    return raw, homology, donors


def window_candidates(
    session: Session,
    ctx: MaximumContext,
    fit: FitWindow,
    stack: tuple[SubSource, ...],
    information_accretion: Mapping[str, float],
) -> WindowCandidates:
    """One fitting window's candidates with the stack's source columns (the module docstring)."""
    codes = ctx.codes
    found = window_rows(session, ctx, fit)
    labels, fitting, inside = row_targets(
        WindowLookups(fit, codes, codes.categories), found.proteins, found.terms
    )
    kept = found.subset(np.flatnonzero(inside))
    order = _order(ctx, kept.proteins, kept.aspects, kept.terms)
    kept = kept.subset(order)
    labels, fitting = labels[inside][order], fitting[inside][order]
    keys = _pair_keys(kept.proteins, kept.terms)
    matrix = kept.rows.matrix
    columns = [list(matrix.labels).index(s.label) for s in stack]
    reader = AttributeReader(session, fit.side, "global", ctx.store)
    raw, homology, donors = sub_source_readings(session, (ctx, fit, reader), stack, keys)
    accessions = np.asarray(codes.proteins.values, dtype=object)[kept.proteins]
    bands = {b: at for at, b in enumerate(BANDS)}
    placement = np.array(
        [bands.get(b, -1) for b in reader.placement_bands([str(a) for a in accessions])],
        dtype=np.int64,
    )
    go_ids = np.asarray(codes.terms.values, dtype=object)[kept.terms]
    rows = SourceRows(
        sub_sources=stack,
        calibrated=np.asarray(matrix.scores, dtype=np.float64)[:, columns],
        proposed=np.asarray(matrix.proposed, dtype=bool)[:, columns],
        raw=raw,
        placement_band=placement,
        information_accretion=np.array(
            [information_accretion.get(str(t), 0.0) for t in go_ids], dtype=np.float64
        ),
        homology=homology,
        donors=donors,
    )
    fold_of = ctx.instance.folds.folds_of(codes.proteins.values)
    return WindowCandidates(
        window=str(fit.window.id),
        accessions=accessions,
        aspects=np.array([ASPECT_CODES[int(a)] for a in kept.aspects], dtype=object),
        terms=go_ids,
        cells=np.asarray(kept.rows.cells, dtype=object),
        labels=labels.astype(np.int8),
        fitting=fitting.astype(bool),
        folds=np.asarray(fold_of)[kept.proteins].astype(np.int8),
        features=source_features(rows),
    )


def information_accretion_of(fit: FitWindow) -> dict[str, float]:
    """The window's information accretion per term, as the evaluator weights it."""
    return load_ia_map(str(fit.inputs.ia_path))


__all__ = [
    "DECLARED_KINDS",
    "DONOR_KINDS",
    "KIND_SOURCES",
    "RawReading",
    "WindowCandidates",
    "donor_columns",
    "evidence_of",
    "homology_columns",
    "information_accretion_of",
    "raw_set",
    "read_raw",
    "stack_sub_sources",
    "sub_source_readings",
    "window_candidates",
]
