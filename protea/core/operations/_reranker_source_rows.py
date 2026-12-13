"""A window's candidates for the trees over the sources, and what each sub-source stored about them.

The candidates are a calibrated maximum's rows: the union of the sub-sources' rows, each
with every sub-source's calibrated probability. On a fitting window the export reads them
as rung 8's fit does (:func:`protea.core.operations.fit_calibrated_maximum.window_rows`),
from the out-of-fold artifact of the calibration adopted for each sub-source, and keeps
the rows inside the window's benchmark pairs (:func:`window_candidates`). On the window
the trees are applied to, the apply reads them from each sub-source's calibrated set on
the window's declared targets, in every aspect, and reads no truth
(:func:`applied_candidates`, design 2.6).

Either way each sub-source's raw set on the window (the set its calibration recorded for a
fitting window; the set its calibrated set calibrated on any other) is then read and
restored as the calibration read it, batch by batch of whole targets: its raw score; for a
homology vote, its evidence's best voter; for a homology vote or a nearest neighbour, the
admission route and identity band of each row's donor (the reads of the regime
calibration's strata, :class:`WindowAttributes`). A row the restoration added takes the
evidence and the donor of its highest-scoring descendant (:func:`inheriting_rows`). With
each protein's placement band and each term's information accretion on the window, they
are the stack's :class:`~protea.core.reranker_sources.features.SourceRows`, whose columns
:func:`~protea.core.reranker_sources.features.source_features` computes
(:func:`candidate_features`, the one function both readings call).

A window's rows are ordered by protein, aspect and term (their strings), so the
candidates of one (protein, aspect) are contiguous: the group ``lambdarank`` ranks.
"""

from __future__ import annotations

import io
from collections.abc import Callable, Mapping, Sequence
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
from protea.core.calibration.folds import refuse_other_assignment
from protea.core.cut_photo.channels import CHANNELS
from protea.core.homology.transfer import global_identity
from protea.core.operating_point.hierarchy import restore_with_counts
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_attribute_columns import (
    WindowAttributes,
    _lookup,
    inheriting_rows,
)
from protea.core.operations._calibration_fit import (
    ASPECT_CODES,
    THREE_LETTER_CODE_OF,
    FitCodes,
    WindowLookups,
    _pair_keys,
    row_targets,
    scoring_columns,
)
from protea.core.operations._calibration_frame import CalibrationRefused, FitWindow, WindowSide
from protea.core.operations._calibration_payload import SourceDeclaration
from protea.core.operations._calibration_rows import (
    AttributeReader,
    protein_batches,
    set_row,
    stored_score_batches,
)
from protea.core.operations._maximum_rows import CodedSideBySide, coded_side_by_side
from protea.core.operations.fit_calibrated_maximum import MaximumContext, window_rows
from protea.core.operations.fit_regime_calibration import LOWER_KINDS, LowerLevel, lower_scores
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
        # The contract has no world-model source yet: a sub-source of this kind names none.
        "world_model": (),
    }
)
assert tuple(KIND_SOURCES) == SOURCE_KINDS
#: The kinds whose sub-sources name the source they feed: no source of theirs is the default.
DECLARED_KINDS: frozenset[str] = frozenset({"supervised_head", "world_model"})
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


def _calibration_read(ctx: MaximumContext, label: str) -> dict[str, Any]:
    """The fit inputs a sub-source's calibration recorded for the label the stack reads."""
    declared = next(s for s in ctx.p.sub_sources if s.label == label)
    inner = str(declared.fit_inputs.label_in_weights)
    document = ctx.subs[label].registered.document
    return dict((document.get("sources") or {}).get(inner, {}).get("fit_inputs") or {})


def raw_origin(ctx: MaximumContext, label: str) -> dict[str, Any]:
    """Where a sub-source's raw columns come from on the fitting windows, as the manifest says.

    Stored sets, or a lower level's out-of-fold rows (an apply reads the lower level's
    applied set instead, as the sub-source's calibration does: fitted out of fold, applied
    from the full model).
    """
    read = _calibration_read(ctx, label)
    if read.get("prediction_sets"):
        return {"form": "stored_sets"}
    return {
        "form": "out_of_fold_rows",
        "out_of_fold_weights_id": str(read.get("out_of_fold_weights_id")),
        "label_in_weights": str(read.get("label_in_weights")),
    }


def _lower_level(
    session: Session, ctx: MaximumContext, weights_id: str, lowers: dict[str, LowerLevel]
) -> LowerLevel:
    """A lower level read once per export, refused unless fitted on the export's windows and
    fold assignment (as a calibration refuses one, :func:`refuse_lower`)."""
    if weights_id not in lowers:
        lower = records.read_fit(session, ctx.store, weights_id, LOWER_KINDS)
        what = f"the out-of-fold artifact of weights {weights_id}"
        refuse_other_assignment(
            lower.document.get("fold_assignment") or {}, ctx.instance.folds, what=what
        )
        windows = sorted(str(f.window.id) for f in ctx.fits)
        if sorted(lower.document.get("fitting_windows") or []) != windows:
            raise CalibrationRefused(
                f"{what} was fitted on windows {lower.document.get('fitting_windows')}, and the "
                f"export reads {windows}"
            )
        lowers[weights_id] = LowerLevel(lower, records.out_of_fold_artifact(ctx.store, lower))
    return lowers[weights_id]


def raw_input(
    session: Session,
    ctx: MaximumContext,
    label: str,
    window: str,
    lowers: dict[str, LowerLevel],
) -> RawInput:
    """What a sub-source's calibration read on a fitting window, as the sub-source's raw input.

    A calibration reads each fitting window either from a stored set (``prediction_sets``)
    or from a lower level's out-of-fold rows (``out_of_fold_weights_id``, as the
    own-annotation ranker's calibration does): the raw input is the same scores, so the
    trees' raw columns are what the calibration was fitted on. A kind whose rows name a
    donor (:data:`DONOR_KINDS`) is read for the set's evidence and donors, which
    out-of-fold rows do not carry, so it is refused without a set. ``lowers`` holds the lower
    levels already read, by weights id, so an export reads each artifact once.
    """
    declared = next(s for s in ctx.p.sub_sources if s.label == label)
    read = _calibration_read(ctx, label)
    sets = read.get("prediction_sets")
    if sets and window in sets:
        return RawInput(declared.kind, str(sets[window]))
    lower_id = read.get("out_of_fold_weights_id")
    if sets or lower_id is None or declared.kind in DONOR_KINDS:
        raise CalibrationRefused(
            f"the calibration of {label!r} read no raw set on window {window}, so its raw "
            "scores, evidence and donors cannot be read"
        )
    lower = _lower_level(session, ctx, str(lower_id), lowers)
    lower_label = str(read.get("label_in_weights"))
    lower.artifact.refuse_unless_held(lower_label)
    return RawInput(declared.kind, None, OutOfFoldInput(lower, lower_label))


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


def evidence_of(reader: AttributeReader, row: dict[str, Any], codes: FitCodes) -> _Evidence:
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
    keys = _pair_keys(codes.proteins.codes(table["accession"]), codes.terms.codes(table["go_id"]))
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


#: The rows a reading keeps of a restored batch of a set, as codes: proteins, terms, scores.
KeptRows = Callable[[pa.Table], tuple[np.ndarray, np.ndarray, np.ndarray]]


def benchmark_rows(lookups: WindowLookups) -> KeptRows:
    """On a fitting window, the rows inside its benchmark pairs, as :func:`scoring_columns` keeps them."""

    def keep(table: pa.Table) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        found = scoring_columns(lookups, table)
        return found.proteins, found.terms, found.scores

    return keep


def with_aspect(codes: FitCodes, side: WindowSide, terms: np.ndarray) -> np.ndarray:
    """Whether each term, a code, has an aspect in the window's ontology."""
    if terms.size == 0:
        return np.zeros(0, dtype=bool)
    distinct, at = np.unique(terms, return_inverse=True)
    known = np.array(
        [side.aspect_of.get(codes.terms.values[int(t)]) in THREE_LETTER_CODE_OF for t in distinct],
        dtype=bool,
    )
    return known[np.asarray(at).reshape(-1)]


def aspect_rows(codes: FitCodes, side: WindowSide) -> KeptRows:
    """On any window, the rows whose term has an aspect in its ontology: a reading of no truth.

    A benchmark pair is a (protein, aspect), so a row inside one is kept here with every
    row of its protein and aspect, among them the descendants its evidence and its donor
    are inherited from: it reads the same values as under :func:`benchmark_rows`.
    """

    def keep(table: pa.Table) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        proteins = codes.proteins.codes(table["protein_accession"])
        terms = codes.terms.codes(table["go_id"])
        scores = np.asarray(table["score"].to_numpy(zero_copy_only=False), dtype=np.float64)
        kept = with_aspect(codes, side, terms)
        return proteins[kept], terms[kept], scores[kept]

    return keep


@dataclass(frozen=True)
class RawFrame:
    """What reading a window's raw sets takes: the codes, the window's t0 side, its attribute
    reader and the rows a reading keeps."""

    codes: FitCodes
    side: WindowSide
    reader: AttributeReader
    keep: KeptRows


@dataclass(frozen=True)
class OutOfFoldInput:
    """A lower level's out-of-fold rows of one label, read as a sub-source's raw scores."""

    lower: LowerLevel
    label: str


@dataclass(frozen=True)
class RawInput:
    """A sub-source's raw scores on a window, and the sub-source's kind.

    The scores are a stored set (``set_id``) or, on a fitting window its calibration read
    from a lower level, that level's out-of-fold rows (``out_of_fold``).
    """

    kind: str
    set_id: str | None
    out_of_fold: OutOfFoldInput | None = None


def read_raw(session: Session, frame: RawFrame, source: RawInput) -> RawReading:
    """One sub-source's raw set on a window, restored batch by batch, its kept rows by pair key."""
    codes, side = frame.codes, frame.side
    donors = source.kind in DONOR_KINDS
    window = str(side.window.id)
    if source.set_id is not None:
        row: dict[str, Any] | None = set_row(session, source.set_id)
        batches = stored_score_batches(session, source.set_id, side.targets)
    elif source.out_of_fold is not None and not donors:
        row = None
        lower = source.out_of_fold
        batches = protein_batches(lower_scores(lower.lower, lower.label, window))
    else:
        raise CalibrationRefused(
            f"a {source.kind} sub-source is read from a stored set on window {window}"
        )
    attributes = WindowAttributes(
        frame.reader,
        (source.kind, row, ("route", "identity_band") if donors else ()),
        (codes.proteins, codes.terms),
        codes.words,
    )
    evidence = evidence_of(frame.reader, row, codes) if source.kind == "homology_vote" else None
    parts: dict[str, list[np.ndarray]] = {"keys": [], "raw": [], "ev": [], "route": [], "band": []}
    for batch in batches:
        restored, _ = restore_with_counts(batch, side.ancestry)
        proteins, terms, scores = frame.keep(restored)
        del restored
        keys = _pair_keys(proteins, terms)
        parts["keys"].append(keys)
        parts["raw"].append(scores)
        if evidence is not None:
            own = _lookup(evidence.keys, np.arange(evidence.keys.size), keys)
            found = inheriting_rows((proteins, terms, scores), own >= 0, codes.terms, side.ancestry)
            parts["ev"].append(np.where(found >= 0, own[np.maximum(found, 0)], -1))
        if donors:
            routes, bands = attributes.columns((proteins, terms, scores))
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


def canonical_order(codes: FitCodes, rows: CodedSideBySide) -> np.ndarray:
    """Rows by protein, aspect and term, each by its string: a canonical order of a window."""

    def rank(found: np.ndarray, words: Sequence[str]) -> np.ndarray:
        distinct, at = np.unique(found, return_inverse=True)
        order = sorted(range(distinct.size), key=lambda i: words[int(distinct[i])])
        ranks = np.empty(distinct.size, dtype=np.int64)
        ranks[order] = np.arange(distinct.size)
        return ranks[np.asarray(at).reshape(-1)]

    return np.lexsort(
        (
            rank(rows.terms, codes.terms.values),
            rows.aspects,
            rank(rows.proteins, codes.proteins.values),
        )
    )


def sub_source_readings(
    session: Session,
    frame: RawFrame,
    stack: tuple[SubSource, ...],
    raw_inputs: Mapping[str, RawInput],
    keys: np.ndarray,
) -> tuple[np.ndarray, dict[str, HomologyColumns], dict[str, DonorColumns]]:
    """Each sub-source's raw score at the window's rows, its evidence and its donors."""
    raw = np.full((keys.size, len(stack)), np.nan, dtype=np.float64)
    homology: dict[str, HomologyColumns] = {}
    donors: dict[str, DonorColumns] = {}
    for j, sub in enumerate(stack):
        reading = read_raw(session, frame, raw_inputs[sub.label])
        raw[:, j] = _at(reading, reading.raw, keys, np.nan)
        if reading.evidence is not None:
            homology[sub.label] = homology_columns(reading, keys)
        if reading.route is not None:
            donors[sub.label] = donor_columns(reading, keys)
    return raw, homology, donors


def candidate_features(
    session: Session,
    frame: RawFrame,
    stack: tuple[SubSource, ...],
    raw_inputs: Mapping[str, RawInput],
    rows: CodedSideBySide,
    information_accretion: Mapping[str, float],
) -> dict[str, np.ndarray]:
    """The stack's source columns of a window's candidates, ``rows`` in their canonical order.

    The one function the export and the apply both compute the columns with: each
    sub-source's calibrated probability from ``rows``, its raw score, evidence and donors
    from its raw set (``raw_inputs``, by label), each protein's placement band and each
    term's information accretion.
    """
    codes = frame.codes
    keys = _pair_keys(rows.proteins, rows.terms)
    matrix = rows.rows.matrix
    columns = [list(matrix.labels).index(s.label) for s in stack]
    raw, homology, donors = sub_source_readings(session, frame, stack, raw_inputs, keys)
    accessions = np.asarray(codes.proteins.values, dtype=object)[rows.proteins]
    bands = {b: at for at, b in enumerate(BANDS)}
    placement = np.array(
        [bands.get(b, -1) for b in frame.reader.placement_bands([str(a) for a in accessions])],
        dtype=np.int64,
    )
    go_ids = np.asarray(codes.terms.values, dtype=object)[rows.terms]
    return source_features(
        SourceRows(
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
    )


def window_candidates(
    session: Session,
    ctx: MaximumContext,
    fit: FitWindow,
    stack: tuple[SubSource, ...],
    information_accretion: Mapping[str, float],
    lowers: dict[str, LowerLevel] | None = None,
) -> WindowCandidates:
    """One fitting window's candidates with the stack's source columns (the module docstring).

    ``lowers`` carries the lower levels read on earlier windows (:func:`raw_input`).
    """
    lowers = {} if lowers is None else lowers
    codes = ctx.codes
    lookups = WindowLookups(fit, codes, codes.categories)
    found = window_rows(session, ctx, fit)
    labels, fitting, inside = row_targets(lookups, found.proteins, found.terms)
    kept = found.subset(np.flatnonzero(inside))
    order = canonical_order(codes, kept)
    kept = kept.subset(order)
    labels, fitting = labels[inside][order], fitting[inside][order]
    window = str(fit.window.id)
    frame = RawFrame(
        codes,
        fit.side,
        AttributeReader(session, fit.side, "global", ctx.store),
        benchmark_rows(lookups),
    )
    raw_inputs = {
        s.label: raw_input(session, ctx, s.label, window, lowers) for s in ctx.p.sub_sources
    }
    features = candidate_features(session, frame, stack, raw_inputs, kept, information_accretion)
    fold_of = ctx.instance.folds.folds_of(codes.proteins.values)
    return WindowCandidates(
        window=window,
        accessions=np.asarray(codes.proteins.values, dtype=object)[kept.proteins],
        aspects=np.array([ASPECT_CODES[int(a)] for a in kept.aspects], dtype=object),
        terms=np.asarray(codes.terms.values, dtype=object)[kept.terms],
        cells=np.asarray(kept.rows.cells, dtype=object),
        labels=labels.astype(np.int8),
        fitting=fitting.astype(bool),
        folds=np.asarray(fold_of)[kept.proteins].astype(np.int8),
        features=features,
    )


@dataclass(frozen=True)
class CalibratedInput:
    """What an apply reads of one sub-source: its calibrated set on the window, and its raw set."""

    calibrated_set_id: str
    raw: RawInput


def calibrated_columns(
    session: Session, codes: FitCodes, side: WindowSide, set_id: str
) -> tuple[tuple[np.ndarray, np.ndarray, np.ndarray], dict[str, int]]:
    """A calibrated set's rows on the window's targets, restored, as codes; and what was read.

    What a fitting window's out-of-fold artifact holds for a sub-source, read from the
    set the sub-source's calibration applied to this window: ``rows_read`` counts its
    stored rows on the targets, ``rows_without_an_aspect`` the restored rows whose term
    has no aspect in the window's ontology, which the candidates leave out.
    """
    parts: list[tuple[np.ndarray, np.ndarray, np.ndarray]] = []
    read = 0
    for batch in stored_score_batches(session, set_id, side.targets):
        read += batch.num_rows
        restored, _ = restore_with_counts(batch, side.ancestry)
        parts.append(
            (
                codes.proteins.codes(restored["protein_accession"]),
                codes.terms.codes(restored["go_id"]),
                np.asarray(restored["score"].to_numpy(zero_copy_only=False), dtype=np.float64),
            )
        )
    if parts:
        proteins, terms, scores = (np.concatenate([p[i] for p in parts]) for i in range(3))
    else:
        proteins, terms, scores = np.zeros(0, np.int32), np.zeros(0, np.int32), np.zeros(0)
    missing = int((~with_aspect(codes, side, terms)).sum())
    return (proteins, terms, scores), {"rows_read": read, "rows_without_an_aspect": missing}


@dataclass(frozen=True)
class AppliedCandidates:
    """A window's candidates as an apply reads them, in canonical order: their rows (codes,
    cells and calibrated probabilities), accessions and terms, their source columns, and
    what was read of each input."""

    rows: CodedSideBySide
    accessions: np.ndarray
    terms: np.ndarray
    features: dict[str, np.ndarray]
    inputs: dict[str, dict[str, int]]


def applied_candidates(
    session: Session,
    frame: RawFrame,
    stack: tuple[SubSource, ...],
    inputs: Mapping[str, CalibratedInput],
    information_accretion: Mapping[str, float],
) -> AppliedCandidates:
    """A window's candidates read from the sub-sources' calibrated sets, with the stack's columns.

    The union of the calibrated sets' rows on the window's declared targets, in every
    aspect (an apply cannot know which pairs gain a term), side by side as rung 8 reads a
    fitting window's out-of-fold rows; its columns are :func:`candidate_features`'s, from
    each calibrated set's raw set. ``frame`` keeps every row with an aspect
    (:func:`aspect_rows`): nothing here reads the window's truth.
    """
    codes, side = frame.codes, frame.side
    labels = sorted(inputs)
    columns: dict[str, tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
    counts: dict[str, dict[str, int]] = {}
    for label in labels:
        columns[label], counts[label] = calibrated_columns(
            session, codes, side, inputs[label].calibrated_set_id
        )
    found = coded_side_by_side(side, columns, labels, (codes.proteins.values, codes.terms.values))
    del columns
    rows = found.subset(canonical_order(codes, found))
    raw_inputs = {label: inputs[label].raw for label in labels}
    features = candidate_features(session, frame, stack, raw_inputs, rows, information_accretion)
    return AppliedCandidates(
        rows=rows,
        accessions=np.asarray(codes.proteins.values, dtype=object)[rows.proteins],
        terms=np.asarray(codes.terms.values, dtype=object)[rows.terms],
        features=features,
        inputs=counts,
    )


def information_accretion_of(fit: FitWindow) -> dict[str, float]:
    """The window's information accretion per term, as the evaluator weights it."""
    return load_ia_map(str(fit.inputs.ia_path))


__all__ = [
    "DECLARED_KINDS",
    "DONOR_KINDS",
    "KIND_SOURCES",
    "AppliedCandidates",
    "CalibratedInput",
    "KeptRows",
    "OutOfFoldInput",
    "RawFrame",
    "RawInput",
    "RawReading",
    "WindowCandidates",
    "applied_candidates",
    "aspect_rows",
    "benchmark_rows",
    "calibrated_columns",
    "candidate_features",
    "canonical_order",
    "donor_columns",
    "evidence_of",
    "homology_columns",
    "information_accretion_of",
    "raw_input",
    "raw_origin",
    "read_raw",
    "stack_sub_sources",
    "sub_source_readings",
    "window_candidates",
    "with_aspect",
]
