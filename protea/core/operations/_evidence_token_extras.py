"""The export's extras: what the reader may read besides the records behind the trees' columns.

Each extra is one of the reader's declared comparisons (design 1.4) and writes its own
files, of its own class (:data:`~protea.core.evidence_tokens.FILE_CLASSES`):

- ``known_state``: the leaves of each target's closed t0 experimental state;
- ``candidate_expansion``: the rows below those leaves no source proposed, with the trees'
  label and fitting flag on a fitting window (:func:`~protea.core.operations._calibration_fit.row_targets`)
  and no label on the read window;
- ``own_nonexperimental_summary``: per candidate, the protein's own rows by channel;
- ``donor_detail`` and ``pair_alignments``: per neighbour token, and per (protein, donor)
  pair, read from what the neighbour tokens kept;
- ``world_source``: per candidate, the world model's restored probability, its presence and
  its rank in the (protein, aspect).
"""

from __future__ import annotations

import io
import uuid
from typing import Any

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from sqlalchemy.orm import Session

from protea.core._artifact_identity import fetch_and_verify
from protea.core._evaluation_leakage import refuse_late_reads, refuse_uncertifiable_encoding
from protea.core.cut_photo.channels import CHANNELS
from protea.core.evidence_tokens import (
    DONOR_DETAIL,
    EXPANDED_ROWS,
    KNOWN_TERMS,
    OWN_SUMMARY,
    PAIR_ALIGNMENTS,
    WORLD_SOURCE,
)
from protea.core.evidence_tokens.alignments import PAIR_ALIGNMENT_SCHEMA, computed, from_file
from protea.core.evidence_tokens.donor_detail import DONOR_DETAIL_SCHEMA, donor_detail
from protea.core.evidence_tokens.expansion import (
    EXPANDED_FIT_SCHEMA,
    EXPANDED_SCHEMA,
    children_of,
    expanded_rows,
)
from protea.core.evidence_tokens.links import pair_keys
from protea.core.evidence_tokens.own_summary import OWN_SUMMARY_SCHEMA, own_summary
from protea.core.evidence_tokens.tokens import (
    KNOWN_TERMS_SCHEMA,
    WORLD_SOURCE_SCHEMA,
    known_leaves,
)
from protea.core.feature_engineering import compute_alignment
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_apply import input_row
from protea.core.operations._calibration_fit import WindowLookups, row_targets
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._evidence_token_reads import (
    RawRows,
    direct_parents,
    members,
    raw_rows,
    reference_sizes,
    sequences,
    set_recipe,
)
from protea.core.operations._evidence_token_sources import NeighbourReading
from protea.core.operations._evidence_token_writing import WindowState, aspect_reader
from protea.core.operations._reranker_source_rows import RawInput
from protea.core.operations.run_own_annotations import OWN_CHANNELS, RECIPE_OWN_CHANNELS
from protea.core.row_alignment import lookup_by
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet

#: The kinds whose scores are the protein's own rows.
OWN_KINDS: frozenset[str] = frozenset({"own_annotations", "own_annotations_ranked"})


def by_accession(found: pd.DataFrame, column: str) -> dict[str, Any]:
    """The photo members' ``column`` by accession, None where missing; refused if one repeats."""
    rows = lookup_by(
        zip(found["accession"], found[column].astype(object), strict=True),
        lambda row: row[0],
        context=f"the photo's members ({column})",
    )
    return {accession: None if pd.isna(row[1]) else row[1] for accession, row in rows.items()}


def own_channels(state: WindowState) -> frozenset[str]:
    """The channels the stack's own-annotation sub-sources read: their own rows' channels.

    A stored set reads its method's recipe channels (the own-annotation run's default when
    the recipe names none); a sub-source read from out-of-fold rows reads its declared
    channel, or the recipe's channels when it declares several.
    """
    found: set[str] = set()
    for sub in state.window.export.payload.sub_sources:
        if sub.kind not in OWN_KINDS:
            continue
        raw = state.window.raw_inputs[sub.label]
        if raw.set_id is not None:
            recipe = set_recipe(state.session, raw.set_id)
            found |= set(recipe.get("evidence_channels") or OWN_CHANNELS)
        elif sub.channel in CHANNELS:
            found.add(sub.channel)
        else:
            found |= set(RECIPE_OWN_CHANNELS)
    return frozenset(found)


def write_own_summary(
    state: WindowState, candidates: pd.DataFrame, rows: slice, own: pd.DataFrame
) -> None:
    """The own non-experimental summary of the candidates of ``rows``."""
    found = own_summary(candidates.iloc[rows], own, state.closure)
    state.files.write_frame(OWN_SUMMARY, found, OWN_SUMMARY_SCHEMA)


def write_known_terms(state: WindowState) -> list[tuple[str, str, str]]:
    """The leaves of each target's closed t0 experimental state; returns them."""
    leaves = known_leaves(state.window.side.t0_state, state.closure)
    frame = pd.DataFrame(leaves, columns=["accession", "aspect", "go_id"])
    frame["window"] = state.window_id
    state.files.write_frame(KNOWN_TERMS, frame, KNOWN_TERMS_SCHEMA)
    return leaves


def write_expansion(
    state: WindowState, leaves: list[tuple[str, str, str]], candidates: pd.DataFrame
) -> None:
    """The rows below the known leaves; on a fitting window, inside its pairs, labelled."""
    window = state.window
    children = children_of(direct_parents(state.session, window.side.window.pivot_snapshot_id))
    held = set(zip(candidates["accession"], candidates["go_id"], strict=True))
    pairs = None if window.fit is None else set(window.fit.benchmark)
    found = expanded_rows(leaves, children, held, pairs)
    aspect = aspect_reader(window)
    found["aspect"] = [aspect(g) for g in found["go_id"]]
    found = found.loc[found["aspect"].notna()].reset_index(drop=True)
    found["window"] = state.window_id
    if window.fit is None:
        state.files.write_frame(EXPANDED_ROWS, found, EXPANDED_SCHEMA)
        return
    codes = window.codes
    proteins = np.array([codes.proteins.code(a) for a in found["accession"]], dtype=np.int64)
    terms = np.array([codes.terms.code(t) for t in found["go_id"]], dtype=np.int64)
    lookups = WindowLookups(window.fit, codes, codes.categories)
    labels, fitting, inside = row_targets(lookups, proteins, terms)
    found = found.assign(label=labels.astype(np.int8), fitting=fitting.astype(bool))
    state.count("expanded_rows_outside_the_benchmark", int((~inside).sum()))
    state.files.write_frame(EXPANDED_ROWS, found.loc[inside], EXPANDED_FIT_SCHEMA)


def write_donor_detail(state: WindowState, reading: NeighbourReading) -> None:
    """Each neighbour token's evidence code, reference size and shared-taxon flag."""
    tokens = pd.concat(reading.detail_frames, ignore_index=True) if reading.detail_frames else None
    if tokens is None or tokens.empty:
        return
    people = sorted({*tokens["accession"], *tokens["donor"]})
    found = members(state.session, state.window.side.photo, people)
    taxa = {a: None if t is None else int(t) for a, t in by_accession(found, "taxon_id").items()}
    sizes = reference_sizes(state.session, state.window.side.photo)
    state.files.write_frame(DONOR_DETAIL, donor_detail(tokens, sizes, taxa), DONOR_DETAIL_SCHEMA)


def write_pair_alignments(
    state: WindowState, reading: NeighbourReading, stored: dict[str, str] | None
) -> None:
    """Each (protein, donor) pair's alignment: the cluster stage's file when named, else computed."""
    if not reading.pair_frames:
        return
    pairs = pd.concat(reading.pair_frames, ignore_index=True).drop_duplicates(ignore_index=True)
    pairs = pairs.sort_values(["accession", "donor"], kind="stable", ignore_index=True)
    people = sorted({*pairs["accession"], *pairs["donor"]})
    found = members(state.session, state.window.side.photo, people)
    md5 = by_accession(found, "md5")
    pairs["query_md5"] = [md5.get(a) for a in pairs["accession"]]
    pairs["donor_md5"] = [md5.get(d) for d in pairs["donor"]]
    if stored is not None:
        store = records.calibration_store()
        blob = fetch_and_verify(store, stored["uri"], stored["sha256"], "the pair alignments")
        aligned = from_file(pairs, pq.read_table(io.BytesIO(blob)))
    else:
        wanted = [m for m in {*pairs["query_md5"], *pairs["donor_md5"]} if m]
        aligned = computed(pairs, sequences(state.session, wanted), compute_alignment)
    state.files.write_frame(PAIR_ALIGNMENTS, aligned, PAIR_ALIGNMENT_SCHEMA)


def certify_world_source(session: Session, set_id: str, window_id: str) -> None:
    """Refuse a world-source set that may not be scored on the window it is read on.

    The set is held to the evaluator's guard as a calibration certifies its fitting inputs
    (:func:`~protea.core.operations.fit_regime_calibration.certify_inputs`): its method and
    encoding certified on the window (``refuse_uncertifiable_encoding``), and every row it
    and its inputs read dated at or before the window's start (``refuse_late_reads``). On
    a fitting window this refuses a world model that read past the window's start.
    """
    pset = session.get(PredictionSet, uuid.UUID(set_id))
    if pset is None:
        raise CalibrationRefused(f"the world source set {set_id} is not stored")
    window = session.get(EvaluationSet, uuid.UUID(window_id))
    if window is None:
        raise CalibrationRefused(f"window {window_id} is not stored")
    refuse_uncertifiable_encoding(session, pset, window)
    refuse_late_reads(session, pset, window)


def write_world_source(state: WindowState, set_id: str, candidates: pd.DataFrame) -> None:
    """The world model's probability, presence and rank of each candidate.

    The set, certified on the window (:func:`certify_world_source`), is read as the trees
    read every source (restored, the window's rows kept); a candidate's rank is one plus the
    number of the set's rows of its (protein, aspect) scored higher, and the rank of a
    candidate the set does not hold is missing.
    """
    window = state.window
    input_row(state.session, window.side, set_id)
    rows: RawRows = raw_rows(state.session, window.frame, RawInput("world_source", set_id))
    keys = pair_keys(window.rows.proteins, window.rows.terms)
    probability = rows.at(keys)
    proteins = rows.keys >> 32
    aspect = aspect_reader(window)
    terms = np.asarray(window.codes.terms.values, dtype=object)[rows.keys & 0xFFFFFFFF]
    groups = pd.DataFrame(
        {"protein": proteins, "aspect": [aspect(t) for t in terms], "score": rows.raw}
    )
    higher = groups.groupby(["protein", "aspect"])["score"].rank(method="min", ascending=False)
    rank = pd.Series(higher.to_numpy(), index=rows.keys).reindex(keys).to_numpy()
    found = pd.DataFrame(
        {
            "candidate": candidates["candidate"].to_numpy(np.int64),
            "probability": probability,
            "present": np.isfinite(probability),
            "rank": rank,
        }
    )
    state.count("world_source_rows", int(rows.keys.size))
    state.files.write_frame(WORLD_SOURCE, found, WORLD_SOURCE_SCHEMA)


__all__ = [
    "OWN_KINDS",
    "by_accession",
    "certify_world_source",
    "own_channels",
    "write_donor_detail",
    "write_expansion",
    "write_known_terms",
    "write_own_summary",
    "write_pair_alignments",
    "write_world_source",
]
