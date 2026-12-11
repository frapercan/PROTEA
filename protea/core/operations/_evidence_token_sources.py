"""Each kind of record as tokens: a homology vote's evidence, a neighbour's ledgers, the own rows.

Every sub-source is read batch by batch of whole targets, its tokens written as they are made
(:func:`~protea.core.operations._evidence_token_writing.write_tokens`), and the records the
trees read handed to the window's winner columns
(:meth:`~protea.core.evidence_tokens.recompute.WinnerColumns.fill`). A token's route and
identity band are read by the trees' own functions: the photo member's admission route of
the donor, and the trees' band of the pair (a homology vote's recorded best voter, a
neighbour's hit in the cut's homology table).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd

from protea.core.cut_photo.channels import CHANNELS
from protea.core.evidence_tokens import (
    HOMOLOGY_TOKENS,
    NEIGHBOUR_TOKENS,
    OTHER_NEIGHBOUR_DONORS,
    OWN_TOKENS,
    RETRIEVAL_DEPTH_DONORS,
)
from protea.core.evidence_tokens.links import pair_keys
from protea.core.evidence_tokens.recompute import (
    HOMOLOGY_VALUES,
    Records,
    band_codes,
    route_codes,
)
from protea.core.evidence_tokens.tokens import (
    HOMOLOGY_SCHEMA,
    NEIGHBOUR_SCHEMA,
    OWN_SCHEMA,
    homology_tokens,
    neighbour_tokens,
    own_tokens,
)
from protea.core.operations._calibration_attribute_columns import _bands, homology_evidence
from protea.core.operations._calibration_fit import FitCodes
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_rows import (
    AttributeReader,
    Vocabulary,
    _neighbour_donors,
    set_row,
)
from protea.core.operations._evidence_token_reads import (
    TARGETS_PER_BATCH,
    ledger_entries,
    ledger_set,
    photo_rows,
)
from protea.core.operations._evidence_token_writing import (
    WindowState,
    aspect_reader,
    mark_reached,
    protein_slices,
    write_tokens,
)
from protea.core.operations._reranker_source_rows import evidence_of
from protea.core.reranker_sources.features import SubSource

#: Masks a pair key's term code.
_TERM_MASK = 0xFFFFFFFF


def keys_in(codes: FitCodes, accessions: Sequence[Any], go_ids: Sequence[Any]) -> np.ndarray:
    """The window's pair keys of (accession, term) rows, -1 for a row it never coded."""
    proteins = np.fromiter(
        (codes.proteins.code_of.get(a, -1) for a in accessions), np.int64, count=len(accessions)
    )
    terms = np.fromiter(
        (codes.terms.code_of.get(g, -1) for g in go_ids), np.int64, count=len(go_ids)
    )
    return np.where((proteins >= 0) & (terms >= 0), pair_keys(proteins, terms), -1)


def donor_attributes(
    reader: AttributeReader,
    codes: FitCodes,
    pairs: tuple[Sequence[str], Sequence[str | None]],
    recorded: tuple[Sequence[str | None], np.ndarray, np.ndarray, np.ndarray] | None = None,
) -> tuple[list[str | None], list[str]]:
    """Each (query, donor)'s admission route and identity band, as the trees read them.

    ``recorded`` is a homology vote's best voter per row (its sequence, twin flag, identity
    and alignment length); without it the band is the donor's hit in the cut's homology
    table, as for a neighbour.
    """
    queries, donors = pairs
    members = reader.members(sorted({*queries, *(d for d in donors if d)}))
    md5s = Vocabulary()

    def code(value: str | None) -> int:
        return -1 if value is None else md5s.code(value)

    query = np.array([code(members.md5.get(q)) for q in queries], dtype=np.int64)
    if recorded is None:
        hit = np.array([code(members.md5.get(d) if d else None) for d in donors], dtype=np.int64)
        zeros = np.zeros(hit.size)
        parts = (query, hit, zeros.astype(bool), zeros, zeros.astype(np.int64))
    else:
        hit = np.array([code(m) for m in recorded[0]], dtype=np.int64)
        parts = (query, hit, *recorded[1:])
    if reader.identity == "global":
        reader.lengths(list(md5s.values))
    bands = _bands(reader, codes.words, md5s, parts, recorded is not None)
    names = codes.words.bands.values
    return [members.route[d] if d else None for d in donors], [names[int(b)] for b in bands]


def _records(state: WindowState, sub: SubSource, frame: pd.DataFrame, keys: np.ndarray) -> Records:
    """One sub-source's records of a batch, one per (protein, term): what its rows read."""
    values = {name: frame[name].to_numpy(np.float64) for name in HOMOLOGY_VALUES if name in frame}
    values["route"] = route_codes(frame["route"].tolist())
    values["band"] = band_codes(frame["identity_band"].tolist())
    return Records(
        accessions=frame["accession"].to_numpy(dtype=object),
        go_ids=frame["go_id"].to_numpy(dtype=object),
        raw_score=state.raw[sub.label].at(keys),
        values=values,
        names_donor=frame["donor"].notna().to_numpy(),
    )


def homology_sub_source(state: WindowState, column: int, sub: SubSource) -> None:
    """A homology vote's evidence rows as tokens, batch by batch of targets."""
    window = state.window
    reader, codes = window.frame.reader, window.codes
    row = set_row(state.session, str(window.raw_inputs[sub.label].set_id))
    evidence = evidence_of(reader, row, codes)
    best = homology_evidence(reader, row, codes.proteins, codes.terms)
    if not np.array_equal(evidence.keys, best.keys):
        raise ValueError(f"{sub.label}: the two reads of its evidence keep different rows")
    proteins = np.asarray(codes.proteins.values, dtype=object)[evidence.keys >> 32]
    channel = sub.channel if sub.channel in CHANNELS else None
    for batch, rows in protein_slices(state.scores.accessions, TARGETS_PER_BATCH):
        at = np.flatnonzero(np.isin(proteins, batch))
        frame = homology_tokens(_homology_frame(state, sub, (evidence, best), at), channel)
        frame = write_tokens(state, HOMOLOGY_TOKENS, frame, HOMOLOGY_SCHEMA)
        mark_reached(state, "homology_tokens", frame, rows)
        records = _records(state, sub, frame, evidence.keys[at])
        state.winners.fill(column, state.scores, records, window.side.ancestry, rows)


def _homology_frame(
    state: WindowState, sub: SubSource, read: tuple[Any, Any], at: np.ndarray
) -> pd.DataFrame:
    """The evidence rows ``at`` of one homology vote, as a frame of token columns."""
    evidence, best = read
    codes, reader = state.window.codes, state.window.frame.reader
    keys = evidence.keys[at]
    accessions = np.asarray(codes.proteins.values, dtype=object)[keys >> 32]
    go_ids = np.asarray(codes.terms.values, dtype=object)[keys & _TERM_MASK]
    donors = [codes.proteins.values[int(c)] if c >= 0 else None for c in best.donors[at]]
    md5 = [best.md5[int(i)] for i in at]
    found = (md5, best.twin[at], best.fident[at], best.alnlen[at])
    routes, bands = donor_attributes(reader, codes, (accessions.tolist(), donors), found)
    aspect = aspect_reader(state.window)
    frame = pd.DataFrame(
        {
            "accession": accessions,
            "aspect": [aspect(g) for g in go_ids],
            "go_id": go_ids,
            "sub_source": sub.label,
            "donor": pd.Series(donors, dtype=object),
            "hit_md5": pd.Series(md5, dtype=object),
            **{name: evidence.columns[name][at] for name in HOMOLOGY_VALUES},
            "route": routes,
            "identity_band": bands,
            "raw_score": state.raw[sub.label].at(keys),
        }
    )
    frame["twin"] = frame["twin"].astype(bool)
    return frame


@dataclass
class NeighbourReading:
    """What the neighbour tokens feed besides their file: the extras that read them."""

    depth: bool = False
    detail: bool = False
    pairs: bool = False
    detail_frames: list[pd.DataFrame] = field(default_factory=list)
    pair_frames: list[pd.DataFrame] = field(default_factory=list)

    def keep(self, frame: pd.DataFrame, name: str) -> None:
        """Keep what the donor detail and the pair alignments read of a written piece."""
        if self.detail:
            columns = ["token", "accession", "donor", "evidence_code", "db_reference"]
            self.detail_frames.append(frame[columns].assign(token_file=name))
        if self.pairs:
            self.pair_frames.append(frame[["accession", "donor"]].drop_duplicates())


def split_closest(
    entries: pd.DataFrame, closest: dict[tuple[str, str], str]
) -> tuple[pd.DataFrame, pd.DataFrame, int]:
    """The entries of each row's closest donor, the others, and how many closest were added.

    The closest donor is the one the trees read (:func:`_neighbour_donors`, the set's own
    rows ordered by retrieval rank); one the ledger does not name is added without a rank.
    A closest donor that is its row's own query is refused, as a ledger naming one is
    (:func:`~protea.core.operations._evidence_token_reads.entries_of`): no query is its own
    donor.
    """
    own = [(a, g) for (a, g), d in sorted(closest.items()) if a == d]
    if own:
        raise CalibrationRefused(
            f"the closest donor of {len(own)} rows is their own query (first {own[0][0]} at "
            f"{own[0][1]}); no query is its own donor, so the set was retrieved without "
            "excluding its queries"
        )
    marked = np.fromiter(
        (
            closest.get((a, g)) == d
            for a, g, d in zip(
                entries["accession"], entries["go_id"], entries["donor"], strict=True
            )
        ),
        bool,
        count=len(entries),
    )
    held = set(zip(entries["accession"][marked], entries["go_id"][marked], strict=True))
    added = [(a, g, d) for (a, g), d in sorted(closest.items()) if (a, g) not in held]
    first = entries.loc[marked]
    if added:
        extra = pd.DataFrame(added, columns=["accession", "go_id", "donor"])
        first = pd.concat([first, extra], ignore_index=True)
    return first.reset_index(drop=True), entries.loc[~marked].reset_index(drop=True), len(added)


def neighbour_sub_source(
    state: WindowState, column: int, sub: SubSource, reading: NeighbourReading
) -> None:
    """A nearest neighbour's ledger entries as tokens, batch by batch of targets."""
    window = state.window
    row = set_row(state.session, str(window.raw_inputs[sub.label].set_id))
    ledger = ledger_set(row)
    policy = (set_row(state.session, ledger).get("meta") or {}).get("donor_policy")
    for batch, rows in protein_slices(state.scores.accessions, TARGETS_PER_BATCH):
        entries = ledger_entries(state.session, ledger, batch)
        closest = _neighbour_donors(window.frame.reader, row, batch)
        first, others, added = split_closest(entries, closest)
        state.count("closest_donors_outside_the_ledger", added)
        state.count("ledger_donors_beyond_the_closest", len(others))
        frame = _neighbour_frame(state, sub, first, policy)
        frame = write_tokens(state, NEIGHBOUR_TOKENS, frame, NEIGHBOUR_SCHEMA)
        mark_reached(state, "neighbour_tokens", frame, rows)
        reading.keep(frame, NEIGHBOUR_TOKENS)
        chosen = frame.drop_duplicates(["accession", "go_id"])
        keys = keys_in(window.codes, chosen["accession"].tolist(), chosen["go_id"].tolist())
        records = _records(state, sub, chosen, keys)
        state.winners.fill(column, state.scores, records, window.side.ancestry, rows)
        if reading.depth:
            deeper = _neighbour_frame(state, sub, others, policy)
            deeper = write_tokens(state, RETRIEVAL_DEPTH_DONORS, deeper, NEIGHBOUR_SCHEMA)
            mark_reached(state, "retrieval_depth_donors", deeper, rows)
            reading.keep(deeper, RETRIEVAL_DEPTH_DONORS)


def other_neighbour_sub_source(
    state: WindowState, sub: SubSource, reading: NeighbourReading
) -> None:
    """Every ledger donor of a neighbour sub-source no trees column reads, as the extra's tokens.

    A nearest-neighbour sub-source outside the trees' donor sources (``DONOR_SOURCES``) has
    no donor behind any of the trees' columns, so none of its donors is ``same_as_trees``:
    every donor its ledger names is a token of ``other_neighbour_donors``.
    """
    window = state.window
    row = set_row(state.session, str(window.raw_inputs[sub.label].set_id))
    ledger = ledger_set(row)
    policy = (set_row(state.session, ledger).get("meta") or {}).get("donor_policy")
    for batch, rows in protein_slices(state.scores.accessions, TARGETS_PER_BATCH):
        entries = ledger_entries(state.session, ledger, batch)
        frame = _neighbour_frame(state, sub, entries, policy)
        frame = write_tokens(state, OTHER_NEIGHBOUR_DONORS, frame, NEIGHBOUR_SCHEMA)
        mark_reached(state, "other_neighbour_donors", frame, rows)
        reading.keep(frame, OTHER_NEIGHBOUR_DONORS)


def _neighbour_frame(
    state: WindowState, sub: SubSource, entries: pd.DataFrame, policy: dict[str, Any] | None
) -> pd.DataFrame:
    """A batch's entries with their routes, bands and raw scores, joined to the donors' rows."""
    window = state.window
    pairs = (entries["accession"].tolist(), entries["donor"].tolist())
    routes, bands = donor_attributes(window.frame.reader, window.codes, pairs)
    aspect = aspect_reader(window)
    keys = keys_in(window.codes, entries["accession"].tolist(), entries["go_id"].tolist())
    entries = entries.assign(
        route=routes,
        identity_band=bands,
        sub_source=sub.label,
        aspect=[aspect(g) for g in entries["go_id"]],
        raw_score=state.raw[sub.label].at(keys),
    )
    rows = photo_rows(state.session, window.side.photo, entries["donor"].unique().tolist())
    rows = rows.loc[~rows["negated"]].rename(columns={"accession": "donor"})
    return neighbour_tokens(entries, rows, policy)


def own_batch(
    state: WindowState, batch: list[str], rows: slice, admitted: frozenset[str]
) -> pd.DataFrame:
    """The batch's own t0 rows as own tokens; returns the rows, which the own summary reads."""
    found = photo_rows(state.session, state.window.side.photo, batch)
    aspect = aspect_reader(state.window)
    found["aspect"] = [aspect(g) for g in found["go_id"]]
    frame = own_tokens(found, admitted)
    frame["aspect"] = [aspect(g) for g in frame["go_id"]]
    frame = write_tokens(state, OWN_TOKENS, frame, OWN_SCHEMA)
    mark_reached(state, "own_tokens", frame, rows)
    return found


__all__ = [
    "NeighbourReading",
    "donor_attributes",
    "homology_sub_source",
    "keys_in",
    "neighbour_sub_source",
    "other_neighbour_sub_source",
    "own_batch",
    "split_closest",
]
