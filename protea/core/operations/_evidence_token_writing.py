"""Writing one window's evidence tokens: the files, the candidates, and the state they share.

The candidates and each sub-source's scores on them are written first
(:func:`write_candidates`, :func:`write_scores`); then each sub-source's records become
tokens, one sub-source and one batch of whole targets at a time
(:mod:`protea.core.operations._evidence_token_sources`), each piece written as it is made
(:func:`write_tokens`), counted into its parity table and marked on the candidates it
reaches (:func:`mark_reached`). The records the trees read are kept, as they are read, in
the window's :class:`~protea.core.evidence_tokens.recompute.WinnerColumns`, from which the
trees' columns are recomputed, with the scores, once every sub-source is read.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy.orm import Session

from protea.core.evidence_tokens import CANDIDATES, OWN_TOKENS, SUB_SOURCE_SCORES
from protea.core.evidence_tokens.coverage import TOKEN_FIELDS, Tally, strata
from protea.core.evidence_tokens.links import Closure, codes_of, pair_keys, reached
from protea.core.evidence_tokens.recompute import CandidateScores, WinnerColumns
from protea.core.evidence_tokens.tokens import CANDIDATE_SCHEMA, SCORE_SCHEMA, table_of
from protea.core.operations._evidence_token_reads import RawRows, raw_rows
from protea.core.operations._evidence_token_window import TokenWindow
from protea.core.operations._reranker_source_rows import DONOR_KINDS
from protea.core.reranker_sources.features import BANDS

#: Rows of a file written at once.
ROWS_PER_PIECE = 1 << 18


@dataclass
class Files:
    """The export's parquet files, each opened when first written, and their row counts."""

    root: Path
    writers: dict[str, pq.ParquetWriter] = field(default_factory=dict)
    rows: dict[str, int] = field(default_factory=dict)

    def write(self, name: str, table: pa.Table) -> None:
        if name not in self.writers:
            self.writers[name] = pq.ParquetWriter(self.root / name, table.schema)
            self.rows[name] = 0
        self.writers[name].write_table(table)
        self.rows[name] += table.num_rows

    def write_frame(self, name: str, frame: pd.DataFrame, schema: pa.Schema) -> None:
        """``frame`` in pieces of :data:`ROWS_PER_PIECE` rows."""
        for start in range(0, len(frame), ROWS_PER_PIECE):
            self.write(name, table_of(frame.iloc[start : start + ROWS_PER_PIECE], schema))

    def tokens(self, name: str, count: int) -> np.ndarray:
        """The ids of the next ``count`` rows of ``name``: their rows in the file."""
        start = self.rows.get(name, 0)
        return np.arange(start, start + count, dtype=np.int64)

    def close(self, schemas: dict[str, pa.Schema]) -> None:
        """Close every file, writing an empty one for a declared file that holds no row."""
        for writer in self.writers.values():
            writer.close()
        for name, schema in schemas.items():
            if name not in self.writers:
                pq.write_table(schema.empty_table(), self.root / name)
                self.rows[name] = 0


@dataclass
class WindowState:
    """What the writing of one window reads and accumulates."""

    session: Session
    window: TokenWindow
    files: Files
    closure: Closure
    scores: CandidateScores
    raw: dict[str, RawRows]
    winners: WinnerColumns
    proteins: dict[str, int] = field(default_factory=dict)
    reached: dict[str, np.ndarray] = field(default_factory=dict)
    counts: dict[str, int] = field(default_factory=dict)
    tallies: dict[str, Tally] = field(default_factory=dict)

    @property
    def window_id(self) -> str:
        return str(self.window.side.window.id)

    def count(self, name: str, value: int) -> None:
        self.counts[name] = self.counts.get(name, 0) + int(value)


def aspect_reader(window: TokenWindow) -> Callable[[str], str | None]:
    """A term's aspect in the window's ontology, read through its primaries; None for none."""
    aspect_of = window.side.aspect_of
    ancestry = window.side.ancestry
    where = ancestry.index()
    found: dict[str, str | None] = {}

    def aspect(go_id: str) -> str | None:
        if go_id not in found:
            named = aspect_of.get(go_id)
            if named is None:
                for primary in ancestry.primaries_of(go_id, where):
                    named = aspect_of.get(primary) or named
            found[go_id] = named
        return found[go_id]

    return aspect


def candidate_scores(
    session: Session, window: TokenWindow
) -> tuple[CandidateScores, dict[str, RawRows]]:
    """Each sub-source's scores on the candidates, as the trees read them; the donors' raw rows.

    The calibrated probabilities are the rows' own, the raw scores each raw set's restored
    and kept rows (:func:`~protea.core.operations._evidence_token_reads.raw_rows`), the
    placement band the window's, as the trees' ``candidate_features`` reads them. The raw
    rows of the homology votes and the nearest neighbours are handed back: their tokens
    carry the raw score of their own row.
    """
    matrix = window.rows.rows.matrix
    columns = [list(matrix.labels).index(s.label) for s in window.export.stack]
    keys = pair_keys(window.rows.proteins, window.rows.terms)
    raw = np.full((keys.size, len(columns)), np.nan)
    kinds = window.export.kinds()
    kept: dict[str, RawRows] = {}
    for j, sub in enumerate(window.export.stack):
        rows = raw_rows(session, window.frame, window.raw_inputs[sub.label])
        raw[:, j] = rows.at(keys)
        if kinds[sub.label] in DONOR_KINDS:
            kept[sub.label] = rows
    accessions = window.accessions
    index = {band: at for at, band in enumerate(BANDS)}
    bands = window.frame.reader.placement_bands([str(a) for a in accessions])
    scores = CandidateScores(
        accessions=accessions,
        go_ids=window.go_ids,
        placement_band=np.array([index.get(b, -1) for b in bands], dtype=np.int64),
        calibrated=np.asarray(matrix.scores, dtype=np.float64)[:, columns],
        proposed=np.asarray(matrix.proposed, dtype=bool)[:, columns],
        raw=raw,
    )
    return scores, kept


def protein_slices(accessions: np.ndarray, size: int) -> Iterator[tuple[list[str], slice]]:
    """The candidates in slices of ``size`` whole proteins (they are ordered by protein)."""
    if accessions.size == 0:
        return
    starts = np.flatnonzero(np.r_[True, accessions[1:] != accessions[:-1]])
    ends = np.r_[starts[1:], accessions.size]
    for at in range(0, starts.size, size):
        chosen = starts[at : at + size]
        last = at + chosen.size - 1
        yield [str(accessions[s]) for s in chosen], slice(int(chosen[0]), int(ends[last]))


def write_candidates(state: WindowState) -> pd.DataFrame:
    """The candidates file and its frame: keys, the protein's t0 category, its placement band."""
    window = state.window
    aspects, accessions = window.aspects, window.accessions
    t0 = window.side.t0
    categories = {
        key: t0.category(key[0], key[1]).code
        for key in set(zip(accessions.tolist(), aspects.tolist(), strict=True))
    }
    frame = pd.DataFrame(
        {
            "candidate": np.arange(accessions.size, dtype=np.int64),
            "window": state.window_id,
            "accession": accessions,
            "aspect": aspects,
            "go_id": window.go_ids,
            "t0_category": [categories[k] for k in zip(accessions, aspects, strict=True)],
            "placement_band": np.asarray(BANDS, dtype=object)[state.scores.placement_band],
        }
    )
    state.files.write_frame(CANDIDATES, frame, CANDIDATE_SCHEMA)
    return frame


def write_scores(state: WindowState) -> None:
    """Each sub-source's scores on the candidates it proposes or holds a raw row at."""
    scores = state.scores
    for j, sub in enumerate(state.window.export.stack):
        held = np.flatnonzero(scores.proposed[:, j] | np.isfinite(scores.raw[:, j]))
        calibrated = np.where(scores.proposed[held, j], scores.calibrated[held, j], np.nan)
        frame = pd.DataFrame(
            {
                "candidate": held.astype(np.int64),
                "sub_source": sub.label,
                "calibrated": calibrated,
                "raw": scores.raw[held, j],
            }
        )
        state.files.write_frame(SUB_SOURCE_SCORES, frame, SCORE_SCHEMA)


def token_strata(state: WindowState, frame: pd.DataFrame) -> pd.Series:
    """Each row's stratum: its protein's t0 category in its aspect (None outside the read)."""
    known = state.window.side.t0.categories
    categories = []
    for key in zip(frame["accession"], frame["aspect"], strict=True):
        found = known.get(key)
        categories.append(None if found is None else found.code)
    return strata(pd.Series(categories, index=frame.index, dtype=object), frame["aspect"])


def tally_tokens(state: WindowState, kind: str, frame: pd.DataFrame) -> None:
    """Count a piece of a token file into its kind's parity table."""
    fields = TOKEN_FIELDS[kind]
    if kind not in state.tallies:
        state.tallies[kind] = Tally(kind, "token", fields)
    counted = frame[[c for c in fields if c in frame]].copy()
    counted["stratum"] = token_strata(state, frame)
    state.tallies[kind].add(counted)


def mark_reached(state: WindowState, kind: str, frame: pd.DataFrame, rows: slice) -> None:
    """Mark the candidates of ``rows`` the tokens of ``frame`` reach through the closure."""
    if kind not in state.reached:
        state.reached[kind] = np.zeros(state.scores.accessions.size, dtype=bool)
    if frame.empty:
        return
    keys = reached(
        state.closure,
        codes_of(frame["accession"].to_numpy(dtype=object), state.proteins),
        frame["go_id"].to_numpy(dtype=object),
    )
    candidates = pair_keys(
        codes_of(state.scores.accessions[rows], state.proteins),
        state.closure.code(state.scores.go_ids[rows]),
    )
    state.reached[kind][rows] |= np.isin(candidates, keys)


def unclassified(name: str, frame: pd.DataFrame) -> int:
    """The tokens of a photo row whose key the photo's channel table does not list.

    A donor token without a code stands for no row (its donor holds none at the term), and
    a homology token's channel is its vote's, so neither counts.
    """
    if "evidence_code" in frame:
        return int((frame["evidence_code"].notna() & frame["evidence_channel"].isna()).sum())
    if name == OWN_TOKENS:
        return int(frame["evidence_channel"].isna().sum())
    return 0


def write_tokens(
    state: WindowState, name: str, frame: pd.DataFrame, schema: pa.Schema
) -> pd.DataFrame:
    """A piece of a token file: numbered, written, counted; returns it with its token ids.

    The manifest counts, per file, the tokens behind the score and those of a row the
    photo's channel table does not classify (:func:`unclassified`).
    """
    frame = frame.reset_index(drop=True)
    frame["token"] = state.files.tokens(name, len(frame))
    frame["window"] = state.window_id
    state.files.write_frame(name, frame, schema)
    state.count(f"{name}:behind_the_score", int(frame["behind_the_score"].astype(bool).sum()))
    state.count(f"{name}:rows_without_a_channel", unclassified(name, frame))
    tally_tokens(state, name.removesuffix(".parquet"), frame)
    return frame


__all__ = [
    "ROWS_PER_PIECE",
    "Files",
    "WindowState",
    "aspect_reader",
    "candidate_scores",
    "mark_reached",
    "protein_slices",
    "tally_tokens",
    "token_strata",
    "unclassified",
    "write_candidates",
    "write_scores",
    "write_tokens",
]
