"""Hierarchy restoration, without the database: each term's ancestors take the maximum of it.

The pure core of :mod:`protea.core.operating_point.hierarchy`, which reads the
evaluator's ancestors from a window's ontology file and counts what a restoration
moved: per protein, every ancestor ``a`` of a predicted term ``t`` takes
``max(s(a), s(t))``, and an ancestor without a score is added. It lives apart so that
the method runtime image, which holds no module that needs a database, restores a
method's scores with the same function the platform's fits and applies call (the
own-annotation ranker's predict path, :mod:`protea.core.own_annotation_ranker.apply`).

Pure: numpy and pyarrow.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc


@dataclass(frozen=True)
class Ancestry:
    """Each term's ancestors under one ontology file, as the evaluator's parser reads them.

    ``terms`` is the vocabulary (every live term of every namespace) and
    ``ancestors[i]`` the indices of term ``i``'s ancestors, itself included.
    ``primaries`` maps an alternative id to the primary terms it stands for.
    """

    terms: tuple[str, ...]
    ancestors: tuple[np.ndarray, ...]
    primaries: Mapping[str, tuple[str, ...]]

    def index(self) -> dict[str, int]:
        """Each term's position in :attr:`terms`."""
        return {term: i for i, term in enumerate(self.terms)}

    def ancestors_of(self, go_id: str) -> frozenset[str]:
        """``go_id``'s ancestors, itself included, through its primaries for an alternative id."""
        where = self.index()
        found: set[str] = set()
        for primary in self.primaries_of(go_id, where):
            found.update(self.terms[int(j)] for j in self.ancestors[where[primary]])
        return frozenset(found)

    def primaries_of(self, go_id: str, where: Mapping[str, int]) -> tuple[str, ...]:
        """The terms ``go_id`` is read as: itself, its primaries for an alternative id, or none."""
        if go_id in where:
            return (go_id,)
        return tuple(p for p in self.primaries.get(go_id, ()) if p in where)


@dataclass(frozen=True)
class _TermPlan:
    """Per distinct term of a table: the ancestor indices its rows raise, flattened."""

    known: np.ndarray
    indptr: np.ndarray
    indices: np.ndarray


def _plan(unique_terms: list[str], ancestry: Ancestry) -> _TermPlan:
    """For each distinct term, the union of its primaries' ancestors; unknown terms raise none."""
    where = ancestry.index()
    spans: list[np.ndarray] = []
    known = np.zeros(len(unique_terms), dtype=bool)
    for position, term in enumerate(unique_terms):
        primaries = ancestry.primaries_of(term, where)
        if not primaries:
            spans.append(np.zeros(0, dtype=np.int64))
            continue
        known[position] = True
        joined = np.concatenate([ancestry.ancestors[where[p]] for p in primaries])
        spans.append(np.unique(joined))
    lengths = np.fromiter((s.size for s in spans), dtype=np.int64, count=len(spans))
    indptr = np.zeros(len(spans) + 1, dtype=np.int64)
    np.cumsum(lengths, out=indptr[1:])
    indices = np.concatenate(spans) if spans else np.zeros(0, dtype=np.int64)
    return _TermPlan(known, indptr, indices)


def _expanded(
    rows: np.ndarray, codes: np.ndarray, plan: _TermPlan
) -> tuple[np.ndarray, np.ndarray]:
    """``(row, ancestor)`` for every ancestor each row raises, in row order."""
    starts = plan.indptr[codes[rows]]
    lengths = plan.indptr[codes[rows] + 1] - starts
    total = int(lengths.sum())
    owner = np.repeat(rows, lengths)
    first = np.repeat(starts - np.concatenate(([0], np.cumsum(lengths)[:-1])), lengths)
    return owner, plan.indices[first + np.arange(total, dtype=np.int64)]


def restore(scores: pa.Table, ancestry: Ancestry) -> pa.Table:
    """``scores`` (``protein_accession``, ``go_id``, float ``score``) made hierarchy-consistent.

    Per protein, every ancestor of a predicted term (its primaries' for an
    alternative id) takes the maximum of its own score and the term's, and an
    ancestor without a score is added under its primary id; an alternative id's
    row becomes its primaries' rows. A term the ancestry does not hold is kept
    as it is. The result is ordered by protein and term.
    """
    proteins = pc.dictionary_encode(scores["protein_accession"]).combine_chunks()
    terms = pc.dictionary_encode(scores["go_id"]).combine_chunks()
    values = np.asarray(scores["score"].to_numpy(zero_copy_only=False), dtype=np.float64)
    protein_codes = np.asarray(proteins.indices.to_numpy(zero_copy_only=False), dtype=np.int64)
    term_codes = np.asarray(terms.indices.to_numpy(zero_copy_only=False), dtype=np.int64)
    unique_terms = [str(t) for t in terms.dictionary.to_pylist()]
    plan = _plan(unique_terms, ancestry)
    known_rows = np.flatnonzero(plan.known[term_codes])
    kept_rows = np.flatnonzero(~plan.known[term_codes])
    owner, ancestor = _expanded(known_rows, term_codes, plan)
    width = np.int64(max(len(ancestry.terms), 1))
    keys = protein_codes[owner] * width + ancestor
    order = np.argsort(keys, kind="stable")
    keys, raised_values = keys[order], values[owner][order]
    starts = np.flatnonzero(np.r_[True, keys[1:] != keys[:-1]]) if keys.size else np.zeros(0, int)
    best = np.maximum.reduceat(raised_values, starts) if keys.size else np.zeros(0)
    out_proteins = proteins.dictionary.take(pa.array(keys[starts] // width))
    out_terms = [ancestry.terms[int(t)] for t in keys[starts] % width]
    restored = pa.table(
        {
            "protein_accession": pa.concat_arrays(
                [out_proteins, scores["protein_accession"].combine_chunks().take(kept_rows)]
            ),
            "go_id": pa.concat_arrays(
                [pa.array(out_terms, pa.string()), scores["go_id"].combine_chunks().take(kept_rows)]
            ),
            "score": pa.array(np.concatenate([best, values[kept_rows]]), pa.float64()),
        }
    )
    return restored.sort_by([("protein_accession", "ascending"), ("go_id", "ascending")])


__all__ = ["Ancestry", "restore"]
