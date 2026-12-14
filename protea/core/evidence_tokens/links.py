"""How a token reaches a candidate: through the closure the restored source scores carry.

A token is linked to a candidate (protein, GO term) of its own protein when the candidate's
term is the token's term or one of its ancestors under the window's ancestry
(:class:`~protea.core.hierarchy_restoration.Ancestry`, the evaluator's, which the restoration
of every source score reads): an alternative id is read through its primary terms, and a
term the ancestry does not hold reaches nothing, as the restoration leaves it. So the
candidates one sub-source's tokens reach are the rows its restored scores hold, and every
pair is computed here as codes, without a Python object per pair.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

import numpy as np

from protea.core.hierarchy_restoration import Ancestry


def codes_of(values: Sequence[str] | np.ndarray, vocabulary: dict[str, int]) -> np.ndarray:
    """Each value's code in ``vocabulary``, coded now when new, as int64."""
    out = np.empty(len(values), dtype=np.int64)
    for at, value in enumerate(values):
        found = vocabulary.get(value)
        if found is None:
            found = vocabulary[value] = len(vocabulary)
        out[at] = found
    return out


def pair_keys(proteins: np.ndarray, terms: np.ndarray) -> np.ndarray:
    """``(protein code << 32) | term code``: one int64 per (protein, term)."""
    return (np.asarray(proteins, dtype=np.int64) << 32) | np.asarray(terms, dtype=np.int64)


@dataclass(frozen=True)
class Closure:
    """Each term's ancestors (itself included) as codes into :attr:`terms`, in CSR form.

    ``terms`` maps a GO id to its code; ``indptr`` and ``indices`` give, for the term of
    code ``c``, the codes ``indices[indptr[c]:indptr[c + 1]]`` of its ancestors. A term
    the ancestry does not hold has none, not even itself.
    """

    terms: dict[str, int]
    indptr: np.ndarray
    indices: np.ndarray

    @classmethod
    def of(cls, ancestry: Ancestry, go_ids: Iterable[str]) -> Closure:
        """The closure of ``go_ids`` under ``ancestry``, their ancestors coded as they appear."""
        where = ancestry.index()
        vocabulary: dict[str, int] = {}
        asked = list(dict.fromkeys(go_ids))
        codes_of(asked, vocabulary)
        spans: list[np.ndarray] = []
        for go_id in asked:
            found: set[str] = set()
            for primary in ancestry.primaries_of(go_id, where):
                found.update(ancestry.terms[int(j)] for j in ancestry.ancestors[where[primary]])
            spans.append(codes_of(sorted(found), vocabulary))
        lengths = np.fromiter((s.size for s in spans), dtype=np.int64, count=len(spans))
        indptr = np.zeros(len(spans) + 1, dtype=np.int64)
        np.cumsum(lengths, out=indptr[1:])
        indices = np.concatenate(spans) if spans else np.zeros(0, dtype=np.int64)
        return cls(vocabulary, indptr, indices)

    def code(self, go_ids: Sequence[str] | np.ndarray) -> np.ndarray:
        """Each GO id's code, -1 for one the closure was not built over."""
        return np.fromiter((self.terms.get(g, -1) for g in go_ids), np.int64, count=len(go_ids))

    def expand(self, rows: np.ndarray, terms: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        """Each row repeated once per ancestor of its term: ``(row, ancestor code)`` pairs.

        ``terms`` are codes; a row whose term the closure was not built over (-1) or
        whose term has no ancestor in the ancestry gives no pair.
        """
        terms = np.asarray(terms, dtype=np.int64)
        known = terms >= 0
        rows, terms = np.asarray(rows, dtype=np.int64)[known], terms[known]
        known_terms = self.indptr.size - 1
        terms = np.where(terms < known_terms, terms, known_terms)
        indptr = np.r_[self.indptr, self.indptr[-1]]
        starts, ends = indptr[terms], indptr[terms + 1]
        counts = ends - starts
        owner = np.repeat(rows, counts)
        offsets = np.repeat(starts - np.r_[0, np.cumsum(counts)[:-1]], counts)
        return owner, self.indices[offsets + np.arange(owner.size, dtype=np.int64)]


def reached(
    closure: Closure, proteins: np.ndarray, terms: Sequence[str] | np.ndarray
) -> np.ndarray:
    """The sorted, distinct (protein, term) keys a set of tokens reaches through the closure.

    ``proteins`` are codes; ``terms`` the tokens' GO ids. The keys are
    :func:`pair_keys` of the protein code and the ancestor's code in ``closure``.
    """
    rows, ancestors = closure.expand(np.arange(len(terms)), closure.code(terms))
    return np.unique(pair_keys(np.asarray(proteins, dtype=np.int64)[rows], ancestors))


def links(
    closure: Closure,
    candidates: tuple[np.ndarray, Sequence[str] | np.ndarray],
    tokens: tuple[np.ndarray, Sequence[str] | np.ndarray],
) -> tuple[np.ndarray, np.ndarray]:
    """Every (candidate, token) pair where the candidate's term is the token's or an ancestor's.

    ``candidates`` and ``tokens`` are each ``(protein codes, GO ids)``, the protein codes
    from one vocabulary. Returns the candidate and token indices of the pairs, ordered by
    candidate, then token.
    """
    candidate_keys = pair_keys(candidates[0], closure.code(candidates[1]))
    order = np.argsort(candidate_keys, kind="stable")
    sorted_keys = candidate_keys[order]
    token_rows, ancestors = closure.expand(np.arange(len(tokens[1])), closure.code(tokens[1]))
    wanted = pair_keys(np.asarray(tokens[0], dtype=np.int64)[token_rows], ancestors)
    at = np.searchsorted(sorted_keys, wanted)
    at = np.minimum(at, max(sorted_keys.size - 1, 0))
    hit = sorted_keys.size > 0
    found = (sorted_keys[at] == wanted) if hit else np.zeros(wanted.size, dtype=bool)
    candidate, token = order[at[found]] if hit else at[found], token_rows[found]
    ranked = np.lexsort((token, candidate))
    return candidate[ranked], token[ranked]


__all__ = ["Closure", "codes_of", "links", "pair_keys", "reached"]
