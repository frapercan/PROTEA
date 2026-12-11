"""The own non-experimental summary (extra ``own_nonexperimental_summary``), per candidate.

The laboratory's eighteen columns of the protein's own non-experimental state, recast by
evidence channel: for every channel but ``truth`` (the experimental rows are the known
state, an extra of their own), whether the protein holds a row of the channel at the
candidate's term, at a descendant of it or at an ancestor of it, and how many distinct terms
of the channel it holds in the candidate's aspect; then whether a ``NOT`` row of the protein
denies the candidate (a ``NOT`` term denies itself and every term under it) and whether the
protein holds any non-experimental row in the aspect. Every channel is read, the signature
and no-data channels included: evidence channels are a signal, never a filter.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pyarrow as pa

from protea.core.cut_photo.channels import CHANNELS
from protea.core.evidence_tokens.links import Closure, codes_of, pair_keys

#: The channels the summary reads: every channel but the experimental one.
SUMMARY_CHANNELS: tuple[str, ...] = tuple(c for c in CHANNELS if c != "truth")

#: What the summary says of each channel, as column suffixes.
_PER_CHANNEL: tuple[str, ...] = ("term", "descendant", "ancestor", "terms_in_aspect")

OWN_SUMMARY_SCHEMA = pa.schema(
    [
        ("candidate", pa.int64()),
        *(
            (f"{channel}_{what}", pa.int32() if what == "terms_in_aspect" else pa.bool_())
            for channel in SUMMARY_CHANNELS
            for what in _PER_CHANNEL
        ),
        ("negated", pa.bool_()),
        ("any_own", pa.bool_()),
    ]
)


def _strict(closure: Closure, proteins: np.ndarray, terms: np.ndarray) -> np.ndarray:
    """The (protein, term) keys strictly above the given rows' terms."""
    rows, ancestors = closure.expand(np.arange(terms.size), terms)
    keep = ancestors != terms[rows]
    return np.unique(pair_keys(proteins[rows[keep]], ancestors[keep]))


def _any_above(
    closure: Closure, candidates: tuple[np.ndarray, np.ndarray], keys: np.ndarray, strict: bool
) -> np.ndarray:
    """Whether each candidate has an ancestor (strictly, or itself included) among ``keys``."""
    proteins, terms = candidates
    rows, ancestors = closure.expand(np.arange(terms.size), terms)
    if strict:
        keep = ancestors != terms[rows]
        rows, ancestors = rows[keep], ancestors[keep]
    hit = np.isin(pair_keys(proteins[rows], ancestors), keys)
    out = np.zeros(terms.size, dtype=bool)
    np.logical_or.at(out, rows[hit], True)
    return out


def own_summary(candidates: pd.DataFrame, rows: pd.DataFrame, closure: Closure) -> pd.DataFrame:
    """The summary of each candidate, in the candidates' order.

    ``candidates`` holds ``candidate``, ``accession``, ``aspect`` and ``go_id``; ``rows``
    the proteins' own t0 rows: ``accession``, ``aspect``, ``go_id``, ``evidence_channel``
    and ``negated``.
    """
    proteins: dict[str, int] = {}
    candidate_proteins = codes_of(candidates["accession"].to_numpy(dtype=object), proteins)
    candidate_terms = closure.code(candidates["go_id"].to_numpy(dtype=object))
    # A term the closure does not hold matches nothing: its key is one no row can have.
    candidate_keys = np.where(
        candidate_terms >= 0, pair_keys(candidate_proteins, candidate_terms), -2
    )
    row_proteins = codes_of(rows["accession"].to_numpy(dtype=object), proteins)
    row_terms = closure.code(rows["go_id"].to_numpy(dtype=object))
    known = row_terms >= 0
    negated = rows["negated"].to_numpy(dtype=bool)
    channels = rows["evidence_channel"].to_numpy(dtype=object)
    out: dict[str, np.ndarray] = {"candidate": candidates["candidate"].to_numpy(np.int64)}
    pairs = candidates["accession"].astype(str) + "|" + candidates["aspect"].astype(str)
    for channel in SUMMARY_CHANNELS:
        mine = (~negated) & (channels == channel) & known
        keys = np.unique(pair_keys(row_proteins[mine], row_terms[mine]))
        out[f"{channel}_term"] = np.isin(candidate_keys, keys)
        out[f"{channel}_descendant"] = np.isin(
            candidate_keys, _strict(closure, row_proteins[mine], row_terms[mine])
        )
        out[f"{channel}_ancestor"] = _any_above(
            closure, (candidate_proteins, candidate_terms), keys, strict=True
        )
        held = rows.loc[mine, ["accession", "aspect", "go_id"]].drop_duplicates()
        counts = (held["accession"].astype(str) + "|" + held["aspect"].astype(str)).value_counts()
        out[f"{channel}_terms_in_aspect"] = pairs.map(counts).fillna(0).to_numpy(np.int32)
    denying = negated & known
    denied = np.unique(pair_keys(row_proteins[denying], row_terms[denying]))
    out["negated"] = _any_above(closure, (candidate_proteins, candidate_terms), denied, False)
    own = (~negated) & np.isin(channels, list(SUMMARY_CHANNELS))
    held_pairs = set(
        rows.loc[own, "accession"].astype(str) + "|" + rows.loc[own, "aspect"].astype(str)
    )
    out["any_own"] = pairs.isin(held_pairs).to_numpy(dtype=bool)
    return pd.DataFrame(out)


__all__ = ["OWN_SUMMARY_SCHEMA", "SUMMARY_CHANNELS", "own_summary"]
