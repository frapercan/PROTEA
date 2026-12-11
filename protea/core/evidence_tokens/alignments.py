"""Pair alignments (extra ``pair_alignments``): each protein against each of its neighbour donors.

The twelve values of :func:`protea.core.feature_engineering.compute_alignment` (a global
and a local alignment under BLOSUM62, gaps 10 and 1) for each (protein, donor) pair of the
neighbour tokens, keyed by the pair's sequences, and whether the pair was aligned (both
sequences known). They are computed here, or read from the cluster stage's file when the
export names one (:func:`from_file`): a parquet file of ``query_md5``, ``donor_md5`` and the
twelve columns, one row per pair of sequences.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa

#: The twelve values, in :func:`~protea.core.feature_engineering.compute_alignment`'s names.
ALIGNMENT_COLUMNS: tuple[str, ...] = (
    "identity_nw",
    "similarity_nw",
    "alignment_score_nw",
    "gaps_pct_nw",
    "alignment_length_nw",
    "length_query",
    "length_ref",
    "identity_sw",
    "similarity_sw",
    "alignment_score_sw",
    "gaps_pct_sw",
    "alignment_length_sw",
)

#: The columns that key a pair: the protein and the donor, and their sequences.
_PAIR_KEYS: tuple[str, ...] = ("accession", "donor", "query_md5", "donor_md5")

PAIR_ALIGNMENT_SCHEMA = pa.schema(
    [
        *((name, pa.string()) for name in _PAIR_KEYS),
        *((name, pa.float64()) for name in ALIGNMENT_COLUMNS),
        ("aligned", pa.bool_()),
    ]
)


class PairAlignmentsRefused(ValueError):
    """A pair-alignment file the export cannot read: the reason is the message."""


def _with(pairs: pd.DataFrame, values: pd.DataFrame) -> pd.DataFrame:
    """``pairs`` with the values of their sequence pair, NaN and not aligned where none."""
    joined = pairs[list(_PAIR_KEYS)].merge(
        values, on=["query_md5", "donor_md5"], how="left", sort=False, validate="many_to_one"
    )
    joined["aligned"] = joined[ALIGNMENT_COLUMNS[0]].notna().to_numpy(dtype=bool)
    for name in ALIGNMENT_COLUMNS:
        joined[name] = joined[name].astype(np.float64)
    return joined


def computed(
    pairs: pd.DataFrame,
    sequences: Mapping[str, str],
    align: Callable[[str, str], dict[str, Any]],
) -> pd.DataFrame:
    """Each pair of ``pairs`` aligned once per distinct pair of sequences with ``align``.

    ``pairs`` holds the four key columns; a pair whose sequences are not both in
    ``sequences`` is not aligned.
    """
    distinct = pairs[["query_md5", "donor_md5"]].drop_duplicates()
    found: list[dict[str, Any]] = []
    for query, donor in distinct.itertuples(index=False):
        if query in sequences and donor in sequences:
            values = align(sequences[query], sequences[donor])
            found.append({"query_md5": query, "donor_md5": donor, **values})
    values = pd.DataFrame(found, columns=["query_md5", "donor_md5", *ALIGNMENT_COLUMNS])
    return _with(pairs, values)


def from_file(pairs: pd.DataFrame, table: pa.Table) -> pd.DataFrame:
    """Each pair of ``pairs`` read from the cluster stage's file; refused if it lacks a column."""
    missing = [
        c for c in ("query_md5", "donor_md5", *ALIGNMENT_COLUMNS) if c not in table.schema.names
    ]
    if missing:
        raise PairAlignmentsRefused(f"the pair-alignment file has no column {missing}")
    values = table.select(["query_md5", "donor_md5", *ALIGNMENT_COLUMNS]).to_pandas()
    if values.duplicated(["query_md5", "donor_md5"]).any():
        raise PairAlignmentsRefused("the pair-alignment file holds a pair of sequences twice")
    return _with(pairs, values)


__all__ = [
    "ALIGNMENT_COLUMNS",
    "PAIR_ALIGNMENT_SCHEMA",
    "PairAlignmentsRefused",
    "computed",
    "from_file",
]
