"""Donor detail (extra ``donor_detail``): what each neighbour token's donor row says beyond its channel.

Per neighbour token (of ``neighbour_tokens.parquet``, or of ``retrieval_depth_donors.parquet``
or ``other_neighbour_donors.parquet`` when those extras are exported too, ``token_file``
naming which): the row's evidence code (the finest evidence class, beside the channel
every token carries), the decimal logarithm of one plus the size of its reference at the cut
(how many proteins of the window's t0 photo the row's reference annotates: a
high-throughput paper is large), and whether the donor shares the protein's taxon in the
photo (``cut_photo_member.taxon_id``). A token whose donor holds no row at its term has
neither code nor reference; one whose protein or donor has no taxon has no taxon flag.
"""

from __future__ import annotations

from collections.abc import Mapping

import numpy as np
import pandas as pd
import pyarrow as pa

DONOR_DETAIL_SCHEMA = pa.schema(
    [
        ("token_file", pa.string()),
        ("token", pa.int64()),
        ("evidence_code", pa.string()),
        ("log_reference_size", pa.float64()),
        ("shared_taxon", pa.bool_()),
    ]
)


def donor_detail(
    tokens: pd.DataFrame, reference_sizes: Mapping[str, int], taxa: Mapping[str, int | None]
) -> pd.DataFrame:
    """The detail of each token of ``tokens`` (``token_file``, ``token``, ``accession``,
    ``donor``, ``evidence_code``, ``db_reference``), in its order."""
    references = tokens["db_reference"].to_numpy(dtype=object)
    sizes = np.fromiter(
        (np.nan if r is None or r != r else float(reference_sizes.get(r, 0)) for r in references),
        np.float64,
        count=references.size,
    )
    queries = tokens["accession"].to_numpy(dtype=object)
    donors = tokens["donor"].to_numpy(dtype=object)
    shared = [
        None if taxa.get(q) is None or taxa.get(d) is None else taxa.get(q) == taxa.get(d)
        for q, d in zip(queries, donors, strict=True)
    ]
    codes = tokens["evidence_code"].astype(object)
    return pd.DataFrame(
        {
            "token_file": tokens["token_file"].to_numpy(dtype=object),
            "token": tokens["token"].to_numpy(np.int64),
            "evidence_code": codes.where(codes.notna(), None),
            "log_reference_size": np.log10(1.0 + sizes),
            "shared_taxon": pd.array(shared, dtype="boolean"),
        }
    )


__all__ = ["DONOR_DETAIL_SCHEMA", "donor_detail"]
