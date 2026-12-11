"""The tokens themselves: the records of a batch of targets as rows of the token files.

Pure: the export reads the records (:mod:`protea.core.operations._evidence_token_reads`) and
hands them here as frames, and these functions shape them into the files' rows.

- :func:`neighbour_tokens`: a neighbour set's ledger entries (each a donor behind a row)
  joined to the donor's t0 rows at the row's term, one token per donor row, of every
  evidence channel; an entry whose donor holds no such row gives one token without a
  channel, since it is still a donor the retrieval wrote. The export splits them: the
  closest donor of each row (the one the trees' donor columns read) in the class
  ``same_as_trees``, every other donor of the ledger in ``extra:retrieval_depth_donors``.
- :func:`homology_tokens`: each evidence row of a homology vote, its best voter.
- :func:`own_tokens`: each (protein, term, channel) of the protein's own t0 rows, ``NOT`` rows
  left to the own summary, which reads them as negations.

``behind_the_score`` is true on the rows the sub-source's score was computed from: a donor
row its retrieval's donor policy admits, an own row of a channel its own sub-sources read,
every evidence row of a homology vote. The other rows are kept, with their channel: evidence
codes are a signal, never a filter. :func:`channel_or_none` reads a row's channel with the
declared partition of :mod:`protea.core.cut_photo.channels`.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa

from protea.core.cut_photo.channels import UnknownEvidence, channel_of
from protea.core.cut_photo.formats import reference_class
from protea.core.evidence_tokens.links import Closure
from protea.core.row_alignment import RowAlignmentError

#: The columns every token file starts with.
_KEYS: tuple[tuple[str, pa.DataType], ...] = (
    ("token", pa.int64()),
    ("window", pa.string()),
    ("accession", pa.string()),
    ("aspect", pa.string()),
    ("go_id", pa.string()),
)

NEIGHBOUR_SCHEMA = pa.schema(
    [
        *_KEYS,
        ("sub_source", pa.string()),
        ("donor", pa.string()),
        ("rank", pa.int32()),
        ("sequence_rank", pa.int32()),
        ("distance", pa.float64()),
        ("evidence_channel", pa.string()),
        ("route", pa.string()),
        ("identity_band", pa.string()),
        ("raw_score", pa.float64()),
        ("behind_the_score", pa.bool_()),
    ]
)

HOMOLOGY_SCHEMA = pa.schema(
    [
        *_KEYS,
        ("sub_source", pa.string()),
        ("donor", pa.string()),
        ("hit_md5", pa.string()),
        ("identity_local", pa.float64()),
        ("identity_global", pa.float64()),
        ("bits", pa.float64()),
        ("evalue", pa.float64()),
        ("twin", pa.bool_()),
        ("total_weight", pa.float64()),
        ("hits_carrying", pa.float64()),
        ("evidence_channel", pa.string()),
        ("route", pa.string()),
        ("identity_band", pa.string()),
        ("raw_score", pa.float64()),
        ("behind_the_score", pa.bool_()),
    ]
)

OWN_SCHEMA = pa.schema(
    [*_KEYS, ("evidence_channel", pa.string()), ("behind_the_score", pa.bool_())]
)

#: The candidate rows, keyed by ``candidate``, which the other per-candidate files name.
CANDIDATE_SCHEMA = pa.schema(
    [
        ("candidate", pa.int64()),
        ("window", pa.string()),
        ("accession", pa.string()),
        ("aspect", pa.string()),
        ("go_id", pa.string()),
        ("t0_category", pa.string()),
        ("placement_band", pa.string()),
    ]
)

#: One row per (candidate, sub-source) the sub-source proposes or holds a raw row at.
SCORE_SCHEMA = pa.schema(
    [
        ("candidate", pa.int64()),
        ("sub_source", pa.string()),
        ("calibrated", pa.float64()),
        ("raw", pa.float64()),
    ]
)

#: The closed t0 experimental state's most specific terms, per (protein, aspect).
KNOWN_TERMS_SCHEMA = pa.schema(
    [
        ("window", pa.string()),
        ("accession", pa.string()),
        ("aspect", pa.string()),
        ("go_id", pa.string()),
    ]
)


#: The world model's probability of each candidate, its presence and its rank in the
#: candidate's (protein, aspect) among the world model's rows (extra ``world_source``).
WORLD_SOURCE_SCHEMA = pa.schema(
    [
        ("candidate", pa.int64()),
        ("probability", pa.float64()),
        ("present", pa.bool_()),
        ("rank", pa.float64()),
    ]
)


def channel_or_none(
    code: str, reference: str | None, with_from: str | None, reviewed: bool
) -> str | None:
    """A t0 row's evidence channel, or None for a key the declared partition does not list."""
    try:
        return channel_of(code, reference_class(reference or "", with_from or ""), reviewed)
    except UnknownEvidence:
        return None


def policy_admits(rows: pd.DataFrame, policy: Mapping[str, Any] | None) -> np.ndarray:
    """Whether a set's donor policy admits each donor row, as the set's retrieval admitted it.

    The restrictions a policy places on a row (``_donor_admission.admit_rows``): its
    evidence codes (an empty list admits every one), its excluded reference prefixes (a
    row without a reference stays) and its evidence channels. ``rows`` holds
    ``evidence_code``, ``db_reference`` and ``evidence_channel``; a row without a code
    (an entry its donor holds no row for) is admitted, being one the set read.
    """
    size = len(rows)
    codes = rows["evidence_code"].to_numpy(dtype=object)
    admitted = np.ones(size, dtype=bool)
    if not policy:
        return admitted
    missing = np.fromiter((c is None or c != c for c in codes), bool, count=size)
    listed = set(policy.get("evidence_codes") or ())
    if listed:
        admitted &= np.fromiter((c in listed for c in codes), bool, count=size)
    references = rows["db_reference"].to_numpy(dtype=object)
    for prefix in policy.get("exclude_reference_prefixes") or ():
        admitted &= np.fromiter(
            (not isinstance(r, str) or not r.startswith(prefix) for r in references),
            bool,
            count=size,
        )
    channels = set(policy.get("evidence_channels") or ())
    if channels:
        found = rows["evidence_channel"].to_numpy(dtype=object)
        admitted &= np.fromiter((c in channels for c in found), bool, count=size)
    return admitted | missing


def neighbour_tokens(
    entries: pd.DataFrame, rows: pd.DataFrame, policy: Mapping[str, Any] | None
) -> pd.DataFrame:
    """Each ledger entry joined to its donor's t0 rows at the entry's term.

    ``entries`` holds ``accession``, ``go_id``, ``donor``, ``rank``, ``sequence_rank``,
    ``distance``, ``route``, ``identity_band``, ``raw_score`` and ``sub_source``; ``rows`` the donors' non-``NOT`` t0 rows: ``donor``, ``go_id``,
    ``evidence_code``, ``db_reference`` and ``evidence_channel``. Every donor row gives a
    token, in the entries' order; an entry its donor holds no row for gives one token whose
    channel and code are missing. ``policy`` is the donor policy of the set whose ledger
    the entries are (None: it admitted every row).

    The join repeats its keys on both sides by design: a (donor, term) serves every query
    whose ledger names the donor, and a donor holds several rows at a term. An entry is
    unique per (query, term, donor), checked here, so the one fan-out is over the donor's
    rows, one token each.
    """
    if entries.duplicated(["accession", "go_id", "donor"]).any():
        raise RowAlignmentError("a ledger entry is listed twice for one (query, term, donor)")
    joined = entries.reset_index(drop=True).merge(
        rows[["donor", "go_id", "evidence_code", "db_reference", "evidence_channel"]],
        on=["donor", "go_id"],
        how="left",
        sort=False,
        validate="many_to_many",
    )
    joined["evidence_channel"] = (
        joined["evidence_channel"].astype(object).where(joined["evidence_channel"].notna(), None)
    )
    joined["behind_the_score"] = policy_admits(joined, policy)
    return joined


def homology_tokens(evidence: pd.DataFrame, channel: str | None) -> pd.DataFrame:
    """A homology vote's evidence rows as tokens, every one of the set's channel.

    A set that reads several channels records no channel per row, so its tokens carry
    none (``channel`` None); every row is one the set read.
    """
    out = evidence.reset_index(drop=True).copy()
    out["evidence_channel"] = channel
    out["behind_the_score"] = True
    return out


def own_tokens(rows: pd.DataFrame, admitted: Collection[str]) -> pd.DataFrame:
    """The protein's own t0 rows as tokens: one per (protein, term, channel), ``NOT`` left out.

    ``rows`` holds ``accession``, ``go_id``, ``evidence_channel`` and ``negated``;
    ``admitted`` the channels the stack's own-annotation sub-sources read.
    """
    kept = rows.loc[~rows["negated"].astype(bool), ["accession", "go_id", "evidence_channel"]]
    kept = kept.drop_duplicates().sort_values(
        ["accession", "go_id", "evidence_channel"], na_position="last", kind="stable"
    )
    kept = kept.reset_index(drop=True)
    kept["evidence_channel"] = (
        kept["evidence_channel"].astype(object).where(kept["evidence_channel"].notna(), None)
    )
    allowed = set(admitted)
    kept["behind_the_score"] = [c in allowed for c in kept["evidence_channel"]]
    return kept


def known_leaves(
    state: Mapping[str, Mapping[str, Collection[str]]], closure: Closure
) -> list[tuple[str, str, str]]:
    """The most specific terms of each protein's closed t0 experimental state, by aspect.

    ``state`` is ``{protein: {aspect: closed terms}}`` (the window's t0 side); a term is
    kept when no other term of its protein and aspect has it as an ancestor. Sorted by
    protein, aspect and term.
    """
    out: list[tuple[str, str, str]] = []
    for protein in sorted(state):
        for aspect in sorted(state[protein]):
            terms = sorted(state[protein][aspect])
            if not terms:
                continue
            codes = closure.code(terms)
            rows, ancestors = closure.expand(np.arange(len(terms)), codes)
            strict = ancestors != codes[rows]
            covered = set(ancestors[strict].tolist())
            out.extend(
                (protein, aspect, t) for t, c in zip(terms, codes, strict=True) if c not in covered
            )
    return out


def table_of(frame: pd.DataFrame, schema: pa.Schema) -> pa.Table:
    """``frame``'s columns of ``schema``, in its order and types."""
    return pa.Table.from_pandas(frame[list(schema.names)], schema=schema, preserve_index=False)


__all__ = [
    "CANDIDATE_SCHEMA",
    "HOMOLOGY_SCHEMA",
    "KNOWN_TERMS_SCHEMA",
    "NEIGHBOUR_SCHEMA",
    "OWN_SCHEMA",
    "SCORE_SCHEMA",
    "WORLD_SOURCE_SCHEMA",
    "channel_or_none",
    "homology_tokens",
    "known_leaves",
    "neighbour_tokens",
    "own_tokens",
    "policy_admits",
    "table_of",
]
