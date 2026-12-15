"""The files of a protein facts store: their names, their schemas and the builder.

The store's format, its content files and the entry point and job whose files the manifest
records (invariant 28) are declared here, once, for the builder, the readers and the
instance views (:mod:`protea.core.protein_facts.store`, :mod:`.read`, :mod:`.view`).

``pyarrow`` and the standard library.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Final

import pyarrow as pa

from protea.core.protein_facts.sources import FactsSnapshot, UniProtRelease

#: The entry point whose import closure is the builder, and the job that runs it.
BUILDER_ENTRY_POINT: Final[str] = "protea.core.protein_facts.build"
BUILDER_JOB: Final[str] = "deploy/cluster/protein_facts.sh"
#: The store's format.
FORMAT: Final[int] = 1
#: The content files, each recorded in the manifest with its sha256.
FACTS: Final[str] = "protein_facts.parquet"
SEEN: Final[str] = "facts_seen_through_gaf.parquet"
RELEASES: Final[str] = "uniprot_releases.parquet"
SNAPSHOTS: Final[str] = "snapshots.parquet"
CONTENT_FILES: Final[tuple[str, ...]] = (FACTS, SEEN, RELEASES, SNAPSHOTS)

#: Both facts files: a fact and its presence words (UniProt axis in ``protein_facts``,
#: snapshot axis in ``facts_seen_through_gaf``).
FACTS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("accession", pa.string()),
        ("family", pa.uint8()),
        ("value", pa.string()),
        ("presence_low", pa.uint64()),
        ("presence_high", pa.uint64()),
    ]
)
RELEASES_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("ordinal", pa.uint8()),
        ("release", pa.string()),
        ("published", pa.date32()),
        ("archive_sha256", pa.string()),
        ("flat_file_read", pa.bool_()),
        ("flat_file_sha256", pa.string()),
        ("facts_sha256", pa.string()),
        ("entries", pa.int64()),
        ("facts", pa.int64()),
    ]
)
SNAPSHOTS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("ordinal", pa.uint8()),
        ("release", pa.int32()),
        ("goa_date", pa.date32()),
        ("kind", pa.string()),
        ("member_kind", pa.string()),
        ("photo_manifest_sha256", pa.string()),
        ("uniprot_release", pa.string()),
        ("uniprot_ordinal", pa.uint8()),
        ("uniprot_gap_days", pa.int32()),
        ("same_day_pairing", pa.bool_()),
        ("gaf_date_generated", pa.string()),
        ("members", pa.int64()),
        ("swiss_prot_members", pa.int64()),
        ("outside_swiss_prot", pa.int64()),
        ("seen_through_gaf", pa.int64()),
        ("masked", pa.int64()),
    ]
)


def releases_table(releases: Sequence[UniProtRelease]) -> pa.Table:
    """``uniprot_releases.parquet``: one row per paired release, in ordinal order."""
    rows = [
        {
            "ordinal": r.ordinal,
            "release": r.release,
            "published": r.published,
            "archive_sha256": r.archive_sha256,
            "flat_file_read": r.flat_file_read,
            "flat_file_sha256": r.flat_file_sha256,
            "facts_sha256": r.facts_sha256,
            "entries": r.entries,
            "facts": sum(count for _, count in r.pass_facts),
        }
        for r in releases
    ]
    return pa.Table.from_pylist(rows, schema=RELEASES_SCHEMA)


def snapshots_table(
    snapshots: Sequence[FactsSnapshot], records: Sequence[dict[str, Any]]
) -> pa.Table:
    """``snapshots.parquet``: one row per snapshot, in ordinal order, with its member counts."""
    rows = [
        {
            "ordinal": s.ordinal,
            "release": s.release,
            "goa_date": s.goa_date,
            "kind": s.role,
            "member_kind": s.member_kind,
            "photo_manifest_sha256": s.photo_manifest_sha256,
            "uniprot_release": s.uniprot_release,
            "uniprot_ordinal": s.uniprot_ordinal,
            "uniprot_gap_days": s.uniprot_gap_days,
            "same_day_pairing": s.same_day_pairing,
            "gaf_date_generated": s.gaf_date_generated,
            "members": record["members"],
            "swiss_prot_members": record["swiss_prot_members"],
            "outside_swiss_prot": record["outside_swiss_prot"],
            "seen_through_gaf": record["seen_through_gaf"],
            "masked": record["masked"],
        }
        for s, record in zip(snapshots, records, strict=True)
    ]
    return pa.Table.from_pylist(rows, schema=SNAPSHOTS_SCHEMA)


__all__ = [
    "BUILDER_ENTRY_POINT",
    "BUILDER_JOB",
    "CONTENT_FILES",
    "FACTS",
    "FACTS_SCHEMA",
    "FORMAT",
    "RELEASES",
    "RELEASES_SCHEMA",
    "SEEN",
    "SNAPSHOTS",
    "SNAPSHOTS_SCHEMA",
    "releases_table",
    "snapshots_table",
]
