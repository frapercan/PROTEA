"""The facts of members outside Swiss-Prot, seen through their own GAF rows (decision B6 (a)).

The paired archive is Swiss-Prot only, so a member outside it (a TrEMBL entry the GAF
annotates) has no flat-file entry. Its own rows at the snapshot still name the signatures,
rules, keywords, locations, EC numbers, pathways and reactions that an electronic mapping
read from it: the with/from column (``InterPro:IPR000001``, ``UniProtKB-KW:KW-0067``,
``EC:2.7.11.1``). Each with/from entry whose database
:data:`protea.core.protein_facts.families.WITH_FROM_FAMILIES` lists is a fact of the
member at that snapshot, and only at that snapshot: the store keeps them on the snapshot
axis, apart from the Swiss-Prot facts on the UniProt axis (addendum 5.4, invariant 43).

The rows are not filtered by evidence code: the code is a signal, never a filter, and
the databases decide what is a fact (in GOA these entries are written on electronic rows).
A member none of whose rows names one has no fact at that snapshot: it is masked, and the
store counts the masked members of every snapshot, the mask rate being a parity covariate
(invariant 24).

``pyarrow`` and the standard library.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.protein_facts.families import with_from_fact
from protea.core.protein_facts.release_table import RELEASE_FACTS_SCHEMA

#: Photo rows read at once.
ROWS_PER_BATCH: Final[int] = 2_000_000
#: What separates two entries of a with/from column: ``|`` (either) and ``,`` (both).
_WITH_FROM_SEPARATORS: Final[str] = r"[|,]"


@dataclass(frozen=True)
class Membership:
    """A snapshot's members, split by whether the paired release lists them in Swiss-Prot."""

    members: int
    swiss_prot: pa.Array
    outside: pa.Array


def membership(members_path: Path) -> Membership:
    """The photo's members: the Swiss-Prot ones (its ``superset`` flag) and the rest."""
    table = pq.read_table(members_path, columns=["accession", "superset"])
    in_swiss_prot = pc.fill_null(table.column("superset"), False)
    accessions = table.column("accession")
    return Membership(
        members=table.num_rows,
        swiss_prot=accessions.filter(in_swiss_prot).combine_chunks(),
        outside=accessions.filter(pc.invert(in_swiss_prot)).combine_chunks(),
    )


def _empty() -> pa.Table:
    return RELEASE_FACTS_SCHEMA.empty_table()


def facts_of_rows(rows: pa.Table, outside: pa.Array) -> pa.Table:
    """The distinct ``(accession, family, value)`` the rows of the members ``outside`` name."""
    rows = rows.filter(pc.is_in(rows.column("accession"), value_set=outside))
    rows = rows.filter(pc.fill_null(pc.not_equal(rows.column("with_from"), ""), False))
    if rows.num_rows == 0:
        return _empty()
    entries = pc.split_pattern_regex(
        rows.column("with_from").combine_chunks(), _WITH_FROM_SEPARATORS
    )
    flat = pc.list_flatten(entries)
    accession = pc.take(rows.column("accession").combine_chunks(), pc.list_parent_indices(entries))
    encoded = pc.dictionary_encode(flat)
    named = [with_from_fact(entry) for entry in encoded.dictionary.to_pylist()]
    families = pa.array([fact[0] if fact else 0 for fact in named], pa.uint8())
    values = pa.array([fact[1] if fact else "" for fact in named], pa.string())
    table = pa.table(
        {
            "accession": accession,
            "family": pc.take(families, encoded.indices),
            "value": pc.take(values, encoded.indices),
        }
    )
    table = table.filter(pc.not_equal(table.column("family"), 0))
    return table.group_by(["accession", "family", "value"]).aggregate([]).cast(RELEASE_FACTS_SCHEMA)


def candidate_rows(rows_path: Path, outside: pa.Array) -> Iterator[pa.Table]:
    """The accession of every photo row of a member ``outside`` Swiss-Prot, batch by batch.

    The store weighs its partitions by them before it reads any fact.
    """
    if len(outside) == 0:
        return
    parquet = pq.ParquetFile(rows_path)
    for batch in parquet.iter_batches(batch_size=ROWS_PER_BATCH, columns=["accession"]):
        accessions = batch.column(0)
        kept = pa.table({"accession": accessions.filter(pc.is_in(accessions, value_set=outside))})
        if kept.num_rows:
            yield kept


def iter_seen_facts(rows_path: Path, outside: pa.Array) -> Iterator[pa.Table]:
    """The facts the photo's rows name for the members ``outside`` Swiss-Prot, batch by batch.

    A fact named in two batches is given twice; the store counts each once per snapshot.
    """
    if len(outside) == 0:
        return
    parquet = pq.ParquetFile(rows_path)
    for batch in parquet.iter_batches(
        batch_size=ROWS_PER_BATCH, columns=["accession", "with_from"]
    ):
        found = facts_of_rows(pa.Table.from_batches([batch]), outside)
        if found.num_rows:
            yield found


__all__ = [
    "ROWS_PER_BATCH",
    "Membership",
    "candidate_rows",
    "facts_of_rows",
    "iter_seen_facts",
    "membership",
]
