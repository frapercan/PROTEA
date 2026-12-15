"""One release's protein facts table, ``protein_facts.parquet`` (addendum, section 5.6).

The secondary-accession pass writes it beside ``secondaries.tsv`` from the same stream of
the paired Swiss-Prot flat file (:mod:`protea.core.cut_photo.secondaries`): one row per
fact of every entry, ``(accession, family, value)``, the accession the entry's primary
accession at that release. Rows come in the flat file's order of entries and, within an
entry, sorted by family and value; each batch of :data:`ENTRIES_PER_ROW_GROUP` entries is
one row group, so the same flat file gives the same bytes. The pass's record keeps the
table's sha256 and the facts it holds per family, which the photo's manifest copies and
the protein facts store reproduces (invariant 43).

``pyarrow`` and the standard library.
"""

from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.protein_facts.families import FAMILIES, family_name
from protea.core.protein_facts.flat_file import FlatFileEntry

#: The table's file name, in the pass's folder and in the photo's manifest.
PROTEIN_FACTS: Final[str] = "protein_facts.parquet"
#: Its columns. ``value`` is dictionary-encoded in the file.
RELEASE_FACTS_SCHEMA: Final[pa.Schema] = pa.schema(
    [("accession", pa.string()), ("family", pa.uint8()), ("value", pa.string())]
)
#: Entries per row group: about two million facts.
ENTRIES_PER_ROW_GROUP: Final[int] = 100_000


class ReleaseFactsWriter:
    """Writes the facts of a flat file's entries as they stream, and counts them."""

    def __init__(self, path: Path, entries_per_row_group: int = ENTRIES_PER_ROW_GROUP) -> None:
        self.path = path
        self._writer = pq.ParquetWriter(
            str(path), RELEASE_FACTS_SCHEMA, compression="zstd", write_statistics=True
        )
        self._per_group = entries_per_row_group
        self._columns: tuple[list[str], list[int], list[str]] = ([], [], [])
        self._held = 0
        self.entries = 0
        self.by_family: Counter[int] = Counter()

    def add(self, entry: FlatFileEntry) -> None:
        accessions, families, values = self._columns
        primary = entry.accessions[0]
        for family, value in entry.facts:
            accessions.append(primary)
            families.append(family)
            values.append(value)
            self.by_family[family] += 1
        self.entries += 1
        self._held += 1
        if self._held >= self._per_group:
            self._flush()

    def _flush(self) -> None:
        if not self._held:
            return
        accessions, families, values = self._columns
        table = pa.table(
            [
                pa.array(accessions, pa.string()),
                pa.array(families, pa.uint8()),
                pa.array(values, pa.string()),
            ],
            schema=RELEASE_FACTS_SCHEMA,
        )
        self._writer.write_table(table, row_group_size=max(1, table.num_rows))
        self._columns = ([], [], [])
        self._held = 0

    def close(self) -> dict[str, Any]:
        """Close the file; the record's counts: entries, facts and facts per family."""
        self._flush()
        self._writer.close()
        return facts_record(self.entries, self.by_family)


def facts_record(entries: int, by_family: Counter[int]) -> dict[str, Any]:
    """What a pass record and the store record of one release's facts, by family name."""
    return {
        "entries": entries,
        "facts": sum(by_family.values()),
        "by_family": {
            family_name(code): by_family[code] for code in sorted(FAMILIES) if by_family[code]
        },
    }


__all__ = [
    "ENTRIES_PER_ROW_GROUP",
    "PROTEIN_FACTS",
    "RELEASE_FACTS_SCHEMA",
    "ReleaseFactsWriter",
    "facts_record",
]
