"""The secondary-accession pass of a photo, and its protein facts (decision 5; addendum 5).

A protein keeps the accession GAF column 2 writes; when UniProt merges two entries, the
accession of the one that goes becomes a *secondary* accession of the one that stays. The
store of knowledge presence tells a merge from a loss only if it knows, at each snapshot,
which accessions the paired UniProt release lists as secondary, and of which primary. The
photo passes read only the paired release's FASTA, which names the primary accession alone,
so this pass reads the release's flat file (``uniprot_sprot.dat.gz``, inside the same
``uniprot_sprot-only`` archive) before the archive is deleted. It streams every entry once
(:func:`protea.core.protein_facts.flat_file.iter_flat_file_entries`) and writes:

``secondaries.tsv``
    One ``(secondary, primary)`` pair per line, sorted, with a header: each accession an
    entry lists after its first one. A secondary that two entries list (an entry split in
    two) gives two pairs.
``protein_existence.tsv``
    ``(accession, existence)``, sorted: each entry's primary accession and the level of its
    ``PE`` line (1 to 5, from evidence at protein level to uncertain; empty when the entry
    has none).
``protein_facts.parquet``
    The protein facts of every Swiss-Prot entry of the release (decision B6 (a); the
    families of :mod:`protea.core.protein_facts.families`, the structure-derived ones
    included under decision B14 (b)), as
    :mod:`protea.core.protein_facts.release_table` writes them.
``secondaries.json``
    The record: the release, the counts, the archive's sha256, the sha256 of the flat file
    as the archive holds it, the facts per family and the sha256 of the three tables, which
    the photo's manifest copies.

An archive without the flat file is not refused: the record declares the fallback
``accession_chains_only`` (decision 5 (b)), so the snapshot's merges are read from the
accession strings alone and counted as unknown, and no table is written. Today's UniProt is
never read: only the paired release, published at or before the snapshot.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import tarfile
from collections import Counter
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import IO, Any

from protea.core.cut_photo.measure import PassSource, PhotoGuardError, _file_sha256, _write_record
from protea.core.protein_facts.flat_file import EXISTENCE_LEVELS, iter_flat_file_entries
from protea.core.protein_facts.release_table import PROTEIN_FACTS, ReleaseFactsWriter

#: The member of UniProt's ``uniprot_sprot-only`` archive that carries the flat file.
SWISSPROT_FLAT_FILE_MEMBER = "uniprot_sprot.dat.gz"
#: The tables this pass writes (``protein_facts.parquet``, the third, is named in
#: :mod:`protea.core.protein_facts.release_table`).
SECONDARIES = "secondaries.tsv"
PROTEIN_EXISTENCE = "protein_existence.tsv"
#: Their headers, read by name by the knowledge presence store
#: (:mod:`protea.core.knowledge_presence.build`).
SECONDARIES_COLUMNS = ("secondary", "primary")
PROTEIN_EXISTENCE_COLUMNS = ("accession", "existence")
#: The record this pass writes beside them.
RECORD = "secondaries.json"
#: Where a snapshot's merge identity comes from: the flat file's secondary accessions, or,
#: for an archive without the flat file, the declared fallback (decision 5 (b)).
FROM_FLAT_FILE = "secondary_accessions"
FALLBACK = "accession_chains_only"
#: ``EXISTENCE_LEVELS`` (the levels a ``PE`` line gives) and ``PROTEIN_FACTS`` stay
#: importable from here.
__all__ = [
    "EXISTENCE_LEVELS",
    "FALLBACK",
    "FROM_FLAT_FILE",
    "PROTEIN_EXISTENCE",
    "PROTEIN_EXISTENCE_COLUMNS",
    "PROTEIN_FACTS",
    "RECORD",
    "SECONDARIES",
    "SECONDARIES_COLUMNS",
    "SWISSPROT_FLAT_FILE_MEMBER",
    "iter_flat_file_accessions",
    "secondaries_pass",
]


def iter_flat_file_accessions(lines: Iterable[bytes]) -> Iterator[tuple[list[str], str]]:
    """Each entry's accessions (its primary first) and its protein existence level.

    ``lines`` are the lines of a decompressed UniProt flat file. The level is the number
    before the colon of the entry's ``PE`` line, or ``""`` when the entry has none.

    :raises ValueError: on an entry with no ``AC`` line, an ``ID`` line inside an entry not
        yet ended by ``//`` (which would give the next entry's accessions to this one), an
        accession or a level that does not read as one, or a file that ends inside an entry.
    """
    for entry in iter_flat_file_entries(lines):
        yield entry.accessions, entry.existence


class _HashingReader(io.RawIOBase):
    """A readable stream that hashes every byte read through it."""

    def __init__(self, handle: IO[bytes]) -> None:
        self._handle = handle
        self.digest = hashlib.sha256()

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        data = self._handle.read(len(buffer))
        buffer[: len(data)] = data
        self.digest.update(data)
        return len(data)

    def drained_sha256(self) -> str:
        """The sha256 of the whole member, once what the reader left unread is read too."""
        while data := self._handle.read(1 << 20):
            self.digest.update(data)
        return self.digest.hexdigest()


def secondaries_pass(
    archive: Path, source: PassSource, *, source_url: str = "", expected_sha256: str = ""
) -> dict[str, Any]:
    """Write the secondary accessions, existence levels and protein facts of the paired release.

    The archive's sha256 is computed here; ``expected_sha256``, when given, must match it.
    """
    source.check("UniProt")
    archive_sha256 = _file_sha256(archive)
    if expected_sha256 and expected_sha256 != archive_sha256:
        raise PhotoGuardError(f"{archive} hashes to {archive_sha256}, not {expected_sha256}")
    source.out.mkdir(parents=True, exist_ok=True)
    head = {
        **source.head("secondaries"),
        "archive_sha256": archive_sha256,
        "source_file": {"url": source_url, "sha256": archive_sha256},
    }
    with tarfile.open(archive, "r|gz") as tar:
        for member in tar:
            if member.name == SWISSPROT_FLAT_FILE_MEMBER and member.isfile():
                handle = tar.extractfile(member)
                if handle is None:
                    raise ValueError(f"{archive} holds {member.name} but it cannot be read")
                hashing = _HashingReader(handle)
                with gzip.GzipFile(fileobj=io.BufferedReader(hashing, 1 << 20)) as flat:
                    counts = _write_all(io.BufferedReader(flat, 1 << 20), source.out)
                record = {**head, "merge_identity": FROM_FLAT_FILE, **counts}
                record["flat_file"] = SWISSPROT_FLAT_FILE_MEMBER
                record["flat_file_sha256"] = hashing.drained_sha256()
                _write_record(source.out / RECORD, record)
                return record
    record = {**head, "merge_identity": FALLBACK, "flat_file": None, "outputs": {}}
    _write_record(source.out / RECORD, record)
    return record


class _SecondaryTables:
    """The (secondary, primary) pairs and the existence levels, gathered entry by entry."""

    def __init__(self) -> None:
        self.pairs: set[tuple[str, str]] = set()
        self.existence: dict[str, str] = {}

    def add(self, accessions: list[str], level: str) -> None:
        primary = accessions[0]
        if primary in self.existence:
            raise ValueError(f"{primary} is the primary accession of two entries")
        self.existence[primary] = level
        self.pairs.update((secondary, primary) for secondary in accessions[1:])

    def write(self, out: Path) -> dict[str, Any]:
        """Write both tables; the record's counts and digests."""
        by_secondary = Counter(secondary for secondary, _ in self.pairs)
        _write_pairs(out / SECONDARIES, SECONDARIES_COLUMNS, sorted(self.pairs))
        _write_pairs(
            out / PROTEIN_EXISTENCE, PROTEIN_EXISTENCE_COLUMNS, sorted(self.existence.items())
        )
        levels = Counter(self.existence.values())
        return {
            "entries": len(self.existence),
            "pairs": len(self.pairs),
            "secondaries": len(by_secondary),
            "secondaries_of_several_primaries": sum(1 for n in by_secondary.values() if n > 1),
            "secondaries_also_primary": sum(1 for s in by_secondary if s in self.existence),
            "existence_levels": {level or "none": levels[level] for level in sorted(levels)},
            "outputs": {
                name: _file_sha256(out / name) for name in (SECONDARIES, PROTEIN_EXISTENCE)
            },
        }


def _write_tables(lines: Iterable[bytes], out: Path) -> dict[str, Any]:
    """Write the two secondary tables alone from the flat file's lines (no protein facts)."""
    tables = _SecondaryTables()
    for accessions, level in iter_flat_file_accessions(lines):
        tables.add(accessions, level)
    return tables.write(out)


def _write_all(lines: Iterable[bytes], out: Path) -> dict[str, Any]:
    """The three tables from one stream of the flat file; the record's counts and digests.

    A flat file that does not read leaves no protein facts table behind.
    """
    tables = _SecondaryTables()
    facts = ReleaseFactsWriter(out / PROTEIN_FACTS)
    try:
        for entry in iter_flat_file_entries(lines):
            tables.add(entry.accessions, entry.existence)
            facts.add(entry)
    except BaseException:
        facts.close()
        (out / PROTEIN_FACTS).unlink(missing_ok=True)
        raise
    record = tables.write(out)
    record["protein_facts"] = facts.close()
    record["outputs"][PROTEIN_FACTS] = _file_sha256(out / PROTEIN_FACTS)
    return record


def _write_pairs(path: Path, header: tuple[str, str], rows: Iterable[tuple[str, str]]) -> None:
    with open(path, "w", encoding="ascii", newline="\n") as handle:
        handle.write("\t".join(header) + "\n")
        for left, right in rows:
            handle.write(f"{left}\t{right}\n")
