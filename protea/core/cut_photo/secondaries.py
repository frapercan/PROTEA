"""The secondary-accession pass of a photo (knowledge-state data model, decision 5).

A protein keeps the accession GAF column 2 writes; when UniProt merges two entries, the
accession of the one that goes becomes a *secondary* accession of the one that stays. The
store of knowledge presence tells a merge from a loss only if it knows, at each snapshot,
which accessions the paired UniProt release lists as secondary, and of which primary. The
photo passes read only the paired release's FASTA, which names the primary accession alone,
so this pass reads the release's flat file (``uniprot_sprot.dat.gz``, inside the same
``uniprot_sprot-only`` archive) before the archive is deleted. It streams the ``AC`` and
``PE`` lines of every entry and writes:

``secondaries.tsv``
    One ``(secondary, primary)`` pair per line, sorted, with a header: each accession an
    entry lists after its first one. A secondary that two entries list (an entry split in
    two) gives two pairs.
``protein_existence.tsv``
    ``(accession, existence)``, sorted: each entry's primary accession and the level of its
    ``PE`` line (1 to 5, from evidence at protein level to uncertain; empty when the entry
    has none).
``secondaries.json``
    The record: the release, the counts, the archive's sha256 and the sha256 of both
    tables, which the photo's manifest copies.

An archive without the flat file is not refused: the record declares the fallback
``accession_chains_only`` (decision 5 (b)), so the snapshot's merges are read from the
accession strings alone and counted as unknown, and no table is written. Today's UniProt is
never read: only the paired release, published at or before the snapshot.
"""

from __future__ import annotations

import gzip
import io
import re
import tarfile
from collections import Counter
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

from protea.core.cut_photo.measure import PassSource, PhotoGuardError, _file_sha256, _write_record

#: The member of UniProt's ``uniprot_sprot-only`` archive that carries the flat file.
SWISSPROT_FLAT_FILE_MEMBER = "uniprot_sprot.dat.gz"
#: The tables this pass writes, in the order the manifest lists them.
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
#: The protein existence levels a ``PE`` line gives.
EXISTENCE_LEVELS = frozenset("12345")
#: An accession as UniProt writes one: letters and digits only.
_ACCESSION = re.compile(r"[A-Z0-9]+")


def iter_flat_file_accessions(lines: Iterable[bytes]) -> Iterator[tuple[list[str], str]]:
    """Each entry's accessions (its primary first) and its protein existence level.

    ``lines`` are the lines of a decompressed UniProt flat file. The level is the number
    before the colon of the entry's ``PE`` line, or ``""`` when the entry has none.

    :raises ValueError: on an entry with no ``AC`` line, an ``ID`` line inside an entry not
        yet ended by ``//`` (which would give the next entry's accessions to this one), an
        accession or a level that does not read as one, or a file that ends inside an entry.
    """
    accessions: list[str] = []
    level = ""
    started = False
    for line in lines:
        tag = line[:2]
        if tag == b"ID":
            if started:
                raise ValueError(f"an ID line inside an entry with no '//': {line.strip()[:60]!r}")
            started = True
        elif tag == b"AC":
            for token in line[5:].decode("ascii").split(";"):
                if token.strip():
                    accessions.append(_accession(token.strip()))
        elif tag == b"PE":
            level = line[5:].split(b":", 1)[0].strip().decode("ascii")
            if level not in EXISTENCE_LEVELS:
                raise ValueError(f"a PE line reads {line.strip()[:60]!r}")
        elif tag == b"//":
            if not accessions:
                raise ValueError("an entry of the flat file has no AC line")
            yield accessions, level
            accessions, level, started = [], "", False
    if started or accessions:
        raise ValueError("the flat file ends inside an entry")


def _accession(token: str) -> str:
    if not _ACCESSION.fullmatch(token):
        raise ValueError(f"{token[:40]!r} is not an accession")
    return token


def secondaries_pass(
    archive: Path, source: PassSource, *, source_url: str = "", expected_sha256: str = ""
) -> dict[str, Any]:
    """Write the secondary accessions and protein existence levels of the paired release.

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
                with gzip.GzipFile(fileobj=handle) as flat:
                    counts = _write_tables(io.BufferedReader(flat, 1 << 20), source.out)
                record = {**head, "merge_identity": FROM_FLAT_FILE, **counts}
                record["flat_file"] = SWISSPROT_FLAT_FILE_MEMBER
                _write_record(source.out / RECORD, record)
                return record
    record = {**head, "merge_identity": FALLBACK, "flat_file": None, "outputs": {}}
    _write_record(source.out / RECORD, record)
    return record


def _write_tables(lines: Iterable[bytes], out: Path) -> dict[str, Any]:
    """Write both tables from the flat file's lines; the record's counts and digests."""
    pairs: set[tuple[str, str]] = set()
    existence: dict[str, str] = {}
    for accessions, level in iter_flat_file_accessions(lines):
        primary = accessions[0]
        if primary in existence:
            raise ValueError(f"{primary} is the primary accession of two entries")
        existence[primary] = level
        pairs.update((secondary, primary) for secondary in accessions[1:])
    by_secondary = Counter(secondary for secondary, _ in pairs)
    _write_pairs(out / SECONDARIES, SECONDARIES_COLUMNS, sorted(pairs))
    _write_pairs(out / PROTEIN_EXISTENCE, PROTEIN_EXISTENCE_COLUMNS, sorted(existence.items()))
    levels = Counter(existence.values())
    return {
        "entries": len(existence),
        "pairs": len(pairs),
        "secondaries": len(by_secondary),
        "secondaries_of_several_primaries": sum(1 for n in by_secondary.values() if n > 1),
        "secondaries_also_primary": sum(1 for s in by_secondary if s in existence),
        "existence_levels": {level or "none": levels[level] for level in sorted(levels)},
        "outputs": {name: _file_sha256(out / name) for name in (SECONDARIES, PROTEIN_EXISTENCE)},
    }


def _write_pairs(path: Path, header: tuple[str, str], rows: Iterable[tuple[str, str]]) -> None:
    with open(path, "w", encoding="ascii", newline="\n") as handle:
        handle.write("\t".join(header) + "\n")
        for left, right in rows:
            handle.write(f"{left}\t{right}\n")
