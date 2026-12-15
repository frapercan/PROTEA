"""The protein facts of a UniProt flat file, entry by entry (addendum, section 5.2).

:func:`iter_flat_file_entries` streams the lines of a decompressed Swiss-Prot flat file
(``uniprot_sprot.dat``) once and yields each entry's accessions (its primary first), its
protein existence level and its facts, ``(family code, value)`` pairs, each once, sorted.
The families and what each reads are declared in :mod:`protea.core.protein_facts.families`.
The secondary-accession pass (:mod:`protea.core.cut_photo.secondaries`) reads the same
stream for the accessions and the levels, so the archive is read once for both.

An entry that does not read refuses the file, as the secondary-accession pass always
refused it: no ``AC`` line, an ``ID`` line inside an entry not ended by ``//``, an
accession or a level that does not read as one, or a file that ends inside an entry. A
line a family reads but whose value does not parse (an interaction line with no partner,
a ``DR`` line with no id) gives no fact; the families are counted, not refused.

Both the old layouts and the current ones are read: the feature table before and after
UniProt 2019_11 (a key in columns 6 to 13 or 6 to 20), the interaction lines before and
after 2019 (``P12345:GENE; NbExp=1`` or ``P69905; P68871: HBB; NbExp=12``) and the
catalytic activity topic with its ``Xref=`` Rhea ids.

Standard library only.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from typing import Final

from protea.core.protein_facts import families as fam

#: The protein existence levels a ``PE`` line gives.
EXISTENCE_LEVELS: Final[frozenset[str]] = frozenset("12345")
#: An accession as UniProt writes one: letters and digits only.
_ACCESSION = re.compile(r"[A-Z0-9]+")
#: A UniProtKB accession's shape, to tell a partner from a gene name.
_UNIPROT_ACCESSION = re.compile(
    r"(?:[OPQ][0-9][A-Z0-9]{3}[0-9]|[A-NR-Z][0-9](?:[A-Z][A-Z0-9]{2}[0-9]){1,2})"
)
_EVIDENCE = re.compile(r"\s*\{[^}]*\}")
_ISOFORM_PREFIX = re.compile(r"^\[[^\]]*\]:\s*")
_ENTRY_VERSION = re.compile(r"entry version (\d+)")
_SEQUENCE_VERSION = re.compile(r"sequence version (\d+)")
_EC = re.compile(r"EC=([^;{\s]+)")
_RHEA = re.compile(r"Rhea:(RHEA:\d+)")
_PUBMED = re.compile(r"PubMed=(\d+)")
_TAXON = re.compile(r"NCBI_TaxID=(\d+)")
#: The comment topics a family reads; every other topic is free text, not read.
_READ_TOPICS: Final[frozenset[str]] = frozenset(
    {"SUBCELLULAR LOCATION", "INTERACTION", "CATALYTIC ACTIVITY"}
)


@dataclass
class FlatFileEntry:
    """One entry: its accessions (primary first), its ``PE`` level and its facts."""

    accessions: list[str]
    existence: str
    facts: list[tuple[int, str]]


@dataclass
class _Reading:
    """The lines of the entry being read that are parsed only at its ``//``."""

    accessions: list[str] = field(default_factory=list)
    existence: str = ""
    facts: set[tuple[int, str]] = field(default_factory=set)
    keywords: list[str] = field(default_factory=list)
    organism: list[str] = field(default_factory=list)
    lineage: list[str] = field(default_factory=list)
    comments: list[str] = field(default_factory=list)


def _text(line: bytes) -> str:
    """A line's text after its five-character tag, as UTF-8 (a stray byte replaced)."""
    return line[5:].decode("utf-8", "replace").rstrip("\r\n")


def _accession(token: str) -> str:
    if not _ACCESSION.fullmatch(token):
        raise ValueError(f"{token[:40]!r} is not an accession")
    return token


def _without_evidence(text: str) -> str:
    return _EVIDENCE.sub("", text)


def _read_dt(entry: _Reading, text: str) -> None:
    for pattern, family in (
        (_ENTRY_VERSION, fam.ENTRY_VERSION),
        (_SEQUENCE_VERSION, fam.SEQUENCE_VERSION),
    ):
        found = pattern.search(text)
        if found:
            entry.facts.add((family, found.group(1)))


def _read_dr(entry: _Reading, text: str) -> None:
    parts = [part.strip() for part in _without_evidence(text).rstrip().rstrip(".").split(";")]
    if len(parts) < 2 or not parts[1]:
        return
    database, identifier = parts[0], parts[1]
    if database == "InterPro":
        entry.facts.add((fam.INTERPRO, identifier))
    elif database == "Pfam":
        entry.facts.add((fam.PFAM, f"{identifier};{parts[-1]}" if len(parts) > 3 else identifier))
    elif database in fam.SIGNATURE_DATABASES:
        entry.facts.add((fam.SIGNATURE, f"{database}:{identifier}"))
    elif database in fam.PATHWAY_DATABASES:
        entry.facts.add((fam.PATHWAY, f"{database}:{identifier}"))
    elif database in fam.STRUCTURE_CLASSIFICATION_DATABASES:
        entry.facts.add((fam.STRUCTURE_CLASSIFICATION, f"{database}:{identifier}"))


def _read_ft(entry: _Reading, line: bytes) -> None:
    """A feature key, from a line that starts a feature (a continuation has a blank there)."""
    if line[5:6] in (b" ", b""):
        return
    key = line[5:].split(None, 1)[0].decode("ascii", "replace")
    family = fam.SECONDARY_STRUCTURE_KEY if key in fam.SECONDARY_STRUCTURE_KEYS else fam.FEATURE_KEY
    entry.facts.add((family, key))


def _read_line(entry: _Reading, tag: bytes, line: bytes) -> None:
    """Every line but ``ID``, ``AC``, ``PE`` and ``//``: a fact now, or kept for ``//``."""
    if tag == b"FT":
        _read_ft(entry, line)
    elif tag == b"DR":
        _read_dr(entry, _text(line))
    elif tag == b"CC":
        entry.comments.append(_text(line))
    elif tag == b"RX":
        entry.facts.update((fam.LITERATURE, pmid) for pmid in _PUBMED.findall(_text(line)))
    elif tag == b"KW":
        entry.keywords.append(_text(line))
    elif tag == b"OC":
        entry.lineage.append(_text(line))
    elif tag == b"OS":
        entry.organism.append(_text(line))
    elif tag == b"DE":
        entry.facts.update((fam.EC_NUMBER, ec) for ec in _EC.findall(_text(line)))
    elif tag == b"DT":
        _read_dt(entry, _text(line))
    elif tag == b"OX":
        entry.facts.update((fam.TAXON, taxon) for taxon in _TAXON.findall(_text(line)))
    elif tag == b"OH":
        entry.facts.update((fam.VIRUS_HOST, taxon) for taxon in _TAXON.findall(_text(line)))


def _joined(lines: list[str]) -> str:
    return " ".join(part.strip() for part in lines).strip()


def _topics(comments: list[str]) -> Iterator[tuple[str, str]]:
    """Each ``-!-`` topic of an entry's comment lines: its name and its text, joined."""
    name = ""
    text: list[str] = []
    for line in comments:
        if line.startswith("-!- "):
            if name:
                yield name, _joined(text)
            head, _, rest = line[4:].partition(":")
            name, text = head.strip(), [rest]
        elif line.startswith("----"):
            if name:
                yield name, _joined(text)
            name, text = "", []
        elif name:
            text.append(line)
    if name:
        yield name, _joined(text)


def _locations(text: str) -> Iterator[str]:
    """Each location of a ``SUBCELLULAR LOCATION`` topic as written, evidence and note out."""
    body = _without_evidence(text).split("Note=", 1)[0]
    for segment in body.split("."):
        location = _ISOFORM_PREFIX.sub("", segment.strip()).strip()
        if location:
            yield location


def _partners(text: str, primary: str) -> Iterator[str]:
    """The partner of each interaction: the last accession named before its ``NbExp``."""
    for interaction in text.split("NbExp=")[:-1]:
        items = [item.strip() for item in interaction.split(";")]
        named = [item for item in items if item and not item[0].isdigit()]
        if not named:
            continue
        partner = named[-1].split(":", 1)[0].strip()
        if partner == "Self":
            yield primary
            continue
        found = _UNIPROT_ACCESSION.match(partner)
        if found:
            yield found.group(0)


def _read_comments(entry: _Reading, primary: str) -> None:
    for name, text in _topics(entry.comments):
        if name not in _READ_TOPICS:
            continue
        if name == "SUBCELLULAR LOCATION":
            entry.facts.update((fam.SUBCELLULAR_LOCATION, loc) for loc in _locations(text))
        elif name == "INTERACTION":
            entry.facts.update(
                (fam.INTERACTION_PARTNER, partner) for partner in _partners(text, primary)
            )
        else:
            entry.facts.update((fam.REACTION, rhea) for rhea in _RHEA.findall(text))


def _finished(entry: _Reading) -> FlatFileEntry:
    """The entry's facts, with the lines kept for its end parsed."""
    if not entry.accessions:
        raise ValueError("an entry of the flat file has no AC line")
    primary = entry.accessions[0]
    if entry.existence:
        entry.facts.add((fam.PROTEIN_EXISTENCE, entry.existence))
    keywords = _without_evidence(_joined(entry.keywords)).rstrip(".")
    entry.facts.update((fam.KEYWORD, kw.strip()) for kw in keywords.split(";") if kw.strip())
    organism = _joined(entry.organism).rstrip(".").strip()
    if organism:
        entry.facts.add((fam.ORGANISM, organism))
    lineage = "; ".join(
        part.strip() for part in _joined(entry.lineage).rstrip(".").split(";") if part.strip()
    )
    if lineage:
        entry.facts.add((fam.LINEAGE, lineage))
    _read_comments(entry, primary)
    return FlatFileEntry(entry.accessions, entry.existence, sorted(entry.facts))


def iter_flat_file_entries(lines: Iterable[bytes]) -> Iterator[FlatFileEntry]:
    """Each entry of a decompressed UniProt flat file, with its facts.

    :raises ValueError: on an entry with no ``AC`` line, an ``ID`` line inside an entry
        not yet ended by ``//`` (which would give the next entry's lines to this one), an
        accession or a level that does not read as one, or a file that ends inside an
        entry.
    """
    entry = _Reading()
    started = False
    for line in lines:
        tag = line[:2]
        if tag == b"  " or tag == b"SQ":
            continue
        if tag == b"ID":
            if started:
                raise ValueError(f"an ID line inside an entry with no '//': {line.strip()[:60]!r}")
            started = True
        elif tag == b"AC":
            for token in line[5:].decode("ascii").split(";"):
                if token.strip():
                    entry.accessions.append(_accession(token.strip()))
        elif tag == b"PE":
            level = line[5:].split(b":", 1)[0].strip().decode("ascii")
            if level not in EXISTENCE_LEVELS:
                raise ValueError(f"a PE line reads {line.strip()[:60]!r}")
            entry.existence = level
        elif tag == b"//":
            yield _finished(entry)
            entry, started = _Reading(), False
        else:
            _read_line(entry, tag, line)
    if started or entry.accessions:
        raise ValueError("the flat file ends inside an entry")


__all__ = ["EXISTENCE_LEVELS", "FlatFileEntry", "iter_flat_file_entries"]
