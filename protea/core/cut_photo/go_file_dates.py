"""The dates of a GO archive file: its folder's and its own (invariant 31).

A file of GO's release archive is dated twice. Its **folder date** is the release folder it
is read from (``https://release.geneontology.org/<YYYY-MM-DD>/...``). Its **internal dates**
are the ones its own text gives, found by its kind:

``obo`` (``go.obo``, ``go-basic.obo``, ``go-plus.obo``)
    In the header, before the first stanza: the ``data-version`` in any of the forms GO
    wrote (``releases/<date>``, the bare ``<date>``, ``go/releases/<date>/...``), the
    ``date: dd:mm:yyyy HH:MM`` line, and every date inside an ``import:`` line or a
    ``remark:`` line (go-plus names the ontologies it includes there, with their versions).
``json`` (``go-plus.json``, an obo-graph)
    Every date inside the value of a ``version`` key and of the ``owl#versionInfo``,
    ``owl#versionIRI`` and ``dc/elements/1.1/date`` properties, wherever they are in the
    file (an obo-graph writes its metadata after its nodes; imported graphs carry their own).
``mapping`` (an ``external2go`` file) and ``references`` (``GO.references``)
    Every date in a ``!`` header line that names a version, a date or a generation (the
    ``!version date: 2010/10/16``, ``$Date: 2012/06/01$`` and ``Generated on ... data
    version 'releases/<date>'`` lines).

Dates are compared as written, in ``YYYY-MM-DD`` form: GO's headers of 2012-2013 carry
values such as ``2012-08-32`` and ``2013-05-32``, which sort after every real day of their
month and are recorded as unparseable, never guessed. A file is refused when its folder or
any internal date is after ``NOT_AFTER`` (the snapshot's GOA date). A file with no internal
date is ``trusted_by_folder``. Its latest datum date is the later of its folder date and
its parsed internal dates: the date a reader of its content may claim, never the folder
date alone (the archive's objects of 2011-2017 were all written on 2020-12-22, so the
folder is a label given at a migration and only the file's own date shows its content was
not regenerated later).

Standard library only, and runnable as a script, so the login node's download
(``deploy/cluster/fetch_source.sh``) dates a file with any Python 3::

    python3 -I go_file_dates.py --kind obo --folder 2013-06-01 --not-after 2013-07-09 FILE

It prints one line per internal date (``INTERNAL_DATE <source> <as written>
<parsed|unparseable>``), then ``DATED_BY trusted_by_folder`` or ``DATED_BY internal``, then
``LATEST_DATUM_DATE <date>``, and exits 0; or it prints ``REFUSED: <reason>`` and exits 2.
"""

from __future__ import annotations

import argparse
import re
import sys
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

#: The kinds of file read, by their path inside a release folder.
KINDS: tuple[str, ...] = ("obo", "json", "mapping", "references")
_KIND_OF_PATH: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"ontology/(?:extensions/)?[a-z-]+\.obo"), "obo"),
    (re.compile(r"ontology/extensions/go-plus\.json"), "json"),
    (re.compile(r"ontology/external2go/[A-Za-z0-9._-]+"), "mapping"),
    (re.compile(r"metadata/GO\.references"), "references"),
)
_ISO = re.compile(r"(\d{4})-(\d{2})-(\d{2})")
_SLASHED = re.compile(r"(\d{4})/(\d{2})/(\d{2})")
_DAY_MONTH_YEAR = re.compile(r"^date:\s*(\d{2}):(\d{2}):(\d{4})")
#: How much of an obo header is read: GO's headers are a few KiB; go-plus's about 10 KiB.
_OBO_HEADER_BYTES = 1 << 20
_JSON_VERSION = re.compile(
    r'"version"\s*:\s*"([^"]*)"'
    r'|"(?:http://www\.w3\.org/2002/07/owl#version(?:Info|IRI)'
    r'|http://purl\.org/dc/elements/1\.1/date)"\s*,\s*"val"\s*:\s*"([^"]*)"'
)
_MAPPING_DATED_LINE = re.compile(r"version|date|generated", re.IGNORECASE)


class GoFileRefused(ValueError):
    """A GO file whose folder or own text is dated after its snapshot."""


@dataclass(frozen=True)
class InternalDate:
    """One date a file's own text gives: where, as written (``YYYY-MM-DD``), and parsed."""

    source: str
    written: str
    parsed: date | None


@dataclass(frozen=True)
class GoFileDating:
    """A file's folder date, its internal dates, and what a reader may claim from them."""

    kind: str
    folder: date
    internal: tuple[InternalDate, ...] = field(default_factory=tuple)

    @property
    def trusted_by_folder(self) -> bool:
        """No internal date: the folder alone dates the file."""
        return not self.internal

    @property
    def latest_datum_date(self) -> date:
        """The later of the folder date and every parsed internal date."""
        parsed = [d.parsed for d in self.internal if d.parsed is not None]
        return max([self.folder, *parsed])

    def refusal(self, not_after: date) -> str:
        """Why the file is after ``not_after`` (``""`` when it is not)."""
        bound = not_after.isoformat()
        if self.folder > not_after:
            return f"the folder {self.folder.isoformat()} is after {bound}"
        for found in self.internal:
            if found.written > bound:
                return f"its {found.source} {found.written} is after {bound}"
        return ""

    def lines(self) -> list[str]:
        """The lines the script prints, one per internal date, then how it is dated."""
        out = [
            f"INTERNAL_DATE {d.source} {d.written} "
            f"{d.parsed.isoformat() if d.parsed else 'unparseable'}"
            for d in self.internal
        ]
        out.append(f"DATED_BY {'trusted_by_folder' if self.trusted_by_folder else 'internal'}")
        out.append(f"LATEST_DATUM_DATE {self.latest_datum_date.isoformat()}")
        return out


def kind_of(path: str) -> str:
    """The kind of a file by its path inside a release folder (``ontology/go.obo``).

    :raises GoFileRefused: for a path the archive reader does not read.
    """
    for pattern, kind in _KIND_OF_PATH:
        if pattern.fullmatch(path):
            return kind
    raise GoFileRefused(f"{path} is not a GO file this reader dates")


def _parse(year: str, month: str, day: str) -> tuple[str, date | None]:
    written = f"{year}-{month}-{day}"
    try:
        return written, date(int(year), int(month), int(day))
    except ValueError:
        return written, None


def _dates_in(text: str, source: str) -> Iterator[InternalDate]:
    for pattern in (_ISO, _SLASHED):
        for found in pattern.finditer(text):
            written, parsed = _parse(*found.groups())
            yield InternalDate(source, written, parsed)


def _obo_dates(lines: Iterable[str]) -> Iterator[InternalDate]:
    for raw in lines:
        line = raw.strip()
        if line.startswith("["):
            return
        key = line.partition(":")[0]
        if key == "data-version":
            yield from _dates_in(line, "data-version")
        elif key == "date":
            found = _DAY_MONTH_YEAR.match(line)
            if found:
                day, month, year = found.groups()
                written, parsed = _parse(year, month, day)
                yield InternalDate("date", written, parsed)
        elif key in ("import", "remark"):
            yield from _dates_in(line, key)


def _header_dates(lines: Iterable[str], source: str) -> Iterator[InternalDate]:
    for raw in lines:
        if not raw.startswith("!"):
            if raw.strip():
                return
            continue
        if _MAPPING_DATED_LINE.search(raw):
            yield from _dates_in(raw, source)


def _json_dates(text: str) -> Iterator[InternalDate]:
    for found in _JSON_VERSION.finditer(text):
        yield from _dates_in(found.group(1) or found.group(2) or "", "version")


def internal_dates(path: Path, kind: str) -> tuple[InternalDate, ...]:
    """Every internal date a file of ``kind`` gives, in the order its text gives them."""
    if kind not in KINDS:
        raise GoFileRefused(f"{kind!r} is not one of {', '.join(KINDS)}")
    if kind == "json":
        return tuple(_json_dates(path.read_text(encoding="utf-8", errors="replace")))
    with open(path, encoding="utf-8", errors="replace") as handle:
        if kind == "obo":
            head = handle.read(_OBO_HEADER_BYTES).splitlines()
            return tuple(_obo_dates(head))
        return tuple(_header_dates(handle, "version line"))


def date_go_file(path: Path, kind: str, folder: date) -> GoFileDating:
    """A file's folder date and internal dates."""
    return GoFileDating(kind=kind, folder=folder, internal=internal_dates(path, kind))


def check_go_file(path: Path, kind: str, folder: date, not_after: date) -> GoFileDating:
    """:func:`date_go_file`, refused when the folder or any internal date is after ``not_after``.

    :raises GoFileRefused: naming the first date after the bound.
    """
    dating = date_go_file(path, kind, folder)
    reason = dating.refusal(not_after)
    if reason:
        raise GoFileRefused(f"{path}: {reason}")
    return dating


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="go_file_dates.py")
    parser.add_argument("--kind", required=True, choices=KINDS)
    parser.add_argument("--folder", required=True, type=date.fromisoformat)
    parser.add_argument("--not-after", required=True, type=date.fromisoformat)
    parser.add_argument("file", type=Path)
    args = parser.parse_args(argv)
    dating = date_go_file(args.file, args.kind, args.folder)
    print("\n".join(dating.lines()))
    reason = dating.refusal(args.not_after)
    if reason:
        print(f"REFUSED: {args.file}: {reason}")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
