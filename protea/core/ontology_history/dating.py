"""Every GO file dated by its folder and by its own internal date (invariant 31).

A GO file's release date is its archive folder's date. Its own internal date or version is
recorded as written and parsed where it can be (addendum 2.7):

* an obo header's ``data-version`` in either form (``releases/2016-03-31`` or the bare
  date, and go-plus's ``go/releases/2016-04-01/extensions/go-plus.owl``), its
  ``date: dd:mm:yyyy hh:mm`` line, its ``import:`` lines and its remarks;
* an obo-graph JSON graph's metadata version, for the main graph and every imported one;
* a mapping file's version lines (``!version date: 2010/10/16``, ``$Date: 2012/06/01$``,
  ``Generated on ... data version: 'releases/<date>'``);
* the GO_REF catalogue's header.

The folder date and every parsed internal date must be at or before the GOA date of the
earliest snapshot the release pairs with, so no file after its snapshot is read; a file
that breaks it is refused. A header that does not parse (``2012-08-32``, ``2013-05-32``) is
recorded and does not refuse; a file with no internal date is counted
``trusted_by_folder``. The objects of the 2011-2017 folders were all written to the archive
on 2020-12-22 (the critique, issue 6): only a file's own date shows that its content was
not regenerated after its folder. ``latest_datum_date`` is the later of the folder date and
the parsed internal dates, never the folder date alone.

Standard library only.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from typing import Any, Final

_ISO = re.compile(r"(?<!\d)(\d{4})[-/](\d{2})[-/](\d{2})(?!\d)")
_OBO_DATE = re.compile(r"(?<!\d)(\d{2}):(\d{2}):(\d{4})(?!\d)")
#: The words that mark a mapping or catalogue header line as one that states a date.
_DATED_LINE = re.compile(r"date|version|generated", re.IGNORECASE)
#: How many leading comment lines of a mapping file or catalogue are read for its date.
HEADER_LINES: Final[int] = 64


class GoFileRefused(ValueError):
    """A GO file dated after the snapshot it would be read at."""


@dataclass(frozen=True)
class FileDating:
    """One file's dates: its folder's and its own, as written and as parsed."""

    kind: str
    folder: date
    written: tuple[str, ...]
    parsed: tuple[date, ...]

    @property
    def unparseable(self) -> tuple[str, ...]:
        return tuple(text for text in self.written if _parse(text) is None)

    @property
    def status(self) -> str:
        if self.parsed:
            return "dated"
        return "unparseable" if self.written else "trusted_by_folder"

    @property
    def latest_datum_date(self) -> date:
        return max((self.folder, *self.parsed))

    def record(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "folder": self.folder.isoformat(),
            "written": list(self.written),
            "parsed": [day.isoformat() for day in self.parsed],
            "unparseable": list(self.unparseable),
            "status": self.status,
            "latest_datum_date": self.latest_datum_date.isoformat(),
        }


def _parse(text: str) -> date | None:
    found = _ISO.fullmatch(text)
    try:
        if found:
            return date(int(found.group(1)), int(found.group(2)), int(found.group(3)))
        found = _OBO_DATE.fullmatch(text)
        if found:
            return date(int(found.group(3)), int(found.group(2)), int(found.group(1)))
    except ValueError:
        return None
    return None


def dates_in(texts: Iterable[str]) -> list[str]:
    """Every date written in ``texts``, as written, in order of appearance, each once."""
    found: list[str] = []
    for text in texts:
        for match in sorted(
            [*_ISO.finditer(text), *_OBO_DATE.finditer(text)], key=lambda m: m.start()
        ):
            if match.group(0) not in found:
                found.append(match.group(0))
    return found


def own_date(texts: Iterable[str]) -> date | None:
    """The latest date written in ``texts`` that parses, ``None`` when none does.

    A data-version in its bare form and in its ``releases/`` form give the same date.
    """
    parsed = [day for day in (_parse(text) for text in dates_in(texts)) if day is not None]
    return max(parsed) if parsed else None


def file_dating(kind: str, folder: date, texts: Iterable[str]) -> FileDating:
    """A file's dating from the texts that state its own date."""
    written = tuple(dates_in(texts))
    parsed = tuple(day for day in (_parse(text) for text in written) if day is not None)
    return FileDating(kind=kind, folder=folder, written=written, parsed=parsed)


def header_comment_lines(lines: Iterable[str]) -> list[str]:
    """The leading comment lines of a mapping file or catalogue that state a date."""
    found: list[str] = []
    for index, raw in enumerate(lines):
        if index >= HEADER_LINES or not raw.startswith("!"):
            break
        if _DATED_LINE.search(raw):
            found.append(raw.strip())
    return found


def graph_version_texts(metadata: Iterable[dict[str, Any]]) -> list[str]:
    """The version texts of every graph of an obo-graph JSON file, imports included."""
    found: list[str] = []
    for meta in metadata:
        if meta.get("version"):
            found.append(str(meta["version"]))
        for value in meta.get("basicPropertyValues", []) or []:
            predicate = str(value.get("pred", ""))
            if predicate.endswith(("versionInfo", "versionIRI", "date")):
                found.append(str(value.get("val", "")))
    return found


def refuse_after(dating: FileDating, goa_date: date, where: str) -> None:
    """Refuse a file whose folder or own parsed date is after ``goa_date``."""
    if dating.folder > goa_date:
        raise GoFileRefused(
            f"{where}: the folder {dating.folder.isoformat()} is after the GOA date "
            f"{goa_date.isoformat()}"
        )
    later = [day for day in dating.parsed if day > goa_date]
    if later:
        raise GoFileRefused(
            f"{where}: its own date {max(later).isoformat()} is after the GOA date "
            f"{goa_date.isoformat()}"
        )


__all__ = [
    "HEADER_LINES",
    "FileDating",
    "GoFileRefused",
    "dates_in",
    "file_dating",
    "graph_version_texts",
    "header_comment_lines",
    "own_date",
    "refuse_after",
]
