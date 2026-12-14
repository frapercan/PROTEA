"""The dates the rebuilt past reads under the rule ``earliest_annotation_dates``.

A GOA row's annotation date is the date the assigning source last wrote the row, which is not
always the date its knowledge entered. Measured on 2026-12-14 on the 211 head sample (20,000
proteins) over the photos of cuts 160, 177, 194, 205 and 211, on the experimental rows without
``NOT`` that two consecutive photos share (the same protein, GO id, evidence code and assigner):

- IntAct re-dated every row it shared with the previous photo, in each of the four pairs
  (2,522 to 4,096 rows a pair). At 211 its 12,286 rows of the sample all carry 2022-09-10, six
  days before the cut: its date is that of its last export.
- Reactome re-dated 36 to 44 % of its shared rows in every pair and HPA 7 to 29 %, SynGO 95 %
  once (205 to 211) and PseudoCAP all of them once (177 to 194); every other source with at
  least 100 shared rows at most 18 %, UniProt under 1 %.

Read as knowledge dates, those rows rebuild old knowledge as a recent gain. On the 211
calibration check (211's rows rebuilt to the date of photo 205 and read against that photo,
the photos before 205 dating the rows), the molecular function side counted 1,390
pseudo-gainers against 316 real ones under ``annotation_dates`` and 298 under this rule; the
share of pseudo-gained pairs that are real gains went from 0.39 to 0.94 (biological process
0.64 to 0.92, cellular component 0.48 to 0.77, each with the same recall).

The rule:

1. A row assigned by a source of :data:`REFRESH_DATED_ASSIGNERS` is undated: the rebuilt past
   counts it earlier, as it counts any row without a date. No date tells such a source's new
   rows from its old ones, so its new rows are lost to the pseudo-gains with the rest.
2. Every other row with a date takes the earlier of its own date and the earliest date the same
   row (protein, GO id as the cut's ontology names it, evidence code, assigner) carries in the
   photos before the cut. A row without a date stays undated: the rebuilt past already counts
   it earlier. A date only moves earlier, so the rule only takes pseudo-gains away, and no photo
   after the cut is read.

How far step 2 reaches depends on the photos the store holds before the cut: a cut with none
before it gets step 1 alone. The export's calibration record names the photos read.

Standard library only, with the platform's naming of an end's GO ids.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping
from typing import Any

from protea.core._end_ontology import EndOntology, named
from protea.core.evidence_codes import ECO_TO_CODE

#: The rule's name, a value of the export's ``mask_calibration`` ``rule``.
EARLIEST_ANNOTATION_DATES = "earliest_annotation_dates"
#: The sources whose annotation date is that of their last export (the module docstring).
REFRESH_DATED_ASSIGNERS: frozenset[str] = frozenset({"IntAct"})

#: One row across the photos: protein, GO id as the cut names it, evidence code, assigner.
RowKey = tuple[str, str, str, str | None]
#: A row of the cut as the export reads it: protein, GO id, evidence code, annotation date,
#: whether it is a ``NOT`` row, assigner.
CutRow = tuple[str, str, str, Any, bool, Any]
#: A row of the cut as the states read it: protein, GO id, evidence code, the date the
#: rebuilt past reads, whether it is a ``NOT`` row.
DatedCutRow = tuple[str, str, str, str | None, bool]


def _text(value: Any) -> str | None:
    return None if value in (None, "") else str(value)


def row_key(
    ontology: EndOntology, accession: str, go_id: str, code: str, assigner: Any
) -> RowKey | None:
    """The row's key, its GO id named as the cut's states name it; None for a term the cut's
    ontology does not hold (a row the states drop)."""
    found = named(ontology, (go_id,), Counter(), "earliest_dates")
    if not found:
        return None
    (name,) = found
    return (str(accession), name, ECO_TO_CODE.get(code, code), _text(assigner))


def earliest_dates(
    ontology: EndOntology, rows: Iterable[tuple[Any, Any, Any, Any, Any]]
) -> tuple[dict[RowKey, str], int]:
    """The earliest date of each row in the photos before the cut, and how many of their rows
    were read. ``rows``: (protein, GO id, evidence code, assigner, annotation date) of those
    photos' experimental rows without ``NOT``; a row without a date or on a term the cut's
    ontology does not hold says nothing and is skipped."""
    earliest: dict[RowKey, str] = {}
    read = 0
    for accession, go_id, code, assigner, when in rows:
        date = _text(when)
        key = None if date is None else row_key(ontology, accession, go_id, code, assigner)
        if key is None or date is None:
            continue
        read += 1
        known = earliest.get(key)
        if known is None or date < known:
            earliest[key] = date
    return earliest, read


def dated_rows(
    ontology: EndOntology,
    rows: Iterable[CutRow],
    earliest: Mapping[RowKey, str],
    refresh_dated: frozenset[str] = REFRESH_DATED_ASSIGNERS,
) -> tuple[list[DatedCutRow], Counter[str]]:
    """The cut's rows with the date the rebuilt past reads (the module docstring's two steps),
    in their order, and how many rows each step changed: ``refresh_dated_rows`` (undated) and
    ``rows_dated_earlier``. A row without a date and a ``NOT`` row keep theirs: the rebuilt past
    counts the first earlier and does not read the second."""
    counts: Counter[str] = Counter()
    out: list[DatedCutRow] = []
    for accession, go_id, code, when, denied, assigner in rows:
        date = _text(when)
        if denied:
            out.append((accession, go_id, code, date, True))
            continue
        if _text(assigner) in refresh_dated:
            counts["refresh_dated_rows"] += 1
            out.append((accession, go_id, code, None, False))
            continue
        key = row_key(ontology, accession, go_id, code, assigner)
        first = None if key is None else earliest.get(key)
        if first is not None and date is not None and first < date:
            counts["rows_dated_earlier"] += 1
            date = first
        out.append((accession, go_id, code, date, False))
    return out, counts


__all__ = [
    "EARLIEST_ANNOTATION_DATES",
    "REFRESH_DATED_ASSIGNERS",
    "CutRow",
    "DatedCutRow",
    "RowKey",
    "dated_rows",
    "earliest_dates",
    "row_key",
]
