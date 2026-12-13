"""The pick among a choice's candidates: the fitting-window image of the adoption rule.

A recipe choice with several candidates (neighbour depth and preset, donor pool
breadth, admitted channels, the search-space transform, the homology variant, the
lexicon variant, the calibration identity, the reading of co-annotation, the order
within the maps' blocks, the reranker objective, the stratum mixture's members)
declares its candidates, its reference and an order that lists the reference first,
before anything is read. The pick is then made on the fitting windows (decision 10):

1. **Image.** Each candidate's ``F_fit,c``: its pooled out-of-fold calibrated
   ``f_micro_w`` at its own declared threshold on the fitting windows, per evaluator
   cell, rendered to four decimals. Gains are differences against the reference's.
2. **Out**: a candidate losing 0.01 or more in some cell.
3. Among the rest: the most cells gaining 0.01 or more; ties to the largest
   smallest gain over the cells; ties to the declared order.
4. When no remaining candidate gains 0.01 or more in a cell, the pick is the
   reference.

The pick is then confirmed once on the selection window, by a comparison of the
pick against the reference under the adoption rule (its ladder declaration's role
is ``choice_confirmation`` and it names the pick's job); if it is not adopted, the
reference stays. The arithmetic is in units of the fourth decimal, so a gain of
exactly 0.01 counts as one and no rounding error decides a pick.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from protea.core.operating_point import CELLS

#: The effect of interest the image reads gains against, in units of the fourth decimal.
EFFECT_UNITS = 100
#: A rendered F, in units of the fourth decimal.
SCALE = 10_000


def rendered_units(value: float) -> int:
    """An F as the evaluator renders it, ``'%.4f'``, in units of the fourth decimal."""
    return int(round(float(f"{value:.4f}") * SCALE))


@dataclass(frozen=True)
class CandidateImage:
    """One candidate's ``F_fit,c`` per cell, rendered."""

    label: str
    cells: Mapping[str, float]


@dataclass(frozen=True)
class PickRow:
    """One candidate's line of the pick's table."""

    label: str
    order: int
    gains_by_cell: dict[str, float]
    out: bool
    cells_gaining: int
    smallest_gain: float

    def document(self) -> dict[str, Any]:
        return {
            "label": self.label,
            "order": self.order,
            "gains_by_cell": self.gains_by_cell,
            "out": self.out,
            "cells_gaining": self.cells_gaining,
            "smallest_gain": self.smallest_gain,
        }


@dataclass(frozen=True)
class Pick:
    """The candidate picked, the reference, why, and every candidate's line."""

    picked: str
    reference: str
    reason: str
    rows: tuple[PickRow, ...]

    @property
    def reference_stays(self) -> bool:
        return self.picked == self.reference

    def document(self) -> dict[str, Any]:
        return {
            "picked": self.picked,
            "reference": self.reference,
            "reference_stays": self.reference_stays,
            "reason": self.reason,
            "table": [row.document() for row in self.rows],
        }


def refuse_bad_declaration(
    candidates: Sequence[CandidateImage], reference: str, order: Sequence[str]
) -> None:
    """The order lists every candidate once, the reference first; the cells are shared."""
    labels = [c.label for c in candidates]
    if len(set(labels)) != len(labels):
        raise ValueError(f"a candidate label is given twice: {labels}")
    if reference not in labels:
        raise ValueError(f"the reference {reference!r} is not one of the candidates {labels}")
    if sorted(order) != sorted(labels) or len(order) != len(labels):
        raise ValueError(f"the order {list(order)} must list every candidate {labels} once")
    if order[0] != reference:
        raise ValueError(f"the order lists the reference {reference!r} first, not {order[0]!r}")
    cells = {c.label: sorted(c.cells) for c in candidates}
    if len({tuple(v) for v in cells.values()}) != 1:
        raise ValueError(
            f"the candidates read different cells ({cells}); a gain is read cell by cell, so "
            "every candidate's image covers the same cells"
        )
    unknown = sorted(set(cells[reference]) - set(CELLS))
    if unknown:
        raise ValueError(f"{unknown} are not cells")


def pick_on_images(
    candidates: Sequence[CandidateImage], reference: str, order: Sequence[str]
) -> Pick:
    """The pick of decision 10 over the candidates' fitting-window images."""
    refuse_bad_declaration(candidates, reference, order)
    by_label = {c.label: c for c in candidates}
    base = {cell: rendered_units(v) for cell, v in by_label[reference].cells.items()}
    rows: list[PickRow] = []
    for position, label in enumerate(order):
        units = {cell: rendered_units(v) - base[cell] for cell, v in by_label[label].cells.items()}
        rows.append(
            PickRow(
                label=label,
                order=position,
                gains_by_cell={cell: units[cell] / SCALE for cell in sorted(units)},
                out=any(u <= -EFFECT_UNITS for u in units.values()),
                cells_gaining=sum(1 for u in units.values() if u >= EFFECT_UNITS),
                smallest_gain=min(units.values()) / SCALE if units else 0.0,
            )
        )
    standing = [r for r in rows if not r.out and r.label != reference and r.cells_gaining > 0]
    if not standing:
        out = [r.label for r in rows if r.out]
        reason = (
            "no candidate gains 0.01 or more in a cell without losing 0.01 or more in another"
            + (f" (out: {out})" if out else "")
            + "; the reference stays"
        )
        return Pick(reference, reference, reason, tuple(rows))
    best = min(standing, key=lambda r: (-r.cells_gaining, -r.smallest_gain, r.order))
    reason = (
        f"{best.label} gains 0.01 or more in {best.cells_gaining} cell(s), loses 0.01 or more "
        f"in none, and its smallest gain is {best.smallest_gain:+.4f}; picked by the most cells "
        "gaining, then the largest smallest gain, then the declared order"
    )
    return Pick(best.label, reference, reason, tuple(rows))


__all__ = [
    "EFFECT_UNITS",
    "SCALE",
    "CandidateImage",
    "Pick",
    "PickRow",
    "pick_on_images",
    "refuse_bad_declaration",
    "rendered_units",
]
