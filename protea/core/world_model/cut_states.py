"""A cut's experimental states as the world model reads them, and the cut's rebuilt past.

From one photo's experimental rows and its ontology alone (no database here):

1. **Naming**: each row's GO id as the cut's ontology names it, as every end state does
   (:func:`protea.core._end_ontology.named`: an alternative id, then a replacement; a term
   the ontology does not hold is dropped and counted).
2. **The state**: each ``NOT`` term and everything under it taken out, the rest closed
   upwards inside each aspect (:func:`protea.core.own_graph_frame.end_state`, the state
   the supervised heads' labels read), the roots included.
3. **The binding rule**, the platform truth's (``binding_and_ancestors_t1``): a protein whose
   closed molecular function side holds nothing but protein binding (``GO:0005515``) and its
   ancestors in the cut's ontology (:func:`protea.core.own_graph_frame.binding_terms`) loses
   that side and is flagged (``binding_only_function``). The truth's own function applies it
   (:func:`protea.core._binding_rule.drop_propagated_binding_only_mfo`), here on each state.
   A descendant of protein binding is real function. Decided 2026-12-13: it replaced the
   laboratory's rule, which read protein binding and its descendants on the direct terms.
4. **The rebuilt past**: the rows dated at or before the cut's date minus the declared span,
   a row without a date counted as earlier, under the same rules, closed, and kept inside the
   cut's state. Its pseudo-gains (the cut's state minus it) calibrate the masks. The rows come
   dated by the mask calibration's rule: ``annotation_dates`` (:data:`CALIBRATION_RULE`) gives
   each row its own date, ``earliest_annotation_dates`` its earliest across the photos up to
   the cut (:mod:`protea.core.world_model.earliest_dates`).

Standard library only, with the platform's end-state and binding functions.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date, timedelta

from protea.core import own_graph_frame
from protea.core._binding_rule import (
    PROTEIN_BINDING,
    binding_step,
    drop_propagated_binding_only_mfo,
)
from protea.core._end_ontology import EndOntology, named

#: The platform truth's binding rule as the step it takes on the side it reads, the closed
#: function side; this module takes it on each state it builds.
_BINDING_STEP = binding_step(own_graph_frame.BINDING_RULE, t1_side=True)
#: The aspect the binding rule reads.
FUNCTION = "F"
#: The rule of the rebuilt past that reads each row's own annotation date over one span.
CALIBRATION_RULE = "annotation_dates"
#: The laboratory's span, three years, the same at every cut.
SPAN_DAYS = 1096


def _binding_terms(ontology: EndOntology) -> frozenset[str]:
    """The platform truth's binding terms in the cut's ontology: protein binding and its ancestors.

    :func:`protea.core.own_graph_frame.binding_terms`, which refuses an ontology without
    protein binding; here such an ontology has none, and the rule drops nothing.
    """
    if PROTEIN_BINDING not in ontology.live:
        return frozenset()
    return own_graph_frame.binding_terms(ontology)


def earlier_date(cut_date: date, span_days: int) -> str:
    """The last annotation date (``YYYYMMDD``) of the rebuilt past."""
    return (cut_date - timedelta(days=int(span_days))).strftime("%Y%m%d")


@dataclass(frozen=True)
class DatedRow:
    """One experimental row without ``NOT``: protein, GO id, evidence code, and the date the
    rebuilt past reads (its annotation date, or its earliest under ``earliest_annotation_dates``)."""

    accession: str
    go_id: str
    code: str
    annotation_date: str | None


@dataclass(frozen=True)
class CutStates:
    """The proteins' states at the cut and in the rebuilt past, and what each rule did.

    ``closed`` and ``earlier`` map a protein to its closed terms (roots included);
    ``denials`` to its ``NOT`` terms as the cut names them; ``rows`` are the named rows
    the states were built from (before the binding rule), sorted.
    """

    closed: dict[str, frozenset[str]]
    earlier: dict[str, frozenset[str]]
    denials: dict[str, frozenset[str]]
    binding_only_function: frozenset[str]
    rows: tuple[DatedRow, ...]
    counts: dict[str, int]


def named_rows(
    ontology: EndOntology, rows: Iterable[DatedRow], counts: Counter[str]
) -> list[DatedRow]:
    """Each row under the cut's name for its term; rows of terms it does not hold dropped."""
    out = []
    for row in rows:
        found = named(ontology, (row.go_id,), counts, "cut_positive")
        if found:
            (go_id,) = found
            out.append(DatedRow(row.accession, go_id, row.code, row.annotation_date))
    return sorted(out, key=lambda r: (r.accession, r.go_id, r.code, r.annotation_date or ""))


def _closed(
    ontology: EndOntology,
    direct: Mapping[str, set[str]],
    negations: Mapping[str, Iterable[str]],
    counts: Counter[str],
    end: str,
    binding: frozenset[str],
) -> tuple[dict[str, frozenset[str]], frozenset[str]]:
    """One state with the binding rule applied, and the proteins whose function side it took."""
    truth, _ = own_graph_frame.end_state(ontology, direct, negations, counts, end)
    function = {protein for protein, by_aspect in truth.items() if FUNCTION in by_aspect}
    drop_propagated_binding_only_mfo(truth, _BINDING_STEP, binding)
    closed = {
        protein: frozenset().union(*by_aspect.values())
        for protein, by_aspect in truth.items()
        if any(by_aspect.values())
    }
    return closed, frozenset(p for p in function if FUNCTION not in truth.get(p, {}))


def cut_states(
    ontology: EndOntology,
    rows: Iterable[DatedRow],
    negations: Mapping[str, Iterable[str]],
    last_earlier_date: str,
) -> CutStates:
    """The states at the cut and in its rebuilt past (the module docstring's four steps)."""
    counts: Counter[str] = Counter()
    kept = named_rows(ontology, rows, counts)
    binding = _binding_terms(ontology)
    direct: dict[str, set[str]] = defaultdict(set)
    before: dict[str, set[str]] = defaultdict(set)
    for row in kept:
        direct[row.accession].add(row.go_id)
        if row.annotation_date is None or row.annotation_date <= last_earlier_date:
            before[row.accession].add(row.go_id)
        if row.annotation_date is None:
            counts["undated_rows"] += 1
    closed, flagged = _closed(ontology, direct, negations, counts, "cut", binding)
    then, _ = _closed(ontology, before, negations, Counter(), "earlier", binding)
    earlier = {
        protein: inside
        for protein, terms in then.items()
        if (inside := terms & closed.get(protein, frozenset()))
    }
    denials = {
        protein: frozenset(found)
        for protein, go_ids in negations.items()
        if (found := named(ontology, go_ids, counts, "cut_not"))
    }
    counts["binding_only_function"] = len(flagged)
    return CutStates(closed, earlier, denials, flagged, tuple(kept), dict(counts))


__all__ = [
    "CALIBRATION_RULE",
    "SPAN_DAYS",
    "CutStates",
    "DatedRow",
    "cut_states",
    "earlier_date",
    "named_rows",
]
