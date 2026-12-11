"""A cut's experimental states as the world model reads them, and the cut's rebuilt past.

From one photo's experimental rows and its ontology alone (no database here):

1. **Naming**: each row's GO id as the cut's ontology names it, as every end state does
   (:func:`protea.core._end_ontology.named`: an alternative id, then a replacement; a term
   the ontology does not hold is dropped and counted).
2. **The binding rule** (the laboratory's, on each side): a protein whose named molecular
   function terms all lie under protein binding (``GO:0005515`` and its descendants) keeps
   no molecular function term; it is flagged (``binding_only_function``).
3. **The state**: the rest, each ``NOT`` term and everything under it taken out, closed
   upwards inside each aspect (:func:`protea.core.own_graph_frame.end_state`, the state
   the supervised heads' labels read), the roots included.
4. **The rebuilt past** (the mask calibration's rule ``annotation_dates``): the rows dated
   at or before the cut's date minus the declared span, a row without a date counted as
   earlier, under the same rules, closed, and kept inside the cut's state. Its pseudo-gains
   (the cut's state minus it) calibrate the masks.

Standard library only, with the platform's end-state functions.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date, timedelta

from protea.core import own_graph_frame
from protea.core._end_ontology import EndOntology, named

#: The top of the binding rule's subtree.
PROTEIN_BINDING = "GO:0005515"
#: The aspect the binding rule reads.
FUNCTION = "F"
#: The one rule of the rebuilt past: the rows' annotation dates over one span.
CALIBRATION_RULE = "annotation_dates"
#: The laboratory's span, three years, the same at every cut.
SPAN_DAYS = 1096


def protein_binding_subtree(ontology: EndOntology) -> frozenset[str]:
    """``GO:0005515`` and every live term under it (none when the ontology lacks it)."""
    if PROTEIN_BINDING not in ontology.live:
        return frozenset()
    children: dict[str, set[str]] = defaultdict(set)
    for child, parents in ontology.parents.items():
        for parent in parents:
            children[parent].add(child)
    seen, stack = {PROTEIN_BINDING}, [PROTEIN_BINDING]
    while stack:
        for child in children[stack.pop()]:
            if child not in seen:
                seen.add(child)
                stack.append(child)
    return frozenset(seen)


def earlier_date(cut_date: date, span_days: int) -> str:
    """The last annotation date (``YYYYMMDD``) of the rebuilt past."""
    return (cut_date - timedelta(days=int(span_days))).strftime("%Y%m%d")


@dataclass(frozen=True)
class DatedRow:
    """One experimental row without ``NOT``: protein, GO id, evidence code, annotation date."""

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


def _binding_rule(
    ontology: EndOntology, direct: Mapping[str, set[str]], subtree: frozenset[str]
) -> tuple[dict[str, set[str]], set[str]]:
    """The direct terms with the binding rule applied, and the proteins it flagged."""
    out, flagged = {}, set()
    for protein, terms in direct.items():
        function = {t for t in terms if ontology.live[t] == FUNCTION}
        if function and function <= subtree:
            flagged.add(protein)
            terms = terms - function
        out[protein] = terms
    return out, flagged


def _closed(
    ontology: EndOntology,
    direct: Mapping[str, set[str]],
    negations: Mapping[str, Iterable[str]],
    counts: Counter[str],
    end: str,
) -> dict[str, frozenset[str]]:
    truth, _ = own_graph_frame.end_state(ontology, direct, negations, counts, end)
    return {
        protein: frozenset().union(*by_aspect.values())
        for protein, by_aspect in truth.items()
        if any(by_aspect.values())
    }


def cut_states(
    ontology: EndOntology,
    rows: Iterable[DatedRow],
    negations: Mapping[str, Iterable[str]],
    last_earlier_date: str,
) -> CutStates:
    """The states at the cut and in its rebuilt past (the module docstring's four steps)."""
    counts: Counter[str] = Counter()
    kept = named_rows(ontology, rows, counts)
    subtree = protein_binding_subtree(ontology)
    direct: dict[str, set[str]] = defaultdict(set)
    before: dict[str, set[str]] = defaultdict(set)
    for row in kept:
        direct[row.accession].add(row.go_id)
        if row.annotation_date is None or row.annotation_date <= last_earlier_date:
            before[row.accession].add(row.go_id)
        if row.annotation_date is None:
            counts["undated_rows"] += 1
    now, flagged = _binding_rule(ontology, direct, subtree)
    then, _ = _binding_rule(ontology, before, subtree)
    closed = _closed(ontology, now, negations, counts, "cut")
    earlier = {
        protein: inside
        for protein, terms in _closed(ontology, then, negations, Counter(), "earlier").items()
        if (inside := terms & closed.get(protein, frozenset()))
    }
    denials = {
        protein: frozenset(found)
        for protein, go_ids in negations.items()
        if (found := named(ontology, go_ids, counts, "cut_not"))
    }
    counts["binding_only_function"] = len(flagged)
    return CutStates(closed, earlier, denials, frozenset(flagged), tuple(kept), dict(counts))


__all__ = [
    "CALIBRATION_RULE",
    "PROTEIN_BINDING",
    "SPAN_DAYS",
    "CutStates",
    "DatedRow",
    "cut_states",
    "earlier_date",
    "named_rows",
    "protein_binding_subtree",
]
