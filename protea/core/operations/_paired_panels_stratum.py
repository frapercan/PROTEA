"""Restricting a paired comparison to one stratum, and naming what it restricted to.

Split out of :mod:`compare_paired_panels` because the two concerns are
different: that module decides what a difference between two arms means, and
this one decides which proteins the difference is over. Keeping them together
pushed the operation past the file budget, which is the budget doing its job.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, NamedTuple

from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn
from protea.core.domain.cell import CELLS
from protea.core.operations._evaluate_prediction_set_strata import neighbourhoods_for
from protea.core.operations._paired_panels_artifact import PanelComparabilityError
from protea.core.strata import (
    AXIS_BANDS,
    NEIGHBOURHOOD_AXES,
    Aspect,
    Category,
    Neighbourhood,
    Stratum,
    gain_origin_in_cell,
    stratum_for,
)
from protea.core.window_placement import (
    TargetPlacement,
    kept_graph_only_aspects,
    placement_of_window,
)

#: Stands in when no donor axis was requested, so the one placement path serves
#: both kinds of restriction. Only the window axes may be read off a stratum
#: built with it -- which is exactly the case in which it is used.
_NO_DONOR_READ = Neighbourhood(best_identity=None, donor_is_experimental=None)

#: The axes a protein's placement does not settle: they vary per panel, so the panel
#: key carries them (``category``, ``aspect``) or they are read per panel
#: (``gain_origin``, :func:`_per_panel`).
_PER_PANEL_AXES = ("category", "aspect", "gain_origin")


class Restriction(NamedTuple):
    """Which proteins a panel is narrowed to, and the name that narrowing is reported under.

    The two travel together on purpose. A restricted delta reported under the
    unrestricted panel's name is a number that cannot be told apart from the one
    it is not, so nothing may carry the population without also carrying the label.
    """

    keep: frozenset[str]
    label: str


def validate_stratum(value: dict[str, str] | None) -> dict[str, str] | None:
    """A restriction is a claim about a population, so an unreadable one is refused.

    Reads the bands of each axis from :data:`protea.core.strata.AXIS_BANDS` rather
    than from a list of its own, so the closed vocabularies are known in one place:
    a validator that kept its own copy would keep passing after the enums moved on.

    Both halves are checked. An unknown AXIS would silently restrict nothing and
    report a whole-panel delta under a stratum's name; an unknown BAND would
    restrict to the empty set and report a refusal that looks like a sparse
    stratum rather than like a typo.
    """
    if value is None:
        return None
    if not value:
        raise ValueError(
            "omit restrict_to_stratum to compare the whole panel; an empty mapping "
            "asks for a restriction and names none"
        )
    unknown = sorted(k for k in value if k not in Stratum._fields)
    if unknown:
        raise ValueError(f"unknown stratum axes {unknown}; the axes are {list(Stratum._fields)}")
    for axis, band in value.items():
        allowed = [b.value for b in AXIS_BANDS[axis]]
        if band not in allowed:
            raise ValueError(f"{axis}={band!r} is not one of {allowed}")
    return dict(value)


def stratum_label(key: str, restrict: dict[str, str] | None) -> str:
    """``NK:MFO`` unrestricted, ``NK:MFO@length=512-1024`` restricted.

    Axes are sorted so the same restriction always produces the same string:
    a key that varied with dict order would file one stratum under two names.
    """
    if not restrict:
        return key
    inner = ",".join(f"{a}={restrict[a]}" for a in sorted(restrict))
    return f"{key}@{inner}"


def _place(
    placement: dict[str, TargetPlacement],
    hoods: dict[str, Any],
    restrict: dict[str, str],
    *,
    needs_donor: bool,
) -> tuple[set[str], int]:
    """Which targets sit in the stratum, and how many could not be placed at all.

    The two are returned together because reporting the first without the second
    would let a stratum thinned by missing alignments read as a stratum that is
    genuinely small. Only a retrieval axis can leave a target unplaced: the
    length, the homology and the coverage come from the window's placement, which
    holds every target.

    ``category`` and ``aspect`` are fixed here rather than matched: they vary per
    ROW of the artefact, not per protein, so the panel key already carries them
    and matching them again on a protein would be matching the wrong thing. The
    gain origin varies with them, so it is matched per panel (:func:`_per_panel`).
    """
    keep: set[str] = set()
    unplaceable = 0
    axes = [a for a in restrict if a not in _PER_PANEL_AXES]
    for acc, where in placement.items():
        hood = hoods.get(acc)
        if hood is None:
            if needs_donor:
                unplaceable += 1
                continue
            hood = _NO_DONOR_READ
        st = stratum_for(
            category=Category.NO_KNOWLEDGE,
            aspect=Aspect.MOLECULAR_FUNCTION,
            residues=where.residues,
            identity=where.identity,
            coverage=where.coverage,
            retrieval=hood,
        )
        if all(getattr(st, a) == restrict[a] for a in axes):
            keep.add(acc)
    return keep, unplaceable


def _per_panel(
    session: Session,
    window: str,
    keep: frozenset[str],
    restrict: Mapping[str, str],
    panels: Sequence[str],
) -> dict[str, frozenset[str]]:
    """Each panel's members: ``keep``, narrowed to the gain origin the restriction names.

    A target's gain origin is read per panel, from the panel's category and aspect
    and the target's graph-only aspects as its window keeps them
    (:func:`~protea.core.window_placement.kept_graph_only_aspects`,
    :func:`~protea.core.strata.gain_origin_in_cell`): in a partial-knowledge
    panel it is ``graph_only`` or ``new_annotation``, and in every other panel
    ``not_partial_knowledge``. So a restriction to ``graph_only`` leaves the
    no-knowledge and limited-knowledge panels empty, and each says so.
    """
    band = restrict.get("gain_origin")
    if band is None:
        return dict.fromkeys(panels, keep)
    graph_only = kept_graph_only_aspects(session, window)
    return {
        panel: frozenset(
            accession
            for accession in keep
            if gain_origin_in_cell(panel, graph_only.get(accession)) == band
        )
        for panel in panels
    }


def _window_of(baseline: Mapping[str, Any]) -> str:
    """The baseline's window, whose placement places the targets."""
    window = baseline.get("evaluation_set_id")
    if not window:
        raise PanelComparabilityError(
            "restricting to a stratum reads the window's placement, and the baseline names "
            "no window"
        )
    return str(window)


def stratum_population(
    session: Session,
    restrict: dict[str, str],
    baseline: dict[str, Any],
    emit: EmitFn,
    panels: Sequence[str] = CELLS,
) -> dict[str, frozenset[str]]:
    """The accessions that sit in the requested stratum, per panel.

    ``baseline`` is the baseline result's provenance: its window and its
    prediction set. ``panels`` are the cells compared; each holds the same members
    unless the restriction names a gain origin, read per panel (:func:`_per_panel`).

    WHOSE PLACEMENT DEFINES MEMBERSHIP. The six window axes (category, aspect,
    length, homology, coverage, gain origin) are the window's: the length, the
    homology and the coverage come from its placement (:mod:`protea.core.window_placement`)
    and the gain origin from the graph-only aspects kept beside it, so both arms answer
    identically. The three retrieval axes are properties of a RETRIEVAL, and the
    two arms retrieved different donors, so for those membership is taken from
    the baseline, never from the arm under test. "Among the proteins whose
    nearest donor the baseline found without experimental support, does the
    challenger help?" is a question with an answer. Membership read from the
    challenger would let a method that retrieves worse choose an easier
    population to be measured on. The choice is recorded on the job.
    """
    window = _window_of(baseline)
    needs_donor = bool(NEIGHBOURHOOD_AXES & set(restrict))
    placement = placement_of_window(session, window)
    prediction_set_id = str(baseline.get("prediction_set_id"))
    hoods = neighbourhoods_for(session, prediction_set_id) if needs_donor else {}

    keep, unplaceable = _place(placement, hoods, restrict, needs_donor=needs_donor)
    members = _per_panel(session, window, frozenset(keep), restrict, panels)

    emit(
        "compare_paired_panels.stratum",
        f"population restricted to {restrict}",
        {
            "restrict_to_stratum": dict(restrict),
            "window": window,
            "retrieval_from": "baseline",
            "baseline_prediction_set_id": prediction_set_id,
            "n_in_stratum": len(keep),
            "n_in_stratum_by_panel": {panel: len(m) for panel, m in members.items()},
            "n_unplaceable": unplaceable,
            "reads_a_donor": needs_donor,
        },
        "info",
    )
    if not any(members.values()):
        raise PanelComparabilityError(
            f"no protein sits in stratum {restrict}: the restriction selects an empty "
            "population, so there is nothing to resample. That is a refusal and not a "
            "zero delta."
        )
    return members
