"""The two choices a window makes about its own truth, and what they need.

A window is five ids and two rules. The ids say which corpora and which
graphs; the rules say what the delta IS:

* ``truth_profile`` -- whether a t1 term with no node at t0 is dropped by the
  closure (``as_closed``) or replaced by its first live ancestors
  (``projected``);
* ``toi_rule`` -- whether the GAIN may contain anything the pivot can name
  (``pivot_terms``) or only what is live at both ends (``live_in_both_ends``).

Both are part of the window's identity in the database, because both change
the delta, and two windows that differ in either are two different truths.

WHY THIS IS ITS OWN MODULE. Every resolver here reads the SAME thing from the
window -- what its two ends say -- and every one of them has the same trap to
avoid: the native snapshot fields cannot answer it. Keeping them together is
what makes that one paragraph instead of three.
"""

from __future__ import annotations

import uuid
from typing import NamedTuple

from sqlalchemy.orm import Session

from protea.core._binding_rule import (
    DESCENDANTS_STEP,
    PROTEIN_BINDING,
    REQUESTABLE_BINDING_RULES,
    BindingStep,
    binding_step,
)
from protea.core._evaluation_graph import (
    _bfs_closure,
    _live_terms_with_aspect,
    _load_children_by_go_id,
    _load_parents_by_go_id,
    _load_pivot_term_universe,
)
from protea.core._truth_projection import Graph
from protea.core._truth_projection import Request as ProjectionRequest
from protea.core._truth_remap import SideFrame, alias_rows, build_remap
from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet

#: How the t1 side's truth is built, by the name a payload asks for it with.
#:
#: ``as_closed`` is what the platform has always done: a term the pivot cannot
#: express is dropped by the closure intersection, and the gain disappears
#: with it. It stays the default, so no stored window moves.
#:
#: ``projected`` adds the lab's rule (see :mod:`protea.core._truth_projection`):
#: a direct t1 term with no node at t0 is replaced by its first live ancestors
#: before the binding rule and the closure. On the 211 -> 227 window the two
#: profiles differ by 646 proteins and 2,610 entries, which is the whole of
#: the difference between PROTEA's truth and the lab's.
#:
#: ``own_graph`` is LAFA's (:mod:`protea.core.own_graph_frame`): each end named and
#: closed under its OWN ontology, with no pivot in the build, and what that
#: ontology cannot name dropped. Only LAFA's frame builds it.
TRUTH_PROFILES: tuple[str, ...] = ("as_closed", "projected", "own_graph")

#: The profiles the reconciled path builds; it refuses the third.
RECONCILED_PROFILES: tuple[str, ...] = TRUTH_PROFILES[:2]

#: Which terms the GAIN is allowed to contain, by the name a payload asks for
#: it with. Same vocabulary as ``evaluate_prediction_set``'s ``toi_rule``, because
#: it is the same rule asked at two moments: there it decides what cafaeval is
#: told to score, here it decides what counts as a gain in the first place.
#:
#: ``pivot_terms`` (the default) is what the platform has always done: the
#: gain is whatever the pivot can name, and the restriction to the terms of
#: interest happens later, at scoring time.
#:
#: ``live_in_both_ends`` restricts it BEFORE classifying, which is what the
#: lab's frame does. The difference is not the figure -- cafaeval discards a
#: protein with no truth inside the terms of interest either way -- it is the
#: COUNTS: a protein whose only gain is a term obsolete by t1 is not a target
#: at all. Measured on 211 -> 227: one protein, ``Q9FNK4``, whose four gains
#: were alive in 2022 and are obsolete in 2025.
#:
#: ``both_ends_trimmed`` is LAFA's: the same terms of interest, and BOTH ends
#: trimmed to them before the classification, so a t0 term outside them does
#: not make an aspect known. Only LAFA's frame builds it.
GAIN_RULES: tuple[str, ...] = ("pivot_terms", "live_in_both_ends", "both_ends_trimmed")

#: The gain rules the reconciled path builds; it refuses the third.
RECONCILED_GAIN_RULES: tuple[str, ...] = GAIN_RULES[:2]

#: The terms a window is scored over, by its gain rule: the terms its truth
#: could hold, and no others. A gain that may hold anything the pivot names is
#: scored over the pivot's terms; a gain restricted to the terms live at both
#: ends, and LAFA's, trimmed to them, over those, which is the set LAFA scores
#: with and its frame trims to.
#:
#: The evaluator reads this and not the request, so the results of one window
#: are measured over one set of terms (decided on 2026-11-20). Until then a
#: request named the rule and defaulted to ``pivot_terms``: every result on the
#: development store, the frame's included, was scored over the pivot's 47,328
#: terms, obsolete ones too, where the frame trims to 39,028 on 211 -> 227.
SCORED_TERMS: dict[str, str] = {
    "pivot_terms": "pivot_terms",
    "live_in_both_ends": "live_in_both_ends",
    "both_ends_trimmed": "live_in_both_ends",
}

#: Which NOT annotations may take truth away, by the name a payload asks for
#: it with.
#:
#: ``any`` is what the platform has always done: ``_load_not_raw_go_ids``
#: reads every NOT row whatever its evidence code, so a ``NOT|IBA`` removes
#: the term and its descendants from a truth whose positives are experimental
#: only. It stays the default, so no stored window moves.
#:
#: ``experimental`` restricts the negation to the thirteen experimental
#: codes, which is what the lab's frame does and what Francisco declared for
#: the long validation window on 2026-10-27: a truth built from experiment
#: should be denied by experiment, and an inferred NOT stays available as an
#: INPUT to the methods instead of removing ground truth.
#:
#: Measured on 211 -> 227 with everything else held fixed -- same remap, same
#: projection, same two graphs -- the two rules are:
#:
#: ===================  =======  ==============  =====
#: counter              ``any``  experimental    lab
#: ===================  =======  ==============  =====
#: delta_proteins        40.534          40.531  40.531
#: lk_proteins            4.669           4.667   4.667
#: projected_entries      2.619           2.610   2.610
#: projected_pairs        3.830           3.821   3.821
#: projected_proteins     2.237           2.228   2.228
#: ===================  =======  ==============  =====
#:
#: NK and PK do not move. Three proteins and nine projected entries is the
#: whole of it, and it is the difference between reproducing the lab's truth
#: exactly and missing it by three.
#:
#: The lab's own choice here was inherited rather than taken -- their store
#: was built from experimental exports and the other codes were never loaded
#: -- which is why this is a declared field and not a constant.
NOT_CODE_RULES: tuple[str, ...] = ("any", "experimental")


def refuse_unknown_rules(window: ReconciledWindow) -> None:
    """Refuse a window that names a rule this module does not define.

    Here rather than at the builder because the vocabularies are here: a
    fourth rule added to one of these tuples and not to the refusal would be
    accepted as a spelling of its default, which is how a field meant to
    separate two truths ends up merging them.
    """
    for name, rules in (
        ("truth_profile", RECONCILED_PROFILES),
        ("toi_rule", RECONCILED_GAIN_RULES),
        ("not_codes", NOT_CODE_RULES),
        ("binding_rule", REQUESTABLE_BINDING_RULES),
    ):
        value = getattr(window, name)
        if value not in rules:
            raise ValueError(
                f"unknown {name} {value!r} for the reconciled path; expected one of {rules}"
            )


class ReconciledWindow(NamedTuple):
    """The five ids a reconciled delta is built from, plus how to build it.

    One object for the same reason :class:`EvalContext` is one: the five
    travel together through every lookup, every refusal and every insert, and
    a signature that took them loose is a signature somebody can call with
    four. The profile joins them because it decides what the delta IS, not
    how it is stored: two profiles over the same five ids are two different
    truths, which is why it is part of the window's identity in the database
    too. ``binding_rule`` is the last for the same reason: which protein-binding
    rule runs (:mod:`protea.core._binding_rule`) changes the F side of the delta.
    """

    old_annotation_set_id: uuid.UUID
    new_annotation_set_id: uuid.UUID
    old_native_snapshot_id: uuid.UUID
    new_native_snapshot_id: uuid.UUID
    pivot_snapshot_id: uuid.UUID
    truth_profile: str = TRUTH_PROFILES[0]
    toi_rule: str = GAIN_RULES[0]
    not_codes: str = NOT_CODE_RULES[0]
    binding_rule: str = REQUESTABLE_BINDING_RULES[0]


def toi_restricts_the_gain(toi_rule: str) -> bool:
    """Whether this rule trims the gain to the terms of interest.

    ONE SPELLING, because there were nearly two. ``_terms_of_interest`` does
    not look at the rule: it always intersects the two ends' live sets, and
    this condition is what decides whether that intersection is APPLIED.
    ``pivot_terms`` is the default of :data:`GAIN_RULES`, so a caller that
    computed the intersection and forgot the condition would restrict a gain
    that was never restricted, and the artefact would say nothing.

    The transitions export asked for exactly that and got it right only
    because the desktop session asked what a ``pivot_terms`` window would do.
    """
    refuse_unknown_rules(
        ReconciledWindow(
            uuid.uuid4(),
            uuid.uuid4(),
            uuid.uuid4(),
            uuid.uuid4(),
            uuid.uuid4(),
            toi_rule=toi_rule,
        )
    )
    return toi_rule == "live_in_both_ends"


def _window_end_snapshots(
    session: Session, window: ReconciledWindow
) -> tuple[uuid.UUID, uuid.UUID]:
    """The ontology each end's corpus was loaded under.

    NOT ``old_native_snapshot_id`` / ``new_native_snapshot_id``. Those two do
    two jobs -- which graph closes each side, and which ontologies the window
    spans -- and asking for a closure under t0's graph alone means setting
    both to t0, which erases t1. The 211 -> 227 validation window has that
    done, and reading the native fields there made the projection climb t0's
    graph and project nothing at all.

    Twin of ``_evaluate_prediction_set_setup._window_end_snapshots``, which answers the same
    question for the terms of interest. That module imports this one.
    """
    ends = []
    for set_id in (window.old_annotation_set_id, window.new_annotation_set_id):
        row = session.get(AnnotationSet, set_id)
        if row is None:
            raise ValueError(
                f"EvaluationSet names an AnnotationSet that is gone ({set_id}); neither "
                "the projection nor the terms of interest can be resolved from its ends"
            )
        ends.append(row.ontology_snapshot_id)
    return ends[0], ends[1]


def _terms_of_interest(session: Session, window: ReconciledWindow) -> set[str]:
    """The ids non-obsolete in the ontology of BOTH ends.

    The same rule ``_evaluate_prediction_set_setup`` resolves for cafaeval's ``-toi``, asked
    here because the gain has to be restricted BEFORE the delta is
    classified: a protein whose only gain is a term obsolete by t1 is not a
    target, and classifying first would have made it one. On 211 -> 227 this
    is 39,028 terms against the pivot's 47,328.

    IT ASKS FOR THE ID AND NOT FOR THE IDENTITY, AND THAT IS A DECLARED
    LIMITATION. The two live sets are compared as ids, so a term GO renamed
    between the eras fails the test under one spelling while its identity was
    alive in both. After the anchoring fix of 2026-11-07 the gain is written
    in the ids of the graph that CLOSES each side, and this rule still reads
    the ids of the eras that LOADED each corpus, so a remapped destination can
    be trimmed out of the gain and nothing counts it.

    MEASURED, 2026-11-08, on the window furthest from the pivot: 156 -> 157,
    six years out from ``releases/2022-07-01``. A version by identity (each
    era's live set passed through the closing graph's map, then intersected)
    would recover **3 terms over 11 proteins**, out of a total trim of 109
    terms over 928. Since that is the furthest window, the rest are that order
    or smaller.

    SO IT IS DECLARED AND NOT CHANGED. And the other direction was checked
    too, because "a bigger set" was the wrong way to think about it: the
    identity version is SMALLER, 39,575 against 42,819, and the 3,286 ids it
    drops cannot appear in any gain at all. Verified on the same window: of
    the 6,796 distinct ids across NK, LK and PK, **zero** are absent from the
    pivot's live set, because the map leaves a live id alone and discards what
    the closing graph cannot name. So the identity version is strictly better
    exactly where it matters and the improvement is those 3 terms, which is
    not worth re-generating a campaign for.

    Found by the desktop session reading the anchoring fix, and its sentence
    is the one to quote.
    """
    old_snapshot, new_snapshot = _window_end_snapshots(session, window)
    old_live, _ = _live_terms_with_aspect(session, old_snapshot)
    new_live, _ = _live_terms_with_aspect(session, new_snapshot)
    return old_live & new_live


def _frame_of(session: Session, closing_snapshot_id: uuid.UUID) -> SideFrame:
    """The graph that closes ONE side, and what it says about its synonyms.

    THE ARGUMENT IS THE SNAPSHOT THAT CLOSES THE SIDE, explicitly and with no
    default, because the previous version took the window and read the t0
    CORPUS's snapshot -- and a corpus is always live in its own era, so the
    whole rule resolved nothing. :mod:`protea.core._truth_remap` carries the
    measurement. Callers pass ``old_native_snapshot_id`` for the t0 side and
    ``new_native_snapshot_id`` for the t1 side; when a window closes both
    ends under one pivot the two calls are the same call, and that is the
    construction where the old anchoring was a no-op.

    The map, the liveness test and the aspects all come from this one
    snapshot, which is what :class:`SideFrame` exists to keep true.

    REFUSES WITHOUT THE MAP, and that refusal is what keeps the profile name
    honest. ``projected`` means "remapped, then projected"; a build that
    found no alias rows would silently mean "projected only", and the same
    four letters would name two different truths in two different windows.
    Load them with ``load_ontology_aliases``, which reads the ARCHIVED OBO
    and verifies its sha256.
    """
    rows = alias_rows(session, closing_snapshot_id)
    if not rows:
        raise ValueError(
            f"ontology snapshot {closing_snapshot_id} closes a side of this window "
            "and has no rows in go_term_alias, so a term it cannot name with a "
            "published successor cannot be told from one with none. Run "
            "load_ontology_aliases on it: without the map this profile would "
            "quietly mean 'projected without remapping', which is a different "
            "truth under the same name"
        )
    live, _ = _live_terms_with_aspect(session, closing_snapshot_id)
    # The aspects come from the WHOLE universe of this snapshot and not from
    # its live set, because the id whose aspect is in question is the one
    # being remapped -- and that id is obsolete here by construction, which
    # is exactly why it has no entry among the live. Reading the live map
    # left every aspect crossing uncounted, which is the shape of counter
    # this module already got wrong once by reading the wrong snapshot.
    # (Its name says pivot because that is its usual argument; what it
    # returns is every term of the snapshot it is given that has an aspect.)
    _, aspect = _load_pivot_term_universe(session, closing_snapshot_id)
    return SideFrame(
        snapshot_id=closing_snapshot_id,
        live=live,
        remap=build_remap(rows, live, aspect),
    )


class _Side(NamedTuple):
    """One end of the window: its corpus, the graph that closes it, and what
    that graph says about ids it no longer uses as primary.

    The THREE travel together through both reconcile steps, and bundling them
    is what leaves room for the window's rules without passing seven
    arguments. The third joined them with the anchoring fix: a side holding
    the graph but somebody else's map is the defect that fix removed.
    """

    annotation_set_id: uuid.UUID
    native_snapshot_id: uuid.UUID
    #: The remapping of ``native_snapshot_id``, which is the THIRD thing
    #: that has to come from that one snapshot. ``None`` unless the profile
    #: remaps. See :mod:`protea.core._truth_remap`.
    frame: SideFrame | None = None
    #: Where this end applies the window's protein-binding rule. The rule is the
    #: window's, the step is the side's: ``binding_and_ancestors_t1`` drops at t1
    #: and not at t0.
    binding: BindingStep = DESCENDANTS_STEP


def _sides_of(
    session: Session, window: ReconciledWindow, project: ProjectionRequest | None
) -> tuple[_Side, _Side]:
    """The window's two ends, each carrying the graph that closes it.

    Built in one place so the experimental rule and the NOT rule cannot end
    up holding different frames for the same side.
    """
    frames = _frames_by_snapshot(session, window) if project else {}
    return (
        _Side(
            window.old_annotation_set_id,
            window.old_native_snapshot_id,
            frames.get(window.old_native_snapshot_id),
            binding_step(window.binding_rule, t1_side=False),
        ),
        _Side(
            window.new_annotation_set_id,
            window.new_native_snapshot_id,
            frames.get(window.new_native_snapshot_id),
            binding_step(window.binding_rule, t1_side=True),
        ),
    )


def _frames_by_snapshot(session: Session, window: ReconciledWindow) -> dict[uuid.UUID, SideFrame]:
    """One frame per snapshot that CLOSES a side, built once per window.

    Keyed by snapshot id, which is also how each side finds its own. A window
    that closes both ends under one pivot makes the two sides share one
    frame, and that falls out of the key instead of being a case somebody has
    to remember to write. Called only for a profile that remaps, because
    :func:`_frame_of` refuses a snapshot with no alias rows and no other
    profile has any reason to have loaded them.
    """
    return {
        snapshot_id: _frame_of(session, snapshot_id)
        for snapshot_id in {
            window.old_native_snapshot_id,
            window.new_native_snapshot_id,
        }
    }


def _projection_request(session: Session, window: ReconciledWindow) -> ProjectionRequest:
    """Which graph the projection climbs, and which terms it may land on.

    THE TWO COME FROM DIFFERENT PLACES, and reading this docstring as though
    they came from one is how both halves got anchored wrong in turn:

    * THE CLIMB is read FROM THE ANNOTATION SETS, never from the window's
      native fields. That is the defect described just below, measured;
    * THE LANDINGS are read from a native field, ``old_native_snapshot_id``,
      and that is the second defect, described at the end. A landing has to
      be a node the window can still name, which is a question about the
      graph that closes t0 and not about the era that loaded its corpus.

    ``old_native_snapshot_id`` and ``new_native_snapshot_id`` do two jobs.
    They say which graph closes each side, and they are the only other record
    of which ontologies the window spans. Asking for a closure under t0's
    graph alone -- supported, and done on the 211 -> 227 validation window --
    means setting BOTH to t0, which erases t1.

    The first wiring of this used them, and on that window it climbed the
    2022-07-01 graph while believing it was climbing t1's. Asking "is this
    term live at t1" of t0's graph answers no for every term t0 does not
    have, so all 2,619 candidates were classified as obsolete-at-t1, nothing
    projected at all, and the populations did not move. The lab projects
    2,610 of those and remaps the other 9 through ``replaced_by``, which is
    how the number told us which half was wrong: the terms were identified
    correctly and the graph was not.

    ``AnnotationSet.ontology_snapshot_id`` is fixed when the corpus is
    loaded and is independent of any later closure choice, so it answers the
    question the native fields were overloaded with. Same reason, same fix
    and same regression test as the terms of interest in
    ``_evaluate_prediction_set_setup._window_end_snapshots``.

    THE LANDINGS, the second half of the anchoring fix. Read from the t0
    corpus's era, 1,608 of an early window's 43,435 candidate landings were
    ids the pivot has no row for: a gain that landed on one survived both
    rules and vanished at the intersection anyway. Non-obsolete and not the
    pivot's whole universe, for the reason already written here: the pivot
    keeps obsolete terms and cafaeval's graph does not.
    """
    _, new_snapshot = _window_end_snapshots(session, window)
    target, _ = _live_terms_with_aspect(session, window.old_native_snapshot_id)
    live, aspect = _live_terms_with_aspect(session, new_snapshot)
    return ProjectionRequest(
        graph=Graph(
            parents=_load_parents_by_go_id(session, new_snapshot),
            aspect=aspect,
            live=live,
            binding=frozenset(
                _bfs_closure({PROTEIN_BINDING}, _load_children_by_go_id(session, new_snapshot))
            ),
        ),
        target=target,
        # The remapping is NOT here: it is per side, keyed by the snapshot
        # that closes that side, and one window can close its two ends under
        # two graphs. ``_frame_of`` builds it; see :class:`SideFrame`.
    )


def _keep_within_toi(
    new_by_ns: dict[str, dict[str, set[str]]],
    old_by_ns: dict[str, dict[str, set[str]]],
    toi: set[str],
) -> dict[str, dict[str, set[str]]]:
    """``kept = (new & toi) | (new & old)``, per protein and aspect.

    The lab's rule, from ``sfjepa.world.truth.single_truth``: "only the gains
    are cut: the categories come from the whole known state at q, and removed
    stays old - new". Three consequences, and each one is a decision:

    * only the GAIN is restricted. A protein whose only gain is a term
      obsolete by t1 stops being a target, which is the one protein
      (``Q9FNK4``) between PROTEA's delta and the lab's that is not a
      ``replaced_by`` case;
    * the CLASSIFICATION still sees t0 whole. A term outside the terms of
      interest that the protein already had at t0 keeps its aspect non-empty,
      so the protein is PK and not LK. That is why ``old_by_ns`` is read here
      and not trimmed;
    * a term already known at t0 stays in ``kept`` even when it is outside
      the terms of interest, so ``removed = old - new`` does not acquire
      losses that the restriction invented.

    ``known`` and ``pk_known`` are not touched at all: they are ``old``, and
    cafaeval's own ``-toi`` restricts them at scoring time.
    """
    kept: dict[str, dict[str, set[str]]] = {}
    for protein, ns_map in new_by_ns.items():
        old_ns = old_by_ns.get(protein, {})
        trimmed: dict[str, set[str]] = {}
        for ns, terms in ns_map.items():
            survivors = (terms & toi) | (terms & old_ns.get(ns, set()))
            if survivors:
                trimmed[ns] = survivors
        if trimmed:
            kept[protein] = trimmed
    return kept


__all__ = [
    "GAIN_RULES",
    "RECONCILED_GAIN_RULES",
    "RECONCILED_PROFILES",
    "TRUTH_PROFILES",
    "ProjectionRequest",
    "ReconciledWindow",
]
