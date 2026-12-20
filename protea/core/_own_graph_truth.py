"""The own-graph frame's truth, apart from the database layer.

The rules of the own-graph frame (:mod:`protea.core.own_graph_frame`, whose docstring
states them step by step, with the reference they follow and the author's one departure)
applied to inputs already read: each end's experimental ids, the ``NOT`` ids of both ends
and each end's ontology (:class:`OwnGraphInputs`). :func:`own_graph_truth` builds a
window's truth from them, and :func:`made_by_the_ontology_alone` names the gains closing
each end under its own ontology made with no new annotation.

:mod:`protea.core.own_graph_frame` reads those inputs from the database and re-exports
every name here, so its callers are unchanged. The rules live here so that a compute node
runs them with the builder code alone (the observation model's own-axis graph-only gains,
:mod:`protea.core.observation_model.graph_only`). Standard library only.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from typing import Any, NamedTuple

from protea.core._binding_rule import (
    BindingStep,
    drop_propagated_binding_only_mfo,
)
from protea.core._end_ontology import EndOntology, named
from protea.core._evaluation_delta import EvaluationData, _classify_protein_deltas

#: The two commits this module was written from. Stamped on every window it
#: builds, so a reader knows which version of LAFA's rules made the truth.
LAFA_WORKFLOW = "github.com/anphan0828/CAFA_forever@2ce245715aa9"
LAFA_PACKAGE = "github.com/anphan0828/democafa_package@1102e34ec2cd"

#: The profile and the gain rule only this frame builds, and the binding rule
#: it applies (:mod:`protea.core._truth_rules`, :mod:`protea.core._binding_rule`).
PROFILE = "own_graph"
GAIN_RULE = "both_ends_trimmed"
BINDING_RULE = "binding_and_ancestors_t1"

PROTEIN_BINDING = "GO:0005515"

#: Step 5 runs at t1, on the propagated and trimmed F side.
_AT_T1 = BindingStep(on_direct_terms=False, on_propagated_f=True)

#: ``{protein: {aspect: {go_id}}}``, the shape of one end's truth.
ByAspect = dict[str, dict[str, set[str]]]


class _Walks:
    """Ancestors and descendants in one ontology, each term walked once.

    A visited set, not recursion: one GO release (2024-06-10) has cycles, and
    a walk has to end on it as on every other.
    """

    def __init__(self, ontology: EndOntology) -> None:
        self._up: Mapping[str, Iterable[str]] = ontology.parents
        down: dict[str, set[str]] = defaultdict(set)
        for child, parents in ontology.parents.items():
            for parent in parents:
                down[parent].add(child)
        self._down: Mapping[str, Iterable[str]] = down
        self._cache: dict[tuple[bool, str], frozenset[str]] = {}

    def ancestors(self, go_id: str) -> frozenset[str]:
        """``go_id`` and every term above it."""
        return self._walk(go_id, upward=True)

    def descendants(self, go_id: str) -> frozenset[str]:
        """``go_id`` and every term under it."""
        return self._walk(go_id, upward=False)

    def _walk(self, start: str, *, upward: bool) -> frozenset[str]:
        found = self._cache.get((upward, start))
        if found is None:
            edges = self._up if upward else self._down
            seen = {start}
            stack = [start]
            while stack:
                for step in edges.get(stack.pop(), ()):
                    if step not in seen:
                        seen.add(step)
                        stack.append(step)
            found = self._cache[(upward, start)] = frozenset(seen)
        return found


def _direct_terms(
    ontology: EndOntology,
    walks: _Walks,
    positives: Mapping[str, Iterable[str]],
    negations: Mapping[str, Iterable[str]],
    counts: Counter[str],
    end: str,
) -> dict[str, set[str]]:
    """Steps 1 and 2 at one end, then the author's negation: each protein's direct terms."""
    out: dict[str, set[str]] = {}
    for protein, raw_ids in positives.items():
        direct = named(ontology, raw_ids, counts, f"{end}_positive")
        denied = negations.get(protein)
        if denied:
            negated: set[str] = set()
            for go_id in named(ontology, denied, counts, f"{end}_not"):
                negated |= walks.descendants(go_id)
            if direct & negated:
                counts[f"{end}_negated_proteins"] += 1
                counts[f"{end}_negated_direct_terms"] += len(direct & negated)
                direct -= negated
        if direct:
            out[protein] = direct
    return out


def _propagated(ontology: EndOntology, walks: _Walks, direct: Mapping[str, set[str]]) -> ByAspect:
    """Step 3: every direct term and its ancestors, by aspect."""
    truth: ByAspect = {}
    for protein, terms in direct.items():
        by_aspect: dict[str, set[str]] = defaultdict(set)
        for go_id in terms:
            for term in walks.ancestors(go_id):
                by_aspect[ontology.live[term]].add(term)
        truth[protein] = dict(by_aspect)
    return truth


def end_truth(
    ontology: EndOntology,
    positives: Mapping[str, Iterable[str]],
    negations: Mapping[str, Iterable[str]],
    counts: Counter[str],
    end: str,
) -> ByAspect:
    """Steps 1 to 3 at one end, with the author's negation before the propagation.

    ``positives`` are the end's experimental rows without ``NOT``, by protein;
    ``negations`` the ``NOT`` ids of BOTH ends, by protein, which this end names
    under its own ontology before taking each one and everything under it out
    of the protein's direct terms.
    """
    walks = _Walks(ontology)
    return _propagated(
        ontology, walks, _direct_terms(ontology, walks, positives, negations, counts, end)
    )


def end_state(
    ontology: EndOntology,
    positives: Mapping[str, Iterable[str]],
    negations: Mapping[str, Iterable[str]],
    counts: Counter[str],
    end: str,
) -> tuple[ByAspect, dict[str, set[str]]]:
    """One end as a state: its truth, as :func:`end_truth` builds it, and what each protein is denied.

    The denied terms are the ones the negation takes out: each ``NOT`` id of the
    protein named under this end's ontology, and every term under it. A truth
    needs only the first half; a state that a method fits on or reads needs
    both, so it never gives a protein a term the end says it does not have.
    """
    walks = _Walks(ontology)
    truth = _propagated(
        ontology, walks, _direct_terms(ontology, walks, positives, negations, counts, end)
    )
    denied: dict[str, set[str]] = {}
    for protein, go_ids in negations.items():
        # Named again with a counter of its own: _direct_terms has already
        # counted the renamings of every protein that holds a positive term.
        terms = {
            term
            for go_id in named(ontology, go_ids, Counter(), f"{end}_not")
            for term in walks.descendants(go_id)
        }
        if terms:
            denied[protein] = terms
    return truth, denied


def _made_by_the_ontology_alone(
    protein: str,
    gains: set[str],
    direct_t0: Mapping[str, set[str]],
    direct_t1: Mapping[str, set[str]],
    walks_t1: _Walks,
) -> set[str]:
    """The gains of ``protein`` no new direct annotation explains: made by an edit to the ontology.

    The rule, written once: a gain is explained when it is an ancestor, at t1,
    of a direct term the protein did not hold at t0. The window's counts
    (:func:`_made_by_the_ontology`) and the stratum of each target and aspect
    (:func:`graph_only_aspects`) are both read through it.
    """
    explained: set[str] = set()
    for go_id in direct_t1.get(protein, set()) - direct_t0.get(protein, set()):
        explained |= walks_t1.ancestors(go_id)
    return gains - explained


def _made_by_the_ontology(
    pk: Mapping[str, set[str]],
    direct_t0: Mapping[str, set[str]],
    direct_t1: Mapping[str, set[str]],
    walks_t1: _Walks,
) -> Counter[str]:
    """PK gains no new direct annotation explains: made by an edit to the ontology alone.

    Counted per protein over its aspects, by :func:`_made_by_the_ontology_alone`.
    Counted and kept, as LAFA keeps them; the frame's page lists this among the
    known flaws.
    """
    # Both keys on every window, zero included: a missing count reads as "not measured".
    found: Counter[str] = Counter(
        {"pk_pairs_made_by_the_ontology": 0, "pk_proteins_made_by_the_ontology": 0}
    )
    for protein, gains in pk.items():
        unexplained = _made_by_the_ontology_alone(protein, gains, direct_t0, direct_t1, walks_t1)
        found["pk_pairs_made_by_the_ontology"] += len(unexplained)
        if unexplained == gains:
            found["pk_proteins_made_by_the_ontology"] += 1
    return found


def terms_of_interest(t0: EndOntology, t1: EndOntology) -> frozenset[str]:
    """Step 4's terms: the ids live in both ontologies."""
    return frozenset(t0.live.keys() & t1.live.keys())


def trimmed(truth: ByAspect, keep: frozenset[str]) -> ByAspect:
    """Step 4's trim for one end: every term outside ``keep`` leaves, then every empty aspect."""
    out: ByAspect = {}
    for protein, by_aspect in truth.items():
        kept = {aspect: inside for aspect, terms in by_aspect.items() if (inside := terms & keep)}
        if kept:
            out[protein] = kept
    return out


def binding_terms(t0: EndOntology) -> frozenset[str]:
    """Step 5's set: "protein binding" and its ancestors in the t0 ontology.

    LAFA reads it the same way, from its pivot graph, as
    ``nx.descendants(F, "GO:0005515")`` on an obonet graph whose edges run from
    child to parent, which returns the ancestors: "binding" and the
    molecular-function root, the three of :data:`protea.core._binding_rule.PROTEIN_BINDING_AND_ANCESTORS`.
    """
    if PROTEIN_BINDING not in t0.live:
        raise ValueError(
            f"{PROTEIN_BINDING} is not a live term of the t0 ontology, so LAFA's binding "
            "rule has no set to test the F side against"
        )
    return _Walks(t0).ancestors(PROTEIN_BINDING)


class OwnGraphInputs(NamedTuple):
    """What the frame reads from the store: both ontologies and both ends' rows."""

    t0: EndOntology
    t1: EndOntology
    t0_positives: Mapping[str, set[str]]
    t1_positives: Mapping[str, set[str]]
    #: ``NOT`` ids of both ends, unioned per protein: a term a protein is known
    #: not to have at either end is truth at neither.
    negations: Mapping[str, set[str]]


def _pairs(truth: ByAspect) -> int:
    return sum(len(terms) for by_aspect in truth.values() for terms in by_aspect.values())


def own_graph_truth(inputs: OwnGraphInputs) -> tuple[EvaluationData, dict[str, Any]]:
    """Steps 1 to 6 on what the store holds, and the counts of what each step did."""
    counts: Counter[str] = Counter()
    walks = _Walks(inputs.t0), _Walks(inputs.t1)
    direct = (
        _direct_terms(inputs.t0, walks[0], inputs.t0_positives, inputs.negations, counts, "t0"),
        _direct_terms(inputs.t1, walks[1], inputs.t1_positives, inputs.negations, counts, "t1"),
    )
    old = _propagated(inputs.t0, walks[0], direct[0])
    new = _propagated(inputs.t1, walks[1], direct[1])
    toi = terms_of_interest(inputs.t0, inputs.t1)
    for end, truth in (("t0", old), ("t1", new)):
        counts[f"{end}_pairs_before_trim"] = _pairs(truth)
    old, new = trimmed(old, toi), trimmed(new, toi)
    for end, truth in (("t0", old), ("t1", new)):
        counts[f"{end}_pairs_after_trim"] = _pairs(truth)
    binding_dropped = drop_propagated_binding_only_mfo(new, _AT_T1, binding_terms(inputs.t0))
    nk, lk, pk, pk_known, removed = _classify_protein_deltas(old, new)
    counts.update(_made_by_the_ontology(pk, direct[0], direct[1], walks[1]))
    data = EvaluationData(
        nk=nk,
        lk=lk,
        pk=pk,
        known={protein: set().union(*by_aspect.values()) for protein, by_aspect in old.items()},
        pk_known=pk_known,
        removed=removed,
        binding_dropped={"old_exp": 0, "new_exp": binding_dropped},
    )
    # The two sources keep their cited names; the counts are the frame's own
    # (protea.core.earlier_names.WINDOW_STATS_PREFIXES: they were ``lafa_*``).
    stats = {
        "lafa_workflow": LAFA_WORKFLOW,
        "lafa_package": LAFA_PACKAGE,
        "terms_of_interest": len(toi),
        **{f"own_graph_{name}": count for name, count in sorted(counts.items())},
    }
    return data, stats


#: ``{protein: {aspect: {go_id}}}``: each partial-knowledge target's gains, by the
#: aspect the window's pivot gives each gained term, the cell the evaluator scores it in.
GainsByAspect = Mapping[str, Mapping[str, set[str]]]


def gains_by_aspect(pk: Mapping[str, set[str]], aspect_of: Mapping[str, str]) -> GainsByAspect:
    """The partial-knowledge gains of a window's truth split by the aspect ``aspect_of`` gives.

    ``aspect_of`` is the window's pivot (the evaluator's ontology), so a target
    and aspect here are the evaluator's partial-knowledge cell. A gain whose term
    the pivot does not hold has no cell to be read in and is refused by name,
    as the window's sample refuses it.
    """
    out: dict[str, dict[str, set[str]]] = {}
    unplaced: set[str] = set()
    for protein, gains in pk.items():
        for go_id in gains:
            aspect = aspect_of.get(go_id)
            if aspect is None:
                unplaced.add(go_id)
                continue
            out.setdefault(protein, {}).setdefault(aspect, set()).add(go_id)
    if unplaced:
        raise ValueError(
            f"{len(unplaced)} partial-knowledge gains are not terms of the window's pivot "
            f"(first {sorted(unplaced)[:3]}), so their aspect cannot be read"
        )
    return out


def graph_only_aspects(inputs: OwnGraphInputs, gains: GainsByAspect) -> dict[str, frozenset[str]]:
    """Each partial-knowledge target's aspects in which the ontology alone made every gain.

    The stratum of a target in one aspect (``graph_only`` in
    :class:`protea.core.strata.GainOrigin`): every gain of the protein in that
    aspect is one :func:`_made_by_the_ontology_alone` leaves unexplained. The
    window's count of proteins (``pk_proteins_made_by_the_ontology``) asks the
    same of a protein's gains in every aspect at once, so a protein it counts is
    graph-only in each of its aspects, and one graph-only in some aspects only is
    not counted there.

    ``inputs`` are the frame's own (:func:`own_graph_inputs`): each end's rows and
    ontology, with the ``NOT`` rows of both ends taken out as the frame takes
    them. Rows of other proteins change nothing, since the direct terms are per
    protein. Every target of ``gains`` is returned, with no aspect when a new
    direct annotation explains a gain in each of its aspects.
    """
    every = {protein: set().union(*by_aspect.values()) for protein, by_aspect in gains.items()}
    alone = made_by_the_ontology_alone(inputs, every)
    return {
        protein: frozenset(aspect for aspect, terms in by_aspect.items() if terms <= alone[protein])
        for protein, by_aspect in gains.items()
    }


def made_by_the_ontology_alone(
    inputs: OwnGraphInputs, gains: Mapping[str, set[str]]
) -> dict[str, set[str]]:
    """Each protein's gains that :func:`_made_by_the_ontology_alone` leaves unexplained.

    The rule per gained term, on the frame's own ``inputs``, for a reader that labels
    each gain rather than each aspect (the knowledge presence store's window frame,
    :mod:`protea.core.knowledge_presence.window`).
    """
    counts: Counter[str] = Counter()
    walks = _Walks(inputs.t0), _Walks(inputs.t1)
    direct_t0 = _direct_terms(
        inputs.t0, walks[0], inputs.t0_positives, inputs.negations, counts, "t0"
    )
    direct_t1 = _direct_terms(
        inputs.t1, walks[1], inputs.t1_positives, inputs.negations, counts, "t1"
    )
    return {
        protein: _made_by_the_ontology_alone(protein, set(terms), direct_t0, direct_t1, walks[1])
        for protein, terms in gains.items()
    }
