"""The own-graph frame: a window's truth built the way LAFA builds its own windows.

Each end is named and closed under its own ontology, which is what the frame is
named for (the truth profile ``own_graph``, the rule set ``own-graph-frame``). It
was called LAFA's frame, after the reference whose rules it follows, until
2026-11-30 (:mod:`protea.core.earlier_names`).

THE REFERENCE. LAFA publishes the code that builds its windows: the workflow in
``github.com/anphan0828/CAFA_forever`` (``modules/local/timepoint_build.nf`` and
``modules/local/evaluation.nf``) and the package it calls,
``github.com/anphan0828/democafa_package``, read on 2026-11-20 at the commits
:data:`LAFA_WORKFLOW` and :data:`LAFA_PACKAGE` name. This module follows that
workflow step by step on PROTEA's own tables. It is written from the reading
and copies nothing: the package carries no licence.

EACH END ALONE, UNDER ITS OWN ONTOLOGY (``timepoint_build.nf``):

1. the experimental rows: the thirteen codes, and no row whose qualifier says
   ``NOT`` (``retrieve_terms -sgc 'Experimental,IC,TAS'``);
2. every id as that end's ontology names it: a secondary id (``alt_id``) becomes
   its primary, then an obsolete term with a ``replaced_by`` becomes its
   successor, and what is still not a live term of that ontology is dropped;
3. propagated to its ancestors through ``is_a`` and ``part_of`` inside one
   aspect (``propagate_and_ia``).

THE WINDOW (``evaluation.nf``, ``classify_ground_truth``):

4. the terms of interest are the ids live in both ontologies, and BOTH ends are
   trimmed to them before anything is compared;
5. a protein whose trimmed F side at t1 holds nothing but "protein binding" and
   its ancestors in the t0 ontology loses that F side; t0 is left alone;
6. a gain is a t1 term the protein did not hold at t0. A protein with nothing
   at t0 is NK and every t1 term of it is truth. Otherwise, per aspect with
   gains: LK when t0 held nothing in that aspect, PK when it did, and PK's
   known terms are the trimmed t0 terms of that aspect.

The targets, Swiss-Prot at both ends with the same sequence, are the window's
population (``swissprot_same_sequence``, :mod:`protea.core._window_population`),
which the operation applies after this module as it applies every population:
the classification is per protein, so restricting before or after it is the
same.

GAINS MADE BY THE ONTOLOGY ALONE. Closing each end under its own ontology lets
an edit to the ontology make a gain no new annotation explains: a gain is
explained when it is an ancestor, at t1, of a direct term the protein did not
hold at t0 (:func:`_made_by_the_ontology_alone`, the rule written once). LAFA
keeps such gains as truth and so does the frame. Each window counts them per
protein in its stats, and the strata split each partial-knowledge target and
aspect by them (:func:`graph_only_aspects`, the ``gain_origin`` axis of
:mod:`protea.core.strata`), so partial knowledge is never read with them hidden
inside it.

ONE DEPARTURE, THE AUTHOR'S (2026-11-20). LAFA drops a ``NOT`` row and keeps
every positive annotation the row contradicts. Here a ``NOT`` row takes truth
away: its term and every term under it leave the DIRECT annotations of both
ends before step 3, so the ancestors that only a negated annotation supported
never enter the truth either. Which ``NOT`` rows count is the window's
``not_codes``; the named frame says ``experimental``. PROTEA's reconciled path
negates after its closure instead, which keeps those ancestors; see
:func:`protea.core.evaluation.compute_evaluation_data_reconciled`.
"""

from __future__ import annotations

import uuid
from collections import defaultdict
from collections.abc import Collection
from typing import Any, NamedTuple

from sqlalchemy.orm import Session

from protea.core._binding_rule import binding_rule_name
from protea.core._evaluation_delta import EvaluationData
from protea.core._own_graph_frame_data import load_end_ontology, load_end_rows

# The frame's rules, re-exported so callers keep importing them from here: they live apart
# from the database layer, so a compute node runs them with the builder code alone.
from protea.core._own_graph_truth import BINDING_RULE as BINDING_RULE
from protea.core._own_graph_truth import GAIN_RULE as GAIN_RULE
from protea.core._own_graph_truth import LAFA_PACKAGE as LAFA_PACKAGE
from protea.core._own_graph_truth import LAFA_WORKFLOW as LAFA_WORKFLOW
from protea.core._own_graph_truth import PROFILE as PROFILE
from protea.core._own_graph_truth import PROTEIN_BINDING as PROTEIN_BINDING
from protea.core._own_graph_truth import ByAspect as ByAspect
from protea.core._own_graph_truth import EndOntology as EndOntology
from protea.core._own_graph_truth import GainsByAspect as GainsByAspect
from protea.core._own_graph_truth import OwnGraphInputs as OwnGraphInputs
from protea.core._own_graph_truth import binding_terms as binding_terms
from protea.core._own_graph_truth import end_state as end_state
from protea.core._own_graph_truth import end_truth as end_truth
from protea.core._own_graph_truth import gains_by_aspect as gains_by_aspect
from protea.core._own_graph_truth import graph_only_aspects as graph_only_aspects
from protea.core._own_graph_truth import made_by_the_ontology_alone as made_by_the_ontology_alone
from protea.core._own_graph_truth import named as named
from protea.core._own_graph_truth import own_graph_truth as own_graph_truth
from protea.core._own_graph_truth import terms_of_interest as terms_of_interest
from protea.core._own_graph_truth import trimmed as trimmed


class OwnGraphWindow(NamedTuple):
    """The window an own-graph build reads: its two corpora, the ontology of each, the asked rules."""

    old_set_id: uuid.UUID
    new_set_id: uuid.UUID
    old_native: uuid.UUID
    new_native: uuid.UUID
    truth_profile: str
    toi_rule: str
    not_codes: str
    binding_rule: str


def refuse_unless_own_graph(window: OwnGraphWindow) -> None:
    """Refuse a window that asks this frame for a rule it does not apply.

    A binding rule asked for by its earlier name is the rule this frame applies
    (:func:`protea.core._binding_rule.binding_rule_name`).
    """
    expected = {"truth_profile": PROFILE, "toi_rule": GAIN_RULE, "binding_rule": BINDING_RULE}
    asked = window._replace(binding_rule=binding_rule_name(window.binding_rule))
    wrong = {
        name: getattr(asked, name)
        for name, rule in expected.items()
        if getattr(asked, name) != rule
    }
    if wrong:
        raise ValueError(f"the own-graph frame applies {expected}; this window asks for {wrong}")


def own_graph_inputs(
    session: Session, window: OwnGraphWindow, accessions: Collection[str] | None = None
) -> OwnGraphInputs:
    """What the frame reads for ``window`` from the store: both ontologies and both ends' rows.

    ``accessions`` restricts the rows to those proteins (the stratum of the
    graph-only gains reads a window's partial-knowledge targets only); None reads
    every protein of both ends, as a window's build does. The ``NOT`` rows of the
    two ends are unioned per protein, by the window's ``not_codes``.
    """
    refuse_unless_own_graph(window)
    experimental_only = window.not_codes == "experimental"
    t0_positives, t0_negations = load_end_rows(
        session, window.old_set_id, experimental_only, accessions
    )
    t1_positives, t1_negations = load_end_rows(
        session, window.new_set_id, experimental_only, accessions
    )
    negations: dict[str, set[str]] = defaultdict(set)
    for side in (t0_negations, t1_negations):
        for protein, go_ids in side.items():
            negations[protein] |= go_ids
    return OwnGraphInputs(
        load_end_ontology(session, window.old_native),
        load_end_ontology(session, window.new_native),
        t0_positives,
        t1_positives,
        dict(negations),
    )


def compute_evaluation_data_own_graph(
    session: Session, window: OwnGraphWindow
) -> tuple[EvaluationData, dict[str, Any]]:
    """The own-graph truth of ``window``, read from the store, and the counts of each step."""
    return own_graph_truth(own_graph_inputs(session, window))


def graph_only_aspects_of_window(
    session: Session, window: OwnGraphWindow, gains: GainsByAspect
) -> dict[str, frozenset[str]]:
    """:func:`graph_only_aspects` of a window's partial-knowledge targets, read from the store.

    ``gains`` are the targets' gains in the window's truth, by the pivot's aspect
    (:func:`gains_by_aspect`); the rows of both ends are read for those proteins
    only, by the (set, accession) index.
    """
    refuse_unless_own_graph(window)
    if not gains:
        return {}
    return graph_only_aspects(own_graph_inputs(session, window, sorted(gains)), gains)


__all__ = [
    "BINDING_RULE",
    "GAIN_RULE",
    "LAFA_PACKAGE",
    "LAFA_WORKFLOW",
    "PROFILE",
    "EndOntology",
    "GainsByAspect",
    "OwnGraphInputs",
    "OwnGraphWindow",
    "binding_terms",
    "compute_evaluation_data_own_graph",
    "end_truth",
    "gains_by_aspect",
    "graph_only_aspects",
    "graph_only_aspects_of_window",
    "named",
    "own_graph_inputs",
    "own_graph_truth",
    "refuse_unless_own_graph",
    "terms_of_interest",
    "trimmed",
]
