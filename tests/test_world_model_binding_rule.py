"""The world model's binding rule is the platform truth's, on a fixture the two share.

Decided 2026-12-13. The laboratory's rule took the function side of a protein whose direct
molecular function terms all lay under protein binding (``GO:0005515`` and its descendants).
The platform truth's rule (``binding_and_ancestors_t1``) takes it from a protein whose closed
function side, once its ``NOT`` terms are applied, holds nothing but protein binding and its
ancestors; a descendant of protein binding is real function. The training set's export
(:mod:`protea.core.operations._world_model_training_files`) writes the states, the
``binding_only_function`` column of the members and the targets, and the terms the masks read
their binding terms from; each is checked here against the truth's own pipeline
(:func:`protea.core.own_graph_frame.own_graph_truth`), on the ontology its tests read
(:data:`tests.test_own_graph_frame.T0`).
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

from protea.core.operations._world_model_training_files import (
    TrainingInputs,
    states_of,
    write_training_files,
)
from protea.core.own_graph_frame import OwnGraphInputs, binding_terms, own_graph_truth
from protea.core.world_model import files
from protea.core.world_model.cut_states import CALIBRATION_RULE, CutStates
from tests.test_own_graph_frame import (
    BINDING,
    CATALYTIC,
    F_ROOT,
    IDENTICAL_PROTEIN_BINDING,
    KINASE,
    P_ROOT,
    PHOSPHORYLATION,
    PROTEIN_BINDING,
    PROTEIN_KINASE,
    T0,
)

#: The cut's date; with the span, the rebuilt past ends on 2019-01-01.
CUT_DATE, SPAN_DAYS = date(2022, 1, 1), 1096
EARLY, LATE = "20150101", "20210101"

#: Each protein's experimental rows (term, annotation date; None counts as earlier). Each holds
#: a process term, so a protein the rule empties of function keeps a state.
ROWS: dict[str, tuple[tuple[str, str | None], ...]] = {
    "only_protein_binding": ((PROTEIN_BINDING, None), (PHOSPHORYLATION, None)),
    "protein_binding_once_its_not_term_is_applied": (
        (PROTEIN_BINDING, None),
        (KINASE, None),
        (PHOSPHORYLATION, None),
    ),
    "only_binding": ((BINDING, None), (PHOSPHORYLATION, None)),
    "only_the_function_root": ((F_ROOT, None), (PHOSPHORYLATION, None)),
    "protein_binding_and_a_descendant": (
        (PROTEIN_BINDING, None),
        (IDENTICAL_PROTEIN_BINDING, None),
        (PHOSPHORYLATION, None),
    ),
    "protein_binding_and_a_kinase": (
        (PROTEIN_BINDING, None),
        (PROTEIN_KINASE, None),
        (PHOSPHORYLATION, None),
    ),
    "only_a_descendant": ((IDENTICAL_PROTEIN_BINDING, None), (PHOSPHORYLATION, None)),
    # Binding alone until the past's last date, a kinase after it.
    "binding_in_the_rebuilt_past": (
        (BINDING, EARLY),
        (PROTEIN_KINASE, LATE),
        (PHOSPHORYLATION, EARLY),
    ),
}
NEGATIONS: dict[str, set[str]] = {"protein_binding_once_its_not_term_is_applied": {KINASE}}
#: Half the proteins are training members, the rest the window's targets.
MEMBERS = (
    "only_protein_binding",
    "only_binding",
    "protein_binding_and_a_descendant",
    "protein_binding_and_a_kinase",
)


def _inputs() -> TrainingInputs:
    rows = [
        (protein, go_id, "IDA", when, False)
        for protein, held in ROWS.items()
        for go_id, when in held
    ]
    rows += [(p, go_id, "IMP", None, True) for p, terms in NEGATIONS.items() for go_id in terms]
    return TrainingInputs(
        ontology=T0,
        accretion={},
        rows=rows,
        members={p: (f"{i:032x}", i % 2) for i, p in enumerate(MEMBERS)},
        targets={p: f"{i:032x}" for i, p in enumerate(ROWS) if p not in MEMBERS},
        cut_date=CUT_DATE,
        span_days=SPAN_DAYS,
        rule=CALIBRATION_RULE,
    )


def _states() -> CutStates:
    return states_of(_inputs())


def _function(terms: Iterable[str]) -> set[str]:
    return {t for t in terms if T0.live[t] == "F"}


class TestTheBindingRule:
    def test_a_protein_with_only_protein_binding_is_binding_only(self) -> None:
        states = _states()
        # The second holds protein binding alone once its NOT term is applied, the order
        # in which the truth reads a side.
        for protein in ("only_protein_binding", "protein_binding_once_its_not_term_is_applied"):
            assert protein in states.binding_only_function
            assert states.closed[protein] == {P_ROOT, PHOSPHORYLATION}

    def test_a_protein_with_only_an_ancestor_of_protein_binding_is_binding_only(self) -> None:
        states = _states()
        for protein in ("only_binding", "only_the_function_root"):
            assert protein in states.binding_only_function
            assert states.closed[protein] == {P_ROOT, PHOSPHORYLATION}

    def test_protein_binding_with_a_descendant_of_binding_or_another_function_term_is_not(
        self,
    ) -> None:
        states = _states()
        binding_side = {PROTEIN_BINDING, BINDING, F_ROOT}
        kept = {
            "protein_binding_and_a_descendant": binding_side | {IDENTICAL_PROTEIN_BINDING},
            "only_a_descendant": binding_side | {IDENTICAL_PROTEIN_BINDING},
            "protein_binding_and_a_kinase": binding_side | {PROTEIN_KINASE, KINASE, CATALYTIC},
        }
        for protein, function in kept.items():
            assert protein not in states.binding_only_function
            assert _function(states.closed[protein]) == function

    def test_the_rebuilt_past_takes_the_same_rule(self) -> None:
        states = _states()
        protein = "binding_in_the_rebuilt_past"
        assert protein not in states.binding_only_function
        assert {BINDING, PROTEIN_KINASE} <= states.closed[protein]
        assert states.earlier[protein] == {P_ROOT, PHOSPHORYLATION}


class TestTheWorldModelAndThePlatformTruthAgree:
    def test_the_states_and_the_flags_the_export_writes(self, tmp_path: Path) -> None:
        write_training_files(tmp_path, _inputs())
        # The truth of a window that opens on nothing: each protein a no-knowledge target,
        # its truth its whole closed state at the end, the binding rule applied.
        positives = {p: {go_id for go_id, _ in held} for p, held in ROWS.items()}
        data, _ = own_graph_truth(OwnGraphInputs(T0, T0, {}, positives, NEGATIONS))
        dropped = {p for p, truth in data.nk.items() if not _function(truth)}
        assert dropped and len(dropped) == data.binding_dropped["new_exp"]
        states: dict[str, set[str]] = {}
        for pair in pq.read_table(tmp_path / files.STATES).to_pylist():
            states.setdefault(pair["accession"], set()).add(pair["go_id"])
        assert states == data.nk
        flagged = {
            row["accession"]
            for name in (files.MEMBERS, files.TARGETS)
            for row in pq.read_table(tmp_path / name).to_pylist()
            if row["binding_only_function"]
        }
        assert flagged == dropped

    def test_the_masks_read_the_truths_binding_terms(self, tmp_path: Path) -> None:
        write_training_files(tmp_path, _inputs())
        go_ids, graph, _ = files.ontology(pq.read_table(tmp_path / files.TERMS))
        assert {go_ids[i] for i in np.flatnonzero(graph.binding)} == binding_terms(T0)
