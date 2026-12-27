"""Every operation and every table declares the concept of the semantic model it implements.

WP-S2, option B: the code declares, beside each piece, the concepts it implements
(``OperationSpec.implements``; ``implements_concepts`` on a table's model), and the
vendored model holds the concepts. This file runs the check of
:mod:`protea.core.semantic_model.declarations` on the platform as it is, then on
small fixtures, one per rule, so a rule that stopped refusing is found.
"""

from __future__ import annotations

from dataclasses import replace

import pytest

from protea.core import queues
from protea.core.operation_spec import OperationSpec, spec_problems
from protea.core.semantic_model import Concept, SemanticModel, load
from protea.core.semantic_model.declarations import (
    AWAITING_A_CONCEPT,
    OPERATIONS_OUTSIDE_THE_MODEL,
    OUTSIDE_THE_MODEL,
    PROPOSED_CONCEPTS,
    TABLES_OUTSIDE_THE_MODEL,
    Exemptions,
    Piece,
    ProposedConcept,
    declaration_problems,
    operation_pieces,
    table_pieces,
)


@pytest.fixture(scope="module")
def operations() -> tuple[Piece, ...]:
    return operation_pieces()


@pytest.fixture(scope="module")
def tables() -> tuple[Piece, ...]:
    return table_pieces()


class TestThePlatformDeclaresItsConcepts:
    def test_every_operation_and_table_declares_a_concept_the_model_holds(
        self, operations: tuple[Piece, ...], tables: tuple[Piece, ...]
    ) -> None:
        assert declaration_problems(load(), operations, tables) == []

    def test_the_check_reads_every_registered_operation_and_every_table(
        self, operations: tuple[Piece, ...], tables: tuple[Piece, ...]
    ) -> None:
        from protea.core.operation_catalog import CATALOG

        assert len(operations) == len(CATALOG)
        assert TABLES_OUTSIDE_THE_MODEL <= {t.name for t in tables}
        assert OPERATIONS_OUTSIDE_THE_MODEL <= {o.name for o in operations}

    def test_the_allowance_lists_only_pieces_that_declare_nothing(
        self, operations: tuple[Piece, ...], tables: tuple[Piece, ...]
    ) -> None:
        undeclared = {p.key for p in (*operations, *tables) if not p.implements}
        outside = {f"table:{name}" for name in TABLES_OUTSIDE_THE_MODEL} | {
            f"operation:{name}" for name in OPERATIONS_OUTSIDE_THE_MODEL
        }
        assert set(AWAITING_A_CONCEPT) == undeclared - outside

    def test_the_allowance_holds_only_the_stores_of_the_history(self) -> None:
        """The six concepts proposed in #1363 are accepted (model 0.2.10); ping stays out.

        The standardised residue words proposed in #1401 are accepted too (model 0.2.18), and
        the operation that computes their statistics declares them; so is co-annotation from
        known GO terms, proposed in #1414 (model 0.2.22), which run_co_annotation declares,
        the stratum mixture, proposed in #1424 (model 0.2.25), which its fit and its apply
        declare, and the knowledge presence store's two concepts, proposed in #1475 and
        accepted with the knowledge-state data model (model 0.2.34), which its two tables,
        its loader and its readings declare. What waits is the three stores built beside the
        presence store (ADR-D75): their tables and loaders, for the three concepts proposed
        for them, which enter the model in one names release after the version-2 train; and the
        router over the stratum mixture's members (ADR-D76), whose fit and apply wait for the
        concept proposed for it. The allowance is empty again once a names release declares them.
        """
        assert dict(AWAITING_A_CONCEPT) == {
            "operation:apply_stratum_router": "stratum_router",
            "operation:fit_stratum_router": "stratum_router",
            "operation:load_observation_store": "observation_store",
            "operation:load_ontology_history": "ontology_history_store",
            "operation:load_protein_facts": "protein_facts_store",
            "table:observation_set": "observation_store",
            "table:ontology_history_set": "ontology_history_store",
            "table:protein_facts_set": "protein_facts_store",
        }
        assert set(PROPOSED_CONCEPTS) == {
            "ontology_history_store",
            "protein_facts_store",
            "observation_store",
            "stratum_router",
        }
        assert OPERATIONS_OUTSIDE_THE_MODEL == {"ping"}

    def test_every_proposal_waits_for_a_concept_the_model_does_not_hold_yet(self) -> None:
        model = load()
        for proposal in set(AWAITING_A_CONCEPT.values()) - {OUTSIDE_THE_MODEL}:
            assert proposal in PROPOSED_CONCEPTS, proposal
            assert proposal not in model.concepts, proposal
        for concept_id, proposed in PROPOSED_CONCEPTS.items():
            assert concept_id in set(AWAITING_A_CONCEPT.values()), concept_id
            assert proposed.name and proposed.definition.endswith("."), concept_id


# The rules, one fixture each ------------------------------------------------------------------


def _concept(concept_id: str, **slots: object) -> Concept:
    return Concept(
        id=concept_id,
        status="accepted",
        label_en=concept_id.replace("_", " "),
        label_es=concept_id,
        top_category="method",
        definition_en=f"The {concept_id}.",
        **slots,  # type: ignore[arg-type]
    )


_MODEL = SemanticModel(
    version="0.0.1",
    concepts={
        "cut_photo": _concept("cut_photo"),
        "count_map": _concept(
            "count_map", ladder_order=150, ladder_position="12a", method_family="explainable-units"
        ),
        "reading_of_an_arm": _concept("reading_of_an_arm", ladder_order=70, ladder_position="5"),
    },
)


def _operation(name: str, *implements: str, family: str | None = None) -> Piece:
    return Piece("operation", name, tuple(implements), f"fixture.{name}", family=family)


def _table(name: str, *implements: str) -> Piece:
    return Piece("table", name, tuple(implements), f"fixture.{name}")


def _problems(
    operations: list[Piece],
    tables: list[Piece] | None = None,
    awaiting: dict[str, str] | None = None,
    proposed: dict[str, ProposedConcept] | None = None,
    outside: frozenset[str] = frozenset(),
    outside_operations: frozenset[str] = frozenset(),
) -> list[str]:
    exemptions = Exemptions(
        awaiting=awaiting or {},
        proposed=proposed or {},
        tables_outside=outside,
        operations_outside=outside_operations,
    )
    return declaration_problems(_MODEL, operations, tables or [], exemptions)


class TestTheRules:
    def test_a_piece_that_declares_a_concept_the_model_holds_passes(self) -> None:
        assert (
            _problems(
                [_operation("load_cut_photo", "cut_photo")], [_table("cut_photo", "cut_photo")]
            )
            == []
        )

    def test_an_operation_without_a_declaration_is_refused(self) -> None:
        (problem,) = _problems([_operation("load_cut_photo")])
        assert "operation load_cut_photo declares no concept" in problem

    def test_a_table_without_a_declaration_is_refused(self) -> None:
        (problem,) = _problems([], [_table("cut_photo")])
        assert "table cut_photo declares no concept" in problem

    def test_a_concept_the_model_does_not_hold_is_refused(self) -> None:
        (problem,) = _problems([_operation("load_cut_photo", "cut_photograph")])
        assert "'cut_photograph', which the semantic model 0.0.1 does not hold" in problem

    def test_a_piece_awaiting_a_concept_passes_while_the_proposal_is_open(self) -> None:
        proposed = {"photo_loader": ProposedConcept("photo loader", "A loader.")}
        awaiting = {"operation:load_cut_photo": "photo_loader"}
        assert _problems([_operation("load_cut_photo")], awaiting=awaiting, proposed=proposed) == []

    def test_an_accepted_proposal_asks_its_pieces_to_declare_it_and_leave(self) -> None:
        proposed = {"cut_photo": ProposedConcept("cut photo", "A photo.")}
        awaiting = {"operation:load_cut_photo": "cut_photo"}
        problems = _problems([_operation("load_cut_photo")], awaiting=awaiting, proposed=proposed)
        assert any("operation:load_cut_photo declares it and leaves" in p for p in problems)
        assert any("it leaves PROPOSED_CONCEPTS" in p for p in problems)

    def test_a_piece_that_declares_and_stays_in_the_allowance_is_refused(self) -> None:
        awaiting = {"operation:load_cut_photo": OUTSIDE_THE_MODEL}
        (problem,) = _problems([_operation("load_cut_photo", "cut_photo")], awaiting=awaiting)
        assert "remove it from the allowance" in problem

    def test_the_allowance_names_only_registered_pieces_and_known_proposals(self) -> None:
        awaiting = {"operation:load_photo": OUTSIDE_THE_MODEL, "table:cut_photo": "photo_table"}
        problems = _problems([], [_table("cut_photo")], awaiting=awaiting)
        assert any(
            "lists operation:load_photo, which is not a registered piece" in p for p in problems
        )
        assert any("the unknown proposal 'photo_table'" in p for p in problems)

    def test_a_rung_with_a_family_refuses_an_operation_of_another_family(self) -> None:
        (problem,) = _problems([_operation("run_count_map", "count_map", family="world-model")])
        assert "rung count_map of the explainable-units family" in problem
        assert (
            _problems([_operation("run_count_map", "count_map", family="explainable-units")]) == []
        )
        assert _problems([_operation("read_count_map", "count_map")]) == []

    def test_a_rung_without_a_family_takes_an_operation_of_any_family(self) -> None:
        operation = _operation("fit_reading", "reading_of_an_arm", family="embedding-reranker")
        assert _problems([operation]) == []

    def test_an_operation_outside_the_model_declares_nothing(self) -> None:
        outside = frozenset({"ping"})
        assert _problems([_operation("ping")], outside_operations=outside) == []
        (problem,) = _problems([_operation("ping", "cut_photo")], outside_operations=outside)
        assert "operation ping is outside the model" in problem
        (problem,) = _problems([], outside_operations=outside)
        assert "OPERATIONS_OUTSIDE_THE_MODEL lists ping" in problem

    def test_a_table_outside_the_model_declares_nothing(self) -> None:
        outside = frozenset({"user"})
        assert _problems([], [_table("user")], outside=outside) == []
        (problem,) = _problems([], [_table("user", "cut_photo")], outside=outside)
        assert "table user is outside the model" in problem


class TestTheSpecRefusesAMisspelledConcept:
    _SPEC = OperationSpec(
        domain="universe", kind="job", queue=queues.JOBS, purity="database", resource="cpu"
    )

    def test_a_tuple_of_identifiers_is_accepted(self) -> None:
        assert spec_problems(replace(self._SPEC, implements=("cut_photo", "window_truth"))) == []

    @pytest.mark.parametrize(
        ("implements", "words"),
        [
            (("Cut photo",), "not a concept identifier"),
            (("cut-photo",), "not a concept identifier"),
            (("cut_photo", "cut_photo"), "names a concept twice"),
        ],
    )
    def test_an_identifier_out_of_shape_is_refused(
        self, implements: tuple[str, ...], words: str
    ) -> None:
        with pytest.raises(ValueError, match=words):
            replace(self._SPEC, implements=implements)

    def test_a_list_is_refused(self) -> None:
        with pytest.raises(ValueError, match="must be a tuple"):
            replace(self._SPEC, implements=["cut_photo"])  # type: ignore[arg-type]
