"""Every piece declares the concept it implements: the operations and the tables (WP-S2).

THE DECLARATIONS ARE IN THE CODE, BESIDE EACH PIECE (option B of the surfaces
design: the code declares, the model holds concepts only). An operation declares
``OperationSpec.implements`` in its catalog row
(:mod:`protea.core.operation_catalog`); a table's model class declares the class
attribute ``implements_concepts``. Both name concepts of the semantic model by
their identifiers. Nothing at run time reads them.

THIS MODULE CHECKS THEM against the vendored model (:mod:`protea.core.semantic_model`):

- every registered operation and every table in scope declares at least one
  concept, unless the allowance lists it;
- every identifier declared is a concept the vendored model holds;
- an operation that implements a rung of the literature ladder whose card carries a
  method family names that family or none, since the family is part of a method's
  identity (ADR-D60, decision 2);
- a piece the allowance lists declares nothing, exists, and waits for a proposal the
  model does not hold yet: once a release holds the proposed concept and the pin
  bump vendors it, the check asks the piece to declare it and leave the allowance;
- the tables outside the model declare nothing.

``tests/test_every_piece_declares_its_concept.py`` and the documentation's build
(``docs/source/_ext/semantic_model_pages.py``) refuse anything it finds, and
``scripts/check_concept_declarations.py`` prints it with the coverage.

THE ALLOWANCE, :data:`AWAITING_A_CONCEPT`, is the one list of the pieces whose
concept is still a proposal to the author: each piece with the identifier of the
concept proposed for it (:data:`PROPOSED_CONCEPTS`, with its recommended name and
its definition), or :data:`OUTSIDE_THE_MODEL` when the proposal is that the piece
stays out of the model, as the account and job tables do. It empties as the
author decides.
"""

from __future__ import annotations

import importlib
import inspect
import pkgutil
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType

from protea.core.semantic_model import SemanticModel

__all__ = [
    "AWAITING_A_CONCEPT",
    "OUTSIDE_THE_MODEL",
    "PROPOSED_CONCEPTS",
    "TABLES_OUTSIDE_THE_MODEL",
    "Piece",
    "ProposedConcept",
    "coverage",
    "declaration_problems",
    "operation_pieces",
    "table_pieces",
]

#: The tables the model leaves out, as the author decided on 2026-11-30: the
#: platform's users, their sessions, keys, tokens, quotas and audit, the anonymous
#: quotas, the visitors' events, the support entries, and the jobs with their events
#: and comments. The model's names report leaves out the same twelve.
TABLES_OUTSIDE_THE_MODEL: frozenset[str] = frozenset(
    {
        "anon_quota",
        "api_key",
        "auth_audit",
        "email_token",
        "job",
        "job_comment",
        "job_event",
        "support_entry",
        "user",
        "user_quota",
        "user_session",
        "visitor_event",
    }
)


@dataclass(frozen=True)
class ProposedConcept:
    """A concept proposed to the author: its recommended canonical name and its definition."""

    name: str
    definition: str


#: The concepts proposed to the author for the pieces no card fits yet.
PROPOSED_CONCEPTS: Mapping[str, ProposedConcept] = MappingProxyType(
    {
        "homology_table": ProposedConcept(
            "homology table",
            "The hits of every superset member of a cut's photo against the photo's members, "
            "computed once per cut by MMseqs2 away from the server and verified by its "
            "manifest, which every rung and axis that reads homology reads (ADR-D61).",
        ),
        "embedding_configuration": ProposedConcept(
            "embedding configuration",
            "A protein language model with the layers, pooling, normalisation and precision "
            "its vectors are computed with, identified by an id derived from that recipe: the "
            "vectors of one configuration make one space.",
        ),
        "prediction_set": ProposedConcept(
            "prediction set",
            "The predictions one run of a method wrote for one population, a score per protein "
            "and GO term, with the method, the configuration and the job that wrote them: what "
            "the evaluator reads.",
        ),
        "current_uniprot_entry": ProposedConcept(
            "current UniProt entry",
            "A protein's entry as UniProt serves it now (names, organism, function, keywords), "
            "stamped with the release that served it: shown on protein pages and never read by "
            "a prediction or an evaluation on a cut.",
        ),
        "residue_vocabulary": ProposedConcept(
            "residue vocabulary",
            "A frozen sparse dictionary over a protein language model's residue states that "
            "gives every residue of a sequence a code (ADR-D51), with the populations its "
            "exams read (ADR-D57); both records are deferred.",
        ),
        "model_weights": ProposedConcept(
            "model weights",
            "A registered file of fitted parameters (a lexicon, a calibration, a declared "
            "threshold, a method's bundle), identified by its kind and sha256 and pinned by "
            "the methods that read it (ADR-D54).",
        ),
    }
)

#: The proposal that a piece stays outside the model, as the account and job tables do.
OUTSIDE_THE_MODEL = "outside_the_model"

#: The allowance: each piece whose concept is still a proposal, as ``"<kind>:<name>"``
#: (``operation`` or ``table``), with the proposal it waits for.
AWAITING_A_CONCEPT: Mapping[str, str] = MappingProxyType(
    {
        "operation:load_homology_table": "homology_table",
        "table:homology_table": "homology_table",
        "operation:compute_embeddings": "embedding_configuration",
        "operation:compute_embeddings_batch": "embedding_configuration",
        "operation:store_embeddings": "embedding_configuration",
        "operation:measure_embedding_magnitude": "embedding_configuration",
        "operation:count_backend_parameters": "embedding_configuration",
        "operation:apply_learned_encoder": "embedding_configuration",
        "table:embedding_config": "embedding_configuration",
        "table:sequence_embedding": "embedding_configuration",
        "operation:summarize_prediction_sets": "prediction_set",
        "table:prediction_set": "prediction_set",
        "table:go_prediction": "prediction_set",
        "table:prediction_score": "prediction_set",
        "table:prediction_set_protein": "prediction_set",
        "operation:fetch_uniprot_metadata": "current_uniprot_entry",
        "operation:resolve_protein_metadata": "current_uniprot_entry",
        "table:protein_uniprot_metadata": "current_uniprot_entry",
        "operation:encode_residue_vocabulary": "residue_vocabulary",
        "operation:encode_residue_vocabulary_batch": "residue_vocabulary",
        "operation:upload_residue_shard": "residue_vocabulary",
        "operation:store_residue_codes": "residue_vocabulary",
        "operation:encode_residue_sparse": "residue_vocabulary",
        "operation:encode_residue_sparse_batch": "residue_vocabulary",
        "operation:declare_exam_population": "residue_vocabulary",
        "table:residue_code": "residue_vocabulary",
        "table:model_weights": "model_weights",
        # The job system's probe, which proves that a job consumer answers.
        "operation:ping": OUTSIDE_THE_MODEL,
    }
)


@dataclass(frozen=True)
class Piece:
    """An operation or a table, with the concepts it declares and where it is defined.

    ``family`` is an operation's spec family (None for a shared operation and for a
    table); ``spec`` is the operation's spec, ``model`` the table's model class.
    """

    kind: str
    name: str
    implements: tuple[str, ...]
    where: str
    family: str | None = None
    spec: object | None = None
    model: type | None = None

    @property
    def key(self) -> str:
        """The piece as the allowance names it."""
        return f"{self.kind}:{self.name}"


def operation_pieces(catalog: Iterable[tuple[object, object]] | None = None) -> tuple[Piece, ...]:
    """Every registered operation, with the concepts its spec declares."""
    if catalog is None:
        from protea.core.operation_catalog import CATALOG

        catalog = CATALOG
    pieces = []
    for build, spec in catalog:
        operation = build() if callable(build) else build
        module = inspect.getmodule(type(operation))
        pieces.append(
            Piece(
                kind="operation",
                name=str(getattr(operation, "name", "")),
                implements=tuple(getattr(spec, "implements", ())),
                where=module.__name__ if module else "",
                family=getattr(spec, "family", None),
                spec=spec,
            )
        )
    return tuple(sorted(pieces, key=lambda p: p.name))


def _every_model() -> list[type]:
    """Every model class, from every module of the models package.

    Each module is imported, not only the ones the package's ``__init__`` names, so a
    model nothing imports yet is still found, as the names report finds it.
    """
    import protea.infrastructure.orm.models as package
    from protea.infrastructure.orm.base import Base

    for module in pkgutil.walk_packages(package.__path__, f"{package.__name__}."):
        importlib.import_module(module.name)
    return [mapper.class_ for mapper in Base.registry.mappers]


def table_pieces(models: Iterable[type] | None = None) -> tuple[Piece, ...]:
    """Every ORM table, with the concepts its model class declares."""
    if models is None:
        models = _every_model()
    pieces = {}
    for model in models:
        table = model.__dict__.get("__tablename__")
        if not table:
            continue
        pieces[table] = Piece(
            kind="table",
            name=table,
            implements=tuple(model.__dict__.get("implements_concepts", ())),
            where=f"{model.__module__}.{model.__qualname__}",
            model=model,
        )
    return tuple(pieces[name] for name in sorted(pieces))


def _family_problems(piece: Piece, model: SemanticModel) -> list[str]:
    """An operation implementing a rung that carries a family names that family or none."""
    problems = []
    for concept_id in piece.implements:
        concept = model.concepts.get(concept_id)
        if concept is None or not concept.is_rung or concept.method_family is None:
            continue
        if piece.family is not None and piece.family != concept.method_family:
            problems.append(
                f"operation {piece.name} implements the rung {concept_id} of the "
                f"{concept.method_family} family but declares the family {piece.family}"
            )
    return problems


def declaration_problems(
    model: SemanticModel,
    operations: Iterable[Piece],
    tables: Iterable[Piece],
    awaiting: Mapping[str, str] = AWAITING_A_CONCEPT,
    proposed: Mapping[str, ProposedConcept] = PROPOSED_CONCEPTS,
    outside: frozenset[str] = TABLES_OUTSIDE_THE_MODEL,
) -> list[str]:
    """Everything that breaks the rules of the module docstring; empty when every piece holds."""
    problems: list[str] = []
    pieces = [*operations, *tables]
    keys = {piece.key for piece in pieces}
    for piece in pieces:
        if piece.kind == "table" and piece.name in outside:
            if piece.implements:
                problems.append(f"table {piece.name} is outside the model and declares a concept")
            continue
        unknown = [c for c in piece.implements if c not in model.concepts]
        for concept_id in unknown:
            problems.append(
                f"{piece.kind} {piece.name} declares {concept_id!r}, which the semantic model "
                f"{model.version} does not hold"
            )
        if piece.key in awaiting:
            if piece.implements:
                problems.append(
                    f"{piece.kind} {piece.name} declares a concept and is still listed in "
                    "AWAITING_A_CONCEPT: remove it from the allowance"
                )
        elif not piece.implements:
            problems.append(
                f"{piece.kind} {piece.name} declares no concept: name the concept it implements "
                "(implements on an operation's spec, implements_concepts on a table's model), "
                "or list it in AWAITING_A_CONCEPT with the concept proposed for it"
            )
        if piece.kind == "operation":
            problems += _family_problems(piece, model)
    for key, proposal in sorted(awaiting.items()):
        if key not in keys:
            problems.append(f"AWAITING_A_CONCEPT lists {key}, which is not a registered piece")
        if proposal in model.concepts:
            problems.append(
                f"the semantic model {model.version} holds {proposal!r}: {key} declares it "
                "and leaves AWAITING_A_CONCEPT"
            )
        elif proposal != OUTSIDE_THE_MODEL and proposal not in proposed:
            problems.append(f"AWAITING_A_CONCEPT gives {key} the unknown proposal {proposal!r}")
    for concept_id in sorted(proposed):
        if concept_id in model.concepts:
            problems.append(
                f"the semantic model {model.version} holds {concept_id!r}: it leaves "
                "PROPOSED_CONCEPTS"
            )
    for table in sorted(outside - {p.name for p in pieces if p.kind == "table"}):
        problems.append(f"TABLES_OUTSIDE_THE_MODEL lists {table}, which no model declares")
    return problems


def coverage(operations: Iterable[Piece], tables: Iterable[Piece]) -> dict[str, tuple[int, int]]:
    """For operations and for tables in scope: how many declare a concept, out of how many."""
    ops = list(operations)
    scoped = [t for t in tables if t.name not in TABLES_OUTSIDE_THE_MODEL]
    return {
        "operation": (sum(bool(p.implements) for p in ops), len(ops)),
        "table": (sum(bool(p.implements) for p in scoped), len(scoped)),
    }
