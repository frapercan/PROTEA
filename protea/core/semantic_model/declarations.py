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
- the operations and the tables outside the model declare nothing.

``tests/test_every_piece_declares_its_concept.py`` and the documentation's build
(``docs/source/_ext/semantic_model_pages.py``) refuse anything it finds, and
``scripts/check_concept_declarations.py`` prints it with the coverage.

THE ALLOWANCE, :data:`AWAITING_A_CONCEPT`, is the one list of the pieces whose
concept is still a proposal to the author: each piece with the identifier of the
concept proposed for it (:data:`PROPOSED_CONCEPTS`, with its recommended name and
its definition), or :data:`OUTSIDE_THE_MODEL` when the proposal is that the piece
stays out of the model, as the account and job tables do. It empties as the
author decides. The author accepted on 2026-11-30 the six concepts proposed for
its first 28 pieces (the semantic model's version 0.2.10), and decided that the
job system's probe ``ping`` stays outside the model
(:data:`OPERATIONS_OUTSIDE_THE_MODEL`); on 2026-12-05 he accepted the
standardised residue words (version 0.2.18), the concept proposed for the
operation that computes their word statistics (ADR-D71); and on 2026-12-07 he
accepted co-annotation from known GO terms (version 0.2.22), the concept proposed
for ``run_co_annotation``, the source for partial knowledge of stage S8; on
2026-12-09 he accepted the stratum mixture (version 0.2.25), whose name he had
accepted with the ladder's decision Q23, with its stored names. On 2026-12-14 he
accepted the knowledge-state data model, whose names enter the model in one release
after the code that stores them (PR train 1 of its first milestone): until then the
knowledge presence store's tables and loader wait here for the two concepts that design
names, ``knowledge_presence_store`` and ``knowledge_snapshot`` (ADR-D74).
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
    "Exemptions",
    "OPERATIONS_OUTSIDE_THE_MODEL",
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


#: The operations the model leaves out, as the author decided on 2026-11-30: the job
#: system's probe, which proves that a job consumer answers, stays out with the job tables.
OPERATIONS_OUTSIDE_THE_MODEL: frozenset[str] = frozenset({"ping"})

#: The concepts proposed to the author for the pieces no card fits yet, by identifier.
#: None today: the six proposed in PROTEA #1363 were accepted on 2026-11-30 and are
#: cards of the semantic model from its version 0.2.10, the standardised residue
#: words, proposed in PROTEA #1401, were accepted on 2026-12-05 and are a card from
#: its version 0.2.18, co-annotation from known GO terms, proposed in PROTEA #1414,
#: was accepted on 2026-12-07 and is a card from its version 0.2.22, and the stratum
#: mixture, proposed in PROTEA #1424, was accepted on 2026-12-09 and is a card from its
#: version 0.2.25. Proposed now: the two concepts of the knowledge presence store
#: (ADR-D74), whose names the author accepted with the knowledge-state data model on
#: 2026-12-14 and which enter the model in the names release that follows the code.
PROPOSED_CONCEPTS: Mapping[str, ProposedConcept] = MappingProxyType(
    {
        "knowledge_presence_store": ProposedConcept(
            name="knowledge presence store",
            definition=(
                "Every annotation key ever seen in the snapshots of an instance up to its "
                "mark (accession, GO id as written, evidence code, NOT, assigner after a "
                "declared alias table, electronic kind of an IEA row), with one presence "
                "bit per snapshot, the members of every snapshot as runs and the snapshots "
                "themselves; built on a cluster from truth photos as a file stage named by "
                "its manifest's sha256, and declared on the platform as a set (ADR-D74)."
            ),
        ),
        "knowledge_snapshot": ProposedConcept(
            name="knowledge snapshot",
            definition=(
                "One GOA release a knowledge presence store holds: one of the loaded "
                "photos, a point of the lookback lattice or a release of the series, with "
                "its GOA date, its GAF, photo, obo file and UniProt archive by sha256 and "
                "the days from its paired GO and UniProt releases; an intermediate snapshot "
                "is a row of its store's set, with no annotation row and no ontology loaded."
            ),
        ),
    }
)

#: The proposal that a piece stays outside the model, as the account and job tables do.
OUTSIDE_THE_MODEL = "outside_the_model"

#: The allowance: each piece whose concept is still a proposal, as ``"<kind>:<name>"``
#: (``operation`` or ``table``), with the proposal it waits for: today the knowledge
#: presence store's two tables, its loader and its two readings, until the names release
#: records them.
AWAITING_A_CONCEPT: Mapping[str, str] = MappingProxyType(
    {
        "operation:load_knowledge_presence": "knowledge_presence_store",
        "operation:check_presence_against_window_truth": "knowledge_presence_store",
        "operation:measure_knowledge_transitions": "knowledge_presence_store",
        "table:knowledge_presence_set": "knowledge_presence_store",
        "table:knowledge_presence_snapshot": "knowledge_snapshot",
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


@dataclass(frozen=True)
class Exemptions:
    """The pieces the check does not ask for a concept: those awaiting the author's word,
    with the concepts proposed for them, and those outside the model."""

    awaiting: Mapping[str, str] = AWAITING_A_CONCEPT
    proposed: Mapping[str, ProposedConcept] = PROPOSED_CONCEPTS
    tables_outside: frozenset[str] = TABLES_OUTSIDE_THE_MODEL
    operations_outside: frozenset[str] = OPERATIONS_OUTSIDE_THE_MODEL

    def outside(self, piece: Piece) -> bool:
        """Whether the author left ``piece`` out of the model."""
        names = self.tables_outside if piece.kind == "table" else self.operations_outside
        return piece.name in names


def _piece_problems(piece: Piece, model: SemanticModel, exemptions: Exemptions) -> list[str]:
    """What one piece's declaration breaks."""
    if exemptions.outside(piece):
        if piece.implements:
            return [f"{piece.kind} {piece.name} is outside the model and declares a concept"]
        return []
    problems = [
        f"{piece.kind} {piece.name} declares {concept_id!r}, which the semantic model "
        f"{model.version} does not hold"
        for concept_id in piece.implements
        if concept_id not in model.concepts
    ]
    if piece.key in exemptions.awaiting:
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
    return problems


def _exemption_problems(
    pieces: list[Piece], model: SemanticModel, exemptions: Exemptions
) -> list[str]:
    """What is stale in the allowance, the proposals and the lists of what stays outside."""
    problems = []
    keys = {piece.key for piece in pieces}
    for key, proposal in sorted(exemptions.awaiting.items()):
        if key not in keys:
            problems.append(f"AWAITING_A_CONCEPT lists {key}, which is not a registered piece")
        if proposal in model.concepts:
            problems.append(
                f"the semantic model {model.version} holds {proposal!r}: {key} declares it "
                "and leaves AWAITING_A_CONCEPT"
            )
        elif proposal != OUTSIDE_THE_MODEL and proposal not in exemptions.proposed:
            problems.append(f"AWAITING_A_CONCEPT gives {key} the unknown proposal {proposal!r}")
    for concept_id in sorted(exemptions.proposed):
        if concept_id in model.concepts:
            problems.append(
                f"the semantic model {model.version} holds {concept_id!r}: it leaves "
                "PROPOSED_CONCEPTS"
            )
    tables = {p.name for p in pieces if p.kind == "table"}
    for table in sorted(exemptions.tables_outside - tables):
        problems.append(f"TABLES_OUTSIDE_THE_MODEL lists {table}, which no model declares")
    registered = {p.name for p in pieces if p.kind == "operation"}
    for operation in sorted(exemptions.operations_outside - registered):
        problems.append(
            f"OPERATIONS_OUTSIDE_THE_MODEL lists {operation}, which the catalog does not register"
        )
    return problems


def declaration_problems(
    model: SemanticModel,
    operations: Iterable[Piece],
    tables: Iterable[Piece],
    exemptions: Exemptions | None = None,
) -> list[str]:
    """Everything that breaks the rules of the module docstring; empty when every piece holds."""
    exemptions = exemptions or Exemptions()
    pieces = [*operations, *tables]
    problems = [p for piece in pieces for p in _piece_problems(piece, model, exemptions)]
    return problems + _exemption_problems(pieces, model, exemptions)


def coverage(operations: Iterable[Piece], tables: Iterable[Piece]) -> dict[str, tuple[int, int]]:
    """For operations and for tables in scope: how many declare a concept, out of how many."""
    ops = [p for p in operations if p.name not in OPERATIONS_OUTSIDE_THE_MODEL]
    scoped = [t for t in tables if t.name not in TABLES_OUTSIDE_THE_MODEL]
    return {
        "operation": (sum(bool(p.implements) for p in ops), len(ops)),
        "table": (sum(bool(p.implements) for p in scoped), len(scoped)),
    }
