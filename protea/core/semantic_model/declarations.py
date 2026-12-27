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
accepted the knowledge-state data model, whose names entered the model in its version
0.2.34, after the code that stores them (PR train 1 of its first milestone), with the
two concepts that design names for the knowledge presence store's tables, loader and
readings, ``knowledge_presence_store`` and ``knowledge_snapshot`` (ADR-D74). The stores
version 2 of that design adds beside the presence store, the ontology history, protein
facts and observation stores (ADR-D75), are declared before their names: their tables and
loaders wait here for the three concepts proposed for them, which enter the model in one
names release after the version-2 train. The router over the stratum mixture's members
(ADR-D76) waits here the same way: the mechanism is measured and its operation is written,
and its name enters the model when the author accepts it.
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
#: version 0.2.25, and the two concepts of the knowledge presence store (ADR-D74),
#: proposed in PROTEA #1475 and accepted with the knowledge-state data model on
#: 2026-12-14, are cards from its version 0.2.34. Proposed now: the three stores of the
#: ontology and annotation history (ADR-D75), whose names enter the model in one release
#: after the version-2 train of the knowledge-state data model.
PROPOSED_CONCEPTS: Mapping[str, ProposedConcept] = MappingProxyType(
    {
        "stratum_router": ProposedConcept(
            name="stratum router",
            definition=(
                "A combiner over the same calibrated members the stratum mixture mixes, which "
                "answers each row from that row's whole member vector and the shape of that "
                "vector instead of from one weight vector per stratum, so two rows of one "
                "stratum can be answered from different members. One booster per fold makes the "
                "out-of-fold image its threshold per cell is declared on and one over every "
                "fitting row is what an apply reads (ADR-D76)."
            ),
        ),
        "ontology_history_store": ProposedConcept(
            name="ontology history store",
            definition=(
                "The ontology and GO's published mappings at every GO release paired with "
                "a snapshot of an instance up to its mark: every fact with one presence bit "
                "per release, the events of every step between two releases, the truth view "
                "checked per release and the declared tables it read; built on a cluster as "
                "a file stage named by its manifest's sha256, and declared on the platform as "
                "a set (ADR-D75)."
            ),
        ),
        "protein_facts_store": ProposedConcept(
            name="protein facts store",
            definition=(
                "The facts of every Swiss-Prot entry at every UniProt release paired with a "
                "snapshot of an instance up to its mark, with one presence bit per release, "
                "and the facts of the members outside Swiss-Prot seen through their own GAF "
                "rows; built on a cluster as a file stage named by its manifest's sha256, "
                "and declared on the platform as a set (ADR-D75)."
            ),
        ),
        "observation_store": ProposedConcept(
            name="observation store",
            definition=(
                "The knowledge transitions of a presence store attributed to the instrument "
                "that observed them (curation, mapping and ontology events, seams), counted "
                "per step and instance with the instrument state at each step; built on a "
                "cluster as a file stage named by its manifest's sha256, and declared on the "
                "platform as a set (ADR-D75)."
            ),
        ),
    }
)

#: The proposal that a piece stays outside the model, as the account and job tables do.
OUTSIDE_THE_MODEL = "outside_the_model"

#: The allowance: each piece whose concept is still a proposal, as ``"<kind>:<name>"``
#: (``operation`` or ``table``), with the proposal it waits for: today the tables and the
#: loaders of the three stores ADR-D75 declares, and the router's fit and apply (ADR-D76),
#: until the names release records them.
AWAITING_A_CONCEPT: Mapping[str, str] = MappingProxyType(
    {
        "operation:apply_stratum_router": "stratum_router",
        "operation:fit_stratum_router": "stratum_router",
        "operation:load_observation_store": "observation_store",
        "operation:load_ontology_history": "ontology_history_store",
        "operation:load_protein_facts": "protein_facts_store",
        "table:observation_set": "observation_store",
        "table:ontology_history_set": "ontology_history_store",
        "table:protein_facts_set": "protein_facts_store",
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
