"""The sides of a world model training set: what one export reads, the vectors, the records.

Split from :mod:`protea.core.operations.export_world_model_training_set`, which re-exports
every name: :class:`Sources` (the rows one export reads, resolved before a row is read),
:func:`with_vectors` (the sides narrowed to the sequences with a stored vector),
:func:`neighbour_lists_of` (``neighbours.parquet``), :func:`front_coverage` and
:func:`side_records` (what the manifest records of the donors, the parity targets and the
fronts' coverage).
"""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from typing import Any

import numpy as np
from sqlalchemy.orm import Session

from protea.core.operations._supervised_head_records import stored_vectors
from protea.core.query_population import population_of
from protea.core.world_model import files
from protea.core.world_model.neighbours import SEARCH, DonorPool, coverage, neighbour_table
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.information_accretion_set import (
    InformationAccretionSet,
)
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.embedding.embedding_bank import EmbeddingBank
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.query.query_set import QuerySet


@dataclass(frozen=True)
class Sources:
    """What one export reads, resolved and checked before a row is read."""

    photo: CutPhoto
    snapshot: OntologySnapshot
    members_set: QuerySet
    #: accession -> sequence md5, every member of the set.
    members: dict[str, str]
    window: EvaluationSet
    targets_set: str
    #: accession -> sequence md5, every declared target with a sequence at the cut.
    targets: dict[str, str]
    targets_without_a_sequence: int
    accretion: InformationAccretionSet
    config: EmbeddingConfig
    bank: EmbeddingBank
    donors_set: QuerySet
    #: accession -> sequence md5, every donor of the set.
    donors: dict[str, str]
    #: The window's declared target list, every target, as ``population_of`` digests it: the
    #: list the apply checks a window's targets against.
    declared_targets: dict[str, Any] = field(default_factory=dict)


def with_vectors(
    session: Session, src: Sources
) -> tuple[Sources, dict[str, np.ndarray], dict[str, int]]:
    """The sources without the members, targets and donors whose sequence has no stored vector
    of the configuration, the vectors by md5, and how many of each side were left out."""
    wanted = {*src.members.values(), *src.targets.values(), *src.donors.values()}
    vectors = stored_vectors(session, src.config.id, wanted)

    def kept(side: dict[str, str]) -> dict[str, str]:
        return {a: m for a, m in side.items() if m in vectors}

    sides = {"members": src.members, "targets": src.targets, "donors": src.donors}
    without = {name: len(side) - len(kept(side)) for name, side in sides.items()}
    narrowed = dataclasses.replace(
        src, members=kept(src.members), targets=kept(src.targets), donors=kept(src.donors)
    )
    return narrowed, vectors, without


def neighbour_lists_of(
    src: Sources, held: dict[str, set[int]], depth: int, vectors: dict[str, np.ndarray]
) -> tuple[Any, dict[str, Any]]:
    """``neighbours.parquet`` of every member and target, and what the manifest records of it."""
    queries = {**src.members, **src.targets}
    pool = DonorPool.of(src.donors, vectors, {a: held.get(a, set()) for a in src.donors})
    order = sorted(queries)
    matrix = (
        np.stack([vectors[queries[a]] for a in order])
        if order
        else np.zeros((0, 0), dtype=np.float32)
    )
    table = neighbour_table(order, [queries[a] for a in order], matrix, pool, depth)
    record = {
        "depth": int(depth),
        "search": SEARCH,
        "donors_per_aspect": {
            code: n for code, n in zip(files.ASPECT_CODES, pool.per_aspect(), strict=True)
        },
        "rows": table.num_rows,
    }
    return table, record


def front_coverage(
    states: Any, held: dict[str, set[int]], neighbours: Any, accessions: list[str]
) -> dict[str, Any]:
    """Per front, the proteins of one side that have it: a state per aspect, denials, lists."""
    return {
        "proteins": len(accessions),
        **{
            f"with_state_{code}": sum(1 for a in accessions if i in held.get(a, set()))
            for i, code in enumerate(files.ASPECT_CODES)
        },
        "with_denials": sum(1 for a in accessions if states.denials.get(a)),
        "neighbours": coverage(neighbours, accessions),
    }


def side_records(
    src: Sources, states: Any, held: dict[str, set[int]], neighbours: Any, parity: list[str]
) -> dict[str, Any]:
    """What the manifest records of the donors, the parity targets and the fronts' coverage."""
    return {
        "donors": {
            "query_set_id": str(src.donors_set.id),
            "content_sha256": src.donors_set.content_sha256,
            "population": population_of(src.donors),
        },
        "parity_targets": {
            "rule": files.PARITY_RULE,
            "salt": files.PARITY_SALT,
            "count": files.PARITY_TARGETS,
            "accessions": parity,
        },
        "coverage": {
            side: front_coverage(states, held, neighbours, sorted(found))
            for side, found in (("members", src.members), ("targets", src.targets))
        },
    }


__all__ = [
    "Sources",
    "front_coverage",
    "neighbour_lists_of",
    "side_records",
    "with_vectors",
]
