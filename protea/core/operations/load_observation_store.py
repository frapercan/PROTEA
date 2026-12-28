"""Load an observation store the cluster built, as a declared set (ADR-D75).

The observation model (the addendum's section 6) attributes every knowledge transition of
a presence store to the instrument that observed it, reading the GO and mapping events of
an ontology history store, and writes its store under ``observation/<mark>/<manifest
sha256>/`` with the files of section 6.5: the instrument events, the instrument state per
instance and atomic step, the seam checks, the attribution counts and the graph-only cause
counts. Its manifest names the presence store it attributes and the ontology history store
it read, each by its manifest sha256 (``knowledge_presence`` and ``ontology_history``).

This operation runs the shared flow of :mod:`protea.core.operations._declared_store` (the
folder, its kind, format and status, the mark, the builder against the running revision's,
invariant 28) and, before anything is written, also refuses a store whose presence store
or ontology history store is not declared, whose mark is not theirs, or whose ontology
history store is not the one its presence store's snapshots are linked to (the addendum's
section 6.5 reads attribution against the instance's own GO axis, so an unlinked presence
store is refused too).
Until a revision holds the observation model's builder
(:data:`OBSERVATION.entry_point`), every store is refused by invariant 28: a store built by
other code is rebuilt at the deploy revision, never loaded.

Then it delivers every file the artifact store lacks under
``observation/<mark>/<manifest sha256>/`` after a disk check (decision B8 (b)) and writes
one ``observation_set`` row. The same manifest again is a no-op.

Registers an observation store built on the cluster as a declared set, after verifying
its folder, the stores it read and its builder; label-free. A job on ``protea.jobs``.
Events: ``load_observation_store.already_loaded`` and ``load_observation_store.done``.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``store_dir``
     - The store's folder as fetched from the cluster, named by its manifest's sha256.
   * - ``manifest_sha256``
     - The sha256 of its ``manifest.json``.

.. rubric:: Result fields

``set_id``, ``short_name``, ``mark_release``, ``store_uri``, ``manifest_uri``, ``replaced``
and ``same_content_as``; or, for a manifest loaded before, ``set_id``, ``short_name`` and
``skipped``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Final

from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.contracts.short_name import SHORT_NAME_MAX
from protea.core.operations._declared_store import (
    Declaration,
    DeclaredStoreRefused,
    LoadDeclaredStorePayload,
    StoreKind,
    VerifiedStore,
    common_columns,
    load_declared_store,
    opened_declared_store,
)
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.knowledge_history_sets import (
    ObservationSet,
    OntologyHistorySet,
)
from protea.infrastructure.orm.models.annotation.knowledge_presence import KnowledgePresenceSet

#: The store's files (the addendum's section 6.5), each recorded with its sha256.
CONTENT_FILES: Final[tuple[str, ...]] = (
    "instrument_events.parquet",
    "step_instrument_state.parquet",
    "seam_checks.parquet",
    "attribution_counts.parquet",
    "attribution_joint_counts.parquet",
    "graph_only_cause_counts.parquet",
)
#: The manifest's names of the two stores an observation store read, by manifest sha256.
READ_STORES: Final[tuple[str, str]] = ("knowledge_presence", "ontology_history")


def _check(verified: VerifiedStore, _: Path) -> None:
    for key in READ_STORES:
        named = str(verified.manifest.get(key) or "")
        if len(named) != 64 or any(c not in "0123456789abcdef" for c in named):
            raise DeclaredStoreRefused(
                f"the observation store names no {key} store by its manifest sha256"
            )


def read_stores(
    session: Session, verified: VerifiedStore
) -> tuple[KnowledgePresenceSet, OntologyHistorySet]:
    """The declared presence and ontology history stores the observation store read."""
    presence = session.execute(
        select(KnowledgePresenceSet).where(
            KnowledgePresenceSet.manifest_sha256 == verified.manifest["knowledge_presence"]
        )
    ).scalar_one_or_none()
    ontology = session.execute(
        select(OntologyHistorySet).where(
            OntologyHistorySet.manifest_sha256 == verified.manifest["ontology_history"]
        )
    ).scalar_one_or_none()
    if presence is None or ontology is None:
        missing = [k for k, row in zip(READ_STORES, (presence, ontology), strict=True) if not row]
        raise DeclaredStoreRefused(
            f"the observation store read {missing} stores that are not declared: load them first"
        )
    if (presence.mark_release, ontology.mark_release) != (verified.mark, verified.mark):
        raise DeclaredStoreRefused(
            f"the observation store's mark is {verified.mark}; its presence store's is "
            f"{presence.mark_release} and its ontology history store's {ontology.mark_release}"
        )
    if presence.ontology_history_set_id != ontology.id:
        linked = presence.ontology_history_set_id
        raise DeclaredStoreRefused(
            f"the observation store read the ontology history store {ontology.short_name}; its "
            "presence store's snapshots are "
            + (f"linked to the ontology history set {linked}" if linked else "linked to none")
            + ": attribution reads the GO axis the presence store is linked to"
        )
    return presence, ontology


def _check_database(session: Session, verified: VerifiedStore, _: CutPhoto) -> None:
    read_stores(session, verified)


#: The observation store, as the shared flow reads it.
OBSERVATION = StoreKind(
    prefix="observation",
    noun="observation store",
    formats=(1,),
    files=CONTENT_FILES,
    entry_point="protea.core.observation_model.build",
    job="deploy/cluster/observation_model.sh",
    check=_check,
    check_database=_check_database,
)


def descriptors(verified: VerifiedStore) -> tuple[str, str]:
    """ADR-D58's short and long descriptors, derived from the manifest, never typed."""
    mark, sha = verified.mark, verified.manifest_sha256
    job_id = verified.manifest.get("job_id")
    job = f"job {job_id}" if job_id else "a local build"
    return f"observation-{mark}-{sha[:12]}"[:SHORT_NAME_MAX], (
        f"The observation store of mark {mark} (ADR-D75): the knowledge transitions of the "
        f"presence store {verified.manifest['knowledge_presence'][:12]} attributed to the "
        "instrument that observed them, with the GO and mapping events of the ontology "
        f"history store {verified.manifest['ontology_history'][:12]}, built on the cluster by "
        f"{job} at revision {str(verified.manifest['revision'])[:12]}."
    )


def new_set(
    session: Session, verified: VerifiedStore, photo: CutPhoto, uris: tuple[str, str]
) -> ObservationSet:
    """The row a verified store declares."""
    presence, ontology = read_stores(session, verified)
    return ObservationSet(
        **common_columns(verified, photo, uris, descriptors(verified)),
        knowledge_presence_set_id=presence.id,
        ontology_history_set_id=ontology.id,
    )


class LoadObservationStorePayload(LoadDeclaredStorePayload, frozen=True):
    """Where the observation store's folder is and what its manifest hashes to."""


class LoadObservationStoreOperation:
    """Register an observation store built on the cluster as a declared set."""

    name = "load_observation_store"
    description = (
        "Verify an observation store built on the cluster (its manifest and files, the "
        "presence and ontology history stores it read, its builder against this revision's) "
        "and declare it as a set, one row per store; it reads no label."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        digest = str(payload.get("manifest_sha256", ""))[:12]
        return f"observation {digest} <- {payload.get('store_dir', '')}" if digest else ""

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        return load_declared_store(
            session, payload, emit, Declaration(self.name, OBSERVATION, ObservationSet, new_set)
        )


def opened_observation_store(
    session: Session, set_id: Any, deployed_root: Path | None = None
) -> tuple[ObservationSet, VerifiedStore]:
    """A declared observation store, verified against its row and the running code."""
    return opened_declared_store(
        session, OBSERVATION, ObservationSet, set_id, deployed_root=deployed_root
    )


__all__ = [
    "CONTENT_FILES",
    "OBSERVATION",
    "READ_STORES",
    "LoadObservationStoreOperation",
    "LoadObservationStorePayload",
    "descriptors",
    "new_set",
    "opened_observation_store",
    "read_stores",
]
