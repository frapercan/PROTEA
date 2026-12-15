"""Load a protein facts store the cluster built, as a declared set (ADR-D75).

The cluster stage (``deploy/cluster/protein_facts.sh``, :mod:`protea.core.protein_facts.build`)
writes the Swiss-Prot facts of every paired UniProt release, and the facts of the members
outside Swiss-Prot seen through their own GAF rows, under ``<out>/<mark>/<manifest
sha256>/``. This operation runs the shared flow of :mod:`protea.core.operations._declared_store`
(the folder, its kind, format and status, the mark, the builder against the running
revision's, invariant 28) and, before anything is written, also refuses:

- a build id that the manifest's sources, mark, format and revision do not make
  (invariant 4);
- snapshots out of order, a snapshot after the mark, a mark that is not the last snapshot
  or not one of kind ``photo``, a UniProt release at or after the ceiling, a release
  paired after its snapshot, a row of ``uniprot_releases.parquet`` no snapshot pairs (so
  every release the store holds is checked against its snapshot's GOA date and the
  ceiling);
- a snapshot of kind ``photo`` that is not the loaded photo of its release (the same photo
  manifest sha256, ADR-D59), and a snapshot of another kind whose release is a loaded
  photo's cut.

Then it delivers every file the artifact store lacks under
``protein-facts/<mark>/<manifest sha256>/`` after a disk check (decision B8 (b)) and
writes one ``protein_facts_set`` row. The same manifest again is a no-op.

Registers a protein facts store built on the cluster as a declared set, after verifying
its folder, its snapshots against the loaded photos and its builder; label-free. A job on
``protea.jobs``. Events: ``load_protein_facts.already_loaded`` and
``load_protein_facts.done``.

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

from datetime import date
from itertools import pairwise
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.contracts.short_name import SHORT_NAME_MAX
from protea.core.knowledge_presence.manifest import build_id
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
from protea.core.protein_facts import files as layout
from protea.core.source_guards import (
    SourceGuardError,
    refuse_a_uniprot_release_at_or_after_the_ceiling,
)
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.knowledge_history_sets import ProteinFactsSet

#: What the store calls itself in its manifest, and where it lives in the artifact store.
STORE = "protein-facts"


def refuse_another_build_id(manifest: dict[str, Any]) -> None:
    """Invariant 4: the build id is the sha256 of the sources, the parameters and the revision."""
    parameters = {"mark": manifest["mark"], "format": manifest["format"]}
    expected = build_id(list(manifest.get("sources") or []), parameters, str(manifest["revision"]))
    if str(manifest.get("build_id")) != expected:
        raise DeclaredStoreRefused(
            f"the manifest's build id {manifest.get('build_id')} is not the one its sources, "
            f"mark, format and revision make ({expected})"
        )


def _snapshots(verified: VerifiedStore) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = pq.read_table(verified.folder / layout.SNAPSHOTS).to_pylist()
    return rows


def _releases(verified: VerifiedStore) -> dict[int, dict[str, Any]]:
    rows = pq.read_table(verified.folder / layout.RELEASES).to_pylist()
    return {int(row["ordinal"]): row for row in rows}


def refuse_a_later_snapshot(verified: VerifiedStore) -> None:
    """Snapshots in order up to the mark, the mark a photo, every release paired before it."""
    rows, releases, mark = _snapshots(verified), _releases(verified), verified.mark
    if not rows or [int(r["ordinal"]) for r in rows] != list(range(len(rows))):
        raise DeclaredStoreRefused("snapshots.parquet does not hold ordinals 0, 1, ... in order")
    for before, after in pairwise(rows):
        if (
            int(after["release"]) <= int(before["release"])
            or after["goa_date"] <= before["goa_date"]
        ):
            raise DeclaredStoreRefused(
                f"snapshot {after['release']} does not come after snapshot {before['release']}"
            )
    last = rows[-1]
    if int(last["release"]) != mark or last["kind"] != "photo":
        raise DeclaredStoreRefused(
            f"the last snapshot is {last['release']} of kind {last['kind']!r}; a store's mark "
            f"{mark} is its last snapshot, one of the loaded photos"
        )
    unpaired = sorted(set(releases) - {int(row["uniprot_ordinal"]) for row in rows})
    if unpaired:
        raise DeclaredStoreRefused(
            f"the UniProt releases at ordinals {unpaired} pair no snapshot: a store holds "
            "paired releases only, each checked against its snapshot's GOA date"
        )
    for row in rows:
        release = releases.get(int(row["uniprot_ordinal"]))
        if release is None or release["release"] != row["uniprot_release"]:
            raise DeclaredStoreRefused(
                f"snapshot {row['release']} names UniProt {row['uniprot_release']} at an "
                "ordinal of another release"
            )
        published: date = release["published"]
        if published > row["goa_date"]:
            raise DeclaredStoreRefused(
                f"snapshot {row['release']} is paired with UniProt {release['release']}, "
                f"published {published}, after its GOA date {row['goa_date']}"
            )
        try:
            refuse_a_uniprot_release_at_or_after_the_ceiling(str(release["release"]))
        except SourceGuardError as error:
            raise DeclaredStoreRefused(f"snapshot {row['release']}: {error}") from error


def _check(verified: VerifiedStore, _: Path) -> None:
    refuse_another_build_id(verified.manifest)
    refuse_a_later_snapshot(verified)


def refuse_other_photos(session: Session, verified: VerifiedStore, _: CutPhoto) -> None:
    """Every snapshot of kind ``photo`` is the loaded photo of its release, and only those."""
    for row in _snapshots(verified):
        release = int(row["release"])
        photo = session.execute(
            select(CutPhoto).where(CutPhoto.cut_release == release)
        ).scalar_one_or_none()
        if row["kind"] != "photo":
            if photo is not None:
                raise DeclaredStoreRefused(
                    f"snapshot {release} is a {row['kind']!r} snapshot, and a photo of cut "
                    f"{release} is loaded: it is a snapshot of kind photo"
                )
            continue
        if photo is None or photo.manifest_sha256 != row["photo_manifest_sha256"]:
            raise DeclaredStoreRefused(
                f"the store's photo of cut {release} has the manifest "
                f"{row['photo_manifest_sha256']}; the loaded photo of cut {release} is "
                f"{photo.manifest_sha256 if photo else 'missing'}"
            )


#: The protein facts store, as the shared flow reads it.
PROTEIN_FACTS = StoreKind(
    prefix=STORE,
    noun="protein facts store",
    formats=(layout.FORMAT,),
    files=layout.CONTENT_FILES,
    entry_point=layout.BUILDER_ENTRY_POINT,
    job=layout.BUILDER_JOB,
    check=_check,
    check_database=refuse_other_photos,
)


def _rows(verified: VerifiedStore, name: str) -> int:
    return int(pq.ParquetFile(verified.folder / name).metadata.num_rows)


def descriptors(verified: VerifiedStore) -> tuple[str, str]:
    """ADR-D58's short and long descriptors, derived from the manifest, never typed."""
    releases = sorted(_releases(verified).values(), key=lambda row: int(row["ordinal"]))
    n, mark, sha = len(releases), verified.mark, verified.manifest_sha256
    job_id = verified.manifest.get("job_id")
    job = f"job {job_id}" if job_id else "a local build"
    short = f"protein-facts-{mark}-{n}-releases-{sha[:12]}"
    return short[:SHORT_NAME_MAX], (
        f"The protein facts store of mark {mark} (ADR-D75): "
        f"{_rows(verified, layout.FACTS):,} Swiss-Prot facts over {n} paired UniProt "
        f"releases ({releases[0]['release']} to {releases[-1]['release']}) and "
        f"{_rows(verified, layout.SEEN):,} facts seen through the GAF rows of members outside "
        f"Swiss-Prot, over {len(verified.manifest.get('snapshots') or [])} snapshots, built "
        f"on the cluster by {job} at revision {str(verified.manifest['revision'])[:12]}."
    )


def new_set(
    _: Session, verified: VerifiedStore, photo: CutPhoto, uris: tuple[str, str]
) -> ProteinFactsSet:
    """The row a verified store declares."""
    return ProteinFactsSet(
        **common_columns(verified, photo, uris, descriptors(verified)),
        build_id=str(verified.manifest["build_id"]),
        uniprot_releases=len(_releases(verified)),
        snapshots=len(_snapshots(verified)),
        protein_facts=_rows(verified, layout.FACTS),
        facts_seen_through_gaf=_rows(verified, layout.SEEN),
    )


class LoadProteinFactsPayload(LoadDeclaredStorePayload, frozen=True):
    """Where the protein facts store's folder is and what its manifest hashes to."""


class LoadProteinFactsOperation:
    """Register a protein facts store built on the cluster as a declared set."""

    name = "load_protein_facts"
    description = (
        "Verify a protein facts store built on the cluster (its manifest and files, its "
        "snapshots against the loaded photos, its builder against this revision's) and "
        "declare it as a set, one row per store; it reads no label."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        digest = str(payload.get("manifest_sha256", ""))[:12]
        return f"protein facts {digest} <- {payload.get('store_dir', '')}" if digest else ""

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        return load_declared_store(
            session,
            payload,
            emit,
            Declaration(self.name, PROTEIN_FACTS, ProteinFactsSet, new_set),
        )


def opened_protein_facts(
    session: Session, set_id: Any, deployed_root: Path | None = None
) -> tuple[ProteinFactsSet, VerifiedStore]:
    """A declared protein facts store, verified against its row and the running code."""
    return opened_declared_store(
        session, PROTEIN_FACTS, ProteinFactsSet, set_id, deployed_root=deployed_root
    )


__all__ = [
    "PROTEIN_FACTS",
    "STORE",
    "LoadProteinFactsOperation",
    "LoadProteinFactsPayload",
    "descriptors",
    "new_set",
    "opened_protein_facts",
    "refuse_a_later_snapshot",
    "refuse_another_build_id",
    "refuse_other_photos",
]
