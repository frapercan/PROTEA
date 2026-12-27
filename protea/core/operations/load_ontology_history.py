"""Load an ontology history store the cluster built, as a declared set (ADR-D75).

The cluster stage (``deploy/cluster/ontology_history.sh``,
:mod:`protea.core.ontology_history.build`) writes the history of the ontology and of GO's
mappings over every paired GO release of an instance under
``<out>/<mark>/<manifest sha256>/``. This operation runs the shared flow of
:mod:`protea.core.operations._declared_store` (the folder, its kind, format and status, the
mark, the builder against the running revision's, invariant 28) and, before anything is
written, also refuses:

- a declared table the store copied that is not the running revision's: each of
  ``deploy/cluster/declared_tables/ontology_history/`` is a file of the folder, its sha256
  in the manifest's ``declared_tables``, and must be byte for byte the deployed file (the
  tables are builder files, so a store read under other tables is rebuilt, never loaded);
- a release record that pairs a snapshot after the mark, a release that pairs no snapshot,
  a mark no release pairs or that the last release does not pair (no GO release comes after
  the mark's), more GO releases than two presence words hold, or releases out of folder
  order;
- a loaded photo of a snapshot the store pairs (the mark's always) whose ontology is another
  GO release than the one the store pairs with it (by its data-version date, and by its obo
  bytes when the loaded ontology records their sha256: the release's truth-view file,
  go-basic where the folder holds one, else go.obo).

Then it delivers every file the artifact store lacks under
``ontology-history/<mark>/<manifest sha256>/`` after a disk check (decision B8 (b)) and
writes one ``ontology_history_set`` row. The same manifest again is a no-op.

Registers an ontology history store built on the cluster as a declared set, after
verifying its folder, its declared tables and its builder; label-free. A job on
``protea.jobs``. Events: ``load_ontology_history.already_loaded`` and
``load_ontology_history.done``.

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

import hashlib
from datetime import date
from itertools import pairwise
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.contracts.short_name import SHORT_NAME_MAX
from protea.core.ontology_history import manifest as layout
from protea.core.ontology_history.declared import TABLES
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
from protea.core.operations._knowledge_presence_photos import OBO_VERSION_DATE
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.knowledge_history_sets import (
    MAX_GO_RELEASES,
    OntologyHistorySet,
)
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot

#: The file whose rows hold each release's obo digests.
RELEASES_FILE = "ontology_releases.parquet"


def refuse_other_declared_tables(manifest: dict[str, Any], deployed_root: Path) -> None:
    """Every declared table the store copied is the running revision's, byte for byte."""
    folder = deployed_root / layout.DECLARED_FOLDER
    recorded = manifest.get("declared_tables") or {}
    differing = []
    for name in sorted(set(TABLES) | set(recorded)):
        path = folder / name
        running = hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None
        if recorded.get(name) != running or manifest["files"].get(name) != running:
            differing.append(name)
    if differing:
        raise DeclaredStoreRefused(
            f"the ontology history store's declared tables {differing} are not this "
            "revision's (invariant 28): each is a file of the store with its sha256 in the "
            "manifest. Rebuild it at this revision."
        )


def refuse_a_later_release(manifest: dict[str, Any]) -> None:
    """Every paired snapshot at or before the mark, the mark paired, the releases in order."""
    releases = list(manifest.get("releases") or [])
    mark = int(manifest["mark"])
    if not releases or len(releases) > MAX_GO_RELEASES:
        raise DeclaredStoreRefused(
            f"the store holds {len(releases)} GO releases; a store holds 1 to {MAX_GO_RELEASES}"
        )
    if [int(r["ordinal"]) for r in releases] != list(range(len(releases))):
        raise DeclaredStoreRefused("the release records do not hold ordinals 0, 1, ... in order")
    for before, after in pairwise(releases):
        if str(after["folder"]) <= str(before["folder"]):
            raise DeclaredStoreRefused(
                f"GO release {after['folder']} (ordinal {after['ordinal']}) does not come after "
                f"{before['folder']}"
            )
    unpaired = [str(r["folder"]) for r in releases if not r["snapshots"]]
    if unpaired:
        raise DeclaredStoreRefused(
            f"the GO releases {unpaired} pair no snapshot: a store holds paired releases only"
        )
    paired = [int(s) for r in releases for s in r["snapshots"]]
    if any(s > mark for s in paired) or mark not in paired:
        raise DeclaredStoreRefused(
            f"the store's mark is {mark}; it pairs the snapshots {sorted(paired)}: none may be "
            "after the mark, and the mark is one of them"
        )
    if mark not in [int(s) for s in releases[-1]["snapshots"]]:
        raise DeclaredStoreRefused(
            f"the store's last GO release {releases[-1]['folder']} does not pair its mark "
            f"{mark}: no GO release may come after the one that pairs the mark"
        )


def _check(verified: VerifiedStore, deployed_root: Path) -> None:
    refuse_a_later_release(verified.manifest)
    refuse_other_declared_tables(verified.manifest, deployed_root)


def _release_rows(verified: VerifiedStore) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = pq.read_table(verified.folder / RELEASES_FILE).to_pylist()
    return rows


def release_of_the_mark(verified: VerifiedStore) -> dict[str, Any]:
    """The row of ``ontology_releases.parquet`` that pairs the mark."""
    for row in _release_rows(verified):
        if verified.mark in [int(s) for s in row["snapshots"]]:
            return row
    raise DeclaredStoreRefused(f"no release of the store pairs its mark {verified.mark}")


def truth_view_sha256(release: dict[str, Any]) -> str:
    """The sha256 of a release's truth-view file: go-basic where the folder holds one."""
    return str(release["go_basic_sha256"] or release["go_obo_sha256"])


def release_named_date(release: dict[str, Any]) -> str:
    """The date a release calls itself, read from the truth view's own ``data-version``.

    A GO archive folder is a path, not a release name: the monthly folders are stamped with
    the first of the month and hold the release of a few days before (``2016-11-01`` holds
    ``releases/2016-10-29``), and 57 of this series' 79 dated folders differ from the file
    inside them. The platform names an ontology snapshot by that file's ``data-version``
    (:attr:`OntologySnapshot.obo_version`), which is what this compares with. Releases older
    than the ``data-version`` header carry no such date, and for them the folder is the only
    name there is.
    """
    declared = str(release["go_basic_data_version"] or release["data_version"] or "")
    named = OBO_VERSION_DATE.search(declared)
    if named is not None:
        return named.group(1)
    folder = release["folder"]
    return folder.isoformat() if isinstance(folder, date) else str(folder)


def refuse_another_ontology(
    ontology: OntologySnapshot, release: dict[str, Any], cut: int | None = None
) -> None:
    """A loaded photo's ontology is the GO release the store pairs with its cut."""
    release_text = release_named_date(release)
    which = "the mark" if cut is None else f"cut {cut}"
    named = OBO_VERSION_DATE.search(ontology.obo_version or "")
    if named is None or named.group(1) != release_text:
        raise DeclaredStoreRefused(
            f"the store pairs {'its mark' if cut is None else which} with GO {release_text}; "
            f"the loaded photo of {which} has the ontology {ontology.obo_version!r}"
        )
    truth = truth_view_sha256(release)
    if ontology.obo_sha256 and ontology.obo_sha256 != truth:
        raise DeclaredStoreRefused(
            f"the loaded ontology {ontology.obo_version} of {which} hashes to "
            f"{ontology.obo_sha256}; the truth view of GO {release_text} in the store (go-basic "
            f"where the folder holds one, else go.obo) hashes to {truth}"
        )


def refuse_other_photos(session: Session, verified: VerifiedStore, photo: CutPhoto) -> None:
    """Every loaded photo the store pairs, the mark's first, has the ontology it pairs."""
    release_of_the_mark(verified)
    for row in _release_rows(verified):
        for cut in sorted(int(s) for s in row["snapshots"]):
            loaded = (
                photo
                if cut == verified.mark
                else session.execute(
                    select(CutPhoto).where(CutPhoto.cut_release == cut)
                ).scalar_one_or_none()
            )
            if loaded is None:
                continue
            ontology = session.get(OntologySnapshot, loaded.ontology_snapshot_id)
            if ontology is None:
                raise DeclaredStoreRefused(f"the loaded photo of cut {cut} has no ontology")
            refuse_another_ontology(ontology, row, None if cut == verified.mark else cut)


#: The ontology history store, as the shared flow reads it.
ONTOLOGY_HISTORY = StoreKind(
    prefix=layout.STORE,
    noun="ontology history store",
    formats=(layout.FORMAT,),
    files=layout.STORE_FILES,
    entry_point=layout.BUILDER_ENTRY_POINT,
    job=layout.BUILDER_JOB,
    check=_check,
    check_database=refuse_other_photos,
)


def _rows(verified: VerifiedStore, name: str) -> int:
    return int(pq.ParquetFile(verified.folder / name).metadata.num_rows)


def descriptors(verified: VerifiedStore) -> tuple[str, str]:
    """ADR-D58's short and long descriptors, derived from the manifest, never typed."""
    releases = verified.manifest["releases"]
    n, mark, sha = len(releases), verified.mark, verified.manifest_sha256
    job_id = verified.manifest.get("job_id")
    job = f"job {job_id}" if job_id else "a local build"
    short = f"ontology-history-{mark}-{n}-releases-{sha[:12]}"
    return short[:SHORT_NAME_MAX], (
        f"The ontology history store of mark {mark} (ADR-D75): the ontology and GO's "
        f"mappings at {n} paired GO releases, {releases[0]['folder']} to "
        f"{releases[-1]['folder']}, with {_rows(verified, 'ontology_facts.parquet'):,} facts "
        f"and {_rows(verified, 'ontology_events.parquet'):,} events, built on the cluster by "
        f"{job} at revision {str(verified.manifest['revision'])[:12]}. Delivered to the "
        "platform's artifact store and read from its files there and on the cluster; only "
        "the loaded photos' ontologies are loaded row by row."
    )


def new_set(
    _: Session, verified: VerifiedStore, photo: CutPhoto, uris: tuple[str, str]
) -> OntologyHistorySet:
    """The row a verified store declares."""
    releases = verified.manifest["releases"]
    return OntologyHistorySet(
        **common_columns(verified, photo, uris, descriptors(verified)),
        go_releases=len(releases),
        first_go_release=date.fromisoformat(str(releases[0]["folder"])),
        last_go_release=date.fromisoformat(str(releases[-1]["folder"])),
        ontology_facts=_rows(verified, "ontology_facts.parquet"),
        ontology_events=_rows(verified, "ontology_events.parquet"),
        mapping_facts=_rows(verified, "mapping_facts.parquet"),
        declared_tables_sha256=dict(verified.manifest.get("declared_tables") or {}),
    )


class LoadOntologyHistoryPayload(LoadDeclaredStorePayload, frozen=True):
    """Where the ontology history store's folder is and what its manifest hashes to."""


class LoadOntologyHistoryOperation:
    """Register an ontology history store built on the cluster as a declared set."""

    name = "load_ontology_history"
    description = (
        "Verify an ontology history store built on the cluster (its manifest and files, its "
        "declared tables and its builder against this revision's, its pairings against the "
        "loaded photos) and declare it as a set, one row per store; it reads no label."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        digest = str(payload.get("manifest_sha256", ""))[:12]
        return f"ontology history {digest} <- {payload.get('store_dir', '')}" if digest else ""

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        return load_declared_store(
            session,
            payload,
            emit,
            Declaration(self.name, ONTOLOGY_HISTORY, OntologyHistorySet, new_set),
        )


def opened_ontology_history(
    session: Session, set_id: Any, deployed_root: Path | None = None
) -> tuple[OntologyHistorySet, VerifiedStore]:
    """A declared ontology history store, verified against its row and the running code."""
    return opened_declared_store(
        session, ONTOLOGY_HISTORY, OntologyHistorySet, set_id, deployed_root=deployed_root
    )


__all__ = [
    "ONTOLOGY_HISTORY",
    "LoadOntologyHistoryOperation",
    "LoadOntologyHistoryPayload",
    "descriptors",
    "new_set",
    "opened_ontology_history",
    "refuse_a_later_release",
    "refuse_another_ontology",
    "refuse_other_declared_tables",
    "refuse_other_photos",
    "release_of_the_mark",
    "truth_view_sha256",
]
