"""Each snapshot of a store of format 2, placed in the ontology history and protein facts stores.

A store of format 2 joins its snapshots to the two history stores of its instance (the
addendum's section 4.4): the GO axis of the ontology history store
(:mod:`protea.core.ontology_history`) and the UniProt axis of the protein facts store
(:mod:`protea.core.protein_facts`). A declared list that names both store folders
(``"ontology_history"`` and ``"protein_facts"``, beside ``"format": 2``) has
``snapshots.parquet`` record, per snapshot, the ordinal of its paired GO release in the
ontology history store with that release's go.obo sha256, and the ordinal of its paired
UniProt release in the protein facts store; the manifest names both stores by their
manifest sha256 (``history_stores``), and so does the build id.

**Every link is verified, never assumed.** Both stores must be complete and hash as their
manifests record. A snapshot is placed on the GO axis by the release whose own snapshots
list it, and that release's truth-view file (go-basic where the folder holds one, else
go.obo) must be the obo file the snapshot was built with, byte for byte by sha256; on the
UniProt axis by the protein facts store's row of the same snapshot, which must name the
same photo, and whose release must be the snapshot's UniProt release with the same archive.
A snapshot either store does not hold, or holds otherwise, refuses the build.

A list of format 2 that names neither store builds an unlinked store: no snapshot carries
an ordinal or a go.obo sha256, and the loader declares it as unlinked (``linked`` false in
its result, and said in its row's description). The addendum's section 4.4 asks every store
of version 2 to be linked, so a job that builds one checks both keys before it is submitted.

A link reads no fact of either store: only its release records. An ordinal names a
position on an axis, in the order of the releases' dates, so a view at an earlier mark
that names the same stores records the same ordinals (invariant 7).

``pyarrow`` and the standard library.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, NamedTuple

import pyarrow.parquet as pq

from protea.core.knowledge_presence.manifest import StoreUnverified
from protea.core.knowledge_presence.snapshots import Snapshot, StoreRefused
from protea.core.ontology_history import manifest as ontology_manifest
from protea.core.protein_facts.read import open_store as open_protein_facts

#: The keys of a declared list, and of the manifest's ``history_stores``, naming each store.
HISTORY_KEYS: Final[tuple[str, str]] = ("ontology_history", "protein_facts")
#: The file of the ontology history store whose rows place a snapshot on the GO axis.
ONTOLOGY_RELEASES: Final[str] = "ontology_releases.parquet"


@dataclass(frozen=True)
class HistoryStores:
    """The two store folders a declared list names, each named by its manifest's sha256."""

    ontology_history: Path
    protein_facts: Path

    def record(self) -> dict[str, str]:
        """The manifest's ``history_stores``: each store by its manifest sha256."""
        return {
            "ontology_history": self.ontology_history.name,
            "protein_facts": self.protein_facts.name,
        }


class SnapshotLink(NamedTuple):
    """Where one snapshot sits on the GO and UniProt axes of the two stores."""

    go_ordinal: int
    go_obo_sha256: str
    uniprot_ordinal: int


def history_stores_of(declared: Mapping[str, Any], form: int) -> HistoryStores | None:
    """The two stores a declared list names, both or neither, and only for format 2."""
    named = [key for key in HISTORY_KEYS if declared.get(key)]
    if not named:
        return None
    if len(named) != len(HISTORY_KEYS):
        raise StoreRefused(f"a declared list names both history stores or neither, not {named}")
    if form != 2:
        raise StoreRefused("only a list of format 2 names the history stores")
    return HistoryStores(Path(declared["ontology_history"]), Path(declared["protein_facts"]))


def _ontology_releases(folder: Path) -> list[dict[str, Any]]:
    """The release rows of a complete ontology history store, verified first."""
    try:
        manifest = ontology_manifest.verify_folder(folder)
    except (StoreUnverified, OSError) as error:
        raise StoreRefused(f"the ontology history store {folder}: {error}") from error
    if manifest.get("store") != ontology_manifest.STORE or manifest.get("status") != "complete":
        raise StoreRefused(
            f"{folder} is a {manifest.get('store')!r} store, {manifest.get('status')!r}: a link "
            "needs a complete ontology history store"
        )
    rows: list[dict[str, Any]] = pq.read_table(folder / ONTOLOGY_RELEASES).to_pylist()
    return rows


def _go_axis(folder: Path) -> dict[int, dict[str, Any]]:
    """Each snapshot the ontology history store pairs, with its release's row."""
    placed: dict[int, dict[str, Any]] = {}
    for row in _ontology_releases(folder):
        for release in row["snapshots"]:
            if int(release) in placed:
                raise StoreRefused(f"the ontology history store pairs snapshot {release} twice")
            placed[int(release)] = row
    return placed


def _go_link(snapshot: Snapshot, placed: Mapping[int, dict[str, Any]]) -> tuple[int, str]:
    row = placed.get(snapshot.release)
    if row is None:
        raise StoreRefused(
            f"snapshot {snapshot.release} is not paired in the ontology history store"
        )
    truth = str(row["go_basic_sha256"] or row["go_obo_sha256"])
    if truth != snapshot.obo_sha256:
        raise StoreRefused(
            f"snapshot {snapshot.release}: its obo file hashes to {snapshot.obo_sha256}, the "
            f"truth view of GO {row['folder']} in the ontology history store to {truth}"
        )
    return int(row["ordinal"]), str(row["go_obo_sha256"])


def _uniprot_link(
    snapshot: Snapshot,
    rows: Mapping[int, dict[str, Any]],
    releases: Mapping[int, dict[str, Any]],
) -> int:
    row = rows.get(snapshot.release)
    if row is None or row["photo_manifest_sha256"] != snapshot.photo_manifest_sha256:
        raise StoreRefused(
            f"snapshot {snapshot.release} is not the protein facts store's snapshot of that photo"
        )
    ordinal = int(row["uniprot_ordinal"])
    release = releases.get(ordinal) or {}
    if (release.get("release"), release.get("archive_sha256")) != (
        snapshot.uniprot_release,
        snapshot.uniprot_archive_sha256,
    ):
        raise StoreRefused(
            f"snapshot {snapshot.release} is paired with UniProt {snapshot.uniprot_release}; "
            f"the protein facts store places it at {release.get('release')} with another "
            "archive"
        )
    return ordinal


def snapshot_links(
    snapshots: Sequence[Snapshot], stores: HistoryStores
) -> tuple[SnapshotLink, ...]:
    """The link of every snapshot, in its order; refused unless each is verified."""
    placed = _go_axis(stores.ontology_history)
    try:
        facts = open_protein_facts(stores.protein_facts)
    except (StoreUnverified, OSError) as error:
        raise StoreRefused(f"the protein facts store {stores.protein_facts}: {error}") from error
    rows = {int(row["release"]): row for row in facts.snapshots}
    releases = {int(row["ordinal"]): row for row in facts.releases}
    links = []
    for snapshot in snapshots:
        go_ordinal, go_obo_sha256 = _go_link(snapshot, placed)
        uniprot_ordinal = _uniprot_link(snapshot, rows, releases)
        links.append(SnapshotLink(go_ordinal, go_obo_sha256, uniprot_ordinal))
    return tuple(links)


__all__ = [
    "HISTORY_KEYS",
    "ONTOLOGY_RELEASES",
    "HistoryStores",
    "SnapshotLink",
    "history_stores_of",
    "snapshot_links",
]
