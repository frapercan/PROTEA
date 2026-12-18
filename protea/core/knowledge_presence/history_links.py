"""Each snapshot of a store of format 2, placed on every history axis its list declares.

A store of format 2 joins its snapshots to the history stores of its instance (the
addendum's section 4.4). Two axes are read today: the GO axis of the ontology history store
(:mod:`protea.core.ontology_history`) and the UniProt axis of the protein facts store
(:mod:`protea.core.protein_facts`). A declared list of format 2 names them under one key,
``"history_stores"``, a mapping of axis name to store folder, and the store records one row
per snapshot and axis in ``snapshot_axes.parquet``: the snapshot's ordinal on that axis and
the sha256 of the file or archive that places it there. The manifest names every store by
its manifest sha256 (``history_stores``), and so does the build id.

**The axes are declared, the placing is code.** The set of axes comes from the declaration,
not from a constant here, so a store is linked to a third dated signal by declaring it; what
this module holds is :data:`PLACE_ON_AXIS`, the axes it knows how to place a snapshot on.
An axis the declaration names and this code cannot place refuses the build rather than
passing unplaced, because an unverified place is worth less than none. Recording the place
as rows keyed by (snapshot, axis), rather than as a column per axis, is what makes the
schema indifferent to how many axes there are, and it lets an axis that places only some of
the snapshots be recorded at all, which columns tied null-together could not.

**Every link is verified, never assumed.** Both stores must be complete and hash as their
manifests record. A snapshot is placed on the GO axis by the release whose own snapshots
list it, and that release's truth-view file (go-basic where the folder holds one, else
go.obo) must be the obo file the snapshot was built with, byte for byte by sha256; on the
UniProt axis by the protein facts store's row of the same snapshot, which must name the
same photo, and whose release must be the snapshot's UniProt release with the same archive.
A snapshot either store does not hold, or holds otherwise, refuses the build.

A list of format 2 that names no store builds an unlinked store: it writes no
``snapshot_axes.parquet``, and the loader declares it as unlinked (``linked`` false in its
result, and said in its row's description). The addendum's section 4.4 asks every store of
version 2 to be linked, so a job that builds one checks the declaration before it is
submitted.

A link reads no fact of either store: only its release records. An ordinal names a
position on an axis, in the order of the releases' dates, so a view at an earlier mark
that names the same stores records the same ordinals (invariant 7).

``pyarrow`` and the standard library.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, NamedTuple

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.knowledge_presence.manifest import StoreUnverified
from protea.core.knowledge_presence.snapshots import Snapshot, StoreRefused, snapshots_table
from protea.core.ontology_history import manifest as ontology_manifest
from protea.core.protein_facts.read import open_store as open_protein_facts

#: What places every snapshot of a store on one axis: the snapshots and that axis's store.
Placing = Callable[[Sequence["Snapshot"], Path], tuple["AxisPlace", ...]]

#: The key of a declared list, and of the manifest, that names the store of each axis.
HISTORY_STORES: Final[str] = "history_stores"
#: The file of the ontology history store whose rows place a snapshot on the GO axis.
ONTOLOGY_RELEASES: Final[str] = "ontology_releases.parquet"


@dataclass(frozen=True)
class HistoryStores:
    """The store folder of each axis a declared list names, by axis name."""

    folders: Mapping[str, Path]

    def record(self) -> dict[str, str]:
        """The manifest's ``history_stores``: each axis's store by its manifest sha256."""
        return {axis: folder.name for axis, folder in sorted(self.folders.items())}


class AxisPlace(NamedTuple):
    """Where one snapshot sits on one history axis, and what places it there."""

    axis: str
    ordinal: int
    placed_by_sha256: str


def history_stores_of(declared: Mapping[str, Any], form: int) -> HistoryStores | None:
    """The stores a declared list names under ``history_stores``, only for format 2.

    A list that names an axis anywhere but under that key is refused, not read as unlinked:
    the names lived at the top level of the list before this format, so a list written for
    the older shape, or one whose key is misspelled, would otherwise build a complete
    unlinked store without a word.
    """
    misplaced = sorted(axis for axis in PLACE_ON_AXIS if axis in declared)
    if misplaced:
        raise StoreRefused(
            f"a declared list names the axes {misplaced} at its top level; a list of this "
            f"format names every axis under {HISTORY_STORES!r}, a mapping of axis to folder"
        )
    named = declared.get(HISTORY_STORES) or {}
    if not named:
        return None
    if not isinstance(named, Mapping):
        raise StoreRefused(f"{HISTORY_STORES} of a declared list is a mapping of axis to folder")
    if form != 2:
        raise StoreRefused("only a list of format 2 names the history stores")
    unplaceable = sorted(set(named) - set(PLACE_ON_AXIS))
    if unplaceable:
        raise StoreRefused(
            f"a declared list names the axes {unplaceable}, which this code cannot place a "
            f"snapshot on; it places {sorted(PLACE_ON_AXIS)}"
        )
    not_a_folder = sorted(axis for axis, folder in named.items() if not isinstance(folder, str))
    if not_a_folder:
        raise StoreRefused(
            f"the axes {not_a_folder} of a declared list name no folder: {HISTORY_STORES} "
            "holds, per axis, the path of a complete store as a string"
        )
    return HistoryStores({axis: Path(folder) for axis, folder in named.items()})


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


def _go_place(snapshot: Snapshot, placed: Mapping[int, dict[str, Any]]) -> AxisPlace:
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
    return AxisPlace("ontology_history", int(row["ordinal"]), str(row["go_obo_sha256"]))


def _uniprot_place(
    snapshot: Snapshot,
    rows: Mapping[int, dict[str, Any]],
    releases: Mapping[int, dict[str, Any]],
) -> AxisPlace:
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
    return AxisPlace("protein_facts", ordinal, str(snapshot.uniprot_archive_sha256))


def _on_go_axis(snapshots: Sequence[Snapshot], folder: Path) -> tuple[AxisPlace, ...]:
    """Every snapshot placed on the GO axis of the ontology history store in ``folder``."""
    placed = _go_axis(folder)
    return tuple(_go_place(snapshot, placed) for snapshot in snapshots)


def _on_uniprot_axis(snapshots: Sequence[Snapshot], folder: Path) -> tuple[AxisPlace, ...]:
    """Every snapshot placed on the UniProt axis of the protein facts store in ``folder``."""
    try:
        facts = open_protein_facts(folder)
    except (StoreUnverified, OSError) as error:
        raise StoreRefused(f"the protein facts store {folder}: {error}") from error
    rows = {int(row["release"]): row for row in facts.snapshots}
    releases = {int(row["ordinal"]): row for row in facts.releases}
    return tuple(_uniprot_place(snapshot, rows, releases) for snapshot in snapshots)


#: How a snapshot is placed on each axis this code knows, by the axis name a declared list
#: names its store under. An axis is added here with its own verifier, and declared per
#: store; neither the store's schema nor the platform's changes when one is.
PLACE_ON_AXIS: Final[dict[str, Placing]] = {
    "ontology_history": _on_go_axis,
    "protein_facts": _on_uniprot_axis,
}


#: The file of a store of format 2 that holds the places, and its schema: one row per
#: snapshot and axis, in snapshot order and then axis name order. ``ordinal`` is the
#: snapshot's own ordinal in this store, ``axis_ordinal`` its ordinal on that axis, and
#: ``placed_by_sha256`` the digest of the file or archive that puts it there: the go.obo of
#: its paired GO release on the ontology axis, the paired UniProt archive on the protein
#: facts axis. A store whose list declares no axis holds this file with no rows.
SNAPSHOT_AXES: Final[str] = "snapshot_axes.parquet"
AXES_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("ordinal", pa.uint8()),
        ("axis", pa.string()),
        ("axis_ordinal", pa.uint8()),
        ("placed_by_sha256", pa.string()),
    ]
)


def snapshot_axes_table(places: Sequence[Sequence[AxisPlace]]) -> pa.Table:
    """``snapshot_axes.parquet`` from the places of each snapshot, in its order."""
    return pa.Table.from_pylist(
        [
            {
                "ordinal": ordinal,
                "axis": place.axis,
                "axis_ordinal": place.ordinal,
                "placed_by_sha256": place.placed_by_sha256,
            }
            for ordinal, of_snapshot in enumerate(places)
            for place in of_snapshot
        ],
        schema=AXES_SCHEMA,
    )


def write_snapshot_files(
    snapshots: Sequence[Snapshot],
    staging: Path,
    records: Sequence[tuple[str, str]] | None,
    places: Sequence[Sequence[AxisPlace]] | None,
) -> None:
    """``snapshots.parquet``, and for a store of format 2 the places of its snapshots.

    The places are written even when the list declares no axis: an unlinked store says so
    with no rows, never with an absent file, so a reader tells the two apart.
    """
    pq.write_table(
        snapshots_table(snapshots, records),
        staging / "snapshots.parquet",
        compression="zstd",
    )
    if records is None:
        return
    empty: list[Sequence[AxisPlace]] = [() for _ in snapshots]
    pq.write_table(
        snapshot_axes_table(places if places is not None else empty),
        staging / SNAPSHOT_AXES,
        compression="zstd",
    )


def axis_counts(places: Sequence[Sequence[AxisPlace]], axes: Iterable[str]) -> dict[str, int]:
    """How many snapshots each of ``axes`` places, for the manifest to record.

    Today every axis places them all; an axis that covers part of an instance is counted
    here, which a column per axis tied null-together could not record at all.
    """
    counted: dict[str, int] = dict.fromkeys(sorted(axes), 0)
    for of_snapshot in places:
        for place in of_snapshot:
            if place.axis in counted:
                counted[place.axis] += 1
    return counted


def snapshot_places(
    snapshots: Sequence[Snapshot], stores: HistoryStores
) -> tuple[tuple[AxisPlace, ...], ...]:
    """Every snapshot's place on every declared axis, in axis order within each snapshot.

    Refused unless each place is verified by the store of its own axis. The axes are read in
    name order, so a store built twice from one declaration writes the rows in one order.
    Each axis places the snapshots in their own order, one place each, which is checked
    here: the places are paired back to the snapshots by position, so a placing that
    returned another count would attach its places to the wrong snapshots in silence.
    """
    by_axis = {
        axis: PLACE_ON_AXIS[axis](snapshots, stores.folders[axis])
        for axis in sorted(stores.folders)
    }
    for axis, placed in by_axis.items():
        if len(placed) != len(snapshots):
            raise StoreRefused(
                f"the {axis} axis placed {len(placed)} of the store's {len(snapshots)} "
                "snapshots; an axis places each of them once, in their order"
            )
    return tuple(
        tuple(by_axis[axis][index] for axis in sorted(by_axis)) for index in range(len(snapshots))
    )


__all__ = [
    "HISTORY_STORES",
    "AXES_SCHEMA",
    "ONTOLOGY_RELEASES",
    "PLACE_ON_AXIS",
    "SNAPSHOT_AXES",
    "axis_counts",
    "AxisPlace",
    "HistoryStores",
    "Placing",
    "history_stores_of",
    "snapshot_axes_table",
    "snapshot_places",
    "write_snapshot_files",
]
