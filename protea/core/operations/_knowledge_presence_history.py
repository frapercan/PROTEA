"""A presence store's places on the history axes its list declared (ADR-D75).

A store of format 2 built from a list that names its history stores records one row per
snapshot and axis in ``snapshot_axes.parquet``: the snapshot's ordinal on that axis and the
sha256 of the file or archive that places it there
(:mod:`protea.core.knowledge_presence.history_links`). Its manifest names every store by its
manifest sha256 (``history_stores``), and so does its build id.

``load_knowledge_presence`` declares such a store only after the stores of its axes: the set
row names them by foreign key, and every place is checked again against the declared store's
own records before anything is written. On the ontology history axis that is the release
whose snapshots list the snapshot, and that release's go.obo sha256; on the protein facts
axis the store's own row for the snapshot, and the UniProt archive its source record names.
A store that declares no axis has no place rows at all, and its row names no history store:
the loader declares it as unlinked, in its result (``linked``) and its row's description,
since the addendum's section 4.4 asks every store of version 2 to be linked.

**The axes are declared, the checking is code.** Which axes a store has comes from its
manifest; what this module holds is the check of each axis it knows. An axis a manifest
names and this module cannot check refuses the load, because a place nobody verified is
worth less than no place. Every snapshot of a store of format 2 names its photo companion
and any-row record by sha256.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.knowledge_presence.history_links import SNAPSHOT_AXES
from protea.core.operations._knowledge_presence_local_copy import KnowledgePresenceRefused
from protea.infrastructure.orm.models.annotation.knowledge_history_sets import (
    OntologyHistorySet,
    ProteinFactsSet,
)
from protea.infrastructure.orm.models.annotation.knowledge_presence import (
    KnowledgePresenceSnapshotAxis,
)

#: The manifest's names of the stores of its axes, by manifest sha256.
HISTORY_STORES = "history_stores"
#: The axes this module checks a place on. An axis is added here with its check, declared
#: per store, and the store's files do not change when one is.
CHECKED_AXES: frozenset[str] = frozenset({"ontology_history", "protein_facts"})
#: The axes the platform can hold the store's link to, which is narrower than what the
#: builder may place: ``knowledge_presence_set`` names the declared store of each axis in a
#: column of its own, because each is a declared set of a different kind in a table of its
#: own, and a check ties the two columns null together. Until a third column is there, a
#: store the platform declares names exactly these, and one that names a subset is refused
#: by name before anything is written rather than failing on a constraint afterwards.
HELD_AXES: frozenset[str] = frozenset({"ontology_history", "protein_facts"})
#: The columns a snapshot of format 2 carries beyond format 1's.
SIDE_DIGESTS: tuple[str, ...] = ("companion_sha256", "gaf_presence_sha256")
#: The columns of one row of ``snapshot_axes.parquet``.
PLACE_FIELDS: tuple[str, ...] = ("ordinal", "axis", "axis_ordinal", "placed_by_sha256")


def _is_digest(value: Any) -> bool:
    text = str(value or "")
    return len(text) == 64 and all(c in "0123456789abcdef" for c in text)


def history_stores(manifest: Mapping[str, Any]) -> dict[str, str] | None:
    """The store of each axis a manifest names, by axis name, or None."""
    named = manifest.get(HISTORY_STORES)
    return dict(named) if named else None


def refuse_unlinked_rows(
    rows: Sequence[Mapping[str, Any]],
    manifest: Mapping[str, Any],
    places: Sequence[Mapping[str, Any]] = (),
) -> None:
    """Every snapshot of format 2 names its companion, and its places are whole.

    A store that names no axis has no place rows. One that names axes has, for every
    snapshot and every axis it names, exactly one place and no other: a place on an axis the
    manifest does not name, a place at an ordinal no snapshot has, or a snapshot an axis
    skips, refuses the load, because the manifest's count per axis is what a reader trusts
    instead of reading the rows.
    """
    form, named = int(manifest["format"]), history_stores(manifest)
    if named is not None and (
        form != 2
        or not set(named) <= CHECKED_AXES
        or not all(_is_digest(v) for v in named.values())
    ):
        raise KnowledgePresenceRefused(
            f"a store of format {form} names the history stores {named}: only a store of "
            f"format 2 does, each by its manifest sha256, and each of an axis this revision "
            f"checks ({sorted(CHECKED_AXES)})"
        )
    for row in rows:
        if form == 2 and not all(_is_digest(row.get(f)) for f in SIDE_DIGESTS):
            raise KnowledgePresenceRefused(
                f"snapshot {row['release']} of a store of format 2 names no companion by sha256"
            )
    _refuse_partial_places(rows, named, places)


def _refuse_partial_places(
    rows: Sequence[Mapping[str, Any]],
    named: Mapping[str, str] | None,
    places: Sequence[Mapping[str, Any]],
) -> None:
    axes = set(named or {})
    if not axes:
        if places:
            raise KnowledgePresenceRefused(
                f"the store names no history store, and holds {len(places)} place rows"
            )
        return
    held: dict[tuple[int, str], Mapping[str, Any]] = {}
    for place in places:
        key = (int(place["ordinal"]), str(place["axis"]))
        if key[1] not in axes:
            raise KnowledgePresenceRefused(
                f"snapshot at ordinal {key[0]} is placed on the axis {key[1]!r}, which the "
                f"manifest does not name; it names {sorted(axes)}"
            )
        if key in held:
            raise KnowledgePresenceRefused(
                f"snapshot at ordinal {key[0]} is placed twice on the axis {key[1]!r}"
            )
        if not _is_digest(place.get("placed_by_sha256")):
            raise KnowledgePresenceRefused(
                f"the place of the snapshot at ordinal {key[0]} on {key[1]!r} names no file "
                "by sha256"
            )
        held[key] = place
    ordinals = {int(row["ordinal"]) for row in rows}
    stray = sorted(key for key in held if key[0] not in ordinals)
    if stray:
        raise KnowledgePresenceRefused(
            f"the store places {stray[:5]}{' and more' if len(stray) > 5 else ''}, which name "
            "no snapshot of it"
        )
    missing = sorted(
        (int(row["ordinal"]), axis)
        for row in rows
        for axis in axes
        if (int(row["ordinal"]), axis) not in held
    )
    if missing:
        raise KnowledgePresenceRefused(
            f"the store names the axes {sorted(axes)} and places no snapshot on {missing[:5]}"
            f"{' and more' if len(missing) > 5 else ''}: a named axis places every snapshot"
        )


def place_rows(folder: Path, manifest: Mapping[str, Any]) -> list[dict[str, Any]]:
    """``snapshot_axes.parquet`` of a store, checked against the manifest's count per axis.

    A store of format 1 holds no such file. One of format 2 always holds it, with no rows
    when its list declared no axis, so a reader tells an unlinked store from a missing file.
    The count per axis is what a reader of the manifest trusts, so it is checked here before
    any row is read as a place.
    """
    if int(manifest["format"]) != 2:
        return []
    path = folder / SNAPSHOT_AXES
    if not path.is_file():
        raise KnowledgePresenceRefused(f"a store of format 2 holds {SNAPSHOT_AXES}; this has none")
    rows: list[dict[str, Any]] = pq.read_table(path).to_pylist()
    # Seeded from the axes the manifest names, so an axis that places nothing is counted as
    # zero here exactly as the builder records it, and the two cannot disagree by spelling.
    counted: dict[str, int] = dict.fromkeys(history_stores(manifest) or {}, 0)
    for row in rows:
        counted[str(row["axis"])] = counted.get(str(row["axis"]), 0) + 1
    recorded = {str(axis): int(n) for axis, n in (manifest.get("snapshot_axes") or {}).items()}
    if counted != recorded:
        raise KnowledgePresenceRefused(
            f"{SNAPSHOT_AXES} holds {counted} places per axis; the manifest records {recorded}"
        )
    return rows


def _declared(session: Session, model: Any, sha256: str, noun: str) -> Any:
    row = session.execute(select(model).where(model.manifest_sha256 == sha256)).scalar_one_or_none()
    if row is None:
        raise KnowledgePresenceRefused(
            f"the store links its snapshots to the {noun} {sha256}, which is not declared: "
            "load it first"
        )
    return row


def _go_obo_by_ordinal(manifest: Mapping[str, Any]) -> dict[int, str]:
    """Each GO release's go.obo sha256, from the ontology history store's source records."""
    by_folder = {
        str(source["folder"]): str(source["sha256"])
        for source in manifest.get("sources") or []
        if source.get("kind") == "go_obo"
    }
    return {int(r["ordinal"]): by_folder.get(str(r["folder"]), "") for r in manifest["releases"]}


def _ontology_places(manifest: Mapping[str, Any]) -> dict[int, tuple[int, str]]:
    """Where the declared ontology history store places each snapshot it pairs."""
    go_obo_of = _go_obo_by_ordinal(manifest)
    return {
        int(snapshot): (int(release["ordinal"]), go_obo_of.get(int(release["ordinal"]), ""))
        for release in manifest["releases"]
        for snapshot in release["snapshots"]
    }


def _protein_facts_places(manifest: Mapping[str, Any]) -> dict[int, tuple[int, str]]:
    """Where the declared protein facts store places each snapshot it holds."""
    archive_of = {
        int(source["release"]): str(source["uniprot_archive_sha256"])
        for source in manifest.get("sources") or []
    }
    return {
        int(record["release"]): (
            int(record["uniprot_ordinal"]),
            archive_of.get(int(record["release"]), ""),
        )
        for record in manifest["snapshots"]
    }


def _refuse_a_place_the_store_denies(
    axis: str,
    rows: Sequence[Mapping[str, Any]],
    places: Sequence[Mapping[str, Any]],
    declared: Mapping[int, tuple[int, str]],
) -> None:
    """Each place on ``axis`` against where the declared store of that axis puts it."""
    release_of = {int(row["ordinal"]): int(row["release"]) for row in rows}
    for place in places:
        if str(place["axis"]) != axis:
            continue
        if int(place["ordinal"]) not in release_of:
            raise KnowledgePresenceRefused(
                f"a place on the {axis} axis names the ordinal {place['ordinal']}, which is "
                "no snapshot of this store"
            )
        release = release_of[int(place["ordinal"])]
        held = (int(place["axis_ordinal"]), str(place["placed_by_sha256"]))
        if declared.get(release) != held:
            raise KnowledgePresenceRefused(
                f"snapshot {release} is placed on the {axis} axis at {held}; the declared "
                f"store puts it at {declared.get(release)}"
            )


def linked_sets(
    session: Session,
    manifest: Mapping[str, Any],
    rows: Sequence[Mapping[str, Any]],
    places: Sequence[Mapping[str, Any]],
) -> tuple[OntologyHistorySet | None, ProteinFactsSet | None]:
    """The declared stores a presence store is placed on, each place checked against theirs.

    The two axes read today have a declared set of their own kind, in its own table, so the
    set row names them one by one; what the axes do not cost any more is a column per axis
    on every snapshot, which is the part that grew with the instance.
    """
    named = history_stores(manifest)
    if named is None:
        return None, None
    if set(named) != HELD_AXES:
        raise KnowledgePresenceRefused(
            f"the store is placed on {sorted(named)}; the platform holds the link of a store "
            f"to each of {sorted(HELD_AXES)} in a column of its own and ties them together, "
            "so it can declare a store placed on all of them or on none"
        )
    ontology = facts = None
    if "ontology_history" in named:
        ontology = _declared(
            session, OntologyHistorySet, named["ontology_history"], "ontology history store"
        )
        _refuse_a_place_the_store_denies(
            "ontology_history", rows, places, _ontology_places(ontology.manifest)
        )
    if "protein_facts" in named:
        facts = _declared(session, ProteinFactsSet, named["protein_facts"], "protein facts store")
        _refuse_a_place_the_store_denies(
            "protein_facts", rows, places, _protein_facts_places(facts.manifest)
        )
    return ontology, facts


def set_ids(*rows: OntologyHistorySet | ProteinFactsSet | None) -> tuple[uuid.UUID | None, ...]:
    """The ids of the declared history sets a store links to; None where it links none."""
    return tuple(row.id if row is not None else None for row in rows)


def history_columns(row: Mapping[str, Any], form: int) -> dict[str, Any]:
    """The columns a snapshot row gains: the format and the companion."""
    return {"format": form, **{name: row.get(name) or None for name in SIDE_DIGESTS}}


def axis_rows(
    set_id: uuid.UUID, places: Sequence[Mapping[str, Any]]
) -> list[KnowledgePresenceSnapshotAxis]:
    """One row per place, named by the set and the snapshot's own ordinal in it."""
    return [
        KnowledgePresenceSnapshotAxis(
            set_id=set_id,
            ordinal=int(place["ordinal"]),
            axis=str(place["axis"]),
            axis_ordinal=int(place["axis_ordinal"]),
            placed_by_sha256=str(place["placed_by_sha256"]),
        )
        for place in places
    ]


__all__ = [
    "CHECKED_AXES",
    "HELD_AXES",
    "HISTORY_STORES",
    "PLACE_FIELDS",
    "SIDE_DIGESTS",
    "axis_rows",
    "history_columns",
    "history_stores",
    "linked_sets",
    "place_rows",
    "refuse_unlinked_rows",
    "set_ids",
]
