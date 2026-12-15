"""The snapshots of a store: the declared list, read and refused where it must be.

A store is built from a declared list of snapshots (``snapshots.json``): the instance's
mark and, per snapshot, its GOA release, its role, the photo folder that holds its rows,
the obo file of its paired GO release and, when the series wrapper wrote them, its
secondary accessions and the protein existence level of its Swiss-Prot entries. A role is
written as the release lists write it (``loaded_photo``, ``lattice``, ``series``,
``back_extension``) or as the store records it (``photo``, ``lattice``, ``series``):
:data:`STORE_ROLE` maps the first vocabulary onto the second, in this one place. Everything else is read from the photo's own
manifest (``photo.json``): the GOA date, the GAF's URL and sha256, the member kind and the
paired UniProt release.

**Refusals (invariant 5).** Nothing after the mark, nothing after the snapshot:

- a mark after :data:`protea.core.marks.MARK_RELEASE`, or a snapshot after the mark;
- a photo that is not complete, or that is the photo of another release;
- a UniProt release at or after :data:`protea.core.marks.UNIPROT_CEILING`, or published
  after its snapshot's GOA date (decision 25 pairs each snapshot with the latest release
  published at or before it, and records the gap in days);
- an obo file whose ``data-version`` is after its snapshot's GOA date;
- two snapshots of one release, or two byte-identical GAFs (193 repeats 192 and is no
  snapshot);
- a list that omits a secondary-accession or protein-existence table the photo's own
  manifest records (merges would silently read as unknown);
- more snapshots than the two presence words hold (:data:`MAX_SNAPSHOTS`).

Snapshots are ordered by GOA date, and that order is the bit order of the presence words.
Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from typing import Any, Final

import pyarrow as pa

from protea.core.cut_photo.secondaries import PROTEIN_EXISTENCE, SECONDARIES
from protea.core.knowledge_presence.manifest import file_sha256
from protea.core.knowledge_presence.ontology_files import (
    OboRefused,
    folder_date,
    read_data_version,
)
from protea.core.marks import MARK_RELEASE
from protea.core.source_guards import (
    SourceGuardError,
    refuse_a_uniprot_release_at_or_after_the_ceiling,
)

#: What a snapshot is in the store: one of the six photos, a lattice point or a release of
#: the series.
ROLES: Final[tuple[str, ...]] = ("photo", "lattice", "series")
#: The role a snapshot list may give, mapped to the role the store records. The release
#: lists of the series wrapper (``deploy/cluster/release_lists/``) name a photo built
#: earlier and loaded in the platform ``loaded_photo`` and a release of the series before
#: its lattice ``back_extension``; both are read here and nowhere else.
STORE_ROLE: Final[dict[str, str]] = {
    "photo": "photo",
    "loaded_photo": "photo",
    "lattice": "lattice",
    "series": "series",
    "back_extension": "series",
}
#: Two 64-bit presence words; a store past this needs a third word.
MAX_SNAPSHOTS: Final[int] = 128
#: The photo kinds a snapshot can be.
MEMBER_KINDS: Final[tuple[str, ...]] = ("full", "truth_only")


class StoreRefused(SourceGuardError):
    """A snapshot list, a photo or a source the store may not be built from."""


@dataclass(frozen=True)
class SnapshotSource:
    """One entry of the declared list, as given."""

    release: int
    role: str
    photo: Path
    obo: Path
    secondaries: Path | None = None
    protein_existence: Path | None = None
    companion: Path | None = None


@dataclass(frozen=True)
class Snapshot:
    """One snapshot of a store, with every fact the store records about it."""

    ordinal: int
    release: int
    goa_date: date
    role: str
    member_kind: str
    gaf_url: str
    gaf_sha256: str
    photo: Path
    photo_manifest_sha256: str
    go_release: date
    obo: Path
    obo_sha256: str
    uniprot_release: str
    uniprot_published: date
    uniprot_archive_sha256: str
    secondaries: Path | None
    secondaries_sha256: str
    protein_existence: Path | None
    protein_existence_sha256: str
    companion: Path | None = None

    @property
    def uniprot_gap_days(self) -> int:
        return (self.goa_date - self.uniprot_published).days

    @property
    def go_gap_days(self) -> int:
        return (self.goa_date - self.go_release).days

    @property
    def merges_known(self) -> bool:
        """Whether the snapshot's secondary accessions were read (decision 5, else unknown)."""
        return self.secondaries is not None


def _optional_path(value: Any) -> Path | None:
    return Path(value) if value else None


def read_snapshot_list(path: Path) -> tuple[int, list[SnapshotSource]]:
    """The mark and the entries of a declared snapshot list."""
    declared = json.loads(path.read_text(encoding="utf-8"))
    entries = [
        SnapshotSource(
            release=int(entry["release"]),
            role=str(entry["role"]),
            photo=Path(entry["photo"]),
            obo=Path(entry["obo"]),
            secondaries=_optional_path(entry.get("secondaries")),
            protein_existence=_optional_path(entry.get("protein_existence")),
            companion=_optional_path(entry.get("companion")),
        )
        for entry in declared["snapshots"]
    ]
    return int(declared["mark"]), entries


@dataclass(frozen=True)
class ListHeader:
    """What a declared list says of the whole store: its format and its any-row list."""

    format: int = 1
    presence_list: str = ""


def read_list_header(path: Path) -> ListHeader:
    """The format a declared list asks for (1 when it names none) and, for format 2, the
    declared any-row list whose files it reads (``lattice`` or ``series``, section 4.3).

    A format-2 list names its any-row list, and every snapshot names its companion folder.
    """
    declared = json.loads(path.read_text(encoding="utf-8"))
    form = declared.get("format", 1)
    if form not in (1, 2) or isinstance(form, bool):
        raise StoreRefused(f"{path} asks for format {form!r}; a store is of format 1 or 2")
    name = str(declared.get("presence_list") or "")
    if form == 2:
        if not name:
            raise StoreRefused(f"{path} asks for format 2 and names no any-row list")
        bare = [e["release"] for e in declared["snapshots"] if not e.get("companion")]
        if bare:
            raise StoreRefused(f"{path} asks for format 2; snapshots {bare} name no companion")
    return ListHeader(format=int(form), presence_list=name)


def refuse_a_mark(mark: int) -> None:
    if mark > MARK_RELEASE:
        raise StoreRefused(f"mark {mark} is after the platform's mark {MARK_RELEASE}")


def _photo_manifest(source: SnapshotSource) -> dict[str, Any]:
    path = source.photo / "photo.json"
    if not path.is_file():
        raise StoreRefused(f"{source.photo} holds no photo.json")
    photo: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    if photo.get("status") != "complete":
        raise StoreRefused(f"the photo of {source.release} is {photo.get('status')}, not complete")
    if int(photo["cut_release"]) != source.release:
        raise StoreRefused(f"{source.photo} is the photo of {photo['cut_release']}")
    if photo.get("kind") not in MEMBER_KINDS:
        raise StoreRefused(f"the photo of {source.release} is of kind {photo.get('kind')}")
    return photo


def _refuse_sources(source: SnapshotSource, goa_date: date, uniprot: dict[str, Any]) -> date:
    """The checks of a snapshot's paired sources; returns its GO release date."""
    try:
        refuse_a_uniprot_release_at_or_after_the_ceiling(str(uniprot["release"]))
    except SourceGuardError as exc:
        raise StoreRefused(f"snapshot {source.release}: {exc}") from exc
    if date.fromisoformat(str(uniprot["published"])) > goa_date:
        raise StoreRefused(
            f"snapshot {source.release}: UniProt {uniprot['release']} was published on "
            f"{uniprot['published']}, after the GOA date {goa_date.isoformat()}"
        )
    try:
        go_release = read_data_version(source.obo)
    except (OSError, OboRefused) as exc:
        raise StoreRefused(f"snapshot {source.release}: {source.obo}: {exc}") from exc
    # The later of the header's date and the folder's: neither may be after the snapshot.
    latest = max(go_release, folder_date(source.obo) or go_release)
    if latest > goa_date:
        raise StoreRefused(
            f"snapshot {source.release}: the obo file is GO {latest.isoformat()}, after "
            f"the GOA date {goa_date.isoformat()}"
        )
    return go_release


def _sha256_of(path: Path | None, recorded: str | None, what: str, release: int) -> str:
    """A side file's sha256, checked against the photo manifest when it records one.

    A file the photo records but the list omits is refused: leaving it out would read the
    snapshot's merges as unknown and its existence levels as null without a word.
    """
    if path is None:
        if recorded:
            raise StoreRefused(
                f"snapshot {release}: its photo records {what}, which the snapshot list omits"
            )
        return ""
    digest = file_sha256(path)
    if recorded and recorded != digest:
        raise StoreRefused(f"{path} hashes to {digest}, the photo records {recorded} for {what}")
    return digest


def resolve(source: SnapshotSource, mark: int) -> Snapshot:
    """One snapshot, its photo and sources read and checked (ordinal set by :func:`ordered`)."""
    if source.role not in STORE_ROLE:
        raise StoreRefused(
            f"snapshot {source.release} has role {source.role!r}, not one of {sorted(STORE_ROLE)}"
        )
    if source.release > mark:
        raise StoreRefused(f"snapshot {source.release} is after the mark {mark}")
    photo = _photo_manifest(source)
    goa, uniprot = photo["sources"]["goa"], photo["sources"]["uniprot"]
    goa_date = date.fromisoformat(str(photo["cut_date"]))
    go_release = _refuse_sources(source, goa_date, uniprot)
    outputs = photo.get("outputs", {})
    return Snapshot(
        ordinal=-1,
        release=source.release,
        goa_date=goa_date,
        role=STORE_ROLE[source.role],
        member_kind=str(photo["kind"]),
        gaf_url=str(goa.get("url", "")),
        gaf_sha256=str(goa.get("sha256", "")),
        photo=source.photo,
        photo_manifest_sha256=file_sha256(source.photo / "photo.json"),
        go_release=go_release,
        obo=source.obo,
        obo_sha256=file_sha256(source.obo),
        uniprot_release=str(uniprot["release"]),
        uniprot_published=date.fromisoformat(str(uniprot["published"])),
        uniprot_archive_sha256=str(uniprot.get("archive_sha256", "")),
        secondaries=source.secondaries,
        secondaries_sha256=_sha256_of(
            source.secondaries, outputs.get(SECONDARIES), "its secondary accessions", source.release
        ),
        protein_existence=source.protein_existence,
        protein_existence_sha256=_sha256_of(
            source.protein_existence,
            outputs.get(PROTEIN_EXISTENCE),
            "its protein existence levels",
            source.release,
        ),
        companion=source.companion,
    )


def _refuse_repeats(snapshots: Sequence[Snapshot]) -> None:
    for field in ("release", "gaf_sha256", "goa_date"):
        values = [getattr(snapshot, field) for snapshot in snapshots]
        repeated = sorted({str(v) for v in values if values.count(v) > 1})
        if repeated:
            raise StoreRefused(f"two snapshots share a {field}: {repeated}")


def ordered(snapshots: Sequence[Snapshot]) -> list[Snapshot]:
    """The snapshots in GOA date order, each with its ordinal; repeats and a disorder refused."""
    if len(snapshots) > MAX_SNAPSHOTS:
        raise StoreRefused(f"{len(snapshots)} snapshots; two presence words hold {MAX_SNAPSHOTS}")
    _refuse_repeats(snapshots)
    by_date = sorted(snapshots, key=lambda snapshot: snapshot.goa_date)
    if [s.release for s in by_date] != sorted(s.release for s in by_date):
        raise StoreRefused("the releases are not in the order of their GOA dates")
    return [
        Snapshot(**{**asdict(snapshot), "ordinal": ordinal})
        for ordinal, snapshot in enumerate(by_date)
    ]


def resolve_all(mark: int, sources: Sequence[SnapshotSource]) -> list[Snapshot]:
    """Every snapshot of the list at or before ``mark``, read, checked and ordered."""
    refuse_a_mark(mark)
    return ordered([resolve(source, mark) for source in sources])


SNAPSHOT_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("ordinal", pa.uint8()),
        ("release", pa.int32()),
        ("goa_date", pa.date32()),
        ("kind", pa.string()),
        ("member_kind", pa.string()),
        ("gaf_url", pa.string()),
        ("gaf_sha256", pa.string()),
        ("photo_manifest_sha256", pa.string()),
        ("go_release", pa.date32()),
        ("obo_sha256", pa.string()),
        ("uniprot_release", pa.string()),
        ("uniprot_published", pa.date32()),
        ("uniprot_archive_sha256", pa.string()),
        ("uniprot_gap_days", pa.int32()),
        ("go_gap_days", pa.int32()),
        ("secondaries_sha256", pa.string()),
        ("protein_existence_sha256", pa.string()),
    ]
)


#: ``snapshots.parquet`` of a store of format 2: the companion's manifest and the any-row
#: record each snapshot was read from and, when the list names the two history stores
#: (:mod:`.history_links`), the go.obo of its GO release and its ordinals in both stores
#: (null otherwise).
SNAPSHOT_SCHEMA_SIDES: Final[pa.Schema] = pa.schema(
    [
        *SNAPSHOT_SCHEMA,
        ("companion_sha256", pa.string()),
        ("gaf_presence_sha256", pa.string()),
        ("go_obo_sha256", pa.string()),
        ("go_ordinal", pa.uint8()),
        ("uniprot_ordinal", pa.uint8()),
    ]
)


def snapshots_table(
    snapshots: Sequence[Snapshot],
    companions: Sequence[tuple[str, str]] | None = None,
    links: Sequence[tuple[int, str, int]] | None = None,
) -> pa.Table:
    """``snapshots.parquet``: one row per snapshot, in ordinal order; with ``companions``
    (the sha256 of each snapshot's companion manifest and any-row record), format 2's, and
    with ``links`` (each snapshot's GO ordinal, go.obo sha256 and UniProt ordinal in the two
    history stores) its links to them."""
    rows = [
        {
            "ordinal": s.ordinal,
            "release": s.release,
            "goa_date": s.goa_date,
            "kind": s.role,
            "member_kind": s.member_kind,
            "gaf_url": s.gaf_url,
            "gaf_sha256": s.gaf_sha256,
            "photo_manifest_sha256": s.photo_manifest_sha256,
            "go_release": s.go_release,
            "obo_sha256": s.obo_sha256,
            "uniprot_release": s.uniprot_release,
            "uniprot_published": s.uniprot_published,
            "uniprot_archive_sha256": s.uniprot_archive_sha256,
            "uniprot_gap_days": s.uniprot_gap_days,
            "go_gap_days": s.go_gap_days,
            "secondaries_sha256": s.secondaries_sha256,
            "protein_existence_sha256": s.protein_existence_sha256,
        }
        for s in snapshots
    ]
    if companions is None:
        return pa.Table.from_pylist(rows, schema=SNAPSHOT_SCHEMA)
    for row, (companion, presence) in zip(rows, companions, strict=True):
        row["companion_sha256"] = companion
        row["gaf_presence_sha256"] = presence
    unlinked: list[tuple[int | None, str | None, int | None]] = [(None, None, None)] * len(rows)
    for row, (go_ordinal, go_obo_sha256, uniprot_ordinal) in zip(
        rows, links if links is not None else unlinked, strict=True
    ):
        row.update(
            go_ordinal=go_ordinal, go_obo_sha256=go_obo_sha256, uniprot_ordinal=uniprot_ordinal
        )
    return pa.Table.from_pylist(rows, schema=SNAPSHOT_SCHEMA_SIDES)


__all__ = [
    "MAX_SNAPSHOTS",
    "MEMBER_KINDS",
    "ROLES",
    "SNAPSHOT_SCHEMA",
    "SNAPSHOT_SCHEMA_SIDES",
    "STORE_ROLE",
    "ListHeader",
    "Snapshot",
    "SnapshotSource",
    "StoreRefused",
    "ordered",
    "read_list_header",
    "read_snapshot_list",
    "refuse_a_mark",
    "resolve",
    "resolve_all",
    "snapshots_table",
]
