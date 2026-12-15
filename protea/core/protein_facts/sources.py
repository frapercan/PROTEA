"""The snapshots and the UniProt releases of a protein facts store, read and refused.

A store is built from a declared list (JSON): the instance's ``mark`` and, per snapshot,
its GOA ``release``, its ``role`` (the vocabulary of
:data:`protea.core.knowledge_presence.snapshots.STORE_ROLE`), its ``photo`` folder and,
optionally, ``flat_file_pass``, the folder of the flat-file pass that read its paired
Swiss-Prot archive (the photo's own folder when it is not given), and
``uniprot_archive``, an archive the store's job runs that pass on when the folder holds
none (:mod:`protea.core.protein_facts.passes`). The knowledge presence store's list has
this shape too; the keys only it reads are ignored here.

Everything else comes from the photo's manifest: the GOA date, the member kind, the GAF's
own generation date and the paired UniProt release with its archive's sha256. The pass's
record must have read that archive, for that release, and record the protein facts table
whose sha256 it names.

**The UniProt axis.** The paired releases are ordered by publication date; that order is
the bit order of the Swiss-Prot facts' presence words, as the GOA date order is the bit
order of the facts seen through a GAF. Each snapshot records the ordinal of its release,
its gap in days and whether the release was published on the GOA date itself (a same-day
pairing, reported beside every reading; addendum 5.1).

**Refusals.** A mark after :data:`protea.core.marks.MARK_RELEASE` or a snapshot after the
mark; a photo that is not complete, of another release, or whose members or rows do not
hash as it records; a UniProt release at or after the ceiling, or published after the GOA
date; a pass record of another archive or release, or one written before the pass wrote
protein facts; two snapshots of one release or one GOA date; one UniProt release recorded
with two archives, two dates or two facts tables; pairings that go back in time as the
snapshots go forward (a later snapshot paired with an earlier release would let a view at
a cut read a release paired after it); more snapshots or releases than two presence words
hold.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path
from typing import Any, Final

from protea.core.cut_photo.secondaries import FALLBACK, RECORD
from protea.core.knowledge_presence.manifest import file_sha256
from protea.core.knowledge_presence.snapshots import MAX_SNAPSHOTS, MEMBER_KINDS, STORE_ROLE
from protea.core.marks import MARK_RELEASE
from protea.core.protein_facts.release_table import PROTEIN_FACTS
from protea.core.source_guards import (
    SourceGuardError,
    refuse_a_uniprot_release_at_or_after_the_ceiling,
    uniprot_release_key,
)

#: The photo files the store reads, each checked against the photo's manifest.
PHOTO_FILES: Final[tuple[str, ...]] = ("members.parquet", "rows.parquet")


class ProteinFactsRefused(SourceGuardError):
    """A list, a photo, a pass or a source a protein facts store may not be built from."""


@dataclass(frozen=True)
class FactsSource:
    """One entry of the declared list, as given."""

    release: int
    role: str
    photo: Path
    flat_file_pass: Path | None = None
    uniprot_archive: Path | None = None

    @property
    def pass_folder(self) -> Path:
        return self.flat_file_pass or self.photo


@dataclass(frozen=True)
class FactsSnapshot:
    """One snapshot of a store: its photo, its paired release and the pass that read it."""

    ordinal: int
    release: int
    goa_date: date
    role: str
    member_kind: str
    photo: Path
    photo_manifest_sha256: str
    photo_files: tuple[tuple[str, str], ...]
    gaf_date_generated: str
    uniprot_release: str
    uniprot_published: date
    uniprot_archive_sha256: str
    uniprot_ordinal: int
    pass_folder: Path
    pass_record_sha256: str
    flat_file_read: bool
    flat_file_sha256: str
    facts_sha256: str
    pass_facts: tuple[tuple[str, int], ...]
    entries: int

    @property
    def uniprot_gap_days(self) -> int:
        return (self.goa_date - self.uniprot_published).days

    @property
    def same_day_pairing(self) -> bool:
        return self.goa_date == self.uniprot_published

    @property
    def facts_path(self) -> Path | None:
        return self.pass_folder / PROTEIN_FACTS if self.flat_file_read else None


@dataclass(frozen=True)
class UniProtRelease:
    """One paired UniProt release, an ordinal of the UniProt axis."""

    ordinal: int
    release: str
    published: date
    archive_sha256: str
    flat_file_read: bool
    flat_file_sha256: str
    facts: Path | None
    facts_sha256: str
    entries: int
    pass_facts: tuple[tuple[str, int], ...]


def _optional_path(value: Any) -> Path | None:
    return Path(value) if value else None


def read_list(path: Path) -> tuple[int, list[FactsSource]]:
    """The mark and the entries of a declared list."""
    declared = json.loads(path.read_text(encoding="utf-8"))
    entries = [
        FactsSource(
            release=int(entry["release"]),
            role=str(entry["role"]),
            photo=Path(entry["photo"]),
            flat_file_pass=_optional_path(entry.get("flat_file_pass")),
            uniprot_archive=_optional_path(entry.get("uniprot_archive")),
        )
        for entry in declared["snapshots"]
    ]
    return int(declared["mark"]), entries


def refuse_a_mark(mark: int) -> None:
    if mark > MARK_RELEASE:
        raise ProteinFactsRefused(f"mark {mark} is after the platform's mark {MARK_RELEASE}")


def photo_manifest(source: FactsSource) -> dict[str, Any]:
    """The photo's manifest, refused unless complete, of this release and of a known kind."""
    path = source.photo / "photo.json"
    if not path.is_file():
        raise ProteinFactsRefused(f"{source.photo} holds no photo.json")
    photo: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    if photo.get("status") != "complete":
        raise ProteinFactsRefused(
            f"the photo of {source.release} is {photo.get('status')}, not complete"
        )
    if int(photo["cut_release"]) != source.release:
        raise ProteinFactsRefused(f"{source.photo} is the photo of {photo['cut_release']}")
    if photo.get("kind") not in MEMBER_KINDS:
        raise ProteinFactsRefused(f"the photo of {source.release} is of kind {photo.get('kind')}")
    return photo


def _photo_files(source: FactsSource, photo: dict[str, Any]) -> tuple[tuple[str, str], ...]:
    recorded = photo.get("outputs", {})
    found = []
    for name in PHOTO_FILES:
        digest = file_sha256(source.photo / name)
        if recorded.get(name) != digest:
            raise ProteinFactsRefused(f"{source.photo / name} does not hash as its photo records")
        found.append((name, digest))
    return tuple(found)


def _uniprot(source: FactsSource, photo: dict[str, Any], goa_date: date) -> dict[str, Any]:
    uniprot = dict(photo["sources"]["uniprot"])
    try:
        refuse_a_uniprot_release_at_or_after_the_ceiling(str(uniprot["release"]))
    except SourceGuardError as exc:
        raise ProteinFactsRefused(f"snapshot {source.release}: {exc}") from exc
    if date.fromisoformat(str(uniprot["published"])) > goa_date:
        raise ProteinFactsRefused(
            f"snapshot {source.release}: UniProt {uniprot['release']} was published on "
            f"{uniprot['published']}, after the GOA date {goa_date.isoformat()}"
        )
    return uniprot


def pass_record(source: FactsSource, uniprot: dict[str, Any]) -> dict[str, Any]:
    """The flat-file pass's record for the snapshot's paired archive, checked."""
    path = source.pass_folder / RECORD
    if not path.is_file():
        raise ProteinFactsRefused(
            f"snapshot {source.release}: {source.pass_folder} holds no flat-file pass record"
        )
    record: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    if record.get("archive_sha256") != uniprot.get("archive_sha256"):
        raise ProteinFactsRefused(
            f"snapshot {source.release}: the pass in {source.pass_folder} read the archive "
            f"{record.get('archive_sha256')}, the photo pairs {uniprot.get('archive_sha256')}"
        )
    if str(record.get("release")) != str(uniprot["release"]):
        raise ProteinFactsRefused(
            f"snapshot {source.release}: the pass read UniProt {record.get('release')}, "
            f"the photo pairs {uniprot['release']}"
        )
    if record.get("merge_identity") != FALLBACK and PROTEIN_FACTS not in record.get("outputs", {}):
        raise ProteinFactsRefused(
            f"snapshot {source.release}: the pass in {source.pass_folder} wrote no protein "
            "facts (a pass before them): run it again"
        )
    return record


def _facts_sha256(source: FactsSource, record: dict[str, Any], photo: dict[str, Any]) -> str:
    if record.get("merge_identity") == FALLBACK:
        return ""
    digest = file_sha256(source.pass_folder / PROTEIN_FACTS)
    for where, recorded in (
        ("its pass record", record["outputs"][PROTEIN_FACTS]),
        ("its photo", photo.get("outputs", {}).get(PROTEIN_FACTS, digest)),
    ):
        if recorded != digest:
            raise ProteinFactsRefused(
                f"snapshot {source.release}: {PROTEIN_FACTS} hashes to {digest}, "
                f"{where} records {recorded}"
            )
    return digest


def resolve(source: FactsSource, mark: int) -> FactsSnapshot:
    """One snapshot, its photo, its paired release and its pass read and checked."""
    if source.role not in STORE_ROLE:
        raise ProteinFactsRefused(
            f"snapshot {source.release} has role {source.role!r}, not one of {sorted(STORE_ROLE)}"
        )
    if source.release > mark:
        raise ProteinFactsRefused(f"snapshot {source.release} is after the mark {mark}")
    photo = photo_manifest(source)
    goa_date = date.fromisoformat(str(photo["cut_date"]))
    uniprot = _uniprot(source, photo, goa_date)
    record = pass_record(source, uniprot)
    facts = record.get("protein_facts", {})
    return FactsSnapshot(
        ordinal=-1,
        release=source.release,
        goa_date=goa_date,
        role=STORE_ROLE[source.role],
        member_kind=str(photo["kind"]),
        photo=source.photo,
        photo_manifest_sha256=file_sha256(source.photo / "photo.json"),
        photo_files=_photo_files(source, photo),
        gaf_date_generated=str(photo["sources"].get("goa", {}).get("date_generated", "")),
        uniprot_release=str(uniprot["release"]),
        uniprot_published=date.fromisoformat(str(uniprot["published"])),
        uniprot_archive_sha256=str(uniprot["archive_sha256"]),
        uniprot_ordinal=-1,
        pass_folder=source.pass_folder,
        pass_record_sha256=file_sha256(source.pass_folder / RECORD),
        flat_file_read=record.get("merge_identity") != FALLBACK,
        flat_file_sha256=str(record.get("flat_file_sha256", "")),
        facts_sha256=_facts_sha256(source, record, photo),
        pass_facts=tuple(sorted(facts.get("by_family", {}).items())),
        entries=int(record.get("entries") or 0),
    )


def _refuse_repeats(snapshots: Sequence[FactsSnapshot]) -> None:
    for name in ("release", "goa_date"):
        values = [getattr(snapshot, name) for snapshot in snapshots]
        repeated = sorted({str(v) for v in values if values.count(v) > 1})
        if repeated:
            raise ProteinFactsRefused(f"two snapshots share a {name}: {repeated}")


def _one_release(name: str, paired: list[FactsSnapshot]) -> tuple[Any, ...]:
    """What every snapshot paired with one release must agree on."""
    seen = {
        (s.uniprot_published, s.uniprot_archive_sha256, s.flat_file_read, s.facts_sha256)
        for s in paired
    }
    if len(seen) > 1:
        raise ProteinFactsRefused(
            f"UniProt {name} is recorded with two dates, archives or facts tables: "
            f"{sorted(str(item) for item in seen)}"
        )
    return next(iter(seen))


def uniprot_axis(snapshots: Sequence[FactsSnapshot]) -> list[UniProtRelease]:
    """The paired releases in publication order, each with its ordinal."""
    by_name: dict[str, list[FactsSnapshot]] = {}
    for snapshot in snapshots:
        by_name.setdefault(snapshot.uniprot_release, []).append(snapshot)
    ordered = sorted(
        by_name, key=lambda name: (by_name[name][0].uniprot_published, uniprot_release_key(name))
    )
    if len(ordered) > MAX_SNAPSHOTS:
        raise ProteinFactsRefused(f"{len(ordered)} releases; two presence words hold 128")
    releases = []
    for ordinal, name in enumerate(ordered):
        paired = by_name[name]
        published, archive, read, facts_sha256 = _one_release(name, paired)
        first = paired[0]
        releases.append(
            UniProtRelease(
                ordinal=ordinal,
                release=name,
                published=published,
                archive_sha256=archive,
                flat_file_read=read,
                flat_file_sha256=first.flat_file_sha256,
                facts=first.facts_path,
                facts_sha256=facts_sha256,
                entries=first.entries,
                pass_facts=first.pass_facts,
            )
        )
    return releases


def ordered(
    snapshots: Sequence[FactsSnapshot],
) -> tuple[list[FactsSnapshot], list[UniProtRelease]]:
    """The snapshots in GOA date order with both ordinals, and the UniProt axis."""
    if len(snapshots) > MAX_SNAPSHOTS:
        raise ProteinFactsRefused(f"{len(snapshots)} snapshots; two presence words hold 128")
    _refuse_repeats(snapshots)
    by_date = sorted(snapshots, key=lambda snapshot: snapshot.goa_date)
    if [s.release for s in by_date] != sorted(s.release for s in by_date):
        raise ProteinFactsRefused("the releases are not in the order of their GOA dates")
    releases = uniprot_axis(by_date)
    ordinal_of = {r.release: r.ordinal for r in releases}
    placed = [
        replace(snapshot, ordinal=ordinal, uniprot_ordinal=ordinal_of[snapshot.uniprot_release])
        for ordinal, snapshot in enumerate(by_date)
    ]
    axis = [s.uniprot_ordinal for s in placed]
    if axis != sorted(axis):
        raise ProteinFactsRefused(
            "the paired UniProt releases go back as the snapshots go forward: "
            f"{[(s.release, s.uniprot_release) for s in placed]}"
        )
    return placed, releases


def resolve_all(
    mark: int, sources: Sequence[FactsSource]
) -> tuple[list[FactsSnapshot], list[UniProtRelease]]:
    """Every snapshot of the list at or before ``mark``, read, checked and placed."""
    refuse_a_mark(mark)
    return ordered([resolve(source, mark) for source in sources])


__all__ = [
    "PHOTO_FILES",
    "FactsSnapshot",
    "FactsSource",
    "ProteinFactsRefused",
    "UniProtRelease",
    "ordered",
    "pass_record",
    "photo_manifest",
    "read_list",
    "refuse_a_mark",
    "resolve",
    "resolve_all",
    "uniprot_axis",
]
