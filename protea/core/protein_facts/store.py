"""The protein facts store: every fact of every paired release, built in one pass.

The store of a mark lives in ``protein-facts/<mark>/<manifest sha256>/`` (addendum 5.3)
and holds four content files and its manifest:

``protein_facts.parquet``
    One row per distinct Swiss-Prot fact, ``(accession, family, value)``, the accession the
    entry's primary accession at the release, with its presence on the UniProt axis: bit
    ``i`` of ``presence_low | presence_high << 64`` set when the release of ordinal ``i``
    holds the fact. Sorted by accession, family and value.
``facts_seen_through_gaf.parquet``
    The facts of the members outside Swiss-Prot, seen through their own GAF rows
    (:mod:`protea.core.protein_facts.seen_through_gaf`), the same columns with their
    presence on the snapshot axis.
``uniprot_releases.parquet``
    One row per paired release: its ordinal, name, publication date, the sha256 of its
    archive, of its flat file and of its facts table, and its entries and facts.
``snapshots.parquet``
    One row per snapshot: its ordinal, release, GOA date, role, member kind, photo
    manifest, the ordinal of its paired release, its gap in days, the GAF's own generation
    date and whether the pairing is same-day, and its members: in Swiss-Prot, outside,
    seen through the GAF and masked.
``manifest.json``
    The families, the sources with their sha256s, a record per release and per snapshot,
    the refusals, the builder files (invariant 28) and the sha256 of every content file.

**Reproduced (invariant 43).** The facts the store holds at each release, counted per
family, must equal the facts its flat-file pass counted while it parsed; a release that
does not is a refusal. So is a Swiss-Prot member of a snapshot's photo that the paired
flat file holds no entry for.

A store is never held whole: the facts are spilled by accession range and each range is
reduced alone (:mod:`protea.core.knowledge_presence.spill`).

``pyarrow`` and the standard library.
"""

from __future__ import annotations

import shutil
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.knowledge_presence import spill
from protea.core.knowledge_presence.manifest import build_id, builder_files, content_sha256s
from protea.core.knowledge_presence.manifest import write_manifest as write_store_manifest
from protea.core.knowledge_presence.reduce import presence_words
from protea.core.protein_facts.families import FAMILIES, family_name
from protea.core.protein_facts.files import (
    BUILDER_ENTRY_POINT,
    BUILDER_JOB,
    CONTENT_FILES,
    FACTS,
    FACTS_SCHEMA,
    FORMAT,
    RELEASES,
    SEEN,
    SNAPSHOTS,
    releases_table,
    snapshots_table,
)
from protea.core.protein_facts.seen_through_gaf import (
    candidate_rows,
    iter_seen_facts,
    membership,
)
from protea.core.protein_facts.sources import FactsSnapshot, UniProtRelease

#: Rows read at once from a release's facts table.
ROWS_PER_BATCH: Final[int] = 2_000_000
_KEY: Final[list[str]] = ["accession", "family", "value"]
_SPILL_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("accession", pa.string()),
        ("family", pa.uint8()),
        ("value", pa.string()),
        ("ordinal", pa.uint8()),
    ]
)


@dataclass(frozen=True)
class BuildRequest:
    """One store to build: the mark, its snapshots and releases, and where to work."""

    mark: int
    snapshots: tuple[FactsSnapshot, ...]
    releases: tuple[UniProtRelease, ...]
    out_root: Path
    work: Path
    revision: str
    code_dir: Path
    job_id: str = ""
    rows_per_partition: int = spill.ROWS_PER_PARTITION


@dataclass
class Tally:
    """What the reduction counted: facts per (ordinal, family) on each axis, members seen."""

    facts: Counter[tuple[int, int]] = field(default_factory=Counter)
    seen: Counter[tuple[int, int]] = field(default_factory=Counter)
    seen_members: Counter[int] = field(default_factory=Counter)
    stored: Counter[str] = field(default_factory=Counter)


@dataclass(frozen=True)
class MemberCounts:
    """A snapshot's members, in and outside Swiss-Prot, and the Swiss-Prot ones without facts.

    ``with_from_unread`` holds, per database, the with/from entries of the rows of the
    members outside Swiss-Prot that name no fact.
    """

    members: int
    swiss_prot: int
    outside: int
    swiss_prot_without_facts: int
    with_from_unread: tuple[tuple[str, int], ...] = ()


def _batches(path: Path, columns: list[str]) -> Iterable[pa.Table]:
    for batch in pq.ParquetFile(path).iter_batches(batch_size=ROWS_PER_BATCH, columns=columns):
        yield pa.Table.from_batches([batch])


def _counted(table: pa.Table) -> pa.Table:
    counted = table.group_by("accession").aggregate([("accession", "count")])
    return pa.table(
        {"accession": counted.column("accession"), "rows": counted.column("accession_count")}
    )


def _summed(running: pa.Table, tables: Iterable[pa.Table]) -> pa.Table:
    """The running rows per accession with the rows of ``tables`` added."""
    parts = [running, *(_counted(table) for table in tables)]
    summed = pa.concat_tables(parts).group_by("accession").aggregate([("rows", "sum")])
    return pa.table({"accession": summed.column("accession"), "rows": summed.column("rows_sum")})


def weights(request: BuildRequest) -> pa.Table:
    """Rows per accession over every release's facts and every snapshot's candidate rows.

    The partitions are cut from both sides: the Swiss-Prot facts, and the photo rows of the
    members outside Swiss-Prot, whose accessions (TrEMBL's ``A0A...`` among them) would
    otherwise crowd into the few ranges the Swiss-Prot accessions leave them. The counts
    are summed after each release and each snapshot, so what is held is bounded by the
    distinct accessions, not by the releases times the snapshots.
    """
    running = pa.table({"accession": pa.array([], pa.string()), "rows": pa.array([], pa.int64())})
    for release in request.releases:
        if release.facts is not None:
            running = _summed(running, _batches(release.facts, ["accession"]))
    for snapshot in request.snapshots:
        outside = membership(snapshot.photo / "members.parquet").outside
        running = _summed(running, candidate_rows(snapshot.photo / "rows.parquet", outside))
    return running


def _with_ordinal(table: pa.Table, ordinal: int) -> pa.Table:
    return table.append_column("ordinal", pa.array([ordinal] * table.num_rows, pa.uint8()))


def _spill(target: spill.Spill, table: pa.Table, ordinal: int, bounds: list[str]) -> None:
    target.append(_with_ordinal(table, ordinal), spill.partition_of(table["accession"], bounds))


def spill_release_facts(
    releases: Sequence[UniProtRelease], bounds: list[str], target: spill.Spill
) -> None:
    """Every release's facts, each row with the release's ordinal, to its partition."""
    for release in releases:
        if release.facts is not None:
            for table in _batches(release.facts, _KEY):
                _spill(target, table, release.ordinal, bounds)


def _entries_of(release: UniProtRelease) -> pa.Array:
    if release.facts is None:
        return pa.array([], pa.string())
    table = pq.read_table(release.facts, columns=["accession"])
    return pc.unique(table.column("accession"))


def spill_seen_facts(
    request: BuildRequest, bounds: list[str], target: spill.Spill
) -> dict[int, MemberCounts]:
    """Every snapshot's facts seen through its GAF rows, and its member counts."""
    counts: dict[int, MemberCounts] = {}
    entries: dict[int, pa.Array] = {}
    for snapshot in request.snapshots:
        members = membership(snapshot.photo / "members.parquet")
        release = request.releases[snapshot.uniprot_ordinal]
        if release.ordinal not in entries:
            entries = {release.ordinal: _entries_of(release)}
        missing = 0
        if release.flat_file_read:
            listed = pc.is_in(members.swiss_prot, value_set=entries[release.ordinal])
            missing = len(members.swiss_prot) - pc.sum(listed).as_py() if len(listed) else 0
        unread: Counter[str] = Counter()
        for table in iter_seen_facts(snapshot.photo / "rows.parquet", members.outside, unread):
            _spill(target, table, snapshot.ordinal, bounds)
        counts[snapshot.ordinal] = MemberCounts(
            members=members.members,
            swiss_prot=len(members.swiss_prot),
            outside=len(members.outside),
            swiss_prot_without_facts=int(missing or 0),
            with_from_unread=tuple(sorted(unread.items())),
        )
    return counts


def reduce_partition(spilled: pa.Table) -> tuple[pa.Table, pa.Table, pa.Table]:
    """One partition's facts with their presence words, and its counts per ordinal.

    Returns the facts table, the facts per ``(ordinal, family)`` and the distinct
    accessions per ordinal. A fact spilled twice at one ordinal is counted once.
    """
    distinct = spilled.group_by([*_KEY, "ordinal"]).aggregate([])
    low, high = presence_words(distinct.column("ordinal"))
    keyed = distinct.select(_KEY).append_column("low", low).append_column("high", high)
    summed = keyed.group_by(_KEY).aggregate([("low", "sum"), ("high", "sum")])
    facts = pa.table(
        {
            "accession": summed.column("accession"),
            "family": summed.column("family"),
            "value": summed.column("value"),
            "presence_low": summed.column("low_sum"),
            "presence_high": summed.column("high_sum"),
        }
    )
    facts = facts.sort_by([(name, "ascending") for name in _KEY]).cast(FACTS_SCHEMA)
    per_family = distinct.group_by(["ordinal", "family"]).aggregate([("accession", "count")])
    accessions = distinct.select(["ordinal", "accession"]).group_by(["ordinal", "accession"])
    per_ordinal = accessions.aggregate([]).group_by("ordinal").aggregate([("accession", "count")])
    return facts, per_family, per_ordinal


def _add(counter: Counter[tuple[int, int]], table: pa.Table) -> None:
    for row in table.to_pylist():
        counter[(int(row["ordinal"]), int(row["family"]))] += int(row["accession_count"])


def reduce_all(facts: spill.Spill, seen: spill.Spill, partitions: int, staging: Path) -> Tally:
    """Reduce every partition in order into the two facts files of ``staging``."""
    tally = Tally()
    writers = {
        FACTS: spill.RowGroups(staging / FACTS, FACTS_SCHEMA),
        SEEN: spill.RowGroups(staging / SEEN, FACTS_SCHEMA),
    }
    for partition in range(partitions):
        for name, source in ((FACTS, facts), (SEEN, seen)):
            spilled = source.read(partition)
            if spilled.num_rows == 0:
                continue
            reduced, per_family, per_ordinal = reduce_partition(spilled)
            writers[name].write(reduced)
            tally.stored[name] += reduced.num_rows
            _add(tally.facts if name == FACTS else tally.seen, per_family)
            if name == SEEN:
                for row in per_ordinal.to_pylist():
                    tally.seen_members[int(row["ordinal"])] += int(row["accession_count"])
    for writer in writers.values():
        writer.close()
    return tally


def _by_family(counter: Counter[tuple[int, int]], ordinal: int) -> dict[str, int]:
    return {
        family_name(code): counter[(ordinal, code)]
        for code in sorted(FAMILIES)
        if counter[(ordinal, code)]
    }


def release_records(request: BuildRequest, tally: Tally) -> list[dict[str, Any]]:
    """Per release: what its pass counted, what the store holds, and whether they agree.

    A release names none of its snapshots: a later snapshot paired with it would change the
    record of an earlier mark (the snapshots' records name their release instead).
    """
    records = []
    for release in request.releases:
        stored = _by_family(tally.facts, release.ordinal)
        parsed = dict(release.pass_facts)
        records.append(
            {
                "ordinal": release.ordinal,
                "release": release.release,
                "published": release.published.isoformat(),
                "flat_file_read": release.flat_file_read,
                "entries": release.entries,
                "facts_by_family_parsed": parsed,
                "facts_by_family_stored": stored,
                "reproduced": stored == parsed,
            }
        )
    return records


def snapshot_records(
    request: BuildRequest, tally: Tally, members: dict[int, MemberCounts]
) -> list[dict[str, Any]]:
    """Per snapshot: its pairing, its members and the facts seen through its GAF."""
    records = []
    for snapshot in request.snapshots:
        counts = members[snapshot.ordinal]
        seen = tally.seen_members[snapshot.ordinal]
        masked = counts.outside - seen + (0 if snapshot.flat_file_read else counts.swiss_prot)
        records.append(
            {
                "ordinal": snapshot.ordinal,
                "release": snapshot.release,
                "uniprot_release": snapshot.uniprot_release,
                "uniprot_ordinal": snapshot.uniprot_ordinal,
                "uniprot_gap_days": snapshot.uniprot_gap_days,
                "same_day_pairing": snapshot.same_day_pairing,
                "gaf_date_generated": snapshot.gaf_date_generated,
                "members": counts.members,
                "swiss_prot_members": counts.swiss_prot,
                "swiss_prot_members_without_facts": counts.swiss_prot_without_facts,
                "outside_swiss_prot": counts.outside,
                "seen_through_gaf": seen,
                "masked": masked,
                "mask_rate": round(masked / counts.members, 6) if counts.members else 0.0,
                "seen_facts_by_family": _by_family(tally.seen, snapshot.ordinal),
                "with_from_unread": dict(counts.with_from_unread),
            }
        )
    return records


def _sources(request: BuildRequest) -> list[dict[str, Any]]:
    return [
        {
            "release": s.release,
            "photo_manifest_sha256": s.photo_manifest_sha256,
            "photo_files": dict(s.photo_files),
            "uniprot_release": s.uniprot_release,
            "uniprot_archive_sha256": s.uniprot_archive_sha256,
            "flat_file_sha256": s.flat_file_sha256,
            "pass_record_sha256": s.pass_record_sha256,
            "facts_sha256": s.facts_sha256,
        }
        for s in request.snapshots
    ]


def manifest_of(
    request: BuildRequest, tally: Tally, members: dict[int, MemberCounts]
) -> dict[str, Any]:
    """The store's manifest, its status and refusals included."""
    releases = release_records(request, tally)
    snapshots = snapshot_records(request, tally, members)
    sources = _sources(request)
    parameters = {"mark": request.mark, "format": FORMAT}
    refusals = {
        "releases_not_reproduced": [r["release"] for r in releases if not r["reproduced"]],
        "swiss_prot_members_without_facts": [
            s["release"] for s in snapshots if s["swiss_prot_members_without_facts"]
        ],
    }
    refused = any(bool(value) for value in refusals.values())
    return {
        "store": "protein-facts",
        "format": FORMAT,
        "mark": request.mark,
        "status": "refused" if refused else "complete",
        "refusals": refusals,
        "build_id": build_id(sources, parameters, request.revision),
        "revision": request.revision,
        "job_id": request.job_id,
        "builder_files": builder_files(
            request.code_dir, entry_point=BUILDER_ENTRY_POINT, job=BUILDER_JOB
        ),
        "families": {str(code): name for code, name in FAMILIES.items()},
        "sources": sources,
        "uniprot_releases": releases,
        "snapshots": snapshots,
        "rows": dict(sorted(tally.stored.items())),
        "files": content_sha256s(request.out_root, CONTENT_FILES),
    }


def _write_content(request: BuildRequest, staging: Path) -> tuple[Tally, dict[int, MemberCounts]]:
    bounds = spill.partition_bounds(weights(request), request.rows_per_partition)
    partitions = len(bounds) + 1
    spill.hold_open_files(2 * partitions)
    work = request.work / "protein-facts-spill"
    facts = spill.Spill(work, "facts", _SPILL_SCHEMA, partitions)
    seen = spill.Spill(work, "seen", _SPILL_SCHEMA, partitions)
    try:
        spill_release_facts(request.releases, bounds, facts)
        members = spill_seen_facts(request, bounds, seen)
        facts.close()
        seen.close()
        tally = reduce_all(facts, seen, partitions, staging)
    finally:
        facts.remove()
        seen.remove()
    pq.write_table(releases_table(request.releases), staging / RELEASES)
    records = snapshot_records(request, tally, members)
    pq.write_table(snapshots_table(request.snapshots, records), staging / SNAPSHOTS)
    return tally, members


def build_store(request: BuildRequest) -> tuple[Path, dict[str, Any]]:
    """Build one store; returns its folder (``<out_root>/<manifest sha256>``) and manifest."""
    staging = request.out_root / f".building-{request.job_id or 'local'}-{request.mark}"
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(parents=True)
    tally, members = _write_content(request, staging)
    staged = BuildRequest(**{**request.__dict__, "out_root": staging})
    manifest = manifest_of(staged, tally, members)
    sha256 = write_store_manifest(staging, manifest)
    folder = request.out_root / sha256
    if folder.exists():
        shutil.rmtree(staging)
    else:
        staging.rename(folder)
    return folder, manifest


__all__ = [
    "BuildRequest",
    "MemberCounts",
    "Tally",
    "build_store",
    "manifest_of",
    "reduce_partition",
    "release_records",
    "snapshot_records",
    "spill_release_facts",
    "spill_seen_facts",
    "weights",
]
