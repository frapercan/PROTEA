"""Build a knowledge presence store from the photos of its snapshots (design step 8).

Four passes over a declared snapshot list (:mod:`.snapshots`), none of which opens a
database connection, so the build runs where the photos are (a cluster job,
``deploy/cluster/knowledge_presence.sh``):

``survey``
    Every photo's files checked against its manifest; per snapshot the rows each raw
    assigner holds (the alias table and the continuity report, :mod:`.assigners`) and the
    rows each accession holds (the partition ranges, :mod:`.spill`).
``spill``
    Every photo row reduced to its key (:mod:`.keys`) and appended to its accession's
    partition; every member, with its Swiss-Prot status, sequence md5 and protein existence,
    and every secondary accession likewise.
``reduce``
    Each partition alone (:mod:`.reduce`): keys with their presence words, support,
    reference fan-out, counts and member runs, appended in partition order to files that
    are therefore sorted.
``manifest``
    Per snapshot counts, the naming report under the snapshot's own ontology, the alias
    table, the continuity and discontinuity reports, the lattice bands and the eligible
    training snapshots per instance, the check that every photo is reproduced
    (invariant 1), the sources with their sha256 and the builder files'; the folder is
    named after the manifest's sha256 (:mod:`.manifest`).

The annotation date is never read (invariant 3), no snapshot after the mark is read
(invariant 5), and the evidence group is a signal: every code is kept (invariant 2).

A declared list that asks for format 2 (``"format": 2``, its any-row list named in
``presence_list`` and each snapshot's companion folder in ``companion``) builds the same
keys and adds the side tables (:mod:`.build_sides`): every companion is verified before a
row is read (:mod:`.companions`), the spill carries each row's side values, every partition
writes its side tables beside its keys, and the manifest records format 2, each companion's
sha256 among the sources, the side records per snapshot, the relation seam report, the
``IEA`` references kept where their kind and with/from do not determine them, and the side
refusals (invariants 36, 40 and 41). A list that names no format builds format 1, the
store of before, byte for byte.

Run ``python -m protea.core.knowledge_presence.build --help``. Exit status: 0 a complete
store (and, when asked, instance views equal to their builds), 2 refused inputs, 3 a store
whose manifest says refused, 4 an instance view that differs from its build.
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from protea.core.cut_photo.channels import CHANNELS
from protea.core.cut_photo.secondaries import PROTEIN_EXISTENCE_COLUMNS, SECONDARIES_COLUMNS
from protea.core.knowledge_presence import assigners, lattice, naming, spill
from protea.core.knowledge_presence.build_sides import HashedCounts, SideWriter, side_checks
from protea.core.knowledge_presence.companions import Companion, verified_companion
from protea.core.knowledge_presence.history_links import (
    AxisPlace,
    HistoryStores,
    axis_counts,
    history_stores_of,
    snapshot_places,
    write_snapshot_files,
)
from protea.core.knowledge_presence.keys import (
    CODES,
    ELECTRONIC_KINDS,
    ROW_COLUMNS,
    KeyRefused,
    go_id_text,
    key_table,
)
from protea.core.knowledge_presence.manifest import (
    build_id,
    builder_files,
    content_files_of,
    content_sha256s,
    file_sha256,
    write_manifest,
)
from protea.core.knowledge_presence.ontology_files import OboRefused, read_end_ontology
from protea.core.knowledge_presence.reduce import (
    FANOUT_SCHEMA,
    KEY_SPILL_SCHEMA,
    KEYS_SCHEMA,
    MEMBER_SPILL_SCHEMA,
    MEMBERS_SCHEMA,
    SECONDARY_SPILL_SCHEMA,
    SUPPORT_SCHEMA,
    member_rows,
    reduce_keys,
    runs,
)
from protea.core.knowledge_presence.side_tables import KEY_SPILL_SCHEMA_SIDES
from protea.core.knowledge_presence.snapshots import (
    Snapshot,
    StoreRefused,
    read_list_header,
    read_snapshot_list,
    resolve_all,
)

#: Rows read from a photo at a time.
BATCH_ROWS = 2_000_000
#: The photo files the store reads, each checked against the photo's manifest first.
PHOTO_FILES = ("rows.parquet", "members.parquet", "sequences.parquet")
#: How many of the largest channel ratios the discontinuity report names for review.
DISCONTINUITIES_SHOWN = 10
#: Fan-out partials held before they are summed.
_FANOUT_HELD_ROWS = 5_000_000


@dataclass(frozen=True)
class BuildRequest:
    """One store to build: the mark, its snapshots (resolved and ordered) and where to work."""

    mark: int
    snapshots: tuple[Snapshot, ...]
    out_root: Path
    work: Path
    revision: str
    code_dir: Path
    job_id: str = ""
    rows_per_partition: int = spill.ROWS_PER_PARTITION
    #: 1 the keys alone; 2 the keys and their side tables, read from each snapshot's
    #: companion and from the any-row files of the declared list ``presence_list``.
    format: int = 1
    presence_list: str = ""
    #: The ontology history and protein facts stores a list of format 2 links its
    #: snapshots to (:mod:`.history_links`), when it names them.
    history: HistoryStores | None = None


@dataclass
class Survey:
    """What the survey pass read: rows per raw assigner and per accession, photo files."""

    assigner_rows: list[dict[str, int]] = field(default_factory=list)
    weights: pa.Table | None = None
    photo_files: list[dict[str, str]] = field(default_factory=list)


def photo_files(snapshot: Snapshot) -> dict[str, str]:
    """The sha256 of each photo file the store reads, refused unless the photo records it."""
    outputs = json.loads((snapshot.photo / "photo.json").read_text(encoding="utf-8"))["outputs"]
    found = {}
    for name in PHOTO_FILES:
        digest = file_sha256(snapshot.photo / name)
        if outputs.get(name) != digest:
            raise StoreRefused(
                f"{snapshot.photo / name} hashes to {digest}, its photo records {outputs.get(name)}"
            )
        found[name] = digest
    return found


def _sum_by_accession(tables: list[pa.Table]) -> pa.Table:
    grouped = pa.concat_tables(tables).group_by("accession").aggregate([("rows", "sum")])
    return grouped.rename_columns(["accession", "rows"])


def survey(snapshots: Sequence[Snapshot]) -> Survey:
    """The survey pass (the module docstring)."""
    found = Survey()
    weights: list[pa.Table] = []
    for snapshot in snapshots:
        found.photo_files.append(photo_files(snapshot))
        names: Counter[str] = Counter()
        partial: list[pa.Table] = []
        rows = pq.ParquetFile(snapshot.photo / "rows.parquet")
        for batch in rows.iter_batches(BATCH_ROWS, columns=["accession", "assigned_by"]):
            for item in pc.value_counts(batch.column("assigned_by")).to_pylist():
                names[str(item["values"])] += int(item["counts"])
            counted = pa.table({"accession": batch.column("accession")}).group_by("accession")
            partial.append(
                counted.aggregate([("accession", "count")]).rename_columns(["accession", "rows"])
            )
        found.assigner_rows.append(dict(sorted(names.items())))
        if partial:
            weights.append(_sum_by_accession(partial))
            weights = [_sum_by_accession(weights)]
    found.weights = (
        weights[0]
        if weights
        else pa.table({"accession": pa.array([], pa.string()), "rows": pa.array([], pa.int64())})
    )
    return found


def _ordinal_column(snapshot: Snapshot, rows: int) -> pa.Array:
    return pa.array([snapshot.ordinal] * rows, pa.uint8())


def spill_keys(
    snapshots: Sequence[Snapshot], canonical: dict[str, str], bounds: list[str], out: spill.Spill
) -> None:
    """Every photo row as its key, in its accession's partition."""
    for snapshot in snapshots:
        rows = pq.ParquetFile(snapshot.photo / "rows.parquet")
        for batch in rows.iter_batches(BATCH_ROWS, columns=list(ROW_COLUMNS)):
            keys = key_table(batch, canonical)
            keys = keys.append_column("snapshot", _ordinal_column(snapshot, keys.num_rows))
            out.append(keys, spill.partition_of(keys.column("accession"), bounds))


def _tsv(path: Path, columns: dict[str, pa.DataType]) -> pa.Table:
    """A tab-separated file with a header naming at least ``columns``."""
    return pacsv.read_csv(
        path,
        parse_options=pacsv.ParseOptions(delimiter="\t"),
        convert_options=pacsv.ConvertOptions(
            column_types=columns, include_columns=list(columns), strings_can_be_null=False
        ),
    )


def _members_of(snapshot: Snapshot) -> pa.Table:
    """One row per member of the snapshot's photo, as the member spill holds it."""
    members = pq.read_table(
        snapshot.photo / "members.parquet",
        columns=["accession", "superset", "truth", "curated", "neighbour", "md5"],
    )
    swissprot = pq.read_table(snapshot.photo / "sequences.parquet", columns=["accession"])
    if snapshot.protein_existence is None:
        members = members.append_column("protein_existence", pa.nulls(members.num_rows, pa.int8()))
    else:
        accession_column, level_column = PROTEIN_EXISTENCE_COLUMNS
        levels = _tsv(
            snapshot.protein_existence, {accession_column: pa.string(), level_column: pa.int8()}
        ).rename_columns(["accession", "protein_existence"])
        members = members.join(levels, "accession", join_type="left outer")
    members = members.sort_by("accession")
    accession = members.column("accession")
    return pa.table(
        {
            "accession": accession,
            "snapshot": _ordinal_column(snapshot, members.num_rows),
            "superset": members.column("superset"),
            "truth": members.column("truth"),
            "curated": members.column("curated"),
            "neighbour": members.column("neighbour"),
            "in_swissprot": pc.is_in(accession, value_set=swissprot.column("accession")),
            "sequence_md5": members.column("md5"),
            "protein_existence": members.column("protein_existence"),
        },
        schema=MEMBER_SPILL_SCHEMA,
    )


def spill_members(
    snapshots: Sequence[Snapshot], bounds: list[str], members: spill.Spill, secondaries: spill.Spill
) -> None:
    """Every member and every secondary accession, in its accession's partition."""
    for snapshot in snapshots:
        table = _members_of(snapshot)
        members.append(table, spill.partition_of(table.column("accession"), bounds))
        if snapshot.secondaries is None:
            continue
        pairs = _tsv(snapshot.secondaries, dict.fromkeys(SECONDARIES_COLUMNS, pa.string()))
        pairs = pairs.rename_columns(["secondary", "primary"])
        pairs = pairs.append_column("snapshot", _ordinal_column(snapshot, pairs.num_rows))
        secondaries.append(pairs, spill.partition_of(pairs.column("secondary"), bounds))


@dataclass
class Totals:
    """What every partition adds to the manifest."""

    counts: list[pa.Table] = field(default_factory=list)
    go_ids: pa.Table | None = None
    fanout: list[pa.Table] = field(default_factory=list)
    fanout_rows: int = 0
    fanout_summed_rows: int = 0
    keys_with_two_channels: int = 0

    def add_go_ids(self, table: pa.Table) -> None:
        both = table if self.go_ids is None else pa.concat_tables([self.go_ids, table])
        summed = both.group_by(["snapshot", "go_id"]).aggregate([("keys", "sum")])
        self.go_ids = summed.rename_columns(["snapshot", "go_id", "keys"])

    def add_fanout(self, table: pa.Table) -> None:
        """One partition's fan-out. The partials are summed once they hold twice what the
        last sum left (and at least ``_FANOUT_HELD_ROWS``), so each row is summed a few
        times, not once per partition."""
        self.fanout.append(table)
        self.fanout_rows += table.num_rows
        if self.fanout_rows > max(_FANOUT_HELD_ROWS, 2 * self.fanout_summed_rows):
            self.fanout = [self._fanout_sum()]
            self.fanout_rows = self.fanout_summed_rows = self.fanout[0].num_rows

    def _fanout_sum(self) -> pa.Table:
        keys = ["snapshot", "reference", "code"]
        summed = (
            pa.concat_tables(self.fanout)
            .group_by(keys)
            .aggregate([("rows", "sum"), ("proteins", "sum")])
        )
        return summed.rename_columns([*keys, "rows", "proteins"])

    def summed_fanout(self) -> pa.Table:
        """The fan-out of every partition, summed and sorted."""
        if not self.fanout:
            return FANOUT_SCHEMA.empty_table()
        keys = ["snapshot", "reference", "code"]
        return self._fanout_sum().sort_by([(n, "ascending") for n in keys]).cast(FANOUT_SCHEMA)


@dataclass(frozen=True)
class Spills:
    keys: spill.Spill
    members: spill.Spill
    secondaries: spill.Spill


def reduce_partitions(spills: Spills, folder: Path, sides: SideWriter | None = None) -> Totals:
    """Each partition reduced, its keys, support and runs appended to the store's files, and
    its side tables to theirs when ``sides`` writes them (format 2)."""
    totals = Totals()
    keys = spill.RowGroups(folder / "keys.parquet", KEYS_SCHEMA)
    support = spill.RowGroups(folder / "support.parquet", SUPPORT_SCHEMA)
    members = spill.RowGroups(folder / "members.parquet", MEMBERS_SCHEMA)
    for partition in range(len(spills.keys.paths)):
        key_spill = spills.keys.read(partition)
        reduced = reduce_keys(key_spill)
        keys.write(reduced.keys)
        support.write(reduced.support)
        totals.counts.append(reduced.counts)
        totals.add_go_ids(reduced.go_ids)
        totals.add_fanout(reduced.fanout)
        totals.keys_with_two_channels += reduced.keys_with_two_channels
        member_spill = spills.members.read(partition)
        rows = member_rows(member_spill, reduced.taxa, spills.secondaries.read(partition))
        members.write(runs(rows))
        if sides is not None:
            sides.partition(partition, key_spill, reduced.keys, member_spill)
    for writer in (keys, support, members):
        writer.close()
    return totals


def _named_counts(table: pa.Table, names: Sequence[str], column: str, value: str) -> dict[str, int]:
    summed: Counter[str] = Counter()
    for item in table.select([column, value]).to_pylist():
        summed[names[int(item[column])]] += int(item[value])
    return dict(sorted(summed.items()))


def photo_rows_by_channel(snapshot: Snapshot) -> dict[str, int] | None:
    """The rows per channel the photo's own rows pass counted (``counts.rows`` of
    ``photo.json``), or None when the photo records no such count."""
    photo = json.loads((snapshot.photo / "photo.json").read_text(encoding="utf-8"))
    counted = photo.get("counts", {}).get("rows")
    if not isinstance(counted, dict) or "member_rows" not in counted:
        return None
    return {channel: int(counted.get(f"member_rows_{channel}", 0)) for channel in CHANNELS}


def snapshot_records(
    request: BuildRequest, totals: Totals, reproduced: dict[int, bool]
) -> list[dict[str, Any]]:
    """Per snapshot: rows, keys, the collapse, keys by code and channel, naming, merges,
    and whether the reduction's rows by channel equal the photo's own count of them."""
    counts = pa.concat_tables(totals.counts) if totals.counts else None
    records = []
    for snapshot in request.snapshots:
        mine = (
            counts.filter(pc.equal(counts.column("snapshot"), snapshot.ordinal))
            if counts is not None
            else None
        )
        rows = int(pc.sum(mine.column("rows")).as_py() or 0) if mine is not None else 0
        keys = int(pc.sum(mine.column("keys")).as_py() or 0) if mine is not None else 0
        rows_by_channel = (
            _named_counts(mine, CHANNELS, "channel", "rows") if mine is not None else {}
        )
        photo_rows = photo_rows_by_channel(snapshot)
        records.append(
            {
                "release": snapshot.release,
                "member_kind": snapshot.member_kind,
                "rows": rows,
                "keys": keys,
                "collapse": rows - keys,
                "keys_by_code": _named_counts(mine, CODES, "code", "keys")
                if mine is not None
                else {},
                "keys_by_channel": _named_counts(mine, CHANNELS, "channel", "keys")
                if mine is not None
                else {},
                "rows_by_channel": rows_by_channel,
                "photo_rows_by_channel": photo_rows,
                "rows_match_photo": photo_rows is not None
                and all(rows_by_channel.get(c, 0) == photo_rows[c] for c in CHANNELS),
                "naming": _naming(snapshot, totals),
                "merges": "known" if snapshot.merges_known else "unknown",
                "reproduced": reproduced.get(snapshot.ordinal, False),
            }
        )
    return records


def _naming(snapshot: Snapshot, totals: Totals) -> dict[str, Any]:
    """The naming report of one snapshot under its own ontology."""
    if totals.go_ids is None:
        return naming.naming_report(read_end_ontology(snapshot.obo), {})
    mine = totals.go_ids.filter(pc.equal(totals.go_ids.column("snapshot"), snapshot.ordinal))
    keys_by_id = {
        go_id_text(item["go_id"]): int(item["keys"])
        for item in mine.select(["go_id", "keys"]).to_pylist()
    }
    return naming.naming_report(read_end_ontology(snapshot.obo), keys_by_id)


def reproduced_snapshots(
    keys_path: Path, totals: Totals, snapshots: Sequence[Snapshot]
) -> dict[int, bool]:
    """Invariant 1 inside the build: keys with bit s set, by code, equal the photo's distinct keys.

    Read back from the written ``keys.parquet``, against the distinct (key, snapshot)
    counts the reduction took from the photos' rows. Both sides come from the same spill,
    so the independent half of the check is :func:`photo_rows_by_channel`: the rows the
    reduction counted per channel must equal the count the photo's own rows pass recorded
    (``rows_match_photo``, refused as ``photo_row_counts_differ``).
    """
    decoded: Counter[tuple[int, int]] = Counter()
    for batch in pq.ParquetFile(keys_path).iter_batches(
        BATCH_ROWS, columns=["code", "presence_low", "presence_high"]
    ):
        for snapshot in snapshots:
            word = "presence_low" if snapshot.ordinal < 64 else "presence_high"
            bit = pa.scalar(1 << (snapshot.ordinal % 64), pa.uint64())
            held = pc.not_equal(pc.bit_wise_and(batch.column(word), bit), pa.scalar(0, pa.uint64()))
            for item in pc.value_counts(pc.filter(batch.column("code"), held)).to_pylist():
                decoded[(snapshot.ordinal, int(item["values"]))] += int(item["counts"])
    expected: Counter[tuple[int, int]] = Counter()
    for table in totals.counts:
        for item in table.select(["snapshot", "code", "keys"]).to_pylist():
            expected[(int(item["snapshot"]), int(item["code"]))] += int(item["keys"])
    return {
        s.ordinal: all(
            decoded[(s.ordinal, c)] == expected[(s.ordinal, c)] for c in range(len(CODES))
        )
        for s in snapshots
    }


def content_sizes(folder: Path, form: int = 1) -> dict[str, dict[str, int]]:
    """Each content file's bytes and rows: the sizes decision 18 asks the lattice build to
    measure (per-key support and per-reference fan-out are kept on that condition)."""
    return {
        name: {
            "bytes": (folder / name).stat().st_size,
            "rows": int(pq.ParquetFile(folder / name).metadata.num_rows),
        }
        for name in content_files_of(form)
    }


def _ratio_strength(item: dict[str, Any]) -> float:
    """How far a ratio is from one, either way; a channel that appears or vanishes is infinite."""
    ratio = item["ratio"]
    if ratio is None or ratio == 0:
        return float("inf") if (item["rows_from"] or item["rows_to"]) else 0.0
    return float(max(ratio, 1 / ratio))


def discontinuity_report(records: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """Invariant 26: the ratio of rows by channel for every consecutive pair, the largest named.

    A full photo holds the rows of its neighbours, a truth-only photo does not, so a pair
    that crosses member kinds moves its electronic channels by the kind alone. Every pair
    records both member kinds; only pairs of one kind are ranked, and the pairs that cross
    kinds are listed apart (``cross_kind``). 140 to 141 is named for review whenever both
    are in the store (release 141 is half the size of 140).
    """
    pairs = []
    for before, after in zip(records, records[1:], strict=False):
        kinds = [before.get("member_kind", ""), after.get("member_kind", "")]
        for channel in CHANNELS:
            was = before["rows_by_channel"].get(channel, 0)
            now = after["rows_by_channel"].get(channel, 0)
            pairs.append(
                {
                    "from": before["release"],
                    "to": after["release"],
                    "member_kinds": kinds,
                    "same_kind": kinds[0] == kinds[1],
                    "channel": channel,
                    "rows_from": was,
                    "rows_to": now,
                    "ratio": (now / was) if was else None,
                }
            )
    largest = sorted(
        (p for p in pairs if p["same_kind"]),
        key=lambda item: (-_ratio_strength(item), item["from"], item["channel"]),
    )
    cross = sorted({(p["from"], p["to"]) for p in pairs if not p["same_kind"]})
    named = [p for p in pairs if (p["from"], p["to"]) == (140, 141)]
    return {
        "pairs": pairs,
        "largest": largest[:DISCONTINUITIES_SHOWN],
        "cross_kind": [{"from": a, "to": b} for a, b in cross],
        "named_for_review": named,
    }


def _sources(
    request: BuildRequest, found: Survey, companions: Sequence[Companion] = ()
) -> list[dict[str, Any]]:
    """Every source of the store with its sha256, in snapshot order (with each snapshot's
    companion in a store of format 2)."""
    sources = [
        {
            "release": s.release,
            "gaf_url": s.gaf_url,
            "gaf_sha256": s.gaf_sha256,
            "photo_manifest_sha256": s.photo_manifest_sha256,
            "photo_files": files,
            "go_release": s.go_release.isoformat(),
            "obo_sha256": s.obo_sha256,
            "uniprot_release": s.uniprot_release,
            "uniprot_archive_sha256": s.uniprot_archive_sha256,
            "secondaries_sha256": s.secondaries_sha256,
            "protein_existence_sha256": s.protein_existence_sha256,
        }
        for s, files in zip(request.snapshots, found.photo_files, strict=True)
    ]
    for source, companion in zip(sources, companions, strict=False):
        source.update(companion.source())
    return sources


@dataclass(frozen=True)
class Reports:
    """The reports the manifest carries beside the per-snapshot records."""

    aliases: list[dict[str, Any]]
    continuity: list[dict[str, Any]]
    lattice: dict[str, Any]


def _refusals(reports: Reports, totals: Totals, records: list[dict[str, Any]]) -> dict[str, Any]:
    """What refuses a store of any format: the assigners, the keys, the photos, the lattice."""
    return {
        "undeclared_assigner_changes": assigners.undeclared_changes(reports.continuity),
        "keys_with_two_channels": totals.keys_with_two_channels,
        "photos_not_reproduced": [r["release"] for r in records if not r["reproduced"]],
        "photo_row_counts_differ": [r["release"] for r in records if not r["rows_match_photo"]],
        "lattice_disagreements": reports.lattice["disagreements"],
    }


def manifest_of(
    request: BuildRequest,
    found: Survey,
    totals: Totals,
    reports: Reports,
    sides: Sides | None = None,
    places: Sequence[Sequence[AxisPlace]] | None = None,
) -> dict[str, Any]:
    """The manifest (section 7.1), its status and refusals included; a store of format 2's
    side records, seam report and refusals with ``sides``, and with ``places`` how many
    snapshots each declared history axis places."""
    reproduced = reproduced_snapshots(request.out_root / "keys.parquet", totals, request.snapshots)
    records = snapshot_records(request, totals, reproduced)
    sources = _sources(request, found, sides.companions if sides else ())
    extra: dict[str, Any] = {}
    parameters: dict[str, Any] = {"mark": request.mark, "format": request.format}
    if request.history is not None:
        parameters["history_stores"] = request.history.record()
        extra["history_stores"] = request.history.record()
        # How many snapshots each declared axis places, so a reader sees a partial axis
        # without reading the rows.
        extra["snapshot_axes"] = axis_counts(places or (), request.history.folders)
    refusals = _refusals(reports, totals, records)
    if sides is not None:
        checked = side_checks(request.out_root, request.snapshots, sides.writer.totals)
        for record, side in zip(records, checked["records"], strict=True):
            record["sides"] = side
        refusals.update(checked["refusals"])
        extra |= {
            "presence_list": request.presence_list,
            "relation_seams": checked["relation_seams"],
            "electronic_references_kept": checked["electronic_references_kept"],
        }
    refused = any(bool(value) for value in refusals.values())
    return {
        **extra,
        "store": "knowledge-presence",
        "format": request.format,
        "mark": request.mark,
        "status": "refused" if refused else "complete",
        "refusals": refusals,
        "build_id": build_id(sources, parameters, request.revision),
        "revision": request.revision,
        "job_id": request.job_id,
        "builder_files": builder_files(request.code_dir),
        "codes": list(CODES),
        "electronic_kinds": list(ELECTRONIC_KINDS),
        "channels": list(CHANNELS),
        "sources": sources,
        "snapshots": records,
        "aliases": reports.aliases,
        "continuity": reports.continuity,
        "discontinuity": discontinuity_report(records),
        "lattice": reports.lattice,
        "files": content_sha256s(request.out_root, content_files_of(request.format)),
        "file_sizes": content_sizes(request.out_root, request.format),
    }


def _reports(request: BuildRequest, found: Survey, table: assigners.AliasTable) -> Reports:
    releases = [s.release for s in request.snapshots]
    return Reports(
        aliases=assigners.alias_record(table, found.assigner_rows, releases),
        continuity=assigners.continuity_report(found.assigner_rows, releases),
        lattice=lattice.lattice_record({s.release: s.goa_date for s in request.snapshots}),
    )


@dataclass
class Sides:
    """A store of format 2's companions and the writer of its side files."""

    companions: list[Companion]
    writer: SideWriter


def _write_content(
    request: BuildRequest,
    found: Survey,
    staging: Path,
    table: assigners.AliasTable,
    companions: list[Companion] | None = None,
    places: Sequence[Sequence[AxisPlace]] | None = None,
) -> tuple[Totals, Sides | None]:
    """The spill and reduce passes into ``staging``: every content file but the snapshots'
    (and, with ``companions``, every side file of format 2)."""
    assert found.weights is not None
    bounds = spill.partition_bounds(found.weights, request.rows_per_partition)
    parts = len(bounds) + 1
    hashed = None
    if companions is not None:
        hashed = HashedCounts.of(companions, request.rows_per_partition)
    spill.hold_open_files(3 * parts + (parts + hashed.files() if hashed else 0))
    work = request.work / "spill"
    spills = Spills(
        keys=spill.Spill(
            work, "keys", KEY_SPILL_SCHEMA_SIDES if hashed else KEY_SPILL_SCHEMA, parts
        ),
        members=spill.Spill(work, "members", MEMBER_SPILL_SCHEMA, parts),
        secondaries=spill.Spill(work, "secondaries", SECONDARY_SPILL_SCHEMA, parts),
    )
    written_sides = None
    if companions is not None and hashed is not None:
        written_sides = Sides(
            companions,
            SideWriter(staging, work, parts, hashed, [s.release for s in request.snapshots]),
        )
    try:
        if written_sides is not None:
            written_sides.writer.spill(
                request.snapshots, written_sides.companions, table.canonical, bounds, spills.keys
            )
        else:
            spill_keys(request.snapshots, table.canonical, bounds, spills.keys)
        spill_members(request.snapshots, bounds, spills.members, spills.secondaries)
        for written in (spills.keys, spills.members, spills.secondaries):
            written.close()
        totals = reduce_partitions(spills, staging, written_sides.writer if written_sides else None)
        if written_sides is not None:
            written_sides.writer.finish()
    finally:
        for written in (spills.keys, spills.members, spills.secondaries):
            written.remove()
        if written_sides is not None:
            written_sides.writer.remove_spills()
    fanout = spill.RowGroups(staging / "reference_fanout.parquet", FANOUT_SCHEMA)
    fanout.write(totals.summed_fanout())
    fanout.close()
    records = None
    if written_sides is not None:
        records = [(c.companion_sha256, c.presence_sha256) for c in written_sides.companions]
    write_snapshot_files(request.snapshots, staging, records, places)
    return totals, written_sides


def build_store(request: BuildRequest) -> tuple[Path, dict[str, Any]]:
    """Build one store; returns its folder (``<out_root>/<manifest sha256>``) and manifest."""
    found = survey(request.snapshots)
    table = assigners.alias_table(assigners.first_seen_of(found.assigner_rows))
    staging = request.out_root / f".building-{request.job_id or 'local'}-{request.mark}"
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(parents=True)
    companions, places = None, None
    if request.format == 2:
        companions = [verified_companion(s, request.presence_list) for s in request.snapshots]
    if request.history is not None:
        places = snapshot_places(request.snapshots, request.history)
    totals, sides = _write_content(request, found, staging, table, companions, places)
    staged = BuildRequest(**{**request.__dict__, "out_root": staging})
    manifest = manifest_of(staged, found, totals, _reports(request, found, table), sides, places)
    sha256 = write_manifest(staging, manifest)
    folder = request.out_root / sha256
    if folder.exists():
        shutil.rmtree(staging)
    else:
        staging.rename(folder)
    return folder, manifest


def request_from_list(
    snapshot_list: Path, args: argparse.Namespace, mark: int | None = None
) -> BuildRequest:
    """A build request from a declared snapshot list, cut at ``mark`` when given."""
    declared_mark, sources = read_snapshot_list(snapshot_list)
    header = read_list_header(snapshot_list)
    mark = declared_mark if mark is None else mark
    if mark > declared_mark:
        raise StoreRefused(f"mark {mark} is after the list's own mark {declared_mark}")
    # At the list's own mark every snapshot is resolved, so one after it is refused rather
    # than dropped (invariant 5); a view at an earlier mark keeps the snapshots up to it.
    chosen = sources if mark == declared_mark else [s for s in sources if s.release <= mark]
    return BuildRequest(
        mark=mark,
        snapshots=tuple(resolve_all(mark, chosen)),
        out_root=Path(args.out) / str(mark),
        work=Path(args.work),
        revision=args.revision,
        code_dir=Path(args.code_dir),
        job_id=args.job_id,
        format=header.format,
        presence_list=header.presence_list,
        history=history_stores_of(
            json.loads(snapshot_list.read_text(encoding="utf-8")), header.format
        ),
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.knowledge_presence.build")
    parser.add_argument("--snapshots", required=True, type=Path, help="the declared snapshot list")
    parser.add_argument("--out", required=True, help="the knowledge-presence root")
    parser.add_argument("--work", required=True, help="where the spill files go")
    parser.add_argument("--revision", required=True)
    parser.add_argument("--code-dir", default=".", help="where the builder files are read from")
    parser.add_argument("--job-id", default="")
    parser.add_argument(
        "--view-marks", default="", help="instance views to compare, as 160,177,194"
    )
    parser.add_argument("--views-out", default="", help="where the instance-view builds go")
    parser.add_argument(
        "--view-sample", type=int, default=2000, help="accessions the readers compare"
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        request = request_from_list(args.snapshots, args)
        folder, manifest = build_store(request)
    except (StoreRefused, KeyRefused, OboRefused) as refused:
        print(json.dumps({"status": "refused", "reason": str(refused)}))
        return 2
    summary: dict[str, Any] = {"status": manifest["status"], "folder": str(folder)}
    views_differ = False
    if args.view_marks and manifest["status"] == "complete":
        from protea.core.knowledge_presence.view import compare_instance_views

        record = compare_instance_views(folder, args, [int(m) for m in args.view_marks.split(",")])
        summary["instance_views"] = record["status"]
        views_differ = record["status"] != "equal"
    print(json.dumps(summary, sort_keys=True))
    if manifest["status"] != "complete":
        return 3
    return 4 if views_differ else 0


if __name__ == "__main__":
    sys.exit(main())
