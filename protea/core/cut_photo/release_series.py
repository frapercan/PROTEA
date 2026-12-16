"""The truth-photo series of an instance (knowledge-state data model, design step 4).

The store of knowledge presence reads many GOA releases, not only the cuts: the lookback
lattice of each opening cut and the release series between them (section 5.1). Each such
release becomes a truth-only photo, built on the cluster by
``deploy/cluster/cut_photo_truth_series.sh`` from sources that
``deploy/cluster/fetch_release_series.sh`` streams to the login node. This module is what
both scripts ask, on a compute node and on the login node; it imports the standard library
and ``protea.core.source_guards`` only.

The release lists
    Declared data files under ``deploy/cluster/release_lists/``, one row per snapshot: the
    GOA release, its date and file, the paired UniProt release (the latest published at or
    before the GOA date, decision 25) with the gap in days and its Swiss-Prot archive, and
    the GO release folder paired with the snapshot, with the size of its ``go-basic.obo``
    and the date that file's ``data-version`` gives, and the sizes of the folder's other
    history sources (ontology and annotation history, B3 (a)): ``go.obo``, go-plus (which
    files of it, ``obo``, ``json``, both or none) and the external2go mapping files. The
    truth view of a snapshot is go-basic where the folder holds one and ``go.obo`` before
    (GO published no go-basic before 2013-04-01: such a row lists go-basic with size 0 and
    data-version ``none``, and is no longer refused, decision 2 (e)). Every file of every
    paired folder is declared, with its size, in ``go_history_files.tsv``
    (:mod:`.history_sources`). :func:`read_release_list` refuses a list with any row after
    the instance's mark, or any row its own columns contradict.
The quota preflight (decision 24)
    :mod:`.release_quota`: the stream's projected peak and its window.
The snapshot manifest
    ``snapshot.json``, one per release, beside its photo: what the release is (the list's
    row), the files read with their sha256 (the GAF, the archive and the GO file, whose
    header is checked against the GOA date a second time), the photo's manifest and its
    status and revision, and where its merges come from. Its ``revision`` is the series
    job's, which ran the secondary-accession pass and wrote the manifest; a photo built
    earlier keeps its own revision in its photo manifest, recorded under ``photo``. Its
    status is ``complete``, ``refused`` (the photo or the fetch refused it; the series goes
    on) or ``failed`` (a pass failed, or the download failed); the login node's fetcher
    reads it before it deletes a raw GAF. A loaded photo's secondary tables are recorded
    here only, with their sha256 under ``merge_identity.outputs``: its photo manifest was
    written when it was built.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

from protea.core.cut_photo.release_quota import (
    OVER_SOFT_QUOTA,
    QUOTA_SHARE,
    WINDOW_LIMIT,
    _gib,
    preflight_lines,
    quota_ceiling,
    read_quota,
)
from protea.core.source_guards import (
    SourceGuardError,
    refuse_a_cut_after_the_mark,
    refuse_a_uniprot_release_at_or_after_the_ceiling,
)

#: The columns of a release list, in order.
COLUMNS: tuple[str, ...] = (
    "release",
    "role",
    "goa_date",
    "gaf_url",
    "gaf_bytes",
    "uniprot_release",
    "uniprot_published",
    "pairing_gap_days",
    "uniprot_archive_url",
    "uniprot_archive_bytes",
    "uniprot_archive_md5",
    "go_release",
    "go_basic_obo_bytes",
    "go_data_version",
    "go_obo_bytes",
    "go_plus_file",
    "go_plus_bytes",
    "external2go_bytes",
)
#: Which go-plus files a GO release folder holds (obo up to 2018-02-01, the obo-graph JSON
#: from 2017-02-01, both in the 13 paired folders of the overlap).
GO_PLUS_FILES = ("none", "obo", "json", "obo_and_json")
#: What a row is. Every role but ``loaded_photo`` is built here as a truth-only photo; a
#: loaded photo was built by the cut photo jobs and is loaded in the platform, so the
#: series runs only its secondary-accession pass.
ROLES = ("lattice", "series", "back_extension", "loaded_photo")
LOADED_PHOTO = "loaded_photo"
#: Where the GOA releases are published, under one of two names: the older series
#: (``gene_association.goa_uniprot.N.gz``, up to 155) and the current one.
GOA_ARCHIVE = "https://ftp.ebi.ac.uk/pub/databases/GO/goa/old/UNIPROT/"
_GAF_NAME = re.compile(r"(?:gene_association\.goa_uniprot|goa_uniprot_all\.gaf)\.(\d+)\.gz")
_UNIPROT_ARCHIVE = (
    "https://ftp.uniprot.org/pub/databases/uniprot/previous_releases/"
    "release-{0}/knowledgebase/uniprot_sprot-only{0}.tar.gz"
)
_GO_RELEASE_FOLDER = "https://release.geneontology.org/{0}/"
#: The data-version of a GO release folder that holds no ``go-basic.obo``.
NO_GO_FILE = "none"
_DAY = re.compile(r"\d{4}-\d{2}-\d{2}")
_MD5 = re.compile(r"[0-9a-f]{32}")
_UNIPROT_RELEASE = re.compile(r"\d{4}_\d{2}")

#: The manifest each release of the series ends with, and the fetch's markers: verified,
#: refused (a guard refused a source: a data refusal) and failed (a download failed).
SNAPSHOT_MANIFEST = "snapshot.json"
VERIFIED = ".verified"
REFUSED = ".refused"
FAILED = ".failed"
#: The statuses a snapshot manifest records, and the exits of the pass that writes it.
STATUS_EXIT = {"complete": 0, "refused": 3, "failed": 1}


class ListRefused(SourceGuardError):
    """A release list, or a row of it, that the series refuses to read."""


@dataclass(frozen=True)
class SnapshotRow:
    """One row of a release list: a snapshot and the files it is built from."""

    release: int
    role: str
    goa_date: date
    gaf_url: str
    gaf_bytes: int
    uniprot_release: str
    uniprot_published: date
    pairing_gap_days: int
    uniprot_archive_url: str
    uniprot_archive_bytes: int
    uniprot_archive_md5: str
    go_release: date
    go_basic_obo_bytes: int
    go_data_version: str
    go_obo_bytes: int
    go_plus_file: str
    go_plus_bytes: int
    external2go_bytes: int

    @property
    def builds_photo(self) -> bool:
        return self.role != LOADED_PHOTO

    @property
    def gaf_name(self) -> str:
        return self.gaf_url.rsplit("/", 1)[-1]

    @property
    def has_go_file(self) -> bool:
        """Whether the row's GO release folder holds a ``go-basic.obo``."""
        return self.go_basic_obo_bytes > 0

    @property
    def truth_view_kind(self) -> str:
        """The file the snapshot's terms are named from: go-basic where present, else go.obo."""
        return "go_basic_obo" if self.has_go_file else "go_obo"

    @property
    def truth_view_url(self) -> str:
        name = "go-basic.obo" if self.has_go_file else "go.obo"
        return f"{_GO_RELEASE_FOLDER.format(self.go_release.isoformat())}ontology/{name}"

    @property
    def go_history_bytes(self) -> int:
        """The bytes of the folder's history sources the stream fetches and keeps."""
        return (
            self.go_obo_bytes
            + self.go_basic_obo_bytes
            + self.go_plus_bytes
            + self.external2go_bytes
        )

    def fields(self) -> list[str]:
        """The row as the list writes it, column by column."""
        return [
            v.isoformat() if isinstance(v, date) else str(v)
            for v in (getattr(self, name) for name in COLUMNS)
        ]


def read_release_list(path: Path, mark: int) -> list[SnapshotRow]:
    """The rows of a release list, each checked, none after ``mark``.

    ``mark`` is the instance's mark, itself at or before the universe's. The rows must be
    in release order, each release once, and each row must agree with itself: its GAF named
    by its release, its UniProt pair published at or before its GOA date with the gap the
    dates give, its archive UniProt's for that release, and its GO release not after its
    GOA date.

    :raises ListRefused: naming the first row or column that fails.
    """
    try:
        refuse_a_cut_after_the_mark(mark)
    except SourceGuardError as exc:
        raise ListRefused(f"the instance's mark {mark}: {exc}") from exc
    lines = [
        (number, line)
        for number, line in enumerate(path.read_text(encoding="ascii").splitlines(), 1)
        if not line.startswith("#")
    ]
    if not lines or tuple(lines[0][1].split("\t")) != COLUMNS:
        raise ListRefused(f"{path.name}: the header is not {' '.join(COLUMNS)}")
    rows = [_row(line.split("\t"), mark, number) for number, line in lines[1:]]
    for earlier, later in zip(rows, rows[1:], strict=False):
        if later.release <= earlier.release or later.goa_date < earlier.goa_date:
            raise ListRefused(f"{path.name}: release {later.release} is out of order")
    if not rows:
        raise ListRefused(f"{path.name} lists no release")
    return rows


def _row(values: list[str], mark: int, number: int) -> SnapshotRow:
    if len(values) != len(COLUMNS):
        raise ListRefused(f"line {number} has {len(values)} columns, not {len(COLUMNS)}")
    raw = {name: values[index] for index, name in enumerate(COLUMNS)}
    try:
        row = SnapshotRow(
            release=int(raw["release"]),
            role=raw["role"],
            goa_date=date.fromisoformat(raw["goa_date"]),
            gaf_url=raw["gaf_url"],
            gaf_bytes=int(raw["gaf_bytes"]),
            uniprot_release=raw["uniprot_release"],
            uniprot_published=date.fromisoformat(raw["uniprot_published"]),
            pairing_gap_days=int(raw["pairing_gap_days"]),
            uniprot_archive_url=raw["uniprot_archive_url"],
            uniprot_archive_bytes=int(raw["uniprot_archive_bytes"]),
            uniprot_archive_md5=raw["uniprot_archive_md5"],
            go_release=date.fromisoformat(raw["go_release"]),
            go_basic_obo_bytes=int(raw["go_basic_obo_bytes"]),
            go_data_version=raw["go_data_version"],
            go_obo_bytes=int(raw["go_obo_bytes"]),
            go_plus_file=raw["go_plus_file"],
            go_plus_bytes=int(raw["go_plus_bytes"]),
            external2go_bytes=int(raw["external2go_bytes"]),
        )
    except ValueError as exc:
        raise ListRefused(f"line {number}: {exc}") from exc
    for problem in _row_problems(row, mark):
        raise ListRefused(f"release {row.release}: {problem}")
    return row


def _row_problems(row: SnapshotRow, mark: int) -> Iterable[str]:
    if row.release > mark:
        yield f"after the instance's mark {mark}"
    if row.role not in ROLES:
        yield f"the role {row.role!r} is not one of {', '.join(ROLES)}"
    name = _GAF_NAME.fullmatch(row.gaf_name)
    if not row.gaf_url.startswith(GOA_ARCHIVE) or not name or int(name.group(1)) != row.release:
        yield f"{row.gaf_url} is not GOA {row.release} in {GOA_ARCHIVE}"
    if not _UNIPROT_RELEASE.fullmatch(row.uniprot_release):
        yield f"{row.uniprot_release!r} is not a UniProt release"
    else:
        try:
            refuse_a_uniprot_release_at_or_after_the_ceiling(row.uniprot_release, source="UniProt")
        except SourceGuardError as exc:
            yield str(exc)
    if row.uniprot_published > row.goa_date:
        yield f"UniProt {row.uniprot_release} is published after the GOA date {row.goa_date}"
    if row.pairing_gap_days != (row.goa_date - row.uniprot_published).days:
        yield f"the pairing gap {row.pairing_gap_days} is not the dates' difference"
    if row.uniprot_archive_url != _UNIPROT_ARCHIVE.format(row.uniprot_release):
        yield f"{row.uniprot_archive_url} is not UniProt {row.uniprot_release}'s Swiss-Prot"
    if not _MD5.fullmatch(row.uniprot_archive_md5):
        yield f"{row.uniprot_archive_md5!r} is not an md5"
    if row.go_release > row.goa_date:
        yield f"the GO release {row.go_release} is after the GOA date {row.goa_date}"
    yield from _go_file_problems(row)
    if min(row.gaf_bytes, row.uniprot_archive_bytes, row.go_obo_bytes) <= 0:
        yield "a size is not positive"
    if min(row.go_basic_obo_bytes, row.go_plus_bytes, row.external2go_bytes) < 0:
        yield "a size is negative"
    if row.go_plus_file not in GO_PLUS_FILES:
        yield f"go_plus_file {row.go_plus_file!r} is not one of {', '.join(GO_PLUS_FILES)}"
    elif (row.go_plus_file == "none") != (row.go_plus_bytes == 0):
        yield f"go_plus_file {row.go_plus_file} with {row.go_plus_bytes} bytes"


def _go_file_problems(row: SnapshotRow) -> Iterable[str]:
    """The GO file's data-version: a date not after the GOA date, or none without a file.

    Compared as written, never parsed: GO's headers carry values such as 2013-05-32.
    """
    if row.go_basic_obo_bytes == 0:
        if row.go_data_version != NO_GO_FILE:
            yield f"a GO release without go-basic.obo has the data-version {NO_GO_FILE}"
    elif not _DAY.fullmatch(row.go_data_version):
        yield f"the GO data-version {row.go_data_version!r} is not a date"
    elif row.go_data_version > row.goa_date.isoformat():
        yield f"the GO data-version {row.go_data_version} is after the GOA date {row.goa_date}"


# The snapshot manifest -------------------------------------------------------------------

#: The two forms of a GO file's dated header: ``data-version: releases/<date>`` from the
#: release of 2014-02-25 on, ``data-version: <date>`` before it (from 2012-07-31). GO's
#: headers of that time carry values such as 2013-02-29 and 2013-05-32, so the value is
#: compared as written, never parsed as a calendar date.
_DATA_VERSION = re.compile(rb"^data-version: (?:releases/)?(\d{4}-\d{2}-\d{2})\s*$", re.MULTILINE)


def obo_data_version(path: Path) -> str:
    """The date a GO file's header gives (``""`` when it has no dated ``data-version``)."""
    with open(path, "rb") as handle:
        head = handle.read(1 << 16)
    found = _DATA_VERSION.search(head.split(b"\n[", 1)[0])
    return found.group(1).decode() if found else ""


def read_marker(path: Path) -> dict[str, dict[str, str]]:
    """The fetch's record of a release: each file's kind, path, sha256, bytes, data-version."""
    found: dict[str, dict[str, str]] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        kind, file, sha256, size, version = (line.split("\t") + [""] * 5)[:5]
        found[kind] = {"path": file, "sha256": sha256, "bytes": size, "data_version": version}
    return found


@dataclass
class SnapshotOutcome:
    """What the snapshot pass found, and why it is not complete."""

    record: dict[str, Any]
    refusals: list[str] = field(default_factory=list)
    failures: list[str] = field(default_factory=list)

    @property
    def status(self) -> str:
        return "failed" if self.failures else "refused" if self.refusals else "complete"


def snapshot_pass(
    row: SnapshotRow, out: Path, marker: Path, *, provenance: dict[str, Any]
) -> dict[str, Any]:
    """Write ``snapshot.json`` for ``row`` from what its passes left in ``out``.

    ``marker`` is the fetch's record of the release (``<release>.verified``), of its
    refusal (``<release>.refused``) or of a download that failed (``<release>.failed``). ``provenance`` names the list (its name and sha256),
    the instance's mark, the revision, and the pass that failed, if one did.
    """
    outcome = SnapshotOutcome(record=_snapshot_head(row, provenance))
    if provenance.get("failed_pass"):
        outcome.failures.append(
            f"the {provenance['failed_pass']} pass exited {provenance.get('failed_exit')}"
        )
    if marker.name.endswith(REFUSED):
        outcome.refusals.append(
            f"the fetch refused it: {marker.read_text(encoding='utf-8').strip()}"
        )
    elif marker.name.endswith(FAILED):
        outcome.failures.append(f"the fetch failed: {marker.read_text(encoding='utf-8').strip()}")
    elif not marker.is_file():
        outcome.failures.append(f"no fetch record {marker}")
    else:
        files = read_marker(marker)
        _check_go_file(row, files.get(row.truth_view_kind), outcome)
        outcome.record["go"]["history_files"] = {
            kind: entry["sha256"]
            for kind, entry in sorted(files.items())
            if kind not in ("gaf", "uniprot_archive")
        }
        _check_gaf(row, files.get("gaf"), outcome)
        outcome.record["uniprot"]["archive_sha256"] = files.get("uniprot_archive", {}).get(
            "sha256", ""
        )
        _read_photo(row, out, outcome)
        _read_merge_identity(out, outcome)
    outcome.record.update(
        status=outcome.status, refusals=outcome.refusals, failures=outcome.failures
    )
    _write_atomically(out / SNAPSHOT_MANIFEST, outcome.record)
    return outcome.record


def _snapshot_head(row: SnapshotRow, provenance: dict[str, Any]) -> dict[str, Any]:
    return {
        "manifest": "truth-photo-series-snapshot",
        "release": row.release,
        "role": row.role,
        "mark": provenance.get("mark"),
        "goa": {
            "date": row.goa_date.isoformat(),
            "url": row.gaf_url,
            "bytes": row.gaf_bytes,
            "sha256": "",
        },
        "photo": {"built_here": row.builds_photo},
        "uniprot": {
            "release": row.uniprot_release,
            "published": row.uniprot_published.isoformat(),
            "pairing_gap_days": row.pairing_gap_days,
            "archive_url": row.uniprot_archive_url,
            "archive_bytes": row.uniprot_archive_bytes,
            "archive_md5": row.uniprot_archive_md5,
        },
        "go": {
            "release": row.go_release.isoformat(),
            "obo_url": row.truth_view_url,
            "truth_view": row.truth_view_kind,
            "listed_data_version": row.go_data_version,
            "not_after": row.goa_date.isoformat(),
        },
        "release_list": {
            "name": provenance.get("list_name"),
            "sha256": provenance.get("list_sha256"),
        },
        "revision": provenance.get("revision"),
    }


def _check_go_file(
    row: SnapshotRow, fetched: dict[str, str] | None, outcome: SnapshotOutcome
) -> None:
    """The GO file, checked against the GOA date a second time (the fetch checked it first)."""
    if not fetched or not Path(fetched["path"]).is_file():
        outcome.failures.append("the GO file is not there")
        return
    path = Path(fetched["path"])
    sha256 = _file_sha256(path)
    version = obo_data_version(path)
    outcome.record["go"].update(obo_sha256=sha256, data_version=version)
    if sha256 != fetched["sha256"]:
        outcome.failures.append(
            f"the GO file hashes to {sha256}, the fetch logged {fetched['sha256']}"
        )
    if version > row.goa_date.isoformat():
        outcome.refusals.append(f"the GO file is the data-version {version}, after {row.goa_date}")
    elif not row.has_go_file:
        # go.obo before go-basic: dated by its folder and its own dates (invariant 31),
        # which the fetch checked; a header without a data-version is not refused.
        return
    elif not version:
        outcome.refusals.append("the GO file's header has no dated data-version")
    elif version != row.go_data_version:
        outcome.failures.append(
            f"the GO file is the data-version {version}, the list's is {row.go_data_version}"
        )


def _check_gaf(row: SnapshotRow, fetched: dict[str, str] | None, outcome: SnapshotOutcome) -> None:
    if not row.builds_photo:
        return
    if not fetched:
        outcome.failures.append("the fetch recorded no GAF")
        return
    outcome.record["goa"]["sha256"] = fetched["sha256"]


def _read_photo(row: SnapshotRow, out: Path, outcome: SnapshotOutcome) -> None:
    """The photo's manifest, its status, and that it read the fetched GAF and archive."""
    if not row.builds_photo:
        return
    path = out / "photo.json"
    if not path.is_file():
        outcome.failures.append("the photo has no manifest")
        return
    photo = json.loads(path.read_text(encoding="utf-8"))
    outcome.record["photo"].update(
        manifest_sha256=_file_sha256(path),
        kind=photo.get("kind"),
        status=photo.get("status"),
        photo_refusals=photo.get("refusals"),
        revision=photo.get("revision"),
    )
    goa, uniprot = photo["sources"]["goa"], photo["sources"]["uniprot"]
    if (goa.get("url"), goa.get("sha256")) != (row.gaf_url, outcome.record["goa"]["sha256"]):
        outcome.failures.append(f"the photo read {goa.get('url')} {goa.get('sha256')}")
    if (uniprot.get("release"), uniprot.get("archive_sha256")) != (
        row.uniprot_release,
        outcome.record["uniprot"]["archive_sha256"],
    ):
        outcome.failures.append(
            f"the photo read UniProt {uniprot.get('release')} {uniprot.get('archive_sha256')}"
        )
    if photo.get("status") == "refused":
        outcome.refusals.append(f"the photo is refused: {photo.get('refusals')}")
    elif photo.get("status") != "complete":
        outcome.failures.append(f"the photo's status is {photo.get('status')!r}")


def _read_merge_identity(out: Path, outcome: SnapshotOutcome) -> None:
    """Where the snapshot's merges come from, and the sha256 of each table, checked."""
    path = out / "secondaries.json"
    if not path.is_file():
        outcome.failures.append("the secondary-accession pass left no record")
        return
    record = json.loads(path.read_text(encoding="utf-8"))
    outputs = dict(record.get("outputs", {}))
    outcome.record["merge_identity"] = {
        "source": record.get("merge_identity"),
        "record_sha256": _file_sha256(path),
        "outputs": outputs,
    }
    if record.get("archive_sha256") != outcome.record["uniprot"]["archive_sha256"]:
        outcome.failures.append("the secondary-accession pass read another archive")
    for name, recorded in outputs.items():
        table = out / name
        if not table.is_file() or _file_sha256(table) != recorded:
            outcome.failures.append(f"{name} is not the table its record names")


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 22), b""):
            digest.update(block)
    return digest.hexdigest()


def _write_atomically(path: Path, record: dict[str, Any]) -> None:
    """Write a record under a temporary name and rename it, so no reader sees half of it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(f".{path.name}.partial")
    partial.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(partial, path)


def summary_lines(rows: Sequence[SnapshotRow], out_root: Path) -> tuple[int, list[str]]:
    """The job's last word: each release's status, what was refused and why, and its exit.

    A release is ``partial`` when its folder holds files but no snapshot manifest, and
    ``not processed`` when it has neither (it was never fetched). A refused photo with
    unknown evidence rows names its ``unknown_evidence.tsv``; a release whose merges fell
    back to ``accession_chains_only`` (its archive holds no flat file) gets a ``FALLBACK``
    line. The exit is 1 when any failed or is partial, else 4 when any was not processed,
    else 3 when any was refused, else 0.
    """
    found: dict[str, list[tuple[int, str]]] = {}
    fallbacks: list[int] = []
    for row in rows:
        folder = out_root / str(row.release)
        path = folder / SNAPSHOT_MANIFEST
        if path.is_file():
            record = json.loads(path.read_text(encoding="utf-8"))
            status = str(record["status"])
            reasons = "; ".join(record.get("failures", []) + record.get("refusals", []))
            refusals = record.get("photo", {}).get("photo_refusals") or {}
            if int(refusals.get("unknown_evidence_rows", 0) or 0) > 0:
                reasons += f"; unknown evidence in {folder / 'unknown_evidence.tsv'}"
            merges = record.get("merge_identity") or {}
            if merges.get("source") == "accession_chains_only":
                fallbacks.append(row.release)
        elif folder.is_dir() and any(folder.iterdir()):
            status, reasons = "partial", "files but no snapshot manifest"
        else:
            status, reasons = "not processed", "never fetched"
        found.setdefault(status, []).append((row.release, reasons))
    counts = ", ".join(f"{s} {len(found.get(s, []))}" for s in _SUMMARY_ORDER)
    lines = [f"SERIES {len(rows)} releases: {counts}"]
    for status, label in (("refused", "REFUSED"), ("failed", "FAILED"), ("partial", "FAILED")):
        lines += [f"{label} {release}: {reasons}" for release, reasons in found.get(status, [])]
    lines += [
        f"FALLBACK {release}: accession_chains_only, its archive holds no flat file"
        for release in fallbacks
    ]
    if found.get("not processed"):
        lines.append("NOT_PROCESSED " + " ".join(str(r) for r, _ in found["not processed"]))
    if found.get("failed") or found.get("partial"):
        return 1, lines
    return (4 if found.get("not processed") else 3 if found.get("refused") else 0), lines


_SUMMARY_ORDER = ("complete", "refused", "failed", "partial", "not processed")


# The command line ----------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.cut_photo.release_series")
    sub = parser.add_subparsers(dest="command", required=True)

    def listed(p: argparse.ArgumentParser) -> None:
        p.add_argument("--list", required=True, type=Path)
        p.add_argument("--mark", required=True, type=int)

    listed(sub.add_parser("rows", help="the checked rows, tab-separated, one per line"))
    pre = sub.add_parser("preflight", help="the quota reading, the projected peak, the window")
    listed(pre)
    pre.add_argument("--quota", required=True, type=Path, help="mmlsquota's output")
    pre.add_argument("--fileset", required=True)
    pre.add_argument("--out-root", required=True, type=Path)
    pre.add_argument("--window-max", type=int, default=WINDOW_LIMIT)
    room = sub.add_parser("room", help="whether the next files fit under the quota share")
    room.add_argument("--quota", required=True, type=Path)
    room.add_argument("--fileset", required=True)
    room.add_argument("--bytes", required=True, type=int)
    room.add_argument("--files", required=True, type=int)
    snap = sub.add_parser("snapshot", help="write a release's snapshot.json")
    listed(snap)
    snap.add_argument("--release", required=True, type=int)
    snap.add_argument("--out", required=True, type=Path)
    snap.add_argument("--marker", required=True, type=Path)
    snap.add_argument("--revision", required=True)
    snap.add_argument("--failed-pass", default="")
    snap.add_argument("--failed-exit", default="")
    outcome = sub.add_parser("outcome", help="a snapshot manifest's status and GAF sha256")
    outcome.add_argument("--snapshot", required=True, type=Path)
    summary = sub.add_parser("summary", help="each release's status, and the job's exit")
    listed(summary)
    summary.add_argument("--out-root", required=True, type=Path)
    summary.add_argument(
        "--releases", default="", help="comma-separated: the releases a job ran, or all"
    )
    return parser


def _snapshot_command(args: argparse.Namespace) -> int:
    rows = {row.release: row for row in read_release_list(args.list, args.mark)}
    if args.release not in rows:
        raise ListRefused(f"{args.list.name} does not list release {args.release}")
    provenance = {
        "mark": args.mark,
        "list_name": args.list.name,
        "list_sha256": _file_sha256(args.list),
        "revision": args.revision,
        "failed_pass": args.failed_pass,
        "failed_exit": args.failed_exit,
    }
    record = snapshot_pass(rows[args.release], args.out, args.marker, provenance=provenance)
    reasons = record["failures"] + record["refusals"]
    print(
        f"snapshot {args.release} {record['status']}"
        + (f": {'; '.join(reasons)}" if reasons else "")
    )
    return STATUS_EXIT[record["status"]]


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "outcome":
            record = json.loads(args.snapshot.read_text(encoding="utf-8"))
            print(f"{record['status']}\t{record['goa']['sha256']}")
            return 0
        over_soft = os.environ.get(OVER_SOFT_QUOTA, "").strip()
        if args.command == "room":
            reading = read_quota(args.quota.read_text(encoding="utf-8"), args.fileset)
            allowed_bytes, allowed_files, ceiling = quota_ceiling(reading, over_soft)
            fits = (
                reading.kilobytes * 1024 + args.bytes <= allowed_bytes
                and reading.files + args.files <= allowed_files
            )
            print(
                f"ROOM {'yes' if fits else 'no'}: {_gib(reading.kilobytes * 1024)} used,"
                f" {args.bytes:,} bytes next, under {QUOTA_SHARE:.0%} of the {ceiling}"
            )
            return 0 if fits else 5
        if args.command == "snapshot":
            return _snapshot_command(args)
        rows = read_release_list(args.list, args.mark)
        if args.command == "rows":
            for row in rows:
                print("\t".join(row.fields()))
            return 0
        if args.command == "summary":
            only = {int(r) for r in args.releases.split(",") if r}
            code, lines = summary_lines(
                [row for row in rows if not only or row.release in only], args.out_root
            )
            print("\n".join(lines))
            return code
        pending = [
            r for r in rows if not (args.out_root / str(r.release) / SNAPSHOT_MANIFEST).exists()
        ]
        reading = read_quota(args.quota.read_text(encoding="utf-8"), args.fileset)
        window, lines = preflight_lines(pending, reading, args.window_max, over_soft)
        print("\n".join(lines))
        if pending and not window:
            print("REFUSED: not even one release in flight fits under the quota share")
            return 2
        return 0
    except (ListRefused, ValueError) as exc:
        print(f"REFUSED: {exc}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
