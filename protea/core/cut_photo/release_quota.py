"""The quota preflight of the truth-photo series (knowledge-state data model, decision 24).

fscratch is shared with another session, so every data job reads ``mmlsquota`` first
(:func:`read_quota`) and projects the peak the stream can reach (:func:`projected_peak`):
the window's raw GAFs and archives, the largest GAF once more (``fetch_source.sh`` joins
its parts beside the joined file), every GO history file it keeps (``go.obo``, go-basic,
go-plus, the external2go files; ontology and annotation history, B3 (a)) and every photo
and photo companion it writes. The window is the largest count of releases in flight, at
most six, whose peak keeps the account at or below :data:`QUOTA_SHARE` of its soft quota,
in bytes and in files; when not even one fits, the job refuses. Split from
:mod:`.release_series`, which asks it; the standard library only.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from protea.core.cut_photo.release_series import SnapshotRow

#: The share of the soft quota, in bytes and in files, the account may reach at the
#: stream's peak (the share the cluster preflight already refuses above).
QUOTA_SHARE = 0.90
#: The most releases in flight at once: three building, three downloaded ahead (7.4).
WINDOW_LIMIT = 6
#: A bound on a truth-only photo's bytes per byte of its GAF: 1.6 times the design's
#: estimate (photos of about 11 GB for 351.0 G of GAF, section 7.4).
PHOTO_BYTES_PER_GAF_BYTE = 0.05
#: A bound on a photo companion's bytes per byte of its GAF (ontology and annotation
#: history, 4.3): its entries, extras, other objects, census, applied mappings and the
#: any-row files, about 30-100 MB per photo (estimate) for GAFs of 2.4-15.5 GiB.
COMPANION_BYTES_PER_GAF_BYTE = 0.04
#: A bound on the files one release leaves: the photo's tables and records, the two tables
#: of the secondary-accession pass and their record, the measured superset, the snapshot
#: manifest and the fetch's marker (about 17), and the companion's seven files with the
#: records of two any-row files (about 10).
FILES_PER_RELEASE = 30
#: A bound on the files of one GO release folder the stream keeps: go.obo, go-basic, the
#: go-plus files, GO.references and up to 36 external2go files (B3 (a)).
GO_FILES_PER_FOLDER = 42


@dataclass(frozen=True)
class QuotaReading:
    """One fileset's line of ``mmlsquota``: blocks in KB and files, used and soft quota."""

    fileset: str
    kilobytes: int
    kilobytes_quota: int
    files: int
    files_quota: int


def read_quota(text: str, fileset: str) -> QuotaReading:
    """``fileset``'s reading in ``mmlsquota``'s table.

    :raises ValueError: when the table has no such line or it does not read as numbers.
    """
    for line in text.splitlines():
        left, bar, right = line.partition("|")
        head, files = left.split(), right.split()
        if not bar or not head or head[0] != fileset:
            continue
        if len(head) < 4 or len(files) < 2:
            raise ValueError(f"the quota line {line.strip()!r} is too short")
        return QuotaReading(fileset, int(head[2]), int(head[3]), int(files[0]), int(files[1]))
    raise ValueError(f"mmlsquota names no {fileset} fileset")


@dataclass(frozen=True)
class Projection:
    """The stream's peak with ``window`` releases in flight, and whether it fits."""

    window: int
    bytes: int
    files: int
    allowed_bytes: int = 0
    allowed_files: int = 0
    used_bytes: int = 0
    used_files: int = 0

    @property
    def fits(self) -> bool:
        return (
            self.used_bytes + self.bytes <= self.allowed_bytes
            and self.used_files + self.files <= self.allowed_files
        )


def projected_peak(rows: Sequence[SnapshotRow], window: int, reading: QuotaReading) -> Projection:
    """The peak the stream of ``rows`` (those still to process) reaches with ``window``.

    The raw files of at most ``window`` releases at once (the largest GAFs and archives of
    the list, so the bound holds whichever are in flight; a loaded photo's GAF too, which its
    companion reads), the largest GAF once more (the download's parts and the joined file
    exist side by side until the parts are removed), every GO history file and every photo
    and companion, which are kept, and their files.
    """
    in_flight = sorted((row.gaf_bytes + row.uniprot_archive_bytes for row in rows), reverse=True)
    joining = max((row.gaf_bytes for row in rows), default=0)
    go_files = {row.go_release: row.go_history_bytes for row in rows}
    photos = sum(row.gaf_bytes for row in rows if row.builds_photo)
    companions = sum(row.gaf_bytes for row in rows)
    peak = (
        sum(in_flight[:window])
        + joining
        + sum(go_files.values())
        + int(photos * PHOTO_BYTES_PER_GAF_BYTE)
        + int(companions * COMPANION_BYTES_PER_GAF_BYTE)
    )
    files = (
        2 * min(window, len(rows))
        + GO_FILES_PER_FOLDER * len(go_files)
        + FILES_PER_RELEASE * len(rows)
    )
    return Projection(
        window=window,
        bytes=peak,
        files=files,
        allowed_bytes=int(reading.kilobytes_quota * 1024 * QUOTA_SHARE),
        allowed_files=int(reading.files_quota * QUOTA_SHARE),
        used_bytes=reading.kilobytes * 1024,
        used_files=reading.files,
    )


def choose_window(
    rows: Sequence[SnapshotRow], reading: QuotaReading, window_max: int = WINDOW_LIMIT
) -> tuple[int, list[Projection]]:
    """The largest window, at most ``window_max`` and six, whose peak fits; 0 when none does."""
    if not 1 <= window_max <= WINDOW_LIMIT:
        raise ValueError(f"the window is 1 to {WINDOW_LIMIT}, not {window_max}")
    projections = [projected_peak(rows, k, reading) for k in range(1, window_max + 1)]
    fitting = [p.window for p in projections if p.fits]
    return (max(fitting) if fitting else 0), projections


def _gib(n: int) -> str:
    return f"{n / 2**30:,.1f} GiB"


def preflight_lines(
    rows: Sequence[SnapshotRow], reading: QuotaReading, window_max: int
) -> tuple[int, list[str]]:
    """The window and the log lines that report the reading and each projection."""
    window, projections = choose_window(rows, reading, window_max)
    lines = [
        f"QUOTA {reading.fileset} used {reading.kilobytes * 1024:,} bytes"
        f" ({_gib(reading.kilobytes * 1024)}) of a soft quota of"
        f" {_gib(reading.kilobytes_quota * 1024)}, {reading.files:,} files of {reading.files_quota:,}"
    ]
    for p in projections:
        lines.append(
            f"PROJECTED_PEAK window {p.window}: {_gib(p.bytes)} and {p.files:,} files more,"
            f" so {_gib(p.used_bytes + p.bytes)} of {_gib(p.allowed_bytes)} and"
            f" {p.used_files + p.files:,} of {p.allowed_files:,} files allowed"
            f" ({QUOTA_SHARE:.0%} of the soft quota): {'fits' if p.fits else 'does not fit'}"
        )
    lines.append(f"WINDOW {window} of at most {window_max}, {len(rows)} releases to process")
    return window, lines
