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

An account can sit above its soft quota for files no run of ours owns, and GPFS takes
writes all the same until the grace ends. :data:`OVER_SOFT_QUOTA` is how a run says so,
with its reason: the peak is then measured against the share of the hard limit, which is
the ceiling the file system really holds, and only while the grace outlasts the run.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from protea.core.cut_photo.release_series import SnapshotRow

#: The share of the soft quota, in bytes and in files, the account may reach at the
#: stream's peak (the share the cluster preflight already refuses above).
QUOTA_SHARE = 0.90
#: The variable that declares, with the reason as its value, that the run measures its peak
#: against the share of the hard limit instead. It is for an account held above its soft
#: quota by files the run does not own: GPFS takes writes until the grace ends, and the
#: run's own files neither cross the soft quota nor clear it. The declaration is logged
#: with its reason and holds only while the grace outlasts the run.
OVER_SOFT_QUOTA = "SERIES_OVER_SOFT_QUOTA"
#: The days of grace the account must still have for that declaration to hold: the series
#: job asks for 48 hours, so a shorter grace could end while it writes.
GRACE_DAYS_NEEDED = 2
#: ``mmlsquota``'s grace column while nothing counts down.
NO_GRACE = "none"
#: What a projection names as the ceiling its share was taken from: the rule, and what a
#: declared exception raises the files to. One name in one place, so the log line that
#: reports the exception and the ceiling it measured against cannot drift apart.
SOFT_CEILING = "soft quota"
HARD_CEILING = "hard limit in files"
#: The most releases whose raw GAF may wait unbuilt at once. Section 7.4 set six, three
#: building and three downloaded ahead, which is right while the builders run beside the
#: stream. They do not when the build job waits in a cluster's queue: on 2026-12-16 Slurm
#: put its start 25 hours out, and a window of six left the stream idle for those hours with
#: 565 GiB free under the byte ceiling and 375 GiB still to fetch. The download is then free
#: to run ahead, so the ceiling is the quota, which :func:`projected_peak` measures and
#: :func:`choose_window` keeps to by taking the largest window that fits; this is only the
#: count above which no window is projected at all.
WINDOW_LIMIT = 48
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
    """One fileset's line of ``mmlsquota``: blocks in KB and files, used, soft quota and
    hard limit, with the grace the file system leaves above the soft quota in files."""

    fileset: str
    kilobytes: int
    kilobytes_quota: int
    files: int
    files_quota: int
    kilobytes_limit: int = 0
    files_limit: int = 0
    grace: str = NO_GRACE


_GRACE_DAYS = re.compile(r"^(\d+)\s*days?$")


def grace_days(grace: str) -> int:
    """The whole days ``mmlsquota``'s grace column leaves, 0 when it leaves less than one.

    ``none`` names a fileset with nothing counting down, which leaves every day a run asks
    for; a column in any other shape leaves none, ``expired``, hours and an empty column
    among them, so a reading that cannot be understood never grants an exception.
    """
    text = grace.strip().lower()
    if text == NO_GRACE:
        return GRACE_DAYS_NEEDED
    found = _GRACE_DAYS.match(text)
    return int(found.group(1)) if found else 0


def quota_ceiling(reading: QuotaReading, over_soft: str = "") -> tuple[int, int, str]:
    """The bytes and the files a run may reach, and the ceiling they are a share of.

    The share of the soft quota, which is the rule. ``over_soft``, the reason given for a
    declared exception, raises the files to the share of the hard limit, and only while the
    line names one and the grace above the soft quota still outlasts the run.

    The bytes keep the soft quota's share whatever is declared: the exception is about the
    files it names, the blocks count their own grace, which this reading does not carry,
    and a file system filled to its hard limit stops every run on it, ours and others'.
    """
    allowed_bytes = int(reading.kilobytes_quota * 1024 * QUOTA_SHARE)
    if over_soft and reading.files_limit and grace_days(reading.grace) >= GRACE_DAYS_NEEDED:
        return allowed_bytes, int(reading.files_limit * QUOTA_SHARE), HARD_CEILING
    return allowed_bytes, int(reading.files_quota * QUOTA_SHARE), SOFT_CEILING


def _a_number(text: str) -> int:
    """``text`` as a whole number, 0 when it is not one: a hard limit that cannot be read
    leaves the soft quota ruling, which is what an unreadable field should do."""
    return int(text) if text.isdigit() else 0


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
        return QuotaReading(
            fileset,
            int(head[2]),
            int(head[3]),
            int(files[0]),
            int(files[1]),
            _a_number(head[4] if len(head) > 4 else ""),
            _a_number(files[2] if len(files) > 2 else ""),
            " ".join(files[4:]) if len(files) > 4 else NO_GRACE,
        )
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
    ceiling: str = SOFT_CEILING

    @property
    def fits(self) -> bool:
        return (
            self.used_bytes + self.bytes <= self.allowed_bytes
            and self.used_files + self.files <= self.allowed_files
        )


def projected_peak(
    rows: Sequence[SnapshotRow], window: int, reading: QuotaReading, over_soft: str = ""
) -> Projection:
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
    allowed_bytes, allowed_files, ceiling = quota_ceiling(reading, over_soft)
    return Projection(
        window=window,
        bytes=peak,
        files=files,
        allowed_bytes=allowed_bytes,
        allowed_files=allowed_files,
        used_bytes=reading.kilobytes * 1024,
        used_files=reading.files,
        ceiling=ceiling,
    )


def choose_window(
    rows: Sequence[SnapshotRow],
    reading: QuotaReading,
    window_max: int = WINDOW_LIMIT,
    over_soft: str = "",
) -> tuple[int, list[Projection]]:
    """The largest window, at most ``window_max`` and six, whose peak fits; 0 when none does."""
    if not 1 <= window_max <= WINDOW_LIMIT:
        raise ValueError(f"the window is 1 to {WINDOW_LIMIT}, not {window_max}")
    projections = [projected_peak(rows, k, reading, over_soft) for k in range(1, window_max + 1)]
    fitting = [p.window for p in projections if p.fits]
    return (max(fitting) if fitting else 0), projections


def _gib(n: int) -> str:
    return f"{n / 2**30:,.1f} GiB"


def preflight_lines(
    rows: Sequence[SnapshotRow], reading: QuotaReading, window_max: int, over_soft: str = ""
) -> tuple[int, list[str]]:
    """The window and the log lines that report the reading, any declared exception to the
    soft quota and each projection."""
    window, projections = choose_window(rows, reading, window_max, over_soft)
    lines = [
        f"QUOTA {reading.fileset} used {reading.kilobytes * 1024:,} bytes"
        f" ({_gib(reading.kilobytes * 1024)}) of a soft quota of"
        f" {_gib(reading.kilobytes_quota * 1024)}, {reading.files:,} files of {reading.files_quota:,}"
        f", a hard limit of {_gib(reading.kilobytes_limit * 1024)} and"
        f" {reading.files_limit:,} files, grace {reading.grace!r}"
    ]
    if over_soft:
        held = projections[0].ceiling == HARD_CEILING
        lines.append(
            f"QUOTA_EXCEPTION {'held' if held else 'not held'} ({over_soft}): the peak is"
            f" measured against {QUOTA_SHARE:.0%} of the {projections[0].ceiling};"
            f" the grace above the soft quota reads {reading.grace!r} and"
            f" {GRACE_DAYS_NEEDED} days are needed"
        )
    for p in projections:
        lines.append(
            f"PROJECTED_PEAK window {p.window}: {_gib(p.bytes)} and {p.files:,} files more,"
            f" so {_gib(p.used_bytes + p.bytes)} of {_gib(p.allowed_bytes)} and"
            f" {p.used_files + p.files:,} of {p.allowed_files:,} files allowed"
            f" ({QUOTA_SHARE:.0%} of the {p.ceiling}): {'fits' if p.fits else 'does not fit'}"
        )
    lines.append(f"WINDOW {window} of at most {window_max}, {len(rows)} releases to process")
    return window, lines
