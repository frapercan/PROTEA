"""The flat-file passes a protein facts store's job runs before it builds (addendum 8.3).

A photo built before this revision holds a secondary-accession record without protein
facts, and the series wrapper does not build a photo again. For such a snapshot the
declared list names the paired archive (``uniprot_archive``, held or fetched again) and the
folder the pass writes to (``flat_file_pass``); :func:`run_missing_passes` runs the pass
there (:func:`protea.core.cut_photo.secondaries.secondaries_pass`), one per folder, a few
at once. The archive must hash as the photo records it, the release and its publication
date are the photo's, and the cut is the snapshot's, so the pass refuses a release
published after it. A pass writes into its own folder, never into a photo: a snapshot
that names an archive and no folder is refused. A folder whose record already holds
protein facts of that archive is left as it is.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import multiprocessing
from collections.abc import Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from protea.core.cut_photo.measure import PassSource
from protea.core.cut_photo.secondaries import secondaries_pass
from protea.core.protein_facts.sources import (
    FactsSource,
    ProteinFactsRefused,
    pass_record,
    photo_manifest,
)


@dataclass(frozen=True)
class PassJob:
    """One flat-file pass to run: the archive, where it writes and what it must be."""

    archive: Path
    source: PassSource
    source_url: str
    expected_sha256: str


def _done(source: FactsSource, uniprot: dict[str, Any]) -> bool:
    try:
        pass_record(source, uniprot)
    except ProteinFactsRefused:
        return False
    return True


def missing_passes(sources: Sequence[FactsSource]) -> list[PassJob]:
    """The passes the list asks for and its folders do not hold yet, one per folder."""
    jobs: dict[Path, PassJob] = {}
    for source in sources:
        if source.uniprot_archive is None:
            continue
        if source.flat_file_pass is None:
            raise ProteinFactsRefused(
                f"snapshot {source.release} names an archive and no flat_file_pass folder: "
                "a pass never writes into a photo"
            )
        photo = photo_manifest(source)
        uniprot = dict(photo["sources"]["uniprot"])
        if _done(source, uniprot):
            continue
        job = PassJob(
            archive=source.uniprot_archive,
            source=PassSource(
                release=str(uniprot["release"]),
                published=date.fromisoformat(str(uniprot["published"])),
                cut_release=source.release,
                cut_date=date.fromisoformat(str(photo["cut_date"])),
                out=source.flat_file_pass,
            ),
            source_url=str(uniprot.get("url", "")),
            expected_sha256=str(uniprot["archive_sha256"]),
        )
        earlier = jobs.get(source.flat_file_pass)
        if earlier is not None and (earlier.archive, earlier.expected_sha256) != (
            job.archive,
            job.expected_sha256,
        ):
            raise ProteinFactsRefused(
                f"{source.flat_file_pass} is declared for two archives: "
                f"{earlier.archive} and {job.archive}"
            )
        jobs.setdefault(source.flat_file_pass, job)
    return [jobs[folder] for folder in sorted(jobs)]


def _run(job: PassJob) -> dict[str, Any]:
    record = secondaries_pass(
        job.archive, job.source, source_url=job.source_url, expected_sha256=job.expected_sha256
    )
    return {
        "folder": str(job.source.out),
        "release": record["release"],
        "entries": record.get("entries"),
        "facts": record.get("protein_facts", {}).get("facts"),
    }


def run_missing_passes(sources: Sequence[FactsSource], workers: int) -> list[dict[str, Any]]:
    """Run every missing pass, ``workers`` at once; what each wrote, in folder order.

    The workers are started fresh (``spawn``), never forked from a process whose Arrow
    threads may hold a lock.
    """
    jobs = missing_passes(sources)
    if workers <= 1 or len(jobs) <= 1:
        return [_run(job) for job in jobs]
    context = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(max_workers=workers, mp_context=context) as pool:
        return list(pool.map(_run, jobs))


__all__ = ["PassJob", "missing_passes", "run_missing_passes"]
