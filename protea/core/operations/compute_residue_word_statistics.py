"""Compute the word statistics of a photo's member sequences and declare the standardised residue words over them.

The label-free statistics the standardised residue words standardise a protein's words of five
by (:mod:`protea.core.residue_word_statistics`, ADR-D71): over the photo's member sequences,
each distinct sequence once, each word's mean and standard deviation of its frequency. A job on
``protea.jobs``.

THE POPULATION is read from the store, as the photo's loader wrote it: the distinct md5s of the
photo's members (``cut_photo_member.sequence_md5``) that the ``sequence`` table holds, each
sequence checked against its md5, in the order of their length and then their md5. Its record
names the photo (cut, kind, manifest sha256), its members, its member sequences and the sha256 of
their md5s, sorted, one per line: the population the photo's files give, so the statistics and
their sha256 are the ones the photo's files give too (``tests/test_standardised_residue_words.py``
holds the two equal on a fixture photo).

IN BOUNDED MEMORY. The sequences are streamed in their order and summed in batches of 16,384,
each counted in slices of about four million residues (:class:`WordStatisticsSums`), so the run
holds one batch of sequences, the sums of the 3,200,000 words of five and one slice's counts.
Measured at the photo of cut 211 loaded in a test database (1,530,992 members, 1,331,813 member
sequences): 80 seconds, and 0.7 GB at its peak above the process it ran in, inside the 2 GB
of a ``protea.jobs`` worker.

WHAT IT WRITES, in the artifact store and nowhere else (no table, no migration):

.. list-table::
   :header-rows: 1
   :widths: 45 55

   * - Key
     - What
   * - ``residue-word-statistics/<sha256>/word-statistics.parquet``
     - Every population word's code, holders, mean and standard deviation.
   * - ``residue-word-statistics/<sha256>/word-statistics.json``
     - Their record: the population, the word length, the offset, the counts, the parquet's
       sha256, the job and the code revision.
   * - ``standardised-residue-words/<sha256>/declaration.json``
     - The declaration of the configuration over them (the alphabet, the word length, the
       offset, the statistics' sha256, the photo's cut and manifest sha256), named by its own
       sha256, which the configuration's ``model_name`` carries.

Statistics already in the store under the same sha256 are read back, verified and kept, so
asking again writes nothing new. The result names both sha256 values, their keys and URIs, the
configuration's ``model_name`` and id, and the body of ``POST /embeddings/configs`` that
registers it (kind ``pretrained``, no training release).

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``cut_photo_id``
     - The photo whose distinct member sequences are the population.
"""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from pydantic import field_validator
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from protea.core.code_revision import code_revision
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.residue_word_fingerprint import ALPHABET
from protea.core.residue_word_statistics import (
    STANDARD_DEVIATION_OFFSET,
    STATISTICS_BATCH_ROWS,
    WordStatistics,
    WordStatisticsRefused,
    WordStatisticsSums,
    canonical_json,
    population_batches,
    read_statistics,
    record_key,
    statistics_key,
    statistics_parquet,
    statistics_sha256,
)
from protea.core.standardised_residue_words import (
    WORD_LENGTH,
    configuration,
    configuration_id,
    declaration,
    declaration_key,
    declaration_sha256,
    model_name,
)
from protea.core.utils import contract_payload, job_id_from_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto, CutPhotoMember
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from protea.infrastructure.settings import load_settings
from protea.infrastructure.storage import get_artifact_store

__all__ = [
    "ComputeResidueWordStatisticsOperation",
    "ComputeResidueWordStatisticsPayload",
    "population_record",
    "population_sequences",
]

_EVENT = "compute_residue_word_statistics"
#: Rows the store streams at a time: sequences of a few hundred residues each.
_STREAM_ROWS = 2_000


class ComputeResidueWordStatisticsPayload(ProteaPayload, frozen=True):
    """The photo whose member sequences are the population."""

    cut_photo_id: str

    @field_validator("cut_photo_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str:
        return str(uuid.UUID(str(v)))

    @property
    def photo_id(self) -> uuid.UUID:
        return uuid.UUID(self.cut_photo_id)


def _store() -> Any:
    return get_artifact_store(load_settings(Path(__file__).resolve().parents[3]))


def _member_md5s(photo_id: uuid.UUID) -> Any:
    """The distinct md5s of the photo's members the ``sequence`` table holds."""
    return (
        select(CutPhotoMember.sequence_md5)
        .join(Sequence, Sequence.sequence_hash == CutPhotoMember.sequence_md5)
        .where(CutPhotoMember.photo_id == photo_id)
        .distinct()
    )


def population_record(session: Session, photo: CutPhoto) -> dict[str, Any]:
    """The population's record: the photo, its members, its member sequences and their md5s' sha256."""
    members = session.execute(
        select(func.count()).where(CutPhotoMember.photo_id == photo.id)
    ).scalar_one()
    listing = hashlib.sha256()
    sequences = 0
    md5s = _member_md5s(photo.id).subquery()
    ordered = select(md5s.c.sequence_md5).order_by(md5s.c.sequence_md5.collate("C"))
    for md5 in session.execute(ordered.execution_options(yield_per=100_000)).scalars():
        listing.update(f"{md5}\n".encode("ascii"))
        sequences += 1
    return {
        "cut_release": int(photo.cut_release),
        "kind": photo.kind,
        "photo_manifest_sha256": photo.manifest_sha256,
        "members": int(members),
        "member_sequences": sequences,
        "member_sequences_sha256": listing.hexdigest(),
    }


def population_sequences(session: Session, photo_id: uuid.UUID) -> Iterator[str]:
    """The population's sequences, streamed by length and then md5, each checked against its md5."""
    query = (
        select(Sequence.sequence_hash, Sequence.sequence)
        .where(Sequence.sequence_hash.in_(_member_md5s(photo_id).scalar_subquery()))
        .order_by(func.length(Sequence.sequence), Sequence.sequence_hash.collate("C"))
    )
    for md5, residues in session.execute(query.execution_options(yield_per=_STREAM_ROWS)):
        if hashlib.md5(residues.encode(), usedforsecurity=False).hexdigest() != md5:
            raise WordStatisticsRefused(f"the sequence stored under {md5} does not hash to it")
        yield residues


def _summed(session: Session, photo: CutPhoto, expected: int, emit: EmitFn) -> WordStatistics:
    """The population's statistics, summed batch by batch, with an event at each tenth."""
    sums = WordStatisticsSums(WORD_LENGTH)
    batches = max(1, -(-expected // STATISTICS_BATCH_ROWS))
    reported = -1
    for done, batch in enumerate(population_batches(population_sequences(session, photo.id)), 1):
        sums.add_batch(batch)
        if done * 10 // batches > reported:
            reported = done * 10 // batches
            fields = {"batches_done": done, "batches": batches, "proteins": sums.proteins}
            emit(f"{_EVENT}.progress", None, fields, "info")
    if sums.proteins != expected:
        raise WordStatisticsRefused(
            f"the store streamed {sums.proteins:,} member sequences of the photo of cut "
            f"{photo.cut_release} where it listed {expected:,}"
        )
    return sums.statistics()


def _record(
    digest: str, population: dict[str, Any], statistics: WordStatistics, parquet: bytes, job: Any
) -> dict[str, Any]:
    return {
        "statistics_sha256": digest,
        "population": population,
        "alphabet": ALPHABET,
        "word_length": WORD_LENGTH,
        "words": len(ALPHABET) ** WORD_LENGTH,
        "population_words": len(statistics.words),
        "proteins": statistics.proteins,
        "standard_deviation_offset": STANDARD_DEVIATION_OFFSET,
        "statistics_batch_rows": STATISTICS_BATCH_ROWS,
        "parquet_sha256": hashlib.sha256(parquet).hexdigest(),
        "job_id": None if job is None else str(job),
        "code_revision": code_revision(),
    }


def _write(
    store: Any, statistics: WordStatistics, population: dict[str, Any], job: Any
) -> tuple[str, dict[str, Any], bool]:
    """Put the statistics and their record in the store under their sha256, unless already there.

    Returns the sha256, the record and whether anything was written. Statistics the store
    already holds under the sha256 are read back and verified, and their record is kept.
    """
    digest = statistics_sha256(statistics, population)
    if store.exists(statistics_key(digest)) and store.exists(record_key(digest)):
        return digest, read_statistics(store, digest)[1], False
    parquet = statistics_parquet(statistics)
    record = _record(digest, population, statistics, parquet, job)
    store.put(statistics_key(digest), parquet)
    store.put(record_key(digest), (json.dumps(record, indent=1) + "\n").encode("ascii"))
    return digest, record, True


class ComputeResidueWordStatisticsOperation:
    """Measure one photo's word statistics, without labels, and declare the words over them."""

    name = "compute_residue_word_statistics"
    description = (
        "Compute the word statistics of a photo's distinct member sequences (each word of five "
        "residues' mean and standard deviation of its frequency), streamed from the store in "
        "bounded memory, and store them and the declaration of the standardised residue words "
        "over them in the artifact store under their sha256."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        photo = str(payload.get("cut_photo_id", ""))[:8]
        return f"word statistics of photo {photo}" if photo else ""

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ComputeResidueWordStatisticsPayload.model_validate(contract_payload(payload))
        started = time.monotonic()
        photo = session.get(CutPhoto, p.photo_id)
        if photo is None:
            raise WordStatisticsRefused(f"no cut photo {p.photo_id}")
        population = population_record(session, photo)
        if population["member_sequences"] == 0:
            raise WordStatisticsRefused(
                f"the photo of cut {photo.cut_release} has no member sequence the store holds"
            )
        emit(f"{_EVENT}.population", None, population, "info")
        statistics = _summed(session, photo, population["member_sequences"], emit)
        store, job = _store(), job_id_from_payload(payload)
        digest, record, written = _write(store, statistics, population, job)
        declared = declaration(digest, population)
        named = declaration_sha256(declared)
        declaration_uri = store.put(declaration_key(named), canonical_json(declared))
        result = {
            "statistics_sha256": digest,
            "statistics_key": statistics_key(digest),
            "statistics_uri": store.url(statistics_key(digest)),
            "record_key": record_key(digest),
            "written": written,
            "declaration_sha256": named,
            "declaration_key": declaration_key(named),
            "declaration_uri": str(declaration_uri),
            "model_name": model_name(named),
            "embedding_config_id": str(configuration_id(named)),
            "configuration": configuration(declared, len(statistics.words)),
            "population": population,
            "population_words": len(statistics.words),
            "proteins": statistics.proteins,
            "parquet_sha256": record["parquet_sha256"],
            "seconds": round(time.monotonic() - started),
        }
        summary = {key: value for key, value in result.items() if key != "configuration"}
        emit(f"{_EVENT}.done", None, summary, "info")
        return OperationResult(result=result)
