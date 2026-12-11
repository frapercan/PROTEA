"""What the evidence-token export reads: the records behind a window's rows, batch by batch.

The records are the ones the trees over the sources read
(:mod:`protea.core.operations._reranker_source_rows`), read here as rows rather than folded
into columns:

- a nearest-neighbour set's donor ledgers (``go_prediction``'s ``donor_*`` arrays, one entry
  per distinct donor carrying the row's term; a row retrieved before the ledger existed
  names its one donor), read from the set the scores were retrieved for when the set
  records one (``meta.scored_from``), as the trees read each row's closest donor;
- the t0 photo's rows of the targets and of their donors, each with its evidence channel
  under the photo's own channel table (``evidence_channel_of``, with the member's review
  state at the cut), as every reader of a photo's channels reads it;
- a raw set's restored scores on the window, kept as the trees keep them;
- the photo's members (taxon, sequence), the size of each reference at the cut and the
  sequences, for the extras.

Every read is in a full order of its rows' values (text in code-point order), so an export
is written byte for byte again whatever order the database returns rows in. Nothing here
reads a window's truth.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
import pandas as pd
from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core.evidence_tokens.links import pair_keys
from protea.core.operating_point.hierarchy import restore_with_counts
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_rows import protein_batches, stored_score_batches
from protea.core.operations._reranker_source_rows import DONOR_KINDS, RawFrame, RawInput
from protea.core.operations.fit_regime_calibration import lower_scores
from protea.infrastructure.orm.models.job import Job, JobStatus

#: Targets read and written at once: a batch's tokens stay a few hundred megabytes.
TARGETS_PER_BATCH = 500

#: The accessions' rows of a photo, each with its channel under the photo's channel table.
#: The table classifies each distinct (code, reference, with/from, review state) once; a
#: missing reference or with/from is keyed as the empty string, which ``evidence_channel_of``
#: reads alike, and a key the table does not list has no channel (NULL).
_PHOTO_ROWS = (
    "WITH found AS ("
    "SELECT pga.protein_accession AS accession, gt.go_id, pga.evidence_code AS code, "
    "pga.db_reference, pga.with_from, coalesce(m.superset, false) AS reviewed, "
    "(pga.qualifier IS NOT NULL AND pga.qualifier LIKE '%NOT%') AS negated "
    "FROM protein_go_annotation pga JOIN go_term gt ON gt.id = pga.go_term_id "
    "LEFT JOIN cut_photo_member m ON m.photo_id = :photo AND m.accession = pga.protein_accession "
    "WHERE pga.annotation_set_id = :s AND pga.protein_accession = ANY(:a)"
    "), keys AS ("
    "SELECT DISTINCT coalesce(code, '') AS code, coalesce(db_reference, '') AS reference, "
    "coalesce(with_from, '') AS with_from, reviewed FROM found"
    "), classified AS ("
    "SELECT code, reference, with_from, reviewed, "
    "evidence_channel_of(:table, code, reference, with_from, reviewed) AS channel FROM keys"
    ") "
    "SELECT f.accession, f.go_id, f.code, f.db_reference, f.with_from, f.reviewed, f.negated, "
    "c.channel FROM found f JOIN classified c ON c.code = coalesce(f.code, '') "
    "AND c.reference = coalesce(f.db_reference, '') "
    "AND c.with_from = coalesce(f.with_from, '') AND c.reviewed = f.reviewed "
    'ORDER BY f.accession COLLATE "C", f.go_id COLLATE "C", f.code COLLATE "C", '
    'f.db_reference COLLATE "C", f.with_from COLLATE "C", f.reviewed, f.negated'
)

#: A neighbour set's ledger rows of some queries, in a full order of their values: by query,
#: term, retrieval rank, distance and donor, then the donor arrays.
_LEDGER = (
    "SELECT p.protein_accession, t.go_id, p.ref_protein_accession, p.k_position, "
    "p.sequence_rank, p.distance, p.donor_accessions, p.donor_k_positions, "
    "p.donor_sequence_ranks, p.donor_distances "
    "FROM go_prediction p JOIN go_term t ON t.id = p.go_term_id "
    "WHERE p.prediction_set_id = :s AND p.protein_accession = ANY(:a) "
    'ORDER BY p.protein_accession COLLATE "C", t.go_id COLLATE "C", p.k_position, '
    'p.distance, p.ref_protein_accession COLLATE "C", p.sequence_rank, '
    'p.donor_accessions COLLATE "C", p.donor_k_positions, p.donor_sequence_ranks, '
    "p.donor_distances"
)

#: The recorded result of a job that succeeded: the fields of its last ``job.succeeded`` event.
_SUCCEEDED = (
    "SELECT fields FROM job_event WHERE job_id = :j AND event = 'job.succeeded' "
    "ORDER BY id DESC LIMIT 1"
)

_MEMBERS = (
    "SELECT accession, taxon_id, sequence_md5 FROM cut_photo_member "
    "WHERE photo_id = :p AND accession = ANY(:a)"
)

_REFERENCE_SIZES = (
    "SELECT db_reference, count(DISTINCT protein_accession) FROM protein_go_annotation "
    "WHERE annotation_set_id = :s AND db_reference IS NOT NULL GROUP BY db_reference"
)

_SEQUENCES = "SELECT sequence_hash, sequence FROM sequence WHERE sequence_hash = ANY(:m)"

_EDGES = (
    "SELECT child.go_id, parent.go_id FROM go_term_relationship rel "
    "JOIN go_term child ON child.id = rel.child_go_term_id "
    "JOIN go_term parent ON parent.id = rel.parent_go_term_id "
    "WHERE rel.ontology_snapshot_id = :s AND rel.relation_type IN ('is_a', 'part_of')"
)

_RECIPE = (
    "SELECT m.recipe FROM prediction_set ps JOIN method m ON m.id = ps.method_id WHERE ps.id = :s"
)

#: The trees' export, the one operation whose job names the stack and the rows.
TREES_EXPORT = "export_reranker_dataset_from_sources"

#: The columns of a photo's rows, as :func:`photo_rows` gives them.
PHOTO_ROW_COLUMNS: tuple[str, ...] = (
    "accession",
    "go_id",
    "evidence_code",
    "db_reference",
    "with_from",
    "reviewed",
    "negated",
    "evidence_channel",
)

#: The columns of a ledger's entries, as :func:`ledger_entries` gives them.
ENTRY_COLUMNS: tuple[str, ...] = (
    "accession",
    "go_id",
    "donor",
    "rank",
    "sequence_rank",
    "distance",
)


def target_batches(targets: Sequence[str], size: int = TARGETS_PER_BATCH) -> Iterator[list[str]]:
    """The targets in sorted order, ``size`` at a time."""
    ordered = sorted(set(targets))
    for start in range(0, len(ordered), size):
        yield ordered[start : start + size]


def trees_export_payload(session: Session, job_id: str, manifest_sha256: str) -> dict[str, Any]:
    """The payload of the trees' export a job ran, refused unless it wrote ``manifest_sha256``.

    The job must have run the trees' export and succeeded, and its recorded result (its
    last ``job.succeeded`` event) must name ``manifest_sha256`` as the manifest it wrote:
    a token export follows the export its job wrote, and no other.
    """
    job = session.get(Job, uuid.UUID(str(job_id)))
    if job is None:
        raise CalibrationRefused(f"job {job_id} is not in job")
    if job.operation != TREES_EXPORT:
        raise CalibrationRefused(
            f"job {job_id} ran {job.operation!r}; the rows are the trees' export ({TREES_EXPORT})"
        )
    if job.status != JobStatus.SUCCEEDED:
        raise CalibrationRefused(f"job {job_id} has status {job.status}, not succeeded")
    fields = session.execute(text(_SUCCEEDED), {"j": job.id}).scalar_one_or_none() or {}
    recorded = (fields.get("result") or {}).get("manifest_sha256")
    if recorded != manifest_sha256:
        raise CalibrationRefused(
            f"job {job_id} recorded the manifest {recorded}, not {manifest_sha256}; the tokens "
            "follow the export the job wrote"
        )
    return dict(job.payload or {})


def photo_rows(session: Session, photo: Any, accessions: Sequence[str]) -> pd.DataFrame:
    """The accessions' rows in the photo's annotation set, each with its evidence channel.

    The channel is the photo's channel table's (``evidence_channel_of`` with the photo's
    ``channel_table_sha256`` and the member's review state at the cut); a row whose key the
    table does not list has none (None), which the export counts. ``NOT`` rows are kept and
    flagged (``negated``). The rows come in a full order of their values.
    """
    rows = session.execute(
        text(_PHOTO_ROWS),
        {
            "table": photo.channel_table_sha256,
            "photo": photo.id,
            "s": photo.annotation_set_id,
            "a": sorted(set(accessions)),
        },
    ).all()
    frame = pd.DataFrame(rows, columns=list(PHOTO_ROW_COLUMNS))
    frame["evidence_channel"] = (
        frame["evidence_channel"].astype(object).where(frame["evidence_channel"].notna(), None)
    )
    frame["reviewed"] = frame["reviewed"].astype(bool)
    frame["negated"] = frame["negated"].astype(bool)
    return frame


def _entries_of(row: Sequence[Any]) -> list[tuple[Any, ...]]:
    """One ledger row's entries: ``(donor, rank, sequence rank, distance)`` each."""
    _, _, ref, k, sequence_rank, distance, donors, ranks, sequence_ranks, distances = row
    if donors is None:
        return [(ref, k, sequence_rank, distance)]
    sequence_ranks = sequence_ranks or [None] * len(donors)
    return list(zip(donors, ranks, sequence_ranks, distances, strict=True))


def entries_of(rows: Sequence[Sequence[Any]], set_id: str) -> pd.DataFrame:
    """Ledger rows as entries (:data:`ENTRY_COLUMNS`), one per (query, term, donor).

    ``rows`` are the ledger query's rows, in its order. Refused when an entry names its
    query as its donor (no query is its own donor, so such a set was retrieved without
    excluding its queries), and when a (query, term) names a donor twice (a ledger names
    each donor once).
    """
    found: list[tuple[Any, ...]] = []
    for row in rows:
        accession, go_id = str(row[0]), str(row[1])
        for donor, rank, sequence_rank, distance in _entries_of(row):
            found.append((accession, go_id, str(donor), rank, sequence_rank, distance))
    entries = pd.DataFrame(found, columns=list(ENTRY_COLUMNS))
    own = entries["accession"] == entries["donor"]
    if own.any():
        first = entries.loc[own].iloc[0]
        raise CalibrationRefused(
            f"set {set_id} names {int(own.sum())} queries as their own donor (first "
            f"{first['accession']} at {first['go_id']}); no query is its own donor, so the set "
            "is one retrieved without excluding its queries"
        )
    twice = entries.duplicated(["accession", "go_id", "donor"])
    if twice.any():
        first = entries.loc[twice].iloc[0]
        raise CalibrationRefused(
            f"set {set_id} names donor {first['donor']} twice for {first['accession']} at "
            f"{first['go_id']} ({int(twice.sum())} repeated entries); a ledger names each donor "
            "once per (query, term)"
        )
    return entries


def ledger_entries(session: Session, set_id: str, targets: Sequence[str]) -> pd.DataFrame:
    """Every ledger entry of the set's rows on ``targets`` (:func:`entries_of`)."""
    rows = session.execute(text(_LEDGER), {"s": set_id, "a": sorted(set(targets))}).all()
    return entries_of(rows, set_id)


def ledger_set(row: Mapping[str, Any]) -> str:
    """The set whose ledgers a neighbour set's rows read: the one it was scored from, or itself."""
    scored_from = (row.get("meta") or {}).get("scored_from")
    return str(scored_from or row["id"])


def members(session: Session, photo: Any, accessions: Sequence[str]) -> pd.DataFrame:
    """The accessions' taxon and sequence in the photo (``accession``, ``taxon_id``, ``md5``)."""
    rows = session.execute(text(_MEMBERS), {"p": photo.id, "a": sorted(set(accessions))}).all()
    return pd.DataFrame(rows, columns=["accession", "taxon_id", "md5"])


def reference_sizes(session: Session, photo: Any) -> dict[str, int]:
    """How many proteins of the photo's annotation set each reference annotates."""
    rows = session.execute(text(_REFERENCE_SIZES), {"s": photo.annotation_set_id})
    return {str(reference): int(count) for reference, count in rows}


def sequences(session: Session, md5s: Sequence[str]) -> dict[str, str]:
    """The sequences of ``md5s`` the store holds, by md5."""
    rows = session.execute(text(_SEQUENCES), {"m": sorted(set(md5s))})
    return {str(md5): str(sequence) for md5, sequence in rows}


def direct_parents(session: Session, snapshot_id: Any) -> dict[str, set[str]]:
    """Each term's direct ``is_a`` and ``part_of`` parents in an ontology snapshot."""
    parents: dict[str, set[str]] = {}
    for child, parent in session.execute(text(_EDGES), {"s": snapshot_id}):
        parents.setdefault(str(child), set()).add(str(parent))
    return parents


def set_recipe(session: Session, set_id: str) -> dict[str, Any]:
    """The recipe of the method that wrote a set; empty for a set of no method."""
    found = session.execute(text(_RECIPE), {"s": set_id}).scalar_one_or_none()
    return dict(found or {})


@dataclass(frozen=True)
class RawRows:
    """One sub-source's restored raw rows the window keeps, by sorted (protein, term) key."""

    keys: np.ndarray
    raw: np.ndarray

    def at(self, keys: np.ndarray) -> np.ndarray:
        """The raw score at each of ``keys``, NaN where the window keeps no row."""
        if self.keys.size == 0:
            return np.full(keys.size, np.nan)
        at = np.minimum(np.searchsorted(self.keys, keys), self.keys.size - 1)
        return np.where(self.keys[at] == keys, self.raw[at], np.nan)


def raw_rows(session: Session, frame: RawFrame, source: RawInput) -> RawRows:
    """A sub-source's raw set on the window, restored and kept as the trees read it.

    The rows of :func:`~protea.core.operations._reranker_source_rows.read_raw`, without
    the attributes the tokens carry themselves.
    """
    side = frame.side
    if source.set_id is not None:
        batches = stored_score_batches(session, source.set_id, side.targets)
    elif source.out_of_fold is not None and source.kind not in DONOR_KINDS:
        lower = source.out_of_fold
        batches = protein_batches(lower_scores(lower.lower, lower.label, str(side.window.id)))
    else:
        raise CalibrationRefused(f"a {source.kind} sub-source is read from a stored set")
    keys: list[np.ndarray] = []
    raw: list[np.ndarray] = []
    for batch in batches:
        restored, _ = restore_with_counts(batch, side.ancestry)
        proteins, terms, scores = frame.keep(restored)
        keys.append(pair_keys(proteins, terms))
        raw.append(scores)
    joined = np.concatenate(keys) if keys else np.zeros(0, np.int64)
    order = np.argsort(joined, kind="stable")
    values = np.concatenate(raw) if raw else np.zeros(0)
    return RawRows(joined[order], values[order])


__all__ = [
    "ENTRY_COLUMNS",
    "PHOTO_ROW_COLUMNS",
    "TARGETS_PER_BATCH",
    "TREES_EXPORT",
    "RawRows",
    "direct_parents",
    "entries_of",
    "ledger_entries",
    "ledger_set",
    "members",
    "photo_rows",
    "raw_rows",
    "reference_sizes",
    "sequences",
    "set_recipe",
    "target_batches",
    "trees_export_payload",
]
