"""Three fitting windows and a selection window, for the calibration operations.

Four full photos (cuts 160, 177, 194 and 211) hold the same members: nine targets
``G1`` to ``G9`` (Swiss-Prot, no experimental row at any cut, so every pair of theirs is
in the no-knowledge category) and three donors ``D1`` to ``D3`` (truth and Swiss-Prot,
with experimental rows). Each photo has its own ontology snapshot over the terms of
:data:`tests.helpers.native_methods.TERMS`, its corpus, its homology table (its hits in a
local store) and its self scores. Four windows open on them: 160 to 194, 177 to 205 and
194 to 211 (role ``training``, the fitting windows) and 211 to 227 (role
``validation``, the selection window). Every window holds the same truth (each target
gains biological-process terms only), declares its targets, places them and has its
information-accretion set: a table on its own graph counted on its opening corpus,
stored as a local file.

The targets' folds under the ladder's seed (:data:`FOLDS`) cover four of the five folds,
and every target's candidate rows in biological process hold both a gained and a
missed term, so the only cell scored, no knowledge in biological process, never lacks a
positive or a negative in a training part of the cross-validation.

On the fitting photos every target hits ``D1`` and ``D2`` at 80 % identity over 100
residues, and ``N1`` (a UniRef neighbour with no row, a donor of nothing) at 95 %; on the
selection photo it hits ``D1`` at 95 % and ``D2`` at 30 %, identity bands no fitting window
holds.

Built ``knowing``, every target also holds :data:`KNOWN_AT_T0` at every cut, a term of
molecular function and one of cellular component, as a truth member (every protein with
an experimental row is one): its gains in biological process are then of limited
knowledge, the only cell scored, so a source that reads what a target already knows,
such as co-annotation from known terms, has rows to calibrate.
"""

from __future__ import annotations

import hashlib
import io
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.calibration.folds import group_fold
from protea.core.evaluation import (
    EvaluationData,
    groundtruth_key_for,
    serialize_evaluation_data_to_parquet,
)
from protea.core.operations._evidence_channel_store import store_channels
from protea.core.query_population import population_of
from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.homology_self_scores import HomologySelfScores
from protea.infrastructure.orm.models.annotation.homology_table import HomologyTable
from protea.infrastructure.orm.models.annotation.information_accretion_set import (
    InformationAccretionSet,
)
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation
from protea.infrastructure.orm.models.annotation.window_placement import (
    WindowPlacement,
    WindowPlacementTarget,
)
from protea.infrastructure.orm.models.protein.protein import Protein
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from protea.infrastructure.storage.local import LocalFsArtifactStore
from tests.helpers.cut_photos import make_job, make_photo, member
from tests.helpers.native_methods import TERMS, _ontology

#: The ladder's fold seed and count.
SEED = "ladder-folds-1"
COUNT = 5

#: The fitting windows (opening and closing cut) and the selection window.
FITTING: tuple[tuple[int, int], ...] = ((160, 194), (177, 205), (194, 211))
SELECTION: tuple[int, int] = (211, 227)

TARGETS: tuple[str, ...] = tuple(f"G{i}" for i in range(1, 10))
DONORS: tuple[str, ...] = ("D1", "D2", "D3")
#: A UniRef neighbour with no row at any cut: hit by every target, a donor of nothing.
NEIGHBOUR = "N1"

#: Each member's sequence: distinct, so every member is its own protein group.
_RESIDUES = "ACDEFGHIKLNPQRSTVWY"
SEQUENCES: dict[str, str] = {
    accession: "M" + _RESIDUES[i] * (99 + i)
    for i, accession in enumerate((*TARGETS, *DONORS, NEIGHBOUR))
}

#: The targets' folds under the ladder's seed: four of the five folds hold targets.
FOLDS: dict[str, int] = {a: group_fold(a, SEED, COUNT) for a in TARGETS}

#: The donors' experimental rows at every cut: (protein, term, code).
ROWS: tuple[tuple[str, str, str], ...] = (
    ("D1", "GO:0000002", "IMP"),
    ("D1", "GO:0000006", "IPI"),
    ("D2", "GO:0000005", "IDA"),
    ("D3", "GO:0000005", "IDA"),
    ("D3", "GO:0000004", "IDA"),
)

#: What every target holds at every cut in a world built ``knowing``: (term, code).
KNOWN_AT_T0: tuple[tuple[str, str], ...] = (("GO:0000006", "IDA"), ("GO:0000004", "IDA"))

#: Each target's gains between the cuts of every window, in biological process only:
#: the odd ones gain GO:0000005, the even ones GO:0000002 and its parent.
GAINS: dict[str, set[str]] = {
    target: ({"GO:0000005"} if i % 2 else {"GO:0000002", "GO:0000001"})
    for i, target in enumerate(TARGETS, start=1)
}

#: The hits of every target on the fitting photos and on the selection photo:
#: (donor, fident, alnlen, evalue, bits).
FITTING_HITS: tuple[tuple[str, float, int, float, float], ...] = (
    ("D1", 0.8, 100, 1e-30, 150.0),
    ("D2", 0.8, 100, 1e-25, 140.0),
    (NEIGHBOUR, 0.95, 100, 1e-45, 190.0),
)
SELECTION_HITS: tuple[tuple[str, float, int, float, float], ...] = (
    ("D1", 0.95, 100, 1e-40, 180.0),
    ("D2", 0.3, 100, 1e-3, 40.0),
)


def md5(accession: str) -> str:
    return hashlib.md5(SEQUENCES[accession].encode()).hexdigest()


def _sha256(blob: bytes) -> str:
    return hashlib.sha256(blob).hexdigest()


@dataclass
class CalibrationWorld:
    """The photos by cut, the windows in order (the fitting ones, then the selection one)."""

    photos: dict[int, CutPhoto]
    fitting: list[EvaluationSet]
    selection: EvaluationSet
    store: LocalFsArtifactStore
    root: Path
    term_ids: dict[int, dict[str, int]] = field(default_factory=dict)
    accretion: dict[str, str] = field(default_factory=dict)

    @property
    def windows(self) -> list[EvaluationSet]:
        return [*self.fitting, self.selection]

    def fit_window_ids(self) -> list[str]:
        return [str(w.id) for w in self.fitting]

    def fit_accretion(self) -> dict[str, str]:
        """The fitting windows' information-accretion sets, by window: a fit's weighting."""
        return {window: self.accretion[window] for window in self.fit_window_ids()}


def _members(knowing: bool) -> list[Any]:
    targets = "ts" if knowing else "s"
    flags = {**dict.fromkeys(TARGETS, targets), **dict.fromkeys(DONORS, "ts"), NEIGHBOUR: "n"}
    return [member(a, flags[a], residues=SEQUENCES[a]) for a in (*TARGETS, *DONORS, NEIGHBOUR)]


def _corpus_rows(session: Session, photo: CutPhoto, ids: dict[str, int], knowing: bool) -> None:
    known = [(t, go_id, code) for t in TARGETS for go_id, code in KNOWN_AT_T0] if knowing else []
    session.add_all(
        ProteinGOAnnotation(
            annotation_set_id=photo.annotation_set_id,
            protein_accession=protein,
            go_term_id=ids[go_id],
            evidence_code=code,
            qualifier=None,
            db_reference="PMID:1",
        )
        for protein, go_id, code in (*ROWS, *known)
    )
    session.flush()
    # The rows carry their channel at the cut, as a photo's load writes it.
    store_channels(session, photo.id)


def _hits_blob(hits: tuple[tuple[str, float, int, float, float], ...]) -> bytes:
    rows = [(md5(t), md5(d), f, n, e, b) for t in TARGETS for d, f, n, e, b in hits]
    columns = list(zip(*rows, strict=True))
    table = pa.table(
        {
            "query_md5": pa.array(columns[0], pa.large_string()),
            "target_md5": pa.array(columns[1], pa.large_string()),
            "fident": pa.array(columns[2], pa.float32()),
            "alnlen": pa.array(columns[3], pa.int32()),
            "evalue": pa.array(columns[4], pa.float64()),
            "bits": pa.array(columns[5], pa.float32()),
        }
    )
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    return buffer.getvalue()


def _queries_fasta_sha256() -> str:
    """The sha256 of the table's queries as its prepare pass writes them: every member's sequence."""
    superset = {md5(a): SEQUENCES[a] for a in (*TARGETS, *DONORS)}
    return _sha256("".join(f">{m}\n{superset[m]}\n" for m in sorted(superset)).encode())


def _homology(
    session: Session,
    photo: CutPhoto,
    store: LocalFsArtifactStore,
    hits: tuple[tuple[str, float, int, float, float], ...],
) -> HomologyTable:
    blob = _hits_blob(hits)
    cut = photo.cut_release
    table = HomologyTable(
        cut_photo_id=photo.id,
        cut_release=cut,
        mmseqs_version="8cc5ce367b5638c4306c2d7cfc652dd099a4643f",
        mmseqs_binary_sha256=_sha256(b"mmseqs"),
        command=["mmseqs", "easy-search", "queries.fasta", "bank.fasta", "hits.m8"],
        queries=len(TARGETS) + len(DONORS),
        bank=len(SEQUENCES),
        hits=len(TARGETS) * len(hits),
        self_hits_dropped=0,
        queries_with_hits=len(TARGETS),
        members_without_sequence=0,
        hits_uri=store.put(f"homology/{cut}/hits.parquet", blob),
        hits_sha256=_sha256(blob),
        manifest={"counts": {"prepare": {"queries_fasta_sha256": _queries_fasta_sha256()}}},
        manifest_uri=f"file:///homology-{cut}.json",
        manifest_sha256=_sha256(f"homology-{cut}".encode()),
        short_name=f"homology-{cut}",
        description=f"The homology table of cut {cut}.",
    )
    session.add(table)
    session.flush()
    scored = sorted(md5(a) for a in TARGETS)
    lengths = {md5(a): len(SEQUENCES[a]) for a in TARGETS}
    scores = pa.table(
        {
            "query_md5": pa.array(scored, pa.string()),
            "fident": pa.array([1.0] * len(scored), pa.float32()),
            "alnlen": pa.array([lengths[m] for m in scored], pa.int32()),
            "evalue": pa.array([1e-50] * len(scored), pa.float64()),
            "bits": pa.array([300.0] * len(scored), pa.float64()),
        }
    )
    buffer = io.BytesIO()
    pq.write_table(scores, buffer)
    session.add(
        HomologySelfScores(
            homology_table_id=table.id,
            mmseqs_version=table.mmseqs_version,
            mmseqs_binary_sha256=table.mmseqs_binary_sha256,
            command=[["mmseqs", "align"]],
            queries=len(TARGETS) + len(DONORS),
            queries_without_self_score=len(DONORS),
            scores_uri=store.put(
                f"homology-self-scores/{cut}/self-scores.parquet", buffer.getvalue()
            ),
            scores_sha256=_sha256(buffer.getvalue()),
            manifest={},
            manifest_uri=f"file:///self-scores-{cut}.json",
            manifest_sha256=_sha256(f"self-scores-{cut}".encode()),
            short_name=f"homology-self-scores-{cut}",
            description=f"The self scores of cut {cut}.",
        )
    )
    session.flush()
    return table


def _truth(knowing: bool) -> EvaluationData:
    gains = {target: set(terms) for target, terms in GAINS.items()}
    if not knowing:
        return EvaluationData(nk=gains, lk={}, pk={}, known={}, pk_known={})
    # A target that knows another aspect gains in biological process with limited
    # knowledge; its known terms are its rows at the window's start.
    known = {target: {go_id for go_id, _ in KNOWN_AT_T0} for target in TARGETS}
    return EvaluationData(nk={}, lk=gains, pk={}, known=known, pk_known={})


def _window(
    session: Session,
    photo: CutPhoto,
    end: int,
    role: str,
    store: LocalFsArtifactStore,
    root: Path,
    knowing: bool,
) -> EvaluationSet:
    closing = AnnotationSet(
        source="goa", source_version=str(end), ontology_snapshot_id=photo.ontology_snapshot_id
    )
    session.add(closing)
    session.flush()
    snapshot = photo.ontology_snapshot_id
    window = EvaluationSet(
        old_annotation_set_id=photo.annotation_set_id,
        new_annotation_set_id=closing.id,
        pivot_snapshot_id=snapshot,
        old_native_snapshot_id=snapshot,
        new_native_snapshot_id=snapshot,
        truth_profile="own_graph",
        toi_rule="both_ends_trimmed",
        not_codes="experimental",
        target_population="swissprot_same_sequence",
        binding_rule="binding_and_ancestors_t1",
        window_role=role,
        stats={"pivot_ontology_snapshot_id": str(snapshot), "mode": "lafa"},
    )
    session.add(window)
    session.flush()
    local = serialize_evaluation_data_to_parquet(
        _truth(knowing), root / f"truth-{window.id}.parquet"
    )
    window.groundtruth_uri = store.put(groundtruth_key_for(window.id), local)
    window.groundtruth_sha256 = _sha256(local.read_bytes())
    return window


def _declare_targets(session: Session, window: EvaluationSet) -> None:
    row = QuerySet(
        name=f"evaluation-targets-{str(window.id)[:8]}",
        source_kind="evaluation_targets",
        evaluation_set_id=window.id,
        artifact_uri=f"file:///targets-{window.id}",
        content_sha256=population_of(list(TARGETS))["sha256"],
        description="The window's targets.",
        job_id=make_job(session, "export_evaluation_targets"),
    )
    session.add(row)
    session.flush()
    ids = dict(
        session.execute(
            select(Sequence.sequence_hash, Sequence.id).where(
                Sequence.sequence_hash.in_([md5(a) for a in TARGETS])
            )
        ).all()
    )
    session.add_all(
        QuerySetEntry(query_set_id=row.id, accession=a, sequence_id=ids[md5(a)]) for a in TARGETS
    )


def _place(
    session: Session, window: EvaluationSet, photo: CutPhoto, table: HomologyTable, identity: float
) -> None:
    placement = WindowPlacement(
        evaluation_set_id=window.id,
        cut_photo_id=photo.id,
        homology_table_id=table.id,
        rule="closest_truth_member",
        targets=len(TARGETS),
        targets_with_twin=0,
        targets_with_hit=len(TARGETS),
        targets_without_homolog=0,
        short_name=f"placement-{photo.cut_release}-{str(window.id)[:8]}",
        description="The placement.",
    )
    session.add(placement)
    session.flush()
    session.add_all(
        WindowPlacementTarget(
            placement_id=placement.id,
            accession=a,
            sequence_md5=md5(a),
            residues=len(SEQUENCES[a]),
            closest_by="hit",
            closest_identity=identity,
            closest_md5=md5("D1"),
            bits=150.0,
            # As the writer stores a hit: with its coverage of the target, here 100 aligned
            # residues over the target's length, at MMseqs2's three decimals.
            qcov=round(100 / len(SEQUENCES[a]), 3),
        )
        for a in TARGETS
    )


#: The information accretion of every term: the roots carry none.
ROOTS = frozenset({"GO:0008150", "GO:0003674", "GO:0005575"})


def accretion_tsv() -> str:
    return "".join(f"{t}\t{0.0 if t in ROOTS else 1.5}\n" for t in TERMS)


def add_accretion_set(
    session: Session, snapshot_id: Any, corpus_id: Any, root: Path, regime: str = "lafa"
) -> InformationAccretionSet:
    """An information-accretion table on ``snapshot_id`` counted on ``corpus_id``, as a file."""
    body = accretion_tsv().encode()
    path = root / f"ia-{snapshot_id}-{corpus_id}-{regime}.tsv"
    path.write_bytes(body)
    row = InformationAccretionSet(
        ontology_snapshot_id=snapshot_id,
        annotation_set_id=corpus_id,
        evidence_regime=regime,
        evidence_codes=["EXP", "IDA", "IPI", "IMP"],
        artifact_uri=f"file://{path}",
        content_sha256=_sha256(body),
        term_count=len(TERMS),
        nonzero_count=len(TERMS) - len(ROOTS),
        annotation_count=len(ROWS),
        protein_count=len(DONORS),
        propagated_pairs=len(ROWS),
        ia_max=1.5,
        ia_mean=1.0,
        description="The information accretion of the toy ontology.",
    )
    session.add(row)
    session.flush()
    return row


def make_calibration_world(
    session: Session, root: Path, *, knowing: bool = False
) -> CalibrationWorld:
    """Every photo, window, table, placement and target set, committed.

    ``knowing`` gives every target :data:`KNOWN_AT_T0` at every cut, so its gains are of
    limited knowledge.
    """
    store = LocalFsArtifactStore(root / "store")
    session.add_all(Protein(accession=a, canonical_accession=a) for a in SEQUENCES)
    session.flush()
    photos: dict[int, CutPhoto] = {}
    term_ids: dict[int, dict[str, int]] = {}
    tables: dict[int, HomologyTable] = {}
    for cut in sorted({start for start, _ in (*FITTING, SELECTION)}):
        photo = make_photo(session, _members(knowing), cut=cut)
        term_ids[cut] = _ontology(session, photo)
        _corpus_rows(session, photo, term_ids[cut], knowing)
        hits = SELECTION_HITS if cut == SELECTION[0] else FITTING_HITS
        tables[cut] = _homology(session, photo, store, hits)
        photos[cut] = photo
    windows: list[EvaluationSet] = []
    accretion: dict[str, str] = {}
    for start, end in (*FITTING, SELECTION):
        role = "validation" if (start, end) == SELECTION else "training"
        photo = photos[start]
        window = _window(session, photo, end, role, store, root, knowing)
        _declare_targets(session, window)
        identity = 95.0 if (start, end) == SELECTION else 80.0
        _place(session, window, photo, tables[start], identity)
        ia_set = add_accretion_set(
            session, photo.ontology_snapshot_id, photo.annotation_set_id, root
        )
        accretion[str(window.id)] = str(ia_set.id)
        windows.append(window)
    session.commit()
    return CalibrationWorld(photos, windows[:-1], windows[-1], store, root, term_ids, accretion)


__all__ = [
    "COUNT",
    "NEIGHBOUR",
    "ROOTS",
    "DONORS",
    "FITTING",
    "FITTING_HITS",
    "FOLDS",
    "GAINS",
    "KNOWN_AT_T0",
    "ROWS",
    "SEED",
    "SELECTION",
    "SELECTION_HITS",
    "SEQUENCES",
    "TARGETS",
    "TERMS",
    "CalibrationWorld",
    "accretion_tsv",
    "add_accretion_set",
    "make_calibration_world",
    "md5",
]
