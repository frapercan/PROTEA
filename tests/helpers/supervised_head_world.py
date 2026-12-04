"""A cut on which a supervised head is exported, fitted, loaded and applied, built through the ORM.

The small cut of :mod:`tests.helpers.native_methods` (one full photo at 211 with its
ontology, its alternative id and its rows, and the window 211 to 227 over the targets T1,
T2 and T3, which the window declares as its ``evaluation_targets`` set, as the ladder's
driver does before any apply), with twenty more experimental members (the ``E``
accessions), four in each
fold of the ladder's assignment, each labelled in biological process and cellular
component, so every training part of a nested selection holds labelled members in every
aspect the vocabulary uses. Three of them carry what a label must handle:

- :data:`ALIAS_MEMBER` holds, in biological process, only the alternative id
  ``GO:0000011``: its label is the primary term ``GO:0000001`` (and the root);
- :data:`DENIED_MEMBER` holds ``GO:0000006`` and an experimental ``NOT`` of its parent
  ``GO:0000003``: it is silent in molecular function;
- :data:`LATER_MEMBER` gains :data:`LATER_TERM` in the window's closing corpus (227),
  which no label at the cut reads.

The cut's ontology adds one live term no member holds, :data:`UNHELD_TERM`, which the
vocabulary holds all the same, and keeps the alternative id, obsolete, out of it. The
ontology snapshot is archived (an ``obo_sha256``). An embedding configuration whose
recipe no installed backend serves (:data:`tests.helpers.supervised_heads.RECIPE`) holds
the platform's vector of every sequence of the photo but T3's, and the loaded bank those
vectors came from covers the photo; its manifest and its shard are written in a folder,
as the cluster holds them.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.calibration.folds import group_fold
from protea.core.operations._evidence_channel_store import store_channels
from protea.core.query_population import population_of
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.annotation.go_term_relationship import GOTermRelationship
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation
from protea.infrastructure.orm.models.embedding.embedding_bank import EmbeddingBank
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
from protea.infrastructure.orm.models.protein.protein import Protein
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from protea.infrastructure.storage.local import LocalFsArtifactStore
from tests.helpers import native_methods as native
from tests.helpers import supervised_heads as synthetic
from tests.helpers.cut_photos import make_job, make_photo, member, sequence_ids

#: The ladder's fold seed and count, and the experimental members added to each fold.
SEED = "ladder-folds-1"
COUNT = 5
PER_FOLD = 4


def _extras() -> tuple[str, ...]:
    """The first ``E`` accessions that put :data:`PER_FOLD` in each fold, sorted."""
    chosen: dict[int, list[str]] = {fold: [] for fold in range(COUNT)}
    index = 0
    while any(len(held) < PER_FOLD for held in chosen.values()):
        index += 1
        accession = f"E{index:03d}"
        held = chosen[group_fold(accession, SEED, COUNT)]
        if len(held) < PER_FOLD:
            held.append(accession)
    return tuple(sorted(a for held in chosen.values() for a in held))


EXTRAS = _extras()
ALIAS_MEMBER, DENIED_MEMBER, LATER_MEMBER = EXTRAS[:3]
#: The term :data:`LATER_MEMBER` gains in the closing corpus, which it lacks at the cut.
LATER_TERM = "GO:0000005"
#: A live term of the cut's ontology, under the cellular component's root, that no member
#: holds: the vocabulary is the ontology's, so it holds this term too.
UNHELD_TERM = "GO:0000007"
#: Each member's sequence: the native cut's, then one of its own for each added member.
SEQUENCES: dict[str, str] = {
    **native.SEQUENCES,
    **{a: "MK" + "ACDEFGHIKLMNPQRSTVWY"[i % 20] * (40 + i) for i, a in enumerate(EXTRAS)},
}
#: The target whose sequence has no vector on the platform.
WITHOUT_A_VECTOR = "T3"
#: The targets the window declares: the proteins its truth scores.
TARGETS = ("T1", "T2", "T3")


def extra_rows(index: int, accession: str) -> list[tuple[str, str, str, str | None, str]]:
    """An added member's experimental rows at the cut: (protein, term, code, qualifier, ref)."""
    biological = "GO:0000002" if index % 2 == 0 else LATER_TERM
    if accession == ALIAS_MEMBER:
        biological = native.ALIAS[0]
    rows = [
        (accession, biological, "IDA", None, "PMID:9"),
        (accession, "GO:0000004", "IDA", None, "PMID:9"),
    ]
    if accession == DENIED_MEMBER:
        rows += [
            (accession, "GO:0000006", "IMP", None, "PMID:9"),
            (accession, "GO:0000003", "IDA", "NOT|enables", "PMID:9"),
        ]
    elif index % 3 == 0:
        rows.append((accession, "GO:0000006", "IMP", None, "PMID:9"))
    else:
        rows.append((accession, "GO:0000003", "IMP", None, "PMID:9"))
    return rows


@dataclass
class HeadWorld:
    """What the tests read back: the photo, the window, the space and the store."""

    photo: CutPhoto
    window: EvaluationSet
    store: LocalFsArtifactStore
    config: EmbeddingConfig
    bank: EmbeddingBank
    bank_dir: Path
    #: The platform's vectors (and the bank's), by sequence md5.
    vectors: dict[str, np.ndarray]
    term_ids: dict[str, int]


def md5(accession: str) -> str:
    return hashlib.md5(SEQUENCES[accession].encode()).hexdigest()


def _vectors() -> dict[str, np.ndarray]:
    rng = np.random.default_rng(23)
    held = sorted({md5(a) for a in SEQUENCES if a != WITHOUT_A_VECTOR})
    return {m: rng.normal(size=synthetic.DIMENSION).astype(np.float16) for m in held}


def declare_targets(session: Session, window: EvaluationSet) -> QuerySet:
    """The window's ``evaluation_targets`` set over :data:`TARGETS`."""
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
    session.flush()
    return row


def make_head_world(session: Session, root: Path) -> HeadWorld:
    """The cut, its window with its declared targets, its space and its bank, committed."""
    flags = {**native.FLAGS, **dict.fromkeys(EXTRAS, "ts")}
    photo = make_photo(session, [member(a, flags[a], residues=s) for a, s in SEQUENCES.items()])
    snapshot = session.get(OntologySnapshot, photo.ontology_snapshot_id)
    snapshot.obo_uri = "file:///go-211.obo.gz"
    snapshot.obo_sha256 = hashlib.sha256(b"go-211").hexdigest()
    ids = native._ontology(session, photo)
    unheld = GOTerm(go_id=UNHELD_TERM, aspect="C", ontology_snapshot_id=photo.ontology_snapshot_id)
    session.add(unheld)
    session.flush()
    session.add(
        GOTermRelationship(
            child_go_term_id=unheld.id,
            parent_go_term_id=ids["GO:0005575"],
            relation_type="is_a",
            ontology_snapshot_id=photo.ontology_snapshot_id,
        )
    )
    ids[UNHELD_TERM] = unheld.id
    session.add_all(Protein(accession=a, canonical_accession=a) for a in SEQUENCES)
    session.flush()
    rows = [*native.ROWS, *(r for i, a in enumerate(EXTRAS) for r in extra_rows(i, a))]
    session.add_all(
        ProteinGOAnnotation(
            annotation_set_id=photo.annotation_set_id,
            protein_accession=protein,
            go_term_id=ids[go_id],
            evidence_code=code,
            qualifier=qualifier,
            db_reference=reference,
        )
        for protein, go_id, code, qualifier, reference in rows
    )
    session.flush()
    store_channels(session, photo.id)
    store = LocalFsArtifactStore(root / "store")
    window = native._window(session, photo, store, root)
    declare_targets(session, window)
    session.add(
        ProteinGOAnnotation(
            annotation_set_id=window.new_annotation_set_id,
            protein_accession=LATER_MEMBER,
            go_term_id=ids[LATER_TERM],
            evidence_code="IDA",
            db_reference="PMID:10",
        )
    )
    config = EmbeddingConfig(**synthetic.RECIPE)
    session.add(config)
    session.flush()
    vectors = _vectors()
    bank_dir = root / "bank"
    bank = EmbeddingBank(
        embedding_config_id=config.id,
        photos=[{"cut": photo.cut_release, "manifest_sha256": photo.manifest_sha256}],
        sequences=len(vectors),
        residues=sum(len(s) for a, s in SEQUENCES.items() if md5(a) in vectors),
        dim=synthetic.DIMENSION,
        shards=1,
        shards_loaded=1,
        rows_inserted=len(vectors),
        rows_present=0,
        sequences_sha256=hashlib.sha256(b"".join(m.encode() for m in vectors)).hexdigest(),
        model_revision="none",
        software={},
        card="cpu",
        token_budgets=[1],
        manifest={},
        manifest_uri="file:///bank.json",
        manifest_sha256=synthetic.write_bank(bank_dir, vectors),
        status="loaded",
        loaded_at=datetime.now(UTC),
        short_name="bank-supervised-head-world",
        description="The bank of the cut's sequences, in the configuration no backend serves.",
    )
    session.add(bank)
    session.flush()
    sequence_of = {md5(a): sequence_id for a, sequence_id in sequence_ids(session, photo).items()}
    session.add_all(
        SequenceEmbedding(
            sequence_id=sequence_of[m],
            embedding_config_id=config.id,
            embedding=[float(v) for v in vector],
            embedding_dim=synthetic.DIMENSION,
            embedding_bank_id=bank.id,
        )
        for m, vector in vectors.items()
    )
    session.commit()
    return HeadWorld(photo, window, store, config, bank, bank_dir, vectors, ids)
