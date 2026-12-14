"""Rung 10 on Postgres: a head exported, fitted from the cluster's files, loaded and applied.

On the cut of :mod:`tests.helpers.supervised_head_world` (one full photo at 211, its window
211 to 227 with its declared targets, twenty-four experimental members in the five folds,
an embedding configuration and its loaded bank):

- the labels come from the cut only: the photo's own annotation set and ontology, an
  alternative id renamed, a ``NOT`` taking out a term and its children, the roots carrying
  the mask, and neither a row of the closing corpus nor an electronic row read;
- ``export_head_training_set`` writes a training set whose folds are the instance's
  shared assignment (``fold_assignment``), whose labels are the cut's and whose vocabulary
  is every live term of the cut's ontology but the roots, a term no member holds included,
  the same bytes twice, and refuses an instance before the cut, a members' set that is not the photo's,
  an ontology that is not archived, an unknown configuration and a space without exactly
  one loaded bank covering the photo; it reads a members' set larger than the driver's
  limit of bound parameters;
- the cluster stage (``python -m protea.core.heads.train``) fits each head on the files the
  store holds and the bank's folder; ``load_head_weights`` reproduces its check from the
  platform's vectors and registers the six models once, and refuses a record that does not
  hash as named, a fit that is not complete, a training set the store lacks, a bank that is
  not loaded and vectors that do not reproduce the check, registering nothing;
- ``apply_supervised_head`` scores the targets the window declares by the cross-fitting
  rule (T1, a member, by the fold model that excluded it; T2 by the full model; T3,
  without a vector, not at all), once, without reading the window's truth, and refuses a
  window that declares no targets, another space, weights of another kind, a head fitted on
  a configuration with no accepted base name and a second head of one kind and base at the
  cut, whose method would take the first one's name; a head on an accepted base other than
  the canonical one names that base in its method, beside a row of the same head under the
  plain code;
- one head's bundle, exported from its set and built, runs through the image's predict
  verb in-process and writes the native set's rows; the bundle of a set the apply wrote,
  once its window declares no targets, is refused before a file is written, without
  reading the window's truth.
"""

from __future__ import annotations

import csv
import hashlib
import json
import shutil
import uuid
from collections.abc import Callable, Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any

import numpy as np
import pytest
import torch
from sqlalchemy import create_engine, delete, func, insert, select, text, update
from sqlalchemy.orm import Session

from protea.core import method_write
from protea.core.calibration.folds import fold_assignment, instance_photos
from protea.core.contracts.method import Pin
from protea.core.heads import definitions as d
from protea.core.heads import train
from protea.core.heads.apply import Head, block_of, floor_rows
from protea.core.heads.evidence_labels import (
    EVIDENCE_GROUPS,
    EVIDENCE_LABEL_RULE,
    photo_labels_by_group,
)
from protea.core.heads.files import (
    HEAD_RECORD,
    MODELS_FILE,
    read_models,
    read_training_set,
    vocabulary_record,
)
from protea.core.heads.labels import photo_labels
from protea.core.method_runtime import supervised_head as image
from protea.core.method_runtime import verbs
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_seal import method_identity
from protea.core.operations import apply_supervised_head as apply
from protea.core.operations import build_method_bundle as build
from protea.core.operations import declare_photo_member_set as member_sets
from protea.core.operations import export_bundle_inputs as bundle_inputs
from protea.core.operations import export_head_training_set as export
from protea.core.operations import load_head_weights as load
from protea.core.operations._supervised_head_inputs import supervised_head_inputs
from protea.core.operations._supervised_head_records import (
    SupervisedHeadRefused,
    declared_window_targets,
)
from protea.core.operations.declare_photo_member_set import DeclarePhotoMemberSetOperation
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.embedding.embedding_bank import EmbeddingBank
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_score import PredictionScore
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
from protea.infrastructure.orm.models.job import Job
from protea.infrastructure.orm.models.method.method import Method
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from tests.helpers import native_methods as native
from tests.helpers.cut_photos import make_job
from tests.helpers.supervised_head_world import (
    ALIAS_MEMBER,
    DENIED_MEMBER,
    EXTRAS,
    LATER_MEMBER,
    LATER_TERM,
    SEED,
    SEQUENCES,
    UNHELD_TERM,
    WITHOUT_A_VECTOR,
    HeadWorld,
    make_head_world,
    md5,
)

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"
#: The photo's experimental members: the native cut's truth members and the added ones.
MEMBERS = tuple(sorted({a for a, f in native.FLAGS.items() if "t" in f} | set(EXTRAS)))
ASPECT_OF = {go_id: aspect for go_id, (aspect, _) in native.TERMS.items()}
#: The embedding bases this revision declares, read before any test swaps in the world's own
#: configuration (the ``world`` fixture), and the name of Ankh base cut at 1,022 tokens.
DECLARED_BASES = dict(d.EMBEDDING_BASE_CODE)
TRUNCATED_BASE_NAME = DECLARED_BASES["e7ba37da-c18d-5261-b5b4-49a3093d9d4d"]


@pytest.fixture()
def pg(postgres_url: str) -> Iterator[Session]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    Base.metadata.drop_all(engine)
    engine.dispose()


@pytest.fixture()
def world(pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[HeadWorld]:
    built = make_head_world(pg, tmp_path)
    # The world's configuration is its canonical embedding base: a head fitted on it keeps
    # the plain names a head on Ankh base at full length has.
    monkeypatch.setattr(d, "EMBEDDING_BASE_CODE", {str(built.config.id): ""})
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    monkeypatch.setattr(_TRUTH_STORE, lambda: built.store)
    for module in (export, load, apply, bundle_inputs, build):
        monkeypatch.setattr(module, "artifact_store", lambda: built.store)
    for module in (export, bundle_inputs, build):
        monkeypatch.setattr(module, "scratch_root", lambda: str(scratch))
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    monkeypatch.setattr(member_sets, "publish", lambda key, _blob: f"memory://{key}")
    # The cluster stage's deterministic mode, undone after the test.
    monkeypatch.setenv("CUBLAS_WORKSPACE_CONFIG", ":4096:8")
    before = torch.are_deterministic_algorithms_enabled()
    yield built
    torch.use_deterministic_algorithms(before)


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    pass


def _members(pg: Session, world: HeadWorld) -> str:
    """The photo's experimental members, declared as the set the heads are trained on."""
    payload = {
        "cut_photo_id": str(world.photo.id),
        "any_of": ["truth"],
        "output_name": "head-members-experimental-211",
        "_job_id": str(make_job(pg, "declare_photo_member_set")),
    }
    result = DeclarePhotoMemberSetOperation().execute(pg, payload, emit=_quiet)
    pg.commit()
    return str(result.result["query_set_id"])


def _export_payload(world: HeadWorld, members: str | None, **changes: Any) -> dict[str, Any]:
    return {
        "cut_photo_id": str(world.photo.id),
        "members_query_set_id": members,
        "embedding_config_id": str(world.config.id),
        "folds": {"count": 5, "seed": SEED},
        "instance_release": 211,
        **changes,
    }


def _export(pg: Session, world: HeadWorld, members: str | None, **changes: Any) -> dict[str, Any]:
    payload = _export_payload(world, members, **changes)
    result = export.ExportHeadTrainingSetOperation().execute(pg, payload, emit=_quiet)
    pg.commit()
    return result.result


def _fetched(world: HeadWorld, exported: dict[str, Any], folder: Path) -> Path:
    """The training set as the cluster fetches it: the four files the store holds."""
    folder.mkdir(parents=True)
    for name, entry in exported["files"].items():
        (folder / name).write_bytes(world.store.get(entry["uri"]))
    return folder


def _fit(world: HeadWorld, training: Path, head: Path, kind: str, *extra: str) -> Path:
    """The cluster stage on the fetched training set and the bank's folder."""
    arguments = ["--training", str(training), "--bank", str(world.bank_dir), "--kind", kind]
    arguments += ["--out", str(head), "--revision", "0" * 40, "--device", "cpu"]
    assert train.main([*arguments, "--epoch-bound", "2", *extra]) == 0
    return head


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _load(pg: Session, head: Path, digest: str | None = None) -> dict[str, Any]:
    payload = {"head_dir": str(head), "manifest_sha256": digest or _sha256(head / HEAD_RECORD)}
    result = load.LoadHeadWeightsOperation().execute(pg, payload, emit=_quiet)
    pg.commit()
    return result.result


def _apply(
    pg: Session,
    world: HeadWorld,
    weights: str,
    emit: Callable[..., None] = _quiet,
    **changes: Any,
) -> dict[str, Any]:
    payload = {
        "model_weights_id": weights,
        "evaluation_set_id": str(world.window.id),
        "embedding_config_id": str(world.config.id),
        **changes,
    }
    result = apply.ApplySupervisedHeadOperation().execute(pg, payload, emit=emit)
    pg.commit()
    return result.result


def _fitted(pg: Session, world: HeadWorld, tmp_path: Path, kind: str) -> tuple[Path, Path]:
    """A training set exported and fetched, and the head the cluster stage fitted on it."""
    exported = _export(pg, world, _members(pg, world))
    training = _fetched(world, exported, tmp_path / "training")
    return training, _fit(world, training, tmp_path / "heads" / kind, kind)


def _stored_rows(pg: Session, set_id: str) -> dict[tuple[str, str], float]:
    """A native set's rows as (accession, GO id) to score."""
    go_of = dict(pg.execute(select(GOTerm.id, GOTerm.go_id)).all())
    rows = pg.execute(
        select(PredictionScore).where(PredictionScore.prediction_set_id == uuid.UUID(set_id))
    ).scalars()
    return {
        (row.protein_accession, go_of[term]): float(score)
        for row in rows
        for term, score in zip(row.go_term_ids, row.scores, strict=True)
    }


def _registered(pg: Session) -> int:
    pg.rollback()
    count = select(func.count()).select_from(ModelWeights)
    return pg.execute(count.where(ModelWeights.kind == d.WEIGHTS_KIND)).scalar_one()


# The labels ------------------------------------------------------------------------------


@pytest.mark.integration
def test_the_labels_come_from_the_cut_only(pg: Session, world: HeadWorld) -> None:
    labels = photo_labels(pg, world.photo, MEMBERS)
    pairs = set(labels.pairs)
    # An alternative id is named by its primary term; the alias itself is never a label.
    assert (ALIAS_MEMBER, native.ALIAS[1]) in pairs
    assert not any(go_id == native.ALIAS[0] for _, go_id in pairs)
    # A NOT takes out its term and everything under it: the member is silent there.
    assert not any(a == DENIED_MEMBER and ASPECT_OF[g] == "F" for a, g in pairs)
    assert (DENIED_MEMBER, d.ROOT_OF["P"]) in pairs
    # The closing corpus is never read, nor an electronic row at the cut.
    assert (LATER_MEMBER, LATER_TERM) not in pairs
    assert ("T1", "GO:0000005") not in pairs
    # Every term held carries its aspect's root; the vocabulary holds no root.
    for accession, go_id in pairs:
        assert (accession, d.ROOT_OF[ASPECT_OF[go_id]]) in pairs
    assert not {go_id for go_id, _, _ in labels.terms} & d.ROOTS
    assert labels.record["members"] == len(MEMBERS)
    assert labels.record["labelled"]["F"] == len({a for a, g in pairs if g == d.ROOT_OF["F"]})
    assert labels.record["annotation_set_id"] == str(world.photo.annotation_set_id)


@pytest.mark.integration
def test_the_labels_by_evidence_group_keep_every_annotation_of_the_cut(
    pg: Session, world: HeadWorld
) -> None:
    every = sorted({*MEMBERS, "T1"})
    grouped = photo_labels_by_group(pg, world.photo, every)
    experimental = photo_labels(pg, world.photo, MEMBERS)
    truth = {(a, g) for a, g, group in grouped.triples if group == "truth" and a in MEMBERS}
    # The experimental group is the experimental rule's labels, the NOT included.
    assert truth == set(experimental.pairs)
    # The electronic row at the cut is kept, in its own group, never in the truth's.
    groups_of = {group for a, g, group in grouped.triples if (a, g) == ("T1", "GO:0000005")}
    assert groups_of and "truth" not in groups_of
    assert groups_of <= set(EVIDENCE_GROUPS)
    # The closing corpus is never read, in any group.
    assert not any((a, g) == (LATER_MEMBER, LATER_TERM) for a, g, _ in grouped.triples)
    for accession, go_id, group in grouped.triples:
        assert (accession, d.ROOT_OF[ASPECT_OF[go_id]], group) in set(grouped.triples)
    assert grouped.record["members"] == len(every)
    assert grouped.record["annotation_set_id"] == str(world.photo.annotation_set_id)


# The export ------------------------------------------------------------------------------


@pytest.mark.integration
def test_the_evidence_export_trains_on_every_annotated_member_one_block_per_group(
    pg: Session, world: HeadWorld, tmp_path: Path
) -> None:
    experimental = _export(pg, world, _members(pg, world))
    grouped = _export(pg, world, None, label_rule=EVIDENCE_LABEL_RULE)
    assert grouped["label_rule"] == EVIDENCE_LABEL_RULE
    manifest, by_evidence = read_training_set(_fetched(world, grouped, tmp_path / "grouped"))
    _, truth_only = read_training_set(_fetched(world, experimental, tmp_path / "experimental"))
    assert by_evidence.grouped and manifest["vocabulary"]["rule"] == d.GROUPED_VOCABULARY_RULE
    # No declared set: every member with a sequence that a group labels, the experimental
    # members among them, each in the fold the experimental export gives it.
    drawn = manifest["members"]["drawn"]
    assert manifest["members"]["query_set_id"] is None
    assert drawn["candidates"] - drawn["labelled_in_no_group"] == by_evidence.members
    # A member whose sequence has no stored vector is left out: no head reads it.
    assert drawn["without_a_vector"] >= 1 and WITHOUT_A_VECTOR not in by_evidence.accessions
    assert set(MEMBERS) <= set(by_evidence.accessions)
    assert set(by_evidence.accessions) > set(MEMBERS)
    fold_of = dict(zip(by_evidence.accessions, by_evidence.folds.tolist(), strict=True))
    for accession, fold in zip(truth_only.accessions, truth_only.folds.tolist(), strict=True):
        assert fold_of[accession] == fold
    # The truth block holds the experimental labels of the experimental members.
    held = {
        (by_evidence.accessions[r], by_evidence.terms[c])
        for r, c in zip(by_evidence.positive_rows, by_evidence.positive_columns, strict=True)
        if by_evidence.groups[c] == "truth" and by_evidence.accessions[r] in MEMBERS
    }
    plain = {
        (truth_only.accessions[r], truth_only.terms[c])
        for r, c in zip(truth_only.positive_rows, truth_only.positive_columns, strict=True)
    }
    assert held == plain
    assert ("T1", "GO:0000005") in {
        (by_evidence.accessions[r], by_evidence.terms[c])
        for r, c in zip(by_evidence.positive_rows, by_evidence.positive_columns, strict=True)
        if by_evidence.groups[c] != "truth"
    }


@pytest.mark.integration
def test_a_declared_set_under_the_evidence_rule_leaves_out_its_members_without_a_vector(
    pg: Session, world: HeadWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    declared = {a: md5(a) for a in ("T1", "T2", WITHOUT_A_VECTOR)}
    monkeypatch.setattr(export, "members_of", lambda *_a, **_k: (None, dict(declared)))
    payload = export.ExportHeadTrainingSetPayload.model_validate(
        _export_payload(world, str(uuid.uuid4()), label_rule=EVIDENCE_LABEL_RULE)
    )
    src = export.resolve(pg, payload)
    assert sorted(src.members) == ["T1", "T2"] and src.without_a_vector == 1
    # The experimental rule keeps its declared set as it is.
    experimental = export.ExportHeadTrainingSetPayload.model_validate(
        _export_payload(world, str(uuid.uuid4()))
    )
    assert export.resolve(pg, experimental).members == declared


@pytest.mark.integration
def test_a_head_by_evidence_is_fitted_once_and_applied_one_block_per_method(
    pg: Session, world: HeadWorld, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(method_write, "code_revision", lambda: "a" * 40)
    exported = _export(pg, world, None, label_rule=EVIDENCE_LABEL_RULE)
    training = _fetched(world, exported, tmp_path / "training")
    kind = "multilayer_perceptron"
    head = _fit(world, training, tmp_path / "heads" / kind, kind)
    loaded = _load(pg, head)
    assert loaded["check"]["within"]
    # Its record names its own rules, and its description the labels they read.
    row = pg.get(ModelWeights, uuid.UUID(loaded["model_weights_id"]))
    assert row.meta["constants"]["label_rule"] == EVIDENCE_LABEL_RULE
    assert row.meta["constants"]["vocabulary_rule"] == d.GROUPED_VOCABULARY_RULE
    assert "annotated members' labels by evidence group" in row.description
    assert "experimental" not in row.description
    arrays = read_models(head / MODELS_FILE)
    assert arrays.groups and arrays.document["format_version"] == 2
    with pytest.raises(apply.SupervisedHeadRefused, match="named by evidence_group"):
        _apply(pg, world, loaded["model_weights_id"])
    pg.rollback()
    readable = ["T1", "T2"]
    vectors = np.stack([world.vectors[md5(a)] for a in readable])
    methods = set()
    for group in sorted(set(arrays.groups)):
        applied = _apply(pg, world, loaded["model_weights_id"], evidence_group=group)
        assert applied["method"] == f"{d.METHOD_CODE[kind]}-{group.replace('_', '-')}-211"
        block = Head.of(block_of(arrays, group))
        expected = {(a, g): s for a, g, _, s, _ in floor_rows(block, readable, vectors)}
        stored = _stored_rows(pg, applied["prediction_set_id"])
        assert stored.keys() == expected.keys()
        for key, score in expected.items():
            assert stored[key] == pytest.approx(score, abs=1e-12)
        method = pg.get(Method, uuid.UUID(applied["method_id"]))
        assert method.recipe["evidence_group"] == group
        assert "training_population" not in method.recipe
        methods.add(applied["method_id"])
    assert len(methods) == len(set(arrays.groups))
    with pytest.raises(apply.SupervisedHeadRefused, match="no block of the group"):
        _apply(pg, world, loaded["model_weights_id"], evidence_group="no_such_group")
    pg.rollback()
    # A block's set has no bundle yet: the runtime scores ungrouped heads only.
    one = pg.get(PredictionSet, uuid.UUID(applied["prediction_set_id"]))
    with pytest.raises(BundleRefused, match="grouped by evidence"):
        supervised_head_inputs(pg, world.store, one, world.window, tmp_path / "bundle")


@pytest.mark.integration
def test_only_the_evidence_rule_trains_without_a_declared_set(world: HeadWorld) -> None:
    with pytest.raises(ValueError, match="declared members' set"):
        export.ExportHeadTrainingSetPayload.model_validate(_export_payload(world, None))  # type: ignore[arg-type]


@pytest.mark.integration
def test_the_export_writes_the_instances_folds_and_the_cuts_labels(
    pg: Session, world: HeadWorld, tmp_path: Path
) -> None:
    members = _members(pg, world)
    exported = _export(pg, world, members)
    training = _fetched(world, exported, tmp_path / "training")
    manifest, read = read_training_set(training)
    assignment = fold_assignment(pg, instance_photos(pg, 211), SEED, 5, world.store)
    assert read.accessions == MEMBERS
    assert read.folds.tolist() == assignment.folds_of(list(read.accessions)).tolist()
    assert manifest["folds"]["digest"] == assignment.digest == exported["fold_assignment_digest"]
    assert exported["members_per_fold"] == np.bincount(read.folds, minlength=5).tolist()
    assert read.md5s == tuple(md5(a) for a in MEMBERS)
    labels = photo_labels(pg, world.photo, MEMBERS)
    assert read.terms == tuple(go_id for go_id, _, _ in labels.terms)
    assert manifest["labels"] == {**labels.record}
    # The vocabulary is every live term of the photo's ontology but the roots, the one no
    # member holds included and the obsolete alternative id out, recorded with its digest.
    vocabulary = sorted(
        (go_id, aspect)
        for go_id, aspect in {**ASPECT_OF, UNHELD_TERM: "C"}.items()
        if go_id not in d.ROOTS
    )
    assert read.terms == tuple(go_id for go_id, _ in vocabulary)
    assert read.aspects == tuple(aspect for _, aspect in vocabulary)
    assert UNHELD_TERM in read.terms and native.ALIAS[0] not in read.terms
    held = {go_id for go_id, _, positives in labels.terms if positives}
    assert UNHELD_TERM not in held and held < set(read.terms)
    assert manifest["vocabulary"] == vocabulary_record(read.terms, read.aspects)
    assert manifest["vocabulary"]["rule"] == d.VOCABULARY_RULE
    assert exported["terms"] == {"P": 3, "F": 2, "C": 2}
    assert exported["terms_held"] == {"P": 3, "F": 2, "C": 1}
    assert manifest["embedding"]["bank"]["manifest_sha256"] == world.bank.manifest_sha256
    assert manifest["embedding"]["embedding_config_id"] == str(world.config.id)
    assert (
        manifest["ontology"]["obo_sha256"]
        == pg.get(OntologySnapshot, world.photo.ontology_snapshot_id).obo_sha256
    )
    assert exported["prefix"] == f"head-training/211/{exported['manifest_sha256']}"
    # The same inputs write the same bytes.
    assert _export(pg, world, members)["manifest_sha256"] == exported["manifest_sha256"]


def _second_bank(pg: Session, world: HeadWorld) -> dict[str, Any]:
    row = world.bank
    columns = {c.key: getattr(row, c.key) for c in EmbeddingBank.__table__.columns}
    columns.update(
        id=uuid.uuid4(), manifest_sha256="9" * 64, short_name="bank-supervised-head-twin"
    )
    pg.add(EmbeddingBank(**columns))
    pg.commit()
    return {}


def _unarchived(pg: Session, world: HeadWorld) -> dict[str, Any]:
    pg.get(OntologySnapshot, world.photo.ontology_snapshot_id).obo_sha256 = None
    pg.commit()
    return {}


def _bank_of_another_photo(pg: Session, world: HeadWorld) -> dict[str, Any]:
    world.bank.photos = [{"cut": 194, "manifest_sha256": "8" * 64}]
    pg.commit()
    return {}


@pytest.mark.parametrize(
    ("spoil", "said"),
    [
        pytest.param(lambda pg, w: {"instance_release": 194}, "ends before the cut", id="early"),
        pytest.param(
            lambda pg, w: {"members_query_set_id": str(uuid.uuid4())},
            "is not a photo_members set",
            id="members-of-no-photo",
        ),
        pytest.param(_unarchived, "is not archived", id="ontology-not-archived"),
        pytest.param(
            lambda pg, w: {"embedding_config_id": str(uuid.uuid4())},
            "no embedding configuration",
            id="configuration-unknown",
        ),
        pytest.param(_second_bank, "2 loaded banks", id="two-banks"),
        pytest.param(_bank_of_another_photo, "0 loaded banks", id="bank-of-another-photo"),
    ],
)
@pytest.mark.integration
def test_the_export_refuses_what_it_cannot_write(
    spoil: Callable[[Session, HeadWorld], dict[str, Any]],
    said: str,
    pg: Session,
    world: HeadWorld,
) -> None:
    members = _members(pg, world)
    changes = spoil(pg, world)
    with pytest.raises(export.HeadTrainingRefused, match=said):
        _export(pg, world, members, **changes)
    assert not (world.store.root / export.PREFIX).exists()


@pytest.mark.integration
def test_the_export_reads_a_members_set_past_the_drivers_parameter_limit(
    pg: Session, world: HeadWorld
) -> None:
    # The driver binds at most 65,535 parameters in one statement, so a members' set read
    # through a list of its accessions could not be read past that size. A set of 70,000
    # entries, all but the photo's members strangers, is read whole, and refused for the
    # strangers it holds.
    members = _members(pg, world)
    sequence_id = pg.execute(
        select(QuerySetEntry.sequence_id)
        .where(QuerySetEntry.query_set_id == uuid.UUID(members))
        .limit(1)
    ).scalar_one()
    strangers = 70_000 - len(MEMBERS)
    pg.execute(
        insert(QuerySetEntry),
        [
            {
                "query_set_id": uuid.UUID(members),
                "accession": f"X{i:06d}",
                "sequence_id": sequence_id,
            }
            for i in range(strangers)
        ],
    )
    pg.commit()
    with pytest.raises(export.HeadTrainingRefused, match=f"70000 entries, {strangers} of them"):
        export.members_of(pg, members, world.photo)


@pytest.mark.integration
def test_a_bank_named_among_several_is_the_one_read(pg: Session, world: HeadWorld) -> None:
    members = _members(pg, world)
    _second_bank(pg, world)
    exported = _export(pg, world, members, embedding_bank_id=str(world.bank.id))
    manifest = json.loads(world.store.get(exported["files"]["head-training.json"]["uri"]))
    assert manifest["embedding"]["bank"]["id"] == str(world.bank.id)


# The load and the apply ------------------------------------------------------------------


@pytest.mark.parametrize("kind", d.HEAD_KINDS)
@pytest.mark.integration
def test_a_head_is_loaded_once_and_applied_by_the_cross_fitting_rule(
    kind: str, pg: Session, world: HeadWorld, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A clean revision that names its code: one that names none (a dirty tree, unknown) is
    # handed nothing back, so the reuse below would depend on the checkout running it.
    monkeypatch.setattr(method_write, "code_revision", lambda: "a" * 40)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    _, head = _fitted(pg, world, tmp_path, kind)
    loaded = _load(pg, head)
    assert loaded["skipped"] is False and loaded["name"] == f"{d.METHOD_CODE[kind]}-211"
    assert loaded["check"]["within"] and loaded["check"]["vectors_equal_to_the_cluster"]
    row = pg.get(ModelWeights, uuid.UUID(loaded["model_weights_id"]))
    assert (row.kind, row.trained_on_annotation_set_id) == (
        d.WEIGHTS_KIND,
        world.photo.annotation_set_id,
    )
    assert row.meta["models"] == list(d.model_names(5))
    assert row.meta["cut_photo_id"] == str(world.photo.id)
    assert row.sha256 == _sha256(head / MODELS_FILE)
    # An experimental head's record and description are what every such head's have been.
    assert row.meta["constants"] == d.constants(kind, epoch_bound=2)
    assert "experimental members' labels at the cut" in row.description
    again = _load(pg, head)
    assert again["skipped"] is True and again["model_weights_id"] == loaded["model_weights_id"]

    applied = _apply(pg, world, loaded["model_weights_id"])
    arrays = read_models(head / MODELS_FILE)
    fitted = Head.of(arrays)
    member = fitted.model_of("T1")
    assert member == d.fold_model(arrays.member_folds[arrays.members.index("T1")])
    assert applied["method"] == f"{d.METHOD_CODE[kind]}-211"
    assert applied["models"] == {member: 1, d.FULL_MODEL: 1}
    assert (applied["targets"], applied["targets_without_a_vector"]) == (3, 1)
    readable = ["T1", "T2"]
    vectors = np.stack([world.vectors[md5(a)] for a in readable])
    expected = {(a, g): s for a, g, _, s, _ in floor_rows(fitted, readable, vectors)}
    stored = _stored_rows(pg, applied["prediction_set_id"])
    assert stored.keys() == expected.keys() and applied["rows"] == len(expected)
    for key, score in expected.items():
        assert stored[key] == pytest.approx(score, abs=1e-12)
    assert not any(a == WITHOUT_A_VECTOR for a, _ in stored)
    method = pg.get(Method, uuid.UUID(applied["method_id"]))
    pins = {pin.role: pin.refs for pin in method.pins}
    assert pins == {
        apply.HEAD_ROLE: [f"model_weights:{row.id}"],
        apply.BANK_ROLE: [f"embedding_bank:{world.bank.id}"],
    }
    # The method seal reads the whole stored row, as every reading of the head's set does (a
    # regime calibration over it, a comparison): a field it classifies neither as identity nor as
    # execution refuses the set.
    whole = pg.execute(
        text("SELECT * FROM prediction_set WHERE id = :p"), {"p": applied["prediction_set_id"]}
    )
    method_identity(dict(whole.mappings().one()))
    seen: list[tuple[Any, ...]] = []
    again = _apply(pg, world, loaded["model_weights_id"], emit=lambda *event: seen.append(event))
    same = {
        "prediction_set_id": applied["prediction_set_id"],
        "same_revision": method_write.running_revisions(),
    }
    assert again == {**same, "skipped": True}
    assert seen == [("apply_supervised_head.already_applied", None, same, "info")]
    # Under another revision of the code the head scores the targets again, the same rows,
    # and the new set names the one it did not reuse.
    earlier = method_write.running_revisions()["code_revision"]
    monkeypatch.setattr(method_write, "code_revision", lambda: "b" * 40)
    rerun = _apply(pg, world, loaded["model_weights_id"])
    assert rerun["prediction_set_id"] != applied["prediction_set_id"]
    assert rerun["sets_not_reused"] == [
        {
            "prediction_set_id": applied["prediction_set_id"],
            "differs_in": ["code_revision"],
            "code_revision": earlier,
        }
    ]
    written = pg.get(PredictionSet, uuid.UUID(rerun["prediction_set_id"]))
    assert written.meta["code_revision"] == "b" * 40
    first = pg.get(PredictionSet, uuid.UUID(applied["prediction_set_id"]))
    assert written.meta.keys() == first.meta.keys()
    scored_again = _stored_rows(pg, rerun["prediction_set_id"])
    assert scored_again.keys() == stored.keys()
    for key, score in stored.items():
        assert scored_again[key] == pytest.approx(score, abs=1e-12)


def _another_digest(pg: Session, world: HeadWorld, head: Path, training: Path) -> tuple[Path, str]:
    return head, "0" * 64


def _a_measurement(pg: Session, world: HeadWorld, head: Path, training: Path) -> tuple[Path, str]:
    sample = _fit(
        world, training, head.parent / "sample", "per_term_logistic", "--outer-folds", "1"
    )
    return sample, _sha256(sample / HEAD_RECORD)


def _a_training_set_elsewhere(
    pg: Session, world: HeadWorld, head: Path, training: Path
) -> tuple[Path, str]:
    copy = head.parent / "elsewhere"
    shutil.copytree(head, copy)
    record = json.loads((copy / HEAD_RECORD).read_text())
    record["training_set"]["manifest_sha256"] = "7" * 64
    (copy / HEAD_RECORD).write_text(json.dumps(record))
    return copy, _sha256(copy / HEAD_RECORD)


def _a_bank_not_loaded(
    pg: Session, world: HeadWorld, head: Path, training: Path
) -> tuple[Path, str]:
    pg.execute(
        update(EmbeddingBank)
        .where(EmbeddingBank.id == world.bank.id)
        .values(status="loading", loaded_at=None)
    )
    pg.commit()
    return head, _sha256(head / HEAD_RECORD)


def _vectors_moved(pg: Session, world: HeadWorld, head: Path, training: Path) -> tuple[Path, str]:
    """A check member's vector on the platform is not the one the cluster read."""
    moved = [float(v) + 0.5 for v in world.vectors[md5(EXTRAS[0])]]
    row_id = pg.execute(
        select(SequenceEmbedding.id)
        .join(Sequence, Sequence.id == SequenceEmbedding.sequence_id)
        .where(Sequence.sequence_hash == md5(EXTRAS[0]))
    ).scalar_one()
    pg.execute(
        update(SequenceEmbedding).where(SequenceEmbedding.id == row_id).values(embedding=moved)
    )
    pg.commit()
    return head, _sha256(head / HEAD_RECORD)


@pytest.mark.parametrize(
    ("spoil", "said"),
    [
        pytest.param(_another_digest, "hashes to", id="record-another-digest"),
        pytest.param(_a_measurement, "only a complete fit loads", id="measurement"),
        pytest.param(_a_training_set_elsewhere, "holds no training set", id="training-elsewhere"),
        pytest.param(_a_bank_not_loaded, "is not loaded here", id="bank-not-loaded"),
        pytest.param(_vectors_moved, "does not reproduce", id="vectors-moved"),
    ],
)
@pytest.mark.integration
def test_the_load_refuses_a_head_that_does_not_hold_and_registers_nothing(
    spoil: Callable[..., tuple[Path, str]],
    said: str,
    pg: Session,
    world: HeadWorld,
    tmp_path: Path,
) -> None:
    training, head = _fitted(pg, world, tmp_path, "per_term_logistic")
    folder, digest = spoil(pg, world, head, training)
    with pytest.raises(SupervisedHeadRefused, match=said):
        _load(pg, folder, digest)
    assert _registered(pg) == 0


@pytest.mark.integration
def test_an_apply_reads_the_targets_the_window_declares_and_never_its_truth(
    pg: Session, world: HeadWorld, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, head = _fitted(pg, world, tmp_path, "per_term_logistic")
    weights = _load(pg, head)["model_weights_id"]

    def unreadable() -> None:
        raise AssertionError("an apply read the window's truth")

    monkeypatch.setattr(_TRUTH_STORE, unreadable)
    applied = _apply(pg, world, weights)
    assert (applied["targets"], applied["targets_without_a_vector"]) == (3, 1)
    declared = declared_window_targets(pg, world.window, SupervisedHeadRefused)
    pset = pg.get(PredictionSet, uuid.UUID(applied["prediction_set_id"]))
    assert pset.query_set_id == declared.query_set_id


@pytest.mark.integration
def test_a_window_that_declares_no_targets_is_refused_and_nothing_is_written(
    pg: Session, world: HeadWorld, tmp_path: Path
) -> None:
    # An apply never falls back to the window's truth for the proteins it scores.
    _, head = _fitted(pg, world, tmp_path, "per_term_logistic")
    weights = _load(pg, head)["model_weights_id"]
    pg.execute(delete(QuerySet).where(QuerySet.source_kind == "evaluation_targets"))
    pg.commit()
    with pytest.raises(SupervisedHeadRefused, match="declares no target set"):
        _apply(pg, world, weights)
    pg.rollback()
    assert pg.execute(select(func.count()).select_from(PredictionSet)).scalar_one() == 0


@pytest.mark.integration
def test_the_apply_refuses_another_space_and_other_weights(
    pg: Session, world: HeadWorld, tmp_path: Path
) -> None:
    _, head = _fitted(pg, world, tmp_path, "per_term_logistic")
    weights = _load(pg, head)["model_weights_id"]
    with pytest.raises(SupervisedHeadRefused, match="was fitted on configuration"):
        _apply(pg, world, weights, embedding_config_id=str(uuid.uuid4()))
    pg.rollback()
    with pytest.raises(SupervisedHeadRefused, match="is not a weights row of kind"):
        _apply(pg, world, str(uuid.uuid4()))


@pytest.mark.parametrize("base", ["", TRUNCATED_BASE_NAME], ids=["canonical-base", "another-base"])
@pytest.mark.integration
def test_a_second_head_of_one_kind_at_a_cut_is_refused_the_ladders_method_name(
    base: str, pg: Session, world: HeadWorld, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Another head of the same kind and base, applied first at the cut, holds the method's
    # name, on the canonical base as on any other.
    monkeypatch.setattr(d, "EMBEDDING_BASE_CODE", {str(world.config.id): base})
    _, head = _fitted(pg, world, tmp_path, "per_term_logistic")
    weights = _load(pg, head)["model_weights_id"]
    spec = apply.method_spec(pg, pg.get(ModelWeights, uuid.UUID(weights)), world.photo)
    assert spec.code == "-".join(part for part in ("per-term-logistic", base) if part)
    other = Pin(apply.HEAD_ROLE, "1" * 64, (f"model_weights:{uuid.uuid4()}",))
    kept = tuple(pin for pin in spec.pins if pin.role != apply.HEAD_ROLE)
    method_write.ensure_method(pg, replace(spec, pins=(other, *kept)))
    pg.commit()
    with pytest.raises(SupervisedHeadRefused, match="is already another head's"):
        _apply(pg, world, weights)


@pytest.mark.integration
def test_a_head_on_another_accepted_base_names_it_beside_the_rows_of_the_plain_code(
    pg: Session, world: HeadWorld, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, head = _fitted(pg, world, tmp_path, "per_term_logistic")
    weights = _load(pg, head)["model_weights_id"]
    row = pg.get(ModelWeights, uuid.UUID(weights))
    plain = apply.method_spec(pg, row, world.photo)
    # The world's configuration now stands for Ankh base cut at 1,022 tokens.
    monkeypatch.setattr(d, "EMBEDDING_BASE_CODE", {str(world.config.id): TRUNCATED_BASE_NAME})
    spec = apply.method_spec(pg, row, world.photo)
    assert spec.code == f"per-term-logistic-{TRUNCATED_BASE_NAME}"
    # Only the code names the base: the recipe already holds its configuration, and the pins
    # its bank.
    document = spec.document()
    assert {k: v for k, v in document.items() if k != "code"} == {
        k: v for k, v in plain.document().items() if k != "code"
    }
    # The same head's method written under the plain code before the base was named, its
    # short name given the base after the cut by hand, keeps its row and its name: the apply
    # writes a method of its own beside it, whose short name ends in the cut.
    earlier = method_write.ensure_method(pg, plain)
    earlier.short_name = f"per-term-logistic-211-{TRUNCATED_BASE_NAME}"
    pg.commit()
    applied = _apply(pg, world, weights)
    assert applied["method"] == f"per-term-logistic-{TRUNCATED_BASE_NAME}-211"
    assert applied["method_id"] == str(spec.method_id) != str(earlier.id)
    assert pg.get(Method, earlier.id).short_name == f"per-term-logistic-211-{TRUNCATED_BASE_NAME}"


@pytest.mark.integration
def test_a_head_on_a_configuration_with_no_accepted_base_name_is_refused(
    pg: Session, world: HeadWorld, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, head = _fitted(pg, world, tmp_path, "multilayer_perceptron")
    weights = _load(pg, head)["model_weights_id"]
    # The bases this revision declares, none of them the world's configuration.
    monkeypatch.setattr(d, "EMBEDDING_BASE_CODE", DECLARED_BASES)
    with pytest.raises(SupervisedHeadRefused, match="has no accepted base name"):
        _apply(pg, world, weights)
    pg.rollback()
    assert pg.execute(select(func.count()).select_from(Method)).scalar_one() == 0
    assert pg.execute(select(func.count()).select_from(PredictionSet)).scalar_one() == 0


def _sample_members(pg: Session, world: HeadWorld, size: int) -> str:
    """A hash-ordered sample of the photo's experimental members, declared as a training set."""
    payload = {
        "cut_photo_id": str(world.photo.id),
        "any_of": ["truth"],
        "sample": {"size": size, "seed": "a-sample"},
        "output_name": f"head-members-experimental-sample-{size}-211",
    }
    # The job row keeps its payload, as the worker that runs the declaration stores it: the
    # head's population is named by the rule the payload declares.
    job = pg.get(Job, make_job(pg, "declare_photo_member_set"))
    job.payload = dict(payload)
    payload["_job_id"] = str(job.id)
    result = DeclarePhotoMemberSetOperation().execute(pg, payload, emit=_quiet)
    pg.commit()
    return str(result.result["query_set_id"])


@pytest.mark.integration
def test_a_head_fitted_on_a_sample_is_a_method_of_its_own_beside_the_canonical_one(
    pg: Session, world: HeadWorld, tmp_path: Path
) -> None:
    kind = "multilayer_perceptron"
    _, head = _fitted(pg, world, tmp_path, kind)
    canonical = _apply(pg, world, _load(pg, head)["model_weights_id"])
    assert canonical["method"] == f"{d.METHOD_CODE[kind]}-211"

    size = len(MEMBERS) - 2
    members_id = _sample_members(pg, world, size)
    exported = _export(pg, world, members_id)
    training = _fetched(world, exported, tmp_path / "sample-training")
    sampled = _fit(world, training, tmp_path / "sample-heads" / kind, kind)
    applied = _apply(pg, world, _load(pg, sampled)["model_weights_id"])
    rule = {"any_of": ["truth"], "sample": {"size": size, "seed": "a-sample"}}
    name = f"sample-{size}-{d.declaration_digest(rule)[:8]}"
    assert applied["method"] == f"{d.METHOD_CODE[kind]}-{name}-211"
    assert applied["prediction_set_id"] != canonical["prediction_set_id"]
    pset = pg.get(PredictionSet, uuid.UUID(applied["prediction_set_id"]))
    method = pg.get(Method, pset.method_id)
    assert method.recipe["training_population"] == {"name": name, "members": size}
    # The canonical head's recipe names no population: its identity is the one it had.
    first = pg.get(PredictionSet, uuid.UUID(canonical["prediction_set_id"]))
    assert "training_population" not in pg.get(Method, first.method_id).recipe


# The image -------------------------------------------------------------------------------


@pytest.mark.integration
def test_one_heads_bundle_runs_through_the_image_and_writes_the_native_rows(
    pg: Session, world: HeadWorld, tmp_path: Path
) -> None:
    _, head = _fitted(pg, world, tmp_path, "per_term_logistic")
    weights = _load(pg, head)["model_weights_id"]
    native_set = _apply(pg, world, weights)["prediction_set_id"]
    exported = bundle_inputs.ExportBundleInputsOperation().execute(
        pg, {"prediction_set_id": native_set}, emit=_quiet
    )
    payload = exported.result["payload"]
    assert payload["method_code"] == "per-term-logistic-container"
    files = {item["path"]: item for item in payload["inputs"]}
    assert tuple(sorted(files)) == tuple(sorted(image.FILES))
    assert files[MODELS_FILE]["refs"] == [
        f"model_weights:{weights}",
        f"cut_photo:{world.photo.id}",
    ]
    built = build.BuildMethodBundleOperation().execute(pg, payload, emit=_quiet)
    pg.commit()
    method = pg.get(Method, uuid.UUID(built.result["method_id"]))
    assert (method.code, method.short_name, method.runtime) == (
        "per-term-logistic-container",
        "per-term-logistic-container-211",
        "container",
    )
    pins = {pin.role: pin.refs for pin in method.pins}
    assert set(pins) == {"bundle", "supervised-head"}
    assert pins["supervised-head"] == [f"model_weights:{weights}"]

    bundle = tmp_path / "bundle"
    bundle.mkdir()
    for stored in (world.store.root / built.result["compartment"]).iterdir():
        (bundle / stored.name).write_bytes(stored.read_bytes())
    fasta = tmp_path / "queries.fasta"
    fasta.write_text("".join(f">{a}\n{SEQUENCES[a]}\n" for a in ("T1", "T2", "T3")))
    output = tmp_path / "predictions.tsv"
    record = verbs.predict(bundle, fasta, output)
    with output.open(encoding="ascii") as handle:
        rows = {
            (row["protein"], row["go_id"]): float(row["score"])
            for row in csv.DictReader(handle, delimiter="\t")
        }
    native_rows = _stored_rows(pg, native_set)
    assert rows.keys() == native_rows.keys() and record["queries"]["with_rows"] == 2
    for key, score in native_rows.items():
        assert rows[key] == pytest.approx(score, rel=1e-8)


@pytest.mark.integration
def test_a_heads_bundle_reads_the_targets_the_window_declares_and_never_its_truth(
    pg: Session, world: HeadWorld, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The bundle of a set the apply wrote reads the proteins the set was asked about as the
    # apply did, from the targets the window declares, with the window's truth unreadable.
    # Once the window declares none, the export is refused before it writes a file, and
    # never falls back to the truth.
    _, head = _fitted(pg, world, tmp_path, "per_term_logistic")
    native_set = _apply(pg, world, _load(pg, head)["model_weights_id"])["prediction_set_id"]

    def unreadable() -> None:
        raise AssertionError("a bundle read the window's truth")

    monkeypatch.setattr(_TRUTH_STORE, unreadable)
    operation = bundle_inputs.ExportBundleInputsOperation()
    exported = operation.execute(pg, {"prediction_set_id": native_set}, emit=_quiet).result
    assert sorted(item["path"] for item in exported["payload"]["inputs"]) == sorted(image.FILES)
    pg.execute(delete(QuerySet).where(QuerySet.source_kind == "evaluation_targets"))
    pg.commit()
    written: list[str] = []
    monkeypatch.setattr(world.store, "put", lambda key, *_args: written.append(key))
    with pytest.raises(BundleRefused, match="declares no target set"):
        operation.execute(pg, {"prediction_set_id": native_set}, emit=_quiet)
    assert written == []
