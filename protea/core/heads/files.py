"""The files a supervised head is fitted from and the files its fit writes.

**The training set** (``export_head_training_set`` writes it on the platform, the cluster
stage reads it), one folder per cut and content, ``head-training/<cut>/<sha256>/``:

- ``labels.parquet`` (``accession``, ``go_id``): every member's closed experimental state
  at the cut, the three roots included (a member holds the root of an aspect exactly when
  it is labelled there), one row per pair, sorted;
- ``terms.parquet`` (``go_id``, ``aspect``, ``positives``): the vocabulary, every live
  term of the cut's ontology but the roots
  (:data:`~protea.core.heads.definitions.VOCABULARY_RULE`), with its aspect and how many
  members hold it (none, for many), sorted;
- ``folds.parquet`` (``accession``, ``sequence_md5``, ``fold``): the members, each with
  its sequence at the cut and its fold in the instance's shared assignment, sorted;
- ``head-training.json``: the manifest, which records each file's sha256 and rows, the
  photo, the members' set, the embedding bank, the ontology's archive, the label rule,
  the vocabulary (its rule, its size and its digest, :func:`vocabulary_record`) and the
  fold assignment.

**The fit** (``python -m protea.core.heads.train`` writes it on the cluster, one folder
per head, the platform's ``load_head_weights`` reads it):

- ``models.npz``: the head's six models (:data:`MODELS_FILE`, see :func:`write_models`),
  the weights the platform registers;
- ``check-scores.npz``: the scores the cluster's own forward gives some members, which
  the apply must reproduce (:func:`write_check`);
- ``head.json``: the record of the fit (its status, its inputs' digests, the nested
  record, the constants, the device, the code revision and each output's sha256).

Every reader checks what it reads: a file that does not hash to its record, a vocabulary
of another rule or digest than the manifest records, or a table that names a term, a
member or a fold it should not, is refused (:class:`HeadInputsRefused`). numpy, pyarrow
and the standard library.
"""

from __future__ import annotations

import hashlib
import io
import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.file_stage import file_sha256, read_record
from protea.core.heads import definitions
from protea.core.heads.definitions import ASPECTS, ROOT_OF

LABELS_FILE = "labels.parquet"
TERMS_FILE = "terms.parquet"
FOLDS_FILE = "folds.parquet"
#: The training set's manifest.
TRAINING_MANIFEST = "head-training.json"
#: The training set's tables, in the order the manifest lists them.
TRAINING_FILES: tuple[str, ...] = (LABELS_FILE, TERMS_FILE, FOLDS_FILE)
#: The fit's record, its weights and its check.
HEAD_RECORD = "head.json"
MODELS_FILE = "models.npz"
CHECK_FILE = "check-scores.npz"
#: The fit's outputs a complete record names, in order.
FIT_OUTPUTS: tuple[str, ...] = (MODELS_FILE, CHECK_FILE)
#: The format of ``models.npz`` and ``check-scores.npz`` this revision writes and reads.
FORMAT_VERSION = 1


class HeadInputsRefused(ValueError):
    """A training set, a fit or a check the reader will not take, with the reason."""


def read_json(path: Path) -> dict[str, Any]:
    """A record, refused when the file is absent."""
    if not path.is_file():
        raise HeadInputsRefused(f"{path} does not exist")
    return read_record(path)


# The training set -----------------------------------------------------------------------


def _table_record(path: Path, rows: int) -> dict[str, Any]:
    return {"sha256": file_sha256(path), "rows": rows}


def write_training_set(
    folder: Path,
    members: Iterable[tuple[str, str, int]],
    labels: Iterable[tuple[str, str]],
    terms: Iterable[tuple[str, str, int]],
) -> dict[str, dict[str, Any]]:
    """The three tables, sorted so the same inputs write the same bytes; each one's record.

    ``members`` are (accession, sequence md5, fold), ``labels`` (accession, GO id) and
    ``terms`` (GO id, aspect, positives), the vocabulary.
    """
    folder.mkdir(parents=True, exist_ok=True)
    held = sorted(set(members))
    pairs = sorted(set(labels))
    vocabulary = sorted(set(terms))
    tables = {
        FOLDS_FILE: pa.table(
            {
                "accession": pa.array([m[0] for m in held], pa.string()),
                "sequence_md5": pa.array([m[1] for m in held], pa.string()),
                "fold": pa.array([int(m[2]) for m in held], pa.int64()),
            }
        ),
        LABELS_FILE: pa.table(
            {
                "accession": pa.array([p[0] for p in pairs], pa.string()),
                "go_id": pa.array([p[1] for p in pairs], pa.string()),
            }
        ),
        TERMS_FILE: pa.table(
            {
                "go_id": pa.array([t[0] for t in vocabulary], pa.string()),
                "aspect": pa.array([t[1] for t in vocabulary], pa.string()),
                "positives": pa.array([int(t[2]) for t in vocabulary], pa.int64()),
            }
        ),
    }
    records: dict[str, dict[str, Any]] = {}
    for name in TRAINING_FILES:
        pq.write_table(tables[name], folder / name, compression="zstd")
        records[name] = _table_record(folder / name, tables[name].num_rows)
    return records


@dataclass(frozen=True)
class TrainingSet:
    """A training set as the fit reads it: members in accession order, the vocabulary, the labels.

    ``positive_rows`` and ``positive_columns`` index each (member, vocabulary term) pair a
    member holds; ``labelled`` says, per member and aspect
    (:data:`~protea.core.heads.definitions.ASPECTS`), whether the
    member holds that aspect's root, that is, whether it is labelled there.
    """

    accessions: tuple[str, ...]
    md5s: tuple[str, ...]
    folds: np.ndarray
    terms: tuple[str, ...]
    aspects: tuple[str, ...]
    positive_rows: np.ndarray
    positive_columns: np.ndarray
    labelled: np.ndarray
    count: int

    @property
    def members(self) -> int:
        return len(self.accessions)


def verified_files(folder: Path, manifest: Mapping[str, Any], names: Sequence[str]) -> None:
    """Refuse unless each named file hashes to the sha256 the manifest's ``files`` records."""
    files = manifest.get("files") or {}
    for name in names:
        recorded = (files.get(name) or {}).get("sha256")
        path = folder / name
        if recorded is None or not path.is_file() or file_sha256(path) != recorded:
            raise HeadInputsRefused(f"{name} does not hash to what the manifest records")


def read_training_set(folder: Path) -> tuple[dict[str, Any], TrainingSet]:
    """The manifest and the training set, refused unless every table is consistent."""
    manifest = read_json(folder / TRAINING_MANIFEST)
    if manifest.get("status") != "complete":
        raise HeadInputsRefused(f"the training set's status is {manifest.get('status')!r}")
    verified_files(folder, manifest, TRAINING_FILES)
    count = int(manifest["folds"]["count"])
    members = pq.read_table(folder / FOLDS_FILE)
    accessions = tuple(members.column("accession").to_pylist())
    folds = np.asarray(members.column("fold").to_numpy(), dtype=np.int64)
    if len(set(accessions)) != len(accessions) or list(accessions) != sorted(accessions):
        raise HeadInputsRefused(f"{FOLDS_FILE} names a member twice or out of order")
    if folds.size and (folds.min() < 0 or folds.max() >= count):
        raise HeadInputsRefused(f"{FOLDS_FILE} holds a fold outside 0 to {count - 1}")
    vocabulary = pq.read_table(folder / TERMS_FILE)
    terms = tuple(vocabulary.column("go_id").to_pylist())
    aspects = tuple(vocabulary.column("aspect").to_pylist())
    if set(aspects) - set(ASPECTS) or set(terms) & set(ROOT_OF.values()):
        raise HeadInputsRefused(f"{TERMS_FILE} holds a root or an aspect outside {ASPECTS}")
    refuse_another_vocabulary(manifest, terms, aspects)
    labels = pq.read_table(folder / LABELS_FILE)
    row_of = {a: i for i, a in enumerate(accessions)}
    column_of = {t: j for j, t in enumerate(terms)}
    rows: list[int] = []
    columns: list[int] = []
    labelled = np.zeros((len(accessions), len(ASPECTS)), dtype=bool)
    roots = {root: k for k, root in enumerate(ROOT_OF[a] for a in ASPECTS)}
    for accession, go_id in zip(
        labels.column("accession").to_pylist(), labels.column("go_id").to_pylist(), strict=True
    ):
        row = row_of.get(accession)
        if row is None:
            raise HeadInputsRefused(f"{LABELS_FILE} labels {accession}, which is no member")
        if go_id in roots:
            labelled[row, roots[go_id]] = True
            continue
        column = column_of.get(go_id)
        if column is None:
            raise HeadInputsRefused(f"{LABELS_FILE} names {go_id}, which the vocabulary lacks")
        rows.append(row)
        columns.append(column)
    position = {a: k for k, a in enumerate(ASPECTS)}
    term_aspect = np.asarray([position[a] for a in aspects], dtype=np.int64)
    positive_rows = np.asarray(rows, dtype=np.int64)
    positive_columns = np.asarray(columns, dtype=np.int64)
    if positive_rows.size and not labelled[positive_rows, term_aspect[positive_columns]].all():
        raise HeadInputsRefused(
            f"{LABELS_FILE} gives a member a term in an aspect whose root it does not hold"
        )
    return manifest, TrainingSet(
        accessions=accessions,
        md5s=tuple(members.column("sequence_md5").to_pylist()),
        folds=folds,
        terms=terms,
        aspects=aspects,
        positive_rows=positive_rows,
        positive_columns=positive_columns,
        labelled=labelled,
        count=count,
    )


def vocabulary_record(terms: Sequence[str], aspects: Sequence[str]) -> dict[str, Any]:
    """What a training set's manifest records of its vocabulary, in its order: the rule, the
    rule in words, how many terms and their digest (:func:`terms_digest`)."""
    return {
        "rule": definitions.VOCABULARY_RULE,
        "rule_text": definitions.VOCABULARY_RULE_TEXT,
        "terms": len(terms),
        "sha256": terms_digest(terms, aspects),
    }


def refuse_another_vocabulary(
    manifest: Mapping[str, Any], terms: Sequence[str], aspects: Sequence[str]
) -> None:
    """Refuse a training set whose manifest names another vocabulary rule than this
    revision's, or whose terms table is not the vocabulary the manifest records."""
    recorded = manifest.get("vocabulary") or {}
    if recorded.get("rule") != definitions.VOCABULARY_RULE:
        raise HeadInputsRefused(
            f"the training set's vocabulary rule is {recorded.get('rule')!r}, not "
            f"{definitions.VOCABULARY_RULE!r}: export it again with this revision"
        )
    if recorded.get("terms") != len(terms) or recorded.get("sha256") != terms_digest(
        terms, aspects
    ):
        raise HeadInputsRefused(f"{TERMS_FILE} is not the vocabulary the manifest records")


# The fit's weights ----------------------------------------------------------------------


def _document_array(document: Mapping[str, Any]) -> np.ndarray:
    text = json.dumps(document, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return np.frombuffer(text, dtype=np.uint8)


def _document_of(archive: Any) -> dict[str, Any]:
    document: dict[str, Any] = json.loads(archive["document"].tobytes().decode("utf-8"))
    return document


@dataclass(frozen=True)
class HeadArrays:
    """A head's weights as arrays: its document, vocabulary, members and six models.

    ``members`` and ``member_folds`` are the training members and their folds, which the
    apply reads to score a member by the fold model that excluded it; ``models`` holds
    each model's parameters by name (:data:`protea.core.heads.networks.PARAMETERS`).
    """

    document: dict[str, Any]
    terms: tuple[str, ...]
    aspects: tuple[str, ...]
    members: tuple[str, ...]
    member_folds: np.ndarray
    models: dict[str, dict[str, np.ndarray]]

    @property
    def kind(self) -> str:
        return str(self.document["kind"])

    @property
    def count(self) -> int:
        return int(self.document["count"])


def models_bytes(head: HeadArrays) -> bytes:
    """``models.npz``: the document, the vocabulary, the members and every parameter.

    A parameter is stored as ``<model>:<parameter>`` (``fold-0:linear.weight``), in float32.
    """
    arrays: dict[str, np.ndarray] = {
        "document": _document_array({**head.document, "format_version": FORMAT_VERSION}),
        "terms": np.asarray(head.terms, dtype=np.str_),
        "aspects": np.asarray(head.aspects, dtype=np.str_),
        "members": np.asarray(head.members, dtype=np.str_),
        "member_folds": np.asarray(head.member_folds, dtype=np.int64),
    }
    for model, parameters in head.models.items():
        for name, values in parameters.items():
            arrays[f"{model}:{name}"] = np.asarray(values, dtype=np.float32)
    buffer = io.BytesIO()
    np.savez(buffer, **cast("dict[str, Any]", arrays))
    return buffer.getvalue()


def _opened(source: bytes | Path) -> Any:
    """An archive's file object: the bytes themselves, or the file at a path."""
    return io.BytesIO(source) if isinstance(source, bytes) else Path(source)


def read_models(source: bytes | Path) -> HeadArrays:
    """The arrays of ``models.npz`` (its bytes or its path), refused unless the format and
    the six models are there."""
    with np.load(_opened(source), allow_pickle=False) as archive:
        document = _document_of(archive)
        if int(document.get("format_version", -1)) != FORMAT_VERSION:
            raise HeadInputsRefused(
                f"weights of format {document.get('format_version')}; this code reads "
                f"{FORMAT_VERSION}"
            )
        names = definitions.model_names(int(document["count"]))
        models: dict[str, dict[str, np.ndarray]] = {name: {} for name in names}
        for key in archive.files:
            model, _, parameter = key.partition(":")
            if parameter:
                if model not in models:
                    raise HeadInputsRefused(f"the weights hold a model {model!r} no head has")
                models[model][parameter] = np.asarray(archive[key])
        head = HeadArrays(
            document=document,
            terms=tuple(str(t) for t in archive["terms"]),
            aspects=tuple(str(a) for a in archive["aspects"]),
            members=tuple(str(m) for m in archive["members"]),
            member_folds=np.asarray(archive["member_folds"], dtype=np.int64),
            models=models,
        )
    missing = [name for name, parameters in head.models.items() if not parameters]
    aligned = len(head.terms) == len(head.aspects) and len(head.members) == len(head.member_folds)
    if missing or not aligned:
        raise HeadInputsRefused(f"the weights lack models {missing} or misalign their tables")
    return head


def terms_digest(terms: Sequence[str], aspects: Sequence[str]) -> str:
    """The sha256 of the vocabulary's ``"<GO id>,<aspect>\\n"`` lines, in its order."""
    lines = "".join(f"{t},{a}\n" for t, a in zip(terms, aspects, strict=True))
    return hashlib.sha256(lines.encode()).hexdigest()


# The check ------------------------------------------------------------------------------


@dataclass(frozen=True)
class CheckScores:
    """Members' vectors as the cluster read them and the scores its forward gave them.

    ``fold_scores`` are each member's scores by the fold model that excluded its fold,
    ``full_scores`` by the full model; one row per member, one column per term.
    """

    accessions: tuple[str, ...]
    md5s: tuple[str, ...]
    folds: np.ndarray
    vectors: np.ndarray
    fold_scores: np.ndarray
    full_scores: np.ndarray


def check_bytes(check: CheckScores) -> bytes:
    """``check-scores.npz``: the members, their vectors (float16) and both scores (float32)."""
    buffer = io.BytesIO()
    np.savez(
        buffer,
        format_version=np.asarray(FORMAT_VERSION, dtype=np.int64),
        accessions=np.asarray(check.accessions, dtype=np.str_),
        md5s=np.asarray(check.md5s, dtype=np.str_),
        folds=np.asarray(check.folds, dtype=np.int64),
        vectors=np.asarray(check.vectors, dtype=np.float16),
        fold_scores=np.asarray(check.fold_scores, dtype=np.float32),
        full_scores=np.asarray(check.full_scores, dtype=np.float32),
    )
    return buffer.getvalue()


def read_check(source: bytes | Path) -> CheckScores:
    """The check of ``check-scores.npz`` (its bytes or its path)."""
    with np.load(_opened(source), allow_pickle=False) as archive:
        if int(archive["format_version"]) != FORMAT_VERSION:
            raise HeadInputsRefused(f"a check of format {int(archive['format_version'])}")
        return CheckScores(
            accessions=tuple(str(a) for a in archive["accessions"]),
            md5s=tuple(str(m) for m in archive["md5s"]),
            folds=np.asarray(archive["folds"], dtype=np.int64),
            vectors=np.asarray(archive["vectors"], dtype=np.float16),
            fold_scores=np.asarray(archive["fold_scores"], dtype=np.float32),
            full_scores=np.asarray(archive["full_scores"], dtype=np.float32),
        )


__all__ = [
    "CHECK_FILE",
    "FIT_OUTPUTS",
    "FOLDS_FILE",
    "FORMAT_VERSION",
    "HEAD_RECORD",
    "LABELS_FILE",
    "MODELS_FILE",
    "TERMS_FILE",
    "TRAINING_FILES",
    "TRAINING_MANIFEST",
    "CheckScores",
    "HeadArrays",
    "HeadInputsRefused",
    "TrainingSet",
    "check_bytes",
    "models_bytes",
    "read_check",
    "read_json",
    "read_models",
    "read_training_set",
    "refuse_another_vocabulary",
    "terms_digest",
    "verified_files",
    "vocabulary_record",
    "write_training_set",
]
