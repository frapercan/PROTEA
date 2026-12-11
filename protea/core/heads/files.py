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

**A training set grouped by evidence** (the label rule
``own_graph_cut_state_by_evidence_group``, :mod:`protea.core.heads.evidence_labels`) has
the same files, its labels and its terms with a group column (:data:`GROUP_COLUMN`,
``evidence_group``):

- ``labels.parquet`` (``accession``, ``go_id``, ``evidence_group``): every member's closed
  state in each group, each group's roots included (they carry each group's mask), one
  row per triple, sorted, written part by part in ascending accession order
  (:func:`write_grouped_labels`);
- ``terms.parquet`` (``evidence_group``, ``go_id``, ``aspect``, ``positives``): one block
  of columns per group, in the groups' order, each block's terms by GO id, each with how
  many members hold it in that group
  (:data:`~protea.core.heads.definitions.GROUPED_VOCABULARY_RULE`); its digest reads each
  column's group (:func:`terms_digest`);
- its mask, as :func:`read_training_set` gives it, is one column per (group, aspect),
  named ``<group>:<aspect>`` (``TrainingSet.mask_names``).

**The fit** (``python -m protea.core.heads.train`` writes it on the cluster, one folder
per head, the platform's ``load_head_weights`` reads it):

- ``models.npz``: the head's six models (:data:`MODELS_FILE`, see :func:`models_bytes`),
  the weights the platform registers, in format :data:`FORMAT_VERSION`; a head grouped by
  evidence in format :data:`GROUPED_FORMAT_VERSION`, which adds each column's group;
- ``check-scores.npz``: the scores the cluster's own forward gives some members, which
  the apply must reproduce (:func:`check_bytes`), every column of the head;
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
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.file_stage import file_sha256, read_record
from protea.core.heads import definitions
from protea.core.heads.definitions import ASPECTS, ROOT_OF

LABELS_FILE = "labels.parquet"
TERMS_FILE = "terms.parquet"
FOLDS_FILE = "folds.parquet"
#: The column of a grouped training set's labels and terms naming a row's evidence group.
GROUP_COLUMN = "evidence_group"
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
#: The format of ``models.npz`` for a head grouped by evidence: format 1 plus each
#: column's group (``groups``). An ungrouped head is written in format 1, as before.
GROUPED_FORMAT_VERSION = 2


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


def _write_label_parts(path: Path, label_parts: Iterable[Sequence[tuple[str, str, str]]]) -> int:
    """The grouped labels written part by part, refused unless each part is sorted and the
    parts come in ascending accession order; how many rows were written."""
    schema = pa.schema(
        [("accession", pa.string()), ("go_id", pa.string()), (GROUP_COLUMN, pa.string())]
    )
    written = 0
    last: tuple[str, str, str] | None = None
    with pq.ParquetWriter(path, schema, compression="zstd") as writer:
        for part in label_parts:
            if not part:
                continue
            if last is not None and part[0] <= last:
                raise HeadInputsRefused("the parts of the labels are not in accession order")
            if any(a >= b for a, b in zip(part, part[1:], strict=False)):
                raise HeadInputsRefused("a part of the labels is not sorted, once each")
            last = part[-1]
            writer.write_table(
                pa.table(
                    {
                        "accession": pa.array([t[0] for t in part], pa.string()),
                        "go_id": pa.array([t[1] for t in part], pa.string()),
                        GROUP_COLUMN: pa.array([t[2] for t in part], pa.string()),
                    },
                    schema=schema,
                )
            )
            written += len(part)
    return written


def write_grouped_labels(
    folder: Path, label_parts: Iterable[Sequence[tuple[str, str, str]]]
) -> dict[str, Any]:
    """A grouped training set's labels, written part by part; their record.

    Each part of ``label_parts`` holds the (accession, GO id, group) triples of some members,
    sorted, the parts in ascending accession order (refused otherwise, so the table is
    sorted whole and the same inputs write the same bytes).
    """
    folder.mkdir(parents=True, exist_ok=True)
    written = _write_label_parts(folder / LABELS_FILE, label_parts)
    return _table_record(folder / LABELS_FILE, written)


def write_grouped_tables(
    folder: Path,
    members: Iterable[tuple[str, str, int]],
    terms: Sequence[tuple[str, str, str, int]],
) -> dict[str, dict[str, Any]]:
    """A grouped training set's members and vocabulary, written once its labels are; each
    one's record. ``members`` are (accession, sequence md5, fold); ``terms`` the grouped
    vocabulary, (group, GO id, aspect, positives), in its order (block by block)."""
    folder.mkdir(parents=True, exist_ok=True)
    held = sorted(set(members))
    tables = {
        FOLDS_FILE: pa.table(
            {
                "accession": pa.array([m[0] for m in held], pa.string()),
                "sequence_md5": pa.array([m[1] for m in held], pa.string()),
                "fold": pa.array([int(m[2]) for m in held], pa.int64()),
            }
        ),
        TERMS_FILE: pa.table(
            {
                GROUP_COLUMN: pa.array([t[0] for t in terms], pa.string()),
                "go_id": pa.array([t[1] for t in terms], pa.string()),
                "aspect": pa.array([t[2] for t in terms], pa.string()),
                "positives": pa.array([int(t[3]) for t in terms], pa.int64()),
            }
        ),
    }
    records: dict[str, dict[str, Any]] = {}
    for name, table in tables.items():
        pq.write_table(table, folder / name, compression="zstd")
        records[name] = _table_record(folder / name, table.num_rows)
    return records


def write_grouped_training_set(
    folder: Path,
    members: Iterable[tuple[str, str, int]],
    label_parts: Iterable[Sequence[tuple[str, str, str]]],
    terms: Sequence[tuple[str, str, str, int]],
) -> dict[str, dict[str, Any]]:
    """A grouped training set's three tables (:func:`write_grouped_labels`, then
    :func:`write_grouped_tables`); each one's record, in the order of the training files."""
    records = {LABELS_FILE: write_grouped_labels(folder, label_parts)}
    records.update(write_grouped_tables(folder, members, terms))
    return {name: records[name] for name in TRAINING_FILES}


@dataclass(frozen=True)
class TrainingSet:
    """A training set as the fit reads it: members in accession order, the columns, the labels.

    A column is a term of the vocabulary (``terms`` its GO id, ``aspects`` its aspect) and,
    in a grouped training set, of one evidence group's block (``groups``, empty otherwise).
    ``labelled`` says, per member and mask column (``mask_names``: the aspects, or each
    group's aspects as ``<group>:<aspect>``), whether the member holds that aspect's root
    there, that is, whether it is labelled there; ``column_mask`` names each column's mask
    column. ``positive_rows`` and ``positive_columns`` index each (member, column) pair a
    member holds.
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
    groups: tuple[str, ...] = ()
    mask_names: tuple[str, ...] = ASPECTS
    column_mask: np.ndarray | None = None

    @property
    def members(self) -> int:
        return len(self.accessions)

    @property
    def grouped(self) -> bool:
        return bool(self.groups)

    def mask_of_columns(self) -> np.ndarray:
        """Each column's mask column (its aspect's, when the set is not grouped)."""
        if self.column_mask is not None:
            return self.column_mask
        position = {a: k for k, a in enumerate(ASPECTS)}
        return np.asarray([position[a] for a in self.aspects], dtype=np.int64)


def verified_files(folder: Path, manifest: Mapping[str, Any], names: Sequence[str]) -> None:
    """Refuse unless each named file hashes to the sha256 the manifest's ``files`` records."""
    files = manifest.get("files") or {}
    for name in names:
        recorded = (files.get(name) or {}).get("sha256")
        path = folder / name
        if recorded is None or not path.is_file() or file_sha256(path) != recorded:
            raise HeadInputsRefused(f"{name} does not hash to what the manifest records")


def _codes(column: pa.ChunkedArray, values: Sequence[str]) -> np.ndarray:
    """Each entry's position in ``values``, -1 when it is not there; read chunk by chunk
    through each chunk's dictionary, so a table of many rows is never held as strings."""
    lookup = pa.array(list(values), pa.string())
    parts: list[np.ndarray] = []
    for chunk in column.chunks:
        if pa.types.is_dictionary(chunk.type):
            where = pc.index_in(chunk.dictionary.cast(pa.string()), value_set=lookup)
            table = np.asarray(where.fill_null(-1).to_numpy(zero_copy_only=False), np.int64)
            indices = np.asarray(chunk.indices.to_numpy(zero_copy_only=False), np.int64)
            parts.append(table[indices] if indices.size else indices)
        else:
            where = pc.index_in(chunk, value_set=lookup)
            parts.append(np.asarray(where.fill_null(-1).to_numpy(zero_copy_only=False), np.int64))
    return np.concatenate(parts) if parts else np.zeros(0, dtype=np.int64)


def _grouped_columns(
    vocabulary: pa.Table, groups: Sequence[str]
) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    """A grouped vocabulary's columns (group, GO id, aspect), refused unless its blocks come
    in the order of ``groups`` and each block's terms in GO id order, once each."""
    column_groups = tuple(vocabulary.column(GROUP_COLUMN).to_pylist())
    terms = tuple(vocabulary.column("go_id").to_pylist())
    aspects = tuple(vocabulary.column("aspect").to_pylist())
    order = {g: k for k, g in enumerate(groups)}
    if set(column_groups) - set(order):
        raise HeadInputsRefused(f"{TERMS_FILE} names a group outside {list(groups)}")
    keys = [(order[g], t) for g, t in zip(column_groups, terms, strict=True)]
    if any(a >= b for a, b in zip(keys, keys[1:], strict=False)):
        raise HeadInputsRefused(
            f"{TERMS_FILE} is not block by block in the groups' order, each block's terms "
            "once each in GO id order"
        )
    return column_groups, terms, aspects


@dataclass(frozen=True)
class _Columns:
    """A vocabulary's columns as the labels are read against them: each column's block,
    GO id, aspect and mask column; the mask columns; and each (block, GO id)'s column, the
    GO ids by their position among the distinct ids, then the roots."""

    blocks: tuple[str, ...]
    groups: tuple[str, ...]
    terms: tuple[str, ...]
    aspects: tuple[str, ...]
    mask_names: tuple[str, ...]
    column_mask: np.ndarray
    distinct: tuple[str, ...]
    column_of: np.ndarray

    @property
    def grouped(self) -> bool:
        return bool(self.groups)


def _read_columns(folder: Path, manifest: Mapping[str, Any]) -> _Columns:
    """The vocabulary's columns, refused unless it is the one the manifest records."""
    vocabulary = pq.read_table(folder / TERMS_FILE)
    blocks: tuple[str, ...] = ("",)
    column_groups: tuple[str, ...] = ()
    if GROUP_COLUMN in vocabulary.column_names:
        blocks = tuple((manifest.get("labels") or {}).get("evidence_groups") or ())
        if not blocks:
            raise HeadInputsRefused("a grouped training set's manifest names no evidence groups")
        column_groups, terms, aspects = _grouped_columns(vocabulary, blocks)
    else:
        terms = tuple(vocabulary.column("go_id").to_pylist())
        aspects = tuple(vocabulary.column("aspect").to_pylist())
    if set(aspects) - set(ASPECTS) or set(terms) & set(ROOT_OF.values()):
        raise HeadInputsRefused(f"{TERMS_FILE} holds a root or an aspect outside {ASPECTS}")
    refuse_another_vocabulary(manifest, terms, aspects, column_groups)
    aspect_at = {a: k for k, a in enumerate(ASPECTS)}
    block_at = {g: k for k, g in enumerate(blocks)}
    per_column = column_groups or ("",) * len(terms)
    distinct = tuple(sorted(set(terms)))
    position = {t: k for k, t in enumerate(distinct)}
    column_of = np.full((len(blocks), len(distinct) + len(ASPECTS)), -1, dtype=np.int64)
    for j, (g, t) in enumerate(zip(per_column, terms, strict=True)):
        column_of[block_at[g], position[t]] = j
    return _Columns(
        blocks=blocks,
        groups=column_groups,
        terms=terms,
        aspects=aspects,
        mask_names=(
            tuple(f"{g}:{a}" for g in blocks for a in ASPECTS) if column_groups else ASPECTS
        ),
        column_mask=np.asarray(
            [
                block_at[g] * len(ASPECTS) + aspect_at[a]
                for g, a in zip(per_column, aspects, strict=True)
            ],
            dtype=np.int64,
        ),
        distinct=distinct,
        column_of=column_of,
    )


def _read_labels(
    folder: Path, columns: _Columns, accessions: Sequence[str]
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """The positives (rows and columns) and the mask of each member, read by codes, refused
    when a row names a stranger, a group or a term outside the vocabulary, or a term in an
    aspect whose root the member does not hold there."""
    grouped = columns.grouped
    labels = pq.read_table(
        folder / LABELS_FILE,
        read_dictionary=["accession", "go_id", *([GROUP_COLUMN] if grouped else [])],
    )
    rows = _codes(labels.column("accession"), accessions)
    if (rows < 0).any():
        stranger = labels.column("accession")[int(np.flatnonzero(rows < 0)[0])].as_py()
        raise HeadInputsRefused(f"{LABELS_FILE} labels {stranger}, which is no member")
    distinct = len(columns.distinct)
    ids = _codes(labels.column("go_id"), [*columns.distinct, *(ROOT_OF[a] for a in ASPECTS)])
    block = np.zeros(rows.size, dtype=np.int64)
    if grouped:
        block = _codes(labels.column(GROUP_COLUMN), columns.blocks)
        if (block < 0).any():
            raise HeadInputsRefused(f"{LABELS_FILE} names a group outside {list(columns.blocks)}")
    is_root = ids >= distinct
    labelled = np.zeros((len(accessions), len(columns.mask_names)), dtype=bool)
    labelled[rows[is_root], block[is_root] * len(ASPECTS) + (ids[is_root] - distinct)] = True
    found = np.where(ids < 0, -1, columns.column_of[block, np.maximum(ids, 0)])
    term_rows = ~is_root
    if (found[term_rows] < 0).any():
        at = int(np.flatnonzero(term_rows & (found < 0))[0])
        raise HeadInputsRefused(
            f"{LABELS_FILE} names {labels.column('go_id')[at].as_py()}, which the vocabulary "
            "lacks" + (" in its group" if grouped else "")
        )
    positive_rows = np.ascontiguousarray(rows[term_rows])
    positive_columns = np.ascontiguousarray(found[term_rows])
    if (
        positive_rows.size
        and not labelled[positive_rows, columns.column_mask[positive_columns]].all()
    ):
        raise HeadInputsRefused(
            f"{LABELS_FILE} gives a member a term in an aspect whose root it does not hold"
            + (" in that group" if grouped else "")
        )
    return positive_rows, positive_columns, labelled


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
    columns = _read_columns(folder, manifest)
    positive_rows, positive_columns, labelled = _read_labels(folder, columns, accessions)
    return manifest, TrainingSet(
        accessions=accessions,
        md5s=tuple(members.column("sequence_md5").to_pylist()),
        folds=folds,
        terms=columns.terms,
        aspects=columns.aspects,
        positive_rows=positive_rows,
        positive_columns=positive_columns,
        labelled=labelled,
        count=count,
        groups=columns.groups,
        mask_names=columns.mask_names,
        column_mask=columns.column_mask,
    )


def vocabulary_record(
    terms: Sequence[str], aspects: Sequence[str], groups: Sequence[str] = ()
) -> dict[str, Any]:
    """What a training set's manifest records of its vocabulary, in its order: the rule (the
    grouped rule when ``groups`` names each column's block), the rule in words, how many
    columns and their digest (:func:`terms_digest`)."""
    grouped = bool(groups)
    return {
        "rule": definitions.GROUPED_VOCABULARY_RULE if grouped else definitions.VOCABULARY_RULE,
        "rule_text": (
            definitions.GROUPED_VOCABULARY_RULE_TEXT
            if grouped
            else definitions.VOCABULARY_RULE_TEXT
        ),
        "terms": len(terms),
        "sha256": terms_digest(terms, aspects, groups),
    }


def refuse_another_vocabulary(
    manifest: Mapping[str, Any],
    terms: Sequence[str],
    aspects: Sequence[str],
    groups: Sequence[str] = (),
) -> None:
    """Refuse a training set whose manifest names another vocabulary rule than this
    revision's for its kind (grouped or not), or whose terms table is not the vocabulary the
    manifest records."""
    recorded = manifest.get("vocabulary") or {}
    rule = definitions.GROUPED_VOCABULARY_RULE if groups else definitions.VOCABULARY_RULE
    if recorded.get("rule") != rule:
        raise HeadInputsRefused(
            f"the training set's vocabulary rule is {recorded.get('rule')!r}, not "
            f"{rule!r}: export it again with this revision"
        )
    if recorded.get("terms") != len(terms) or recorded.get("sha256") != terms_digest(
        terms, aspects, groups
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
    groups: tuple[str, ...] = ()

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
    version = GROUPED_FORMAT_VERSION if head.groups else FORMAT_VERSION
    arrays: dict[str, np.ndarray] = {
        "document": _document_array({**head.document, "format_version": version}),
        "terms": np.asarray(head.terms, dtype=np.str_),
        "aspects": np.asarray(head.aspects, dtype=np.str_),
        "members": np.asarray(head.members, dtype=np.str_),
        "member_folds": np.asarray(head.member_folds, dtype=np.int64),
    }
    if head.groups:
        arrays["groups"] = np.asarray(head.groups, dtype=np.str_)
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
        version = int(document.get("format_version", -1))
        if version not in (FORMAT_VERSION, GROUPED_FORMAT_VERSION):
            raise HeadInputsRefused(
                f"weights of format {document.get('format_version')}; this code reads "
                f"{FORMAT_VERSION} and {GROUPED_FORMAT_VERSION}"
            )
        if (version == GROUPED_FORMAT_VERSION) != ("groups" in archive.files):
            raise HeadInputsRefused(
                f"weights of format {version} with{'out' if 'groups' not in archive.files else ''}"
                " each column's group"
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
            groups=tuple(str(g) for g in archive["groups"]) if "groups" in archive.files else (),
        )
    missing = [name for name, parameters in head.models.items() if not parameters]
    aligned = (
        len(head.terms) == len(head.aspects)
        and len(head.members) == len(head.member_folds)
        and (not head.groups or len(head.groups) == len(head.terms))
    )
    if missing or not aligned:
        raise HeadInputsRefused(f"the weights lack models {missing} or misalign their tables")
    return head


def terms_digest(terms: Sequence[str], aspects: Sequence[str], groups: Sequence[str] = ()) -> str:
    """The sha256 of the vocabulary's ``"<GO id>,<aspect>\\n"`` lines, in its order; of its
    ``"<group>,<GO id>,<aspect>\\n"`` lines when ``groups`` names each column's block."""
    if groups:
        lines = "".join(f"{g},{t},{a}\n" for g, t, a in zip(groups, terms, aspects, strict=True))
        return hashlib.sha256(lines.encode()).hexdigest()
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
    "GROUP_COLUMN",
    "FORMAT_VERSION",
    "GROUPED_FORMAT_VERSION",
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
    "write_grouped_labels",
    "write_grouped_tables",
    "write_grouped_training_set",
    "write_training_set",
]
