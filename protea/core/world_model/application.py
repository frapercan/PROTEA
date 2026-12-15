"""The apply of a cut's world model as a pure function over its bundle's files.

A world model is applied from one flat folder of files, the same for the platform's
``apply_world_model`` (which assembles it from the store) and for the method image (whose
bundle holds it): :data:`BUNDLE_FILES`.

- the cluster's bundle: ``world-model.json`` and the six models it names;
- the export's files the apply reads, each checked against the export's manifest (here
  ``export-manifest.json``, as a bundle keeps ``manifest.json`` for itself), itself checked
  against the sha256 the bundle's document records: the terms, the members, the targets, the
  donors, the states, the ``NOT`` terms, the direct rows (the leaves' evidence classes: the
  dated rows in the form ``dates``, ``direct_rows.parquet`` in the form ``presence``,
  :func:`export_files`) and the neighbour lists. No file holds a label after the cut: the
  states are the cut's;
- ``term-codes.npz``: the cut's term codes, checked against the export's record;
- ``vectors.parquet``: the stored vector of each target's and donor's sequence, by md5.

:func:`window_rows` scores the export's targets with the export's lists, as the native apply
does; :func:`query_rows` scores any queries, each with the lists the image's own search finds
over the bundle's donors (:mod:`protea.core.world_model.neighbours`, the export's search) and
the query's state at the cut when the bundle holds its accession with the same sequence. Both
score by the cross-fitting rule and keep every term at or above the grid's floor
(:func:`protea.core.world_model.apply.floor_rows`).
"""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.file_stage import file_sha256, read_record
from protea.core.heads.definitions import FULL_MODEL, fold_model
from protea.core.row_alignment import lookup_by
from protea.core.term_codes.codes import read_term_codes, term_code_matrix
from protea.core.world_model import apply, files
from protea.core.world_model.codecs import term_frame
from protea.core.world_model.cut_inputs import CutFiles, Side, SideVectors, side_inputs, side_of

#: The export's files the apply reads, in the form ``dates`` (:func:`export_files` gives
#: each form's: the form ``presence`` reads ``direct_rows.parquet`` in place of the dated rows).
EXPORT_FILES: tuple[str, ...] = (
    files.MEMBERS,
    files.TARGETS,
    files.DONORS,
    files.STATES,
    files.DENIALS,
    files.DATED_ROWS,
    files.TERMS,
    files.NEIGHBOURS,
)
#: The export's manifest, under a name of its own (a bundle keeps ``manifest.json``).
EXPORT_MANIFEST_FILE = "export-manifest.json"
TERM_CODES_FILE = "term-codes.npz"
VECTORS_FILE = "vectors.parquet"
#: The folds of a bundle the image declares: the instance's shared assignment's five.
FOLDS = 5
#: The models of a cut's bundle: five fold models and the full model.
MODEL_FILES: tuple[str, ...] = (
    *(f"{fold_model(f)}.pt" for f in range(FOLDS)),
    f"{FULL_MODEL}.pt",
)
#: Every file of an apply's folder.
BUNDLE_FILES: tuple[str, ...] = (
    apply.BUNDLE_DOCUMENT,
    *MODEL_FILES,
    *EXPORT_FILES,
    EXPORT_MANIFEST_FILE,
    TERM_CODES_FILE,
    VECTORS_FILE,
)


def export_files(form: str) -> tuple[str, ...]:
    """The export's files the apply reads in ``form``: :data:`EXPORT_FILES` with the form's
    file of direct experimental rows (:func:`protea.core.world_model.files.rows_file`)."""
    rows = files.rows_file(form)
    return tuple(rows if name == files.DATED_ROWS else name for name in EXPORT_FILES)


def write_vectors(path: Path, vectors: Mapping[str, np.ndarray]) -> None:
    """``vectors.parquet``: md5 and the vector in half precision, by md5."""
    md5s = sorted(vectors)
    width = len(next(iter(vectors.values()))) if md5s else 0
    flat = (
        np.concatenate([np.asarray(vectors[m], dtype=np.float16) for m in md5s])
        if md5s
        else np.zeros(0, dtype=np.float16)
    )
    pq.write_table(
        pa.table(
            {
                "md5": pa.array(md5s, pa.string()),
                "vector": pa.FixedSizeListArray.from_arrays(pa.array(flat, pa.float16()), width),
            }
        ),
        path,
        compression="zstd",
    )


def read_vectors(path: Path) -> dict[str, np.ndarray]:
    """``vectors.parquet`` as float32 vectors by md5."""
    table = pq.read_table(path)
    width = table.schema.field("vector").type.list_size
    flat = table.column("vector").combine_chunks().flatten().to_numpy(zero_copy_only=False)
    matrix = np.asarray(flat, dtype=np.float32).reshape(table.num_rows, width)
    return {str(m): matrix[i] for i, m in enumerate(table.column("md5").to_pylist())}


def read_folder(folder: Path) -> tuple[CutFiles, apply.WorldModelBundle]:
    """The export's files and the models, each checked: the manifest against the document's
    record, every export file against the manifest, the term codes against their record."""
    document = read_record(folder / apply.BUNDLE_DOCUMENT)
    expected = str(document["inputs"]["export_manifest_sha256"])
    if file_sha256(folder / EXPORT_MANIFEST_FILE) != expected:
        raise apply.WorldModelRefused(
            f"{EXPORT_MANIFEST_FILE} is not the export's manifest the bundle was fitted on"
        )
    manifest = read_record(folder / EXPORT_MANIFEST_FILE)
    names = export_files(files.form_of(manifest))
    for name in names:
        if name not in manifest["files"] or file_sha256(folder / name) != manifest["files"][name]:
            raise apply.WorldModelRefused(f"{name} is not the file the export's manifest names")
    (codes,) = manifest["term_codes"] if len(manifest["term_codes"]) == 1 else (None,)
    if codes is None or file_sha256(folder / TERM_CODES_FILE) != codes["sha256"]:
        raise apply.WorldModelRefused(f"{TERM_CODES_FILE} is not the export's one source's codes")
    tables = {name: pq.read_table(folder / name) for name in names}
    go_ids, graph, frame = files.ontology(tables[files.TERMS])
    matrix = term_code_matrix(read_term_codes(folder / TERM_CODES_FILE), go_ids)
    cut = CutFiles(folder, manifest, go_ids, graph, term_frame(matrix, go_ids, frame), tables)
    return cut, apply.read_bundle(folder, cut.frame, go_ids)


def _scored(
    cut: CutFiles, bundle: apply.WorldModelBundle, side: Side, vectors: dict[str, np.ndarray]
) -> pa.Table:
    donors = side_of(cut, cut.tables[files.DONORS])
    found = SideVectors(
        np.stack([vectors[m] for m in side.md5s]) if side.md5s else np.zeros((0, 0)),
        np.stack([vectors[m] for m in donors.md5s]),
    )
    if not side.accessions:
        return apply.rows_table([])
    inputs = side_inputs(cut, side, donors, found, {"fit": np.arange(0)})
    cut_release = int(cut.manifest["photo"]["cut_release"])
    builder = apply.application_builder(inputs, bundle.example_configuration(), cut_release)
    return apply.rows_table(apply.floor_rows(bundle, builder, side.accessions))


def window_rows(folder: Path, targets: Sequence[str] | None = None) -> pa.Table:
    """The export's targets (or those of ``targets``) scored with the export's lists."""
    cut, bundle = read_folder(folder)
    side = side_of(cut, cut.tables[files.TARGETS])
    if targets is not None:
        side = side.subset(targets, cut)
    return _scored(cut, bundle, side, read_vectors(folder / VECTORS_FILE))


def column_lookup(table: pa.Table, key: str, value: str, *, context: str) -> dict[Any, Any]:
    """``key`` -> ``value`` over two columns of a table, one row per key: a repeated key raises
    (``lookup_by``) rather than keeping its last value."""
    pairs = lookup_by(
        zip(table.column(key).to_pylist(), table.column(value).to_pylist(), strict=True),
        key=lambda pair: pair[0],
        context=context,
    )
    return {k: v for k, v in pairs.values()}


def bundle_sequences(cut: CutFiles) -> dict[str, str]:
    """Each accession the bundle holds (a member, a target or a donor) -> its sequence md5."""
    held: dict[str, str] = {}
    for name in (files.MEMBERS, files.TARGETS, files.DONORS):
        table = cut.tables[name]
        held |= column_lookup(table, "accession", "sequence_md5", context=f"{name}'s sequences")
    return held


def _query_side(cut: CutFiles, queries: Mapping[str, str]) -> tuple[CutFiles, pa.Table]:
    """The queries as a side (their state at the cut where the bundle holds the accession with
    the same sequence, with that row's ``binding_only_function`` flag, as the native apply reads
    it) and the export's tables with the queries' own lists in place."""
    held = bundle_sequences(cut)
    flags: dict[str, bool] = {}
    for name in (files.MEMBERS, files.TARGETS):
        table = cut.tables[name]
        flags |= column_lookup(
            table, "accession", "binding_only_function", context=f"{name}'s binding-only flags"
        )
    order = sorted(queries)
    known = [a for a in order if held.get(a) == queries[a]]
    states = cut.tables[files.STATES]
    states = states.filter(
        pc.is_in(states.column("accession"), value_set=pa.array(known, pa.string()))
    )
    same = set(known)
    table = pa.table(
        {
            "accession": pa.array(order, pa.string()),
            "sequence_md5": pa.array([queries[a] for a in order], pa.string()),
            "binding_only_function": pa.array(
                [a in same and bool(flags.get(a, False)) for a in order], pa.bool_()
            ),
        }
    )
    tables = {**cut.tables, files.STATES: pa.concat_tables([states, _donor_states(cut, known)])}
    return dataclasses.replace(cut, tables=tables), table


def _donor_states(cut: CutFiles, known: list[str]) -> pa.Table:
    """The donors' states, which the query side's states must keep beside its own."""
    states = cut.tables[files.STATES]
    donors = set(cut.tables[files.DONORS].column("accession").to_pylist()) - set(known)
    return states.filter(
        pc.is_in(states.column("accession"), value_set=pa.array(sorted(donors), pa.string()))
    )


def query_rows(
    folder: Path, queries: Mapping[str, str], vectors: Mapping[str, np.ndarray]
) -> tuple[pa.Table, pa.Table]:
    """``queries`` (accession -> sequence md5, each with a vector by md5 in ``vectors``)
    scored with the lists the image's own search finds; the rows and those lists.

    A vector the caller embedded is rounded to half precision, as the stored ones are
    (:func:`stored_precision`). A query whose accession the bundle holds with another sequence
    is a new query: it is scored under :func:`new_query_key`, so it inherits none of that
    accession's states, denials, dated rows or fold model; its search still leaves the
    accession out, as the transfer's self-exclusion by accession does."""
    cut, bundle = read_folder(folder)
    every = read_vectors(folder / VECTORS_FILE) | {
        m: stored_precision(v) for m, v in vectors.items()
    }
    lists = searched_lists(cut, queries, every)
    held = bundle_sequences(cut)
    renamed = {a: new_query_key(a, m) for a, m in queries.items() if a in held and held[a] != m}
    keyed = {renamed.get(a, a): m for a, m in queries.items()}
    narrowed, table = _query_side(cut, keyed)
    own = with_accessions(lists, renamed)
    narrowed = dataclasses.replace(narrowed, tables={**narrowed.tables, files.NEIGHBOURS: own})
    rows = _scored(narrowed, bundle, side_of(narrowed, table), every)
    return with_accessions(rows, {k: a for a, k in renamed.items()}), lists


def stored_precision(vector: Any) -> np.ndarray:
    """A vector as the platform stores it: float32 rounded to half precision, read back as
    float32 (``sequence_embedding`` holds half precision; ``vectors.parquet`` too)."""
    return np.asarray(vector, dtype=np.float32).astype(np.float16).astype(np.float32)


def new_query_key(accession: str, md5: str) -> str:
    """The key a query is scored under when its accession is the bundle's with another
    sequence: no table of the bundle names it, and it sorts where the accession sorts."""
    return f"{accession} {md5}"


def with_accessions(table: pa.Table, renamed: Mapping[str, str]) -> pa.Table:
    """``table`` with each accession in ``renamed`` replaced by its new name."""
    if not renamed:
        return table
    column = [renamed.get(a, a) for a in table.column("accession").to_pylist()]
    index = table.schema.get_field_index("accession")
    return table.set_column(index, "accession", pa.array(column, pa.string()))


def searched_lists(
    cut: CutFiles, queries: Mapping[str, str], vectors: Mapping[str, np.ndarray]
) -> pa.Table:
    """The export's search (:func:`protea.core.world_model.neighbours.neighbour_table`) over
    the bundle's donors, at the export's depth, for ``queries``."""
    from protea.core.world_model.neighbours import DonorPool, neighbour_table

    donors = cut.tables[files.DONORS]
    md5_of = column_lookup(donors, "accession", "sequence_md5", context="the donors' sequences")
    terms = cut.tables[files.TERMS]
    aspect_of = column_lookup(terms, "go_id", "aspect", context="the terms' aspects")
    held: dict[str, set[int]] = {}
    states = cut.tables[files.STATES]
    for a, g in zip(
        states.column("accession").to_pylist(), states.column("go_id").to_pylist(), strict=True
    ):
        if a in md5_of and g in aspect_of:
            held.setdefault(a, set()).add(files.ASPECT_CODES.index(aspect_of[g]))
    pool = DonorPool.of(md5_of, dict(vectors), held)
    order = sorted(queries)
    matrix = np.stack([np.asarray(vectors[queries[a]], dtype=np.float32) for a in order])
    depth = int(cut.manifest["neighbours"]["depth"])
    return neighbour_table(order, [queries[a] for a in order], matrix, pool, depth)


__all__ = [
    "BUNDLE_FILES",
    "EXPORT_FILES",
    "EXPORT_MANIFEST_FILE",
    "MODEL_FILES",
    "TERM_CODES_FILE",
    "VECTORS_FILE",
    "export_files",
    "query_rows",
    "read_folder",
    "read_vectors",
    "searched_lists",
    "window_rows",
    "write_vectors",
]
