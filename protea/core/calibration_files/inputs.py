"""A calibration fit's inputs as files: what the platform exports and a cluster stage reads.

With ``export_inputs`` a fit writes the rows it would fit on, and nothing else, as parquet
files and a manifest (:data:`MANIFEST`), in the fit's order:

- **a regime calibration** (``regime_calibration``): one file per source
  (``source-<n>.parquet``), its scoring rows on every fitting window: each row's stratum key
  (``key``, an index into the keys the manifest lists for the source), ``score``, ``fold``,
  ``fitting`` flag, ``label`` and ``protein``, numbered in order of first appearance over the
  source's rows (a fit reads of a protein only which rows share it: its census counts
  distinct proteins). The manifest names each window's span of the source's rows.
- **a calibrated maximum** (``calibrated_maximum``): one file per fitting window
  (``window-<n>.parquet``), its rows inside the window's benchmark pairs, the rule's input
  side by side: each sub-source's calibrated probability (``score_<j>``) and whether it
  proposed the row (``proposed_<j>``), in the order of the labels the manifest lists, the
  row's ``cell`` and ``aspect``, its protein's comparator features (``idbar``,
  ``best_evalue``) when the rule reads them, its ``label``, ``fitting`` flag and ``fold``.
- **a stratum mixture** (``stratum_mixture_weights``): one file per fitting window, each
  member's probability (``probability_<j>``, in the members' order), the row's leaf
  ``path`` (an index into the paths the manifest lists), ``label``, ``fitting`` flag,
  information accretion (``mass``) and ``fold``.

No accession and no term is written, and no truth but the fitting windows': an export
refuses a window that ends after :data:`LAST_EXPORTED_CUT` (:func:`refuse_late_truth`), and
a cluster stage refuses a manifest that names one. The manifest names the kind, the fit's
options, its payload's digest, each window with its cuts, the fold assignment, and every
file's sha256 and rows. A file is written one way: the same rows write the same bytes,
written at once (:func:`write_table`) or a batch of rows at a time (:class:`TableStream`),
so the platform holds a fit read back to the rows it reads now by writing them again, and
hashing them (:class:`Sha256Sink`).

Pure: numpy and pyarrow, so a cluster stage reads what the platform wrote with this file.
"""

from __future__ import annotations

import hashlib
import io
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.calibration.calibration_stratum import StratumKey
from protea.core.calibration.maximum import CombinationRows, SourceMatrix
from protea.core.calibration.regime import SourceFrame
from protea.core.fit_files import FilesRefused, read_named, sha256_of
from protea.core.stratum_mixture.fit import MixtureInputs

#: An export's manifest.
MANIFEST = "fit-inputs.json"
#: The weights kinds whose fits are exported, one per operation.
REGIME_CALIBRATION = "regime_calibration"
CALIBRATED_MAXIMUM = "calibrated_maximum"
STRATUM_MIXTURE = "stratum_mixture_weights"
KINDS: tuple[str, ...] = (REGIME_CALIBRATION, CALIBRATED_MAXIMUM, STRATUM_MIXTURE)
#: The last cut whose truth an export may carry. The fitting windows end at it; a window
#: that ends after it (the selection window 211 to 227) only confirms, on the platform.
LAST_EXPORTED_CUT = 211
#: The rules of a calibrated maximum whose rows carry their protein's comparator features.
FEATURE_RULES: tuple[str, ...] = ("identity_weighted_mix", "homology_then_neighbour_cascade")
#: Rows per row group of an export's file.
ROW_GROUP = 1 << 20
#: Rows renumbered at a time by :func:`first_appearance`.
_CHUNK = 1 << 22


def refuse_late_truth(windows: Sequence[Mapping[str, Any]]) -> None:
    """Refuse an export holding truth after :data:`LAST_EXPORTED_CUT`.

    ``windows`` are the export's windows, each its ``id`` with its opening (``start``) and
    closing (``end``) cut: a window that closes after the mark, as one that opens at or
    after it does, holds truth that never leaves the platform.
    """
    late = [w for w in windows if int(w["end"]) > LAST_EXPORTED_CUT]
    if late:
        named = ", ".join(f"{w['id']} ({w['start']} to {w['end']})" for w in late)
        raise FilesRefused(
            f"an export carries the truth of windows that end at or before cut "
            f"{LAST_EXPORTED_CUT} only, and {named} ends after it: its truth never leaves the "
            "platform"
        )


def first_appearance(codes: np.ndarray) -> np.ndarray:
    """Each row's code renumbered in order of first appearance over the rows.

    Two rows share a number when they share a code, and the numbers do not depend on the
    codes' values, so rows read under two vocabularies number alike. Read a chunk at a time.
    """
    codes = np.asarray(codes)
    out = np.empty(codes.shape[0], dtype=np.int64)
    if codes.size == 0:
        return out.astype(np.int32)
    number = np.full(int(codes.max()) + 1, -1, dtype=np.int64)
    seen = 0
    for start in range(0, codes.shape[0], _CHUNK):
        chunk = codes[start : start + _CHUNK].astype(np.int64)
        distinct, first = np.unique(chunk, return_index=True)
        new = number[distinct] < 0
        fresh = distinct[new][np.argsort(first[new], kind="stable")]
        number[fresh] = np.arange(seen, seen + fresh.size)
        seen += int(fresh.size)
        out[start : start + chunk.size] = number[chunk]
    return out.astype(np.min_scalar_type(max(seen - 1, 0)))


def write_table(table: pa.Table, path: Path) -> str:
    """One file of an export, written the one way an export and a read's check both write it;
    its sha256."""
    pq.write_table(table, path, row_group_size=ROW_GROUP)
    return sha256_of(path)


class Sha256Sink(io.RawIOBase):
    """A binary sink that hashes the bytes written to it, in order, and keeps none: a file's
    sha256 without the file."""

    def __init__(self) -> None:
        super().__init__()
        self._digest = hashlib.sha256()
        self._written = 0

    def writable(self) -> bool:
        return True

    def write(self, data: Any) -> int:
        view = memoryview(data).cast("B")
        self._digest.update(view)
        self._written += view.nbytes
        return view.nbytes

    def tell(self) -> int:
        return self._written

    def hexdigest(self) -> str:
        """The sha256 of the bytes written so far."""
        return self._digest.hexdigest()


class TableStream:
    """One file of an export written a batch of rows at a time, with the bytes
    :func:`write_table` writes for all its rows at once.

    The rows are cut into row groups of :data:`ROW_GROUP` rows, each written from one
    contiguous chunk, as :func:`write_table` cuts a table whose columns are one chunk each
    (every table this module builds), and a file without rows holds the one empty row group
    :func:`write_table` writes for an empty table; the batches come with one schema, the
    first's. Only the rows of the row group being filled and the last batch are held.
    ``sink`` is the file's path, or a :class:`Sha256Sink`, which hashes the file without
    writing it. :meth:`close` ends the file; the rows written.
    """

    def __init__(self, sink: Path | Sha256Sink) -> None:
        self._sink = sink
        self._writer: pq.ParquetWriter | None = None
        self._empty: pa.Table | None = None
        self._pending: list[pa.Table] = []
        self._held = 0
        self.rows = 0

    def add(self, table: pa.Table) -> None:
        """A batch of the file's rows, after the rows added before it."""
        if self._empty is None:
            self._empty = table.slice(0, 0)
        elif not table.schema.equals(self._empty.schema, check_metadata=True):
            raise ValueError(f"a file's rows come with one schema, not {table.schema}")
        self.rows += table.num_rows
        if table.num_rows:
            self._pending.append(table)
            self._held += table.num_rows
            self._flush(final=False)

    def close(self) -> int:
        """The file ended (its last row group and its footer); the rows written."""
        if self._empty is None:
            raise ValueError("a file is written from at least one batch, which gives its columns")
        self._flush(final=True)
        if self._writer is None:
            self._open().write_table(self._empty, row_group_size=ROW_GROUP)
        assert self._writer is not None
        self._writer.close()
        return self.rows

    def _open(self) -> pq.ParquetWriter:
        if self._writer is None:
            assert self._empty is not None
            where = str(self._sink) if isinstance(self._sink, Path) else self._sink
            self._writer = pq.ParquetWriter(where, self._empty.schema)
        return self._writer

    def _flush(self, final: bool) -> None:
        while self._held >= ROW_GROUP or (final and self._held):
            joined = pa.concat_tables(self._pending).combine_chunks()
            take = min(ROW_GROUP, joined.num_rows)
            self._open().write_table(joined.slice(0, take), row_group_size=ROW_GROUP)
            rest = joined.slice(take)
            self._pending = [rest] if rest.num_rows else []
            self._held = rest.num_rows


def write_manifest(path: Path, manifest: Mapping[str, Any]) -> str:
    """An export's manifest as sorted, indented JSON; its sha256, which names the export."""
    path.write_text(json.dumps(manifest, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    return sha256_of(path)


def _column(table: pa.Table, name: str) -> np.ndarray:
    return np.asarray(table.column(name).to_numpy())


def _strings(table: pa.Table, name: str) -> np.ndarray:
    """A string column as an object array, each distinct value one shared string."""
    column = table.column(name)
    if not pa.types.is_dictionary(column.type):
        column = pa.chunked_array(
            [chunk.dictionary_encode() for chunk in column.chunks],
            pa.dictionary(pa.int32(), pa.string()),
        )
    parts = [
        np.array(chunk.dictionary.to_pylist(), dtype=object)[chunk.indices.to_numpy()]
        for chunk in column.chunks
    ]
    return np.concatenate(parts) if parts else np.zeros(0, dtype=object)


# ------------------------------------------------------------------ a regime calibration


def regime_table(frame: SourceFrame) -> pa.Table:
    """A source's scoring rows as its file holds them."""
    return pa.table(
        {
            "key": frame.key_index,
            "score": np.asarray(frame.scores, dtype=np.float64),
            "fold": frame.folds,
            "fitting": np.asarray(frame.fitting, dtype=bool),
            "label": np.asarray(frame.labels, dtype=bool),
            "protein": first_appearance(frame.proteins),
        }
    )


def regime_frame(table: pa.Table, label: str, keys: Sequence[str]) -> SourceFrame:
    """A source's frame from its file and its keys, as the fit reads it."""
    return SourceFrame(
        label=label,
        keys=tuple(StratumKey.from_text(text) for text in keys),
        key_index=_column(table, "key"),
        scores=_column(table, "score").astype(np.float64, copy=False),
        folds=_column(table, "fold"),
        fitting=_column(table, "fitting").astype(bool, copy=False),
        labels=_column(table, "label").astype(bool, copy=False),
        proteins=_column(table, "protein"),
    )


# ------------------------------------------------------------------ a calibrated maximum


def maximum_table(
    rows: CombinationRows,
    target: tuple[np.ndarray, np.ndarray, np.ndarray],
    features: bool,
) -> pa.Table:
    """One window's rows as its file holds them; ``target`` is ``(labels, folds, fitting)``."""
    labels, folds, fitting = target
    columns: dict[str, Any] = {}
    for j in range(rows.matrix.scores.shape[1]):
        columns[f"score_{j}"] = np.ascontiguousarray(rows.matrix.scores[:, j], dtype=np.float64)
        columns[f"proposed_{j}"] = np.ascontiguousarray(rows.matrix.proposed[:, j], dtype=bool)
    columns["cell"] = pa.array(rows.cells, pa.string())
    columns["aspect"] = pa.array(rows.aspects, pa.string())
    if features:
        columns["idbar"] = np.asarray(rows.idbar, dtype=np.float64)
        columns["best_evalue"] = np.asarray(rows.best_evalue, dtype=np.float64)
    columns["label"] = np.asarray(labels, dtype=np.int8)
    columns["fitting"] = np.asarray(fitting, dtype=bool)
    columns["fold"] = np.asarray(folds, dtype=np.int8)
    return pa.table(columns)


def maximum_inputs(
    paths: Sequence[Path], sizes: Sequence[int], labels: Sequence[str], features: bool
) -> tuple[CombinationRows, tuple[np.ndarray, np.ndarray, np.ndarray]]:
    """Every window's rows stacked in window order, as the fit reads them, and their
    ``(labels, folds, fitting)``."""
    n, width = int(sum(sizes)), len(labels)
    scores = np.empty((n, width), dtype=np.float64)
    proposed = np.empty((n, width), dtype=bool)
    cells = np.empty(n, dtype=object)
    aspects = np.empty(n, dtype=object)
    idbar = np.zeros(n, dtype=np.float64)
    best_evalue = np.full(n, np.inf, dtype=np.float64)
    target = np.empty(n, dtype=np.float64)
    folds = np.empty(n, dtype=np.int64)
    fitting = np.empty(n, dtype=bool)
    start = 0
    for path, size in zip(paths, sizes, strict=True):
        table = pq.read_table(path)
        if table.num_rows != size:
            raise FilesRefused(f"{path.name} holds {table.num_rows} rows, not {size}")
        stop = start + size
        for j in range(width):
            scores[start:stop, j] = _column(table, f"score_{j}")
            proposed[start:stop, j] = _column(table, f"proposed_{j}")
        cells[start:stop] = _strings(table, "cell")
        aspects[start:stop] = _strings(table, "aspect")
        if features:
            idbar[start:stop] = _column(table, "idbar")
            best_evalue[start:stop] = _column(table, "best_evalue")
        target[start:stop] = _column(table, "label")
        folds[start:stop] = _column(table, "fold")
        fitting[start:stop] = _column(table, "fitting")
        start = stop
    rows = CombinationRows(
        matrix=SourceMatrix(tuple(labels), scores, proposed),
        cells=cells,
        aspects=aspects,
        idbar=idbar,
        best_evalue=best_evalue,
    )
    return rows, (target, folds, fitting)


# ------------------------------------------------------------------ a stratum mixture


def mixture_table(
    probabilities: np.ndarray,
    path_of_row: np.ndarray,
    target: tuple[np.ndarray, np.ndarray, np.ndarray],
    mass: np.ndarray,
) -> pa.Table:
    """One window's rows as its file holds them; ``target`` is ``(labels, folds, fitting)``."""
    labels, folds, fitting = target
    columns: dict[str, Any] = {
        f"probability_{j}": np.ascontiguousarray(probabilities[:, j], dtype=np.float64)
        for j in range(probabilities.shape[1])
    }
    columns["path"] = np.asarray(path_of_row, dtype=np.int32)
    columns["label"] = np.asarray(labels, dtype=np.int8)
    columns["fitting"] = np.asarray(fitting, dtype=bool)
    columns["mass"] = np.asarray(mass, dtype=np.float64)
    columns["fold"] = np.asarray(folds, dtype=np.int8)
    return pa.table(columns)


def mixture_inputs(
    paths: Sequence[Path],
    sizes: Sequence[int],
    members: Sequence[str],
    leaf_paths: Sequence[Sequence[str]],
) -> MixtureInputs:
    """Every window's rows stacked in window order, as the mixture's fit reads them."""
    n, width = int(sum(sizes)), len(members)
    probabilities = np.empty((n, width), dtype=np.float64)
    path_of_row = np.empty(n, dtype=np.int64)
    labels = np.empty(n, dtype=np.float64)
    fitting = np.empty(n, dtype=bool)
    mass = np.empty(n, dtype=np.float64)
    folds = np.empty(n, dtype=np.int64)
    start = 0
    for path, size in zip(paths, sizes, strict=True):
        table = pq.read_table(path)
        if table.num_rows != size:
            raise FilesRefused(f"{path.name} holds {table.num_rows} rows, not {size}")
        stop = start + size
        for j in range(width):
            probabilities[start:stop, j] = _column(table, f"probability_{j}")
        path_of_row[start:stop] = _column(table, "path")
        labels[start:stop] = _column(table, "label")
        fitting[start:stop] = _column(table, "fitting")
        mass[start:stop] = _column(table, "mass")
        folds[start:stop] = _column(table, "fold")
        start = stop
    return MixtureInputs(
        members=tuple(members),
        probabilities=probabilities,
        paths=[tuple(str(part) for part in leaf) for leaf in leaf_paths],
        path_of_row=path_of_row,
        labels=labels,
        fitting=fitting,
        mass=mass,
        folds=folds,
    )


# ------------------------------------------------------------------ an export, read


def read_export(folder: Path, sha256: str) -> tuple[dict[str, Any], list[Path]]:
    """The export copied to ``folder``: its manifest and its files, in the manifest's order.

    Refused unless the manifest hashes to ``sha256`` (the last part of the export's prefix),
    says it is complete, names a kind this code fits and no window that ends after
    :data:`LAST_EXPORTED_CUT`, and every file hashes to what it records.
    """
    manifest = read_named(folder / MANIFEST, sha256, "the export's manifest")
    try:
        kind = manifest["kind"]
        if kind not in KINDS:
            raise FilesRefused(f"the export in {folder} is of kind {kind!r}, not one of {KINDS}")
        refuse_late_truth(manifest["windows"])
        paths = []
        for unit in manifest["units"]:
            path = folder / str(unit["file"])
            if not path.is_file():
                raise FilesRefused(f"{folder} lacks the export's {unit['file']}")
            if sha256_of(path) != unit["sha256"]:
                raise FilesRefused(
                    f"the export's {unit['file']} in {folder} is not the one its manifest names"
                )
            paths.append(path)
    except FilesRefused:
        raise
    except (KeyError, TypeError, ValueError) as error:
        raise FilesRefused(
            f"the manifest in {folder} does not read as an export's: {error!r}"
        ) from error
    return manifest, paths


__all__ = [
    "CALIBRATED_MAXIMUM",
    "FEATURE_RULES",
    "KINDS",
    "LAST_EXPORTED_CUT",
    "MANIFEST",
    "REGIME_CALIBRATION",
    "ROW_GROUP",
    "STRATUM_MIXTURE",
    "Sha256Sink",
    "TableStream",
    "first_appearance",
    "maximum_inputs",
    "maximum_table",
    "mixture_inputs",
    "mixture_table",
    "read_export",
    "refuse_late_truth",
    "regime_frame",
    "regime_table",
    "write_manifest",
    "write_table",
]
