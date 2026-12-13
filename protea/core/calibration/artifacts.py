"""The out-of-fold artifact: the scores a fitted level gives the rows of its fitting windows.

Every fitted level keeps, beside its weights, the scores its fold models gave the
scoring rows of the fitting windows, each from the model that did not see the row's
fold, after the level's map, its hierarchy restoration and nothing else (the
rendering is the evaluator's, applied when the scores are written for it). The
levels above it read these rows, never the level's own fit, and a level reads them
only under the fold assignment they were fitted under.

One parquet per fit, every source of the fit in it: one row per (window, accession,
term, source) with the columns of :data:`OUT_OF_FOLD_COLUMNS`. Its bytes are named
by their sha256 inside the fit's document, so the weights' digest covers them.
"""

from __future__ import annotations

import io
from collections.abc import Iterable, Sequence
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

#: The artifact's columns: the window and the protein's accession, the term's aspect and
#: id, the score, the protein's fold and the source's label.
OUT_OF_FOLD_COLUMNS: tuple[str, ...] = (
    "window",
    "accession",
    "aspect",
    "term",
    "score",
    "fold",
    "source",
)

OUT_OF_FOLD_SCHEMA = pa.schema(
    [
        ("window", pa.string()),
        ("accession", pa.string()),
        ("aspect", pa.string()),
        ("term", pa.string()),
        ("score", pa.float64()),
        ("fold", pa.int16()),
        ("source", pa.string()),
    ]
)


def out_of_fold_table(
    window: str,
    source: str,
    columns: tuple[Sequence[str], Sequence[str], Sequence[str], np.ndarray, np.ndarray],
) -> pa.Table:
    """One source's rows on one window: ``(accessions, aspects, terms, scores, folds)``."""
    accessions, aspects, terms, scores, folds = columns
    n = len(accessions)
    return pa.table(
        {
            "window": pa.array([window] * n, pa.string()),
            "accession": pa.array(list(accessions), pa.string()),
            "aspect": pa.array(list(aspects), pa.string()),
            "term": pa.array(list(terms), pa.string()),
            "score": pa.array(np.asarray(scores, dtype=np.float64), pa.float64()),
            "fold": pa.array(np.asarray(folds, dtype=np.int16), pa.int16()),
            "source": pa.array([source] * n, pa.string()),
        },
        schema=OUT_OF_FOLD_SCHEMA,
    )


def artifact_bytes(tables: Sequence[pa.Table]) -> bytes:
    """The artifact's bytes: every table, ordered by source, window, accession and term."""
    joined = (
        pa.concat_tables([t.select(list(OUT_OF_FOLD_COLUMNS)) for t in tables])
        if tables
        else OUT_OF_FOLD_SCHEMA.empty_table()
    )
    order = [("source", "ascending"), ("window", "ascending"), ("accession", "ascending")]
    joined = joined.sort_by([*order, ("term", "ascending")])
    buffer = io.BytesIO()
    pq.write_table(joined, buffer, compression="zstd")
    return buffer.getvalue()


#: The rows of a row group of the artifact: pyarrow's default for ``pq.write_table``, which
#: :func:`artifact_bytes` writes with, so :func:`ordered_artifact_bytes` cuts the same groups.
ROW_GROUP_ROWS = 1024 * 1024


def ordered_artifact_bytes(tables: Iterable[pa.Table]) -> bytes:
    """The artifact's bytes from tables already in its order, without joining them.

    ``tables`` come in the artifact's order (by source, window, accession and term, each
    table's rows in it), as many as the caller makes at once. The rows are cut into row
    groups of :data:`ROW_GROUP_ROWS`, each written from one contiguous chunk, which is
    how :func:`artifact_bytes` writes its one sorted table: the bytes are the same, and
    only one row group's rows are held at a time.
    """
    pending: list[pa.Table] = []
    held = 0
    buffer = io.BytesIO()
    writer: pq.ParquetWriter | None = None

    def flush(final: bool) -> None:
        nonlocal pending, held, writer
        while held >= ROW_GROUP_ROWS or (final and held):
            joined = pa.concat_tables(pending).combine_chunks()
            take = min(ROW_GROUP_ROWS, joined.num_rows)
            if writer is None:
                writer = pq.ParquetWriter(buffer, OUT_OF_FOLD_SCHEMA, compression="zstd")
            writer.write_table(joined.slice(0, take), row_group_size=ROW_GROUP_ROWS)
            rest = joined.slice(take)
            pending = [rest] if rest.num_rows else []
            held = rest.num_rows

    for table in tables:
        if table.num_rows:
            pending.append(table.select(list(OUT_OF_FOLD_COLUMNS)).cast(OUT_OF_FOLD_SCHEMA))
            held += table.num_rows
            flush(final=False)
    flush(final=True)
    if writer is None:
        return artifact_bytes([])
    writer.close()
    return buffer.getvalue()


def read_artifact(blob: bytes) -> pa.Table:
    """The artifact's rows, refusing a file without its columns."""
    read_artifact_schema(blob)
    return pq.read_table(io.BytesIO(blob))


def read_artifact_schema(blob: bytes | Path) -> pa.Schema:
    """The artifact's schema, from its bytes or its file, refusing a file without its columns
    (no row is read)."""
    schema = pq.read_schema(io.BytesIO(blob) if isinstance(blob, bytes) else str(blob))
    missing = [c for c in OUT_OF_FOLD_COLUMNS if c not in schema.names]
    if missing:
        raise ValueError(f"an out-of-fold artifact without {missing} is not one")
    return schema


def rows_of(table: pa.Table, source: str) -> pa.Table:
    """One source's rows of the artifact, refusing a source it does not hold."""
    picked = table.filter(pc.equal(table["source"], source))
    if picked.num_rows == 0:
        held = sorted(set(table["source"].to_pylist()))
        raise ValueError(f"the out-of-fold artifact holds no source {source!r}; it holds {held}")
    return picked


__all__ = [
    "OUT_OF_FOLD_COLUMNS",
    "OUT_OF_FOLD_SCHEMA",
    "ROW_GROUP_ROWS",
    "artifact_bytes",
    "ordered_artifact_bytes",
    "out_of_fold_table",
    "read_artifact",
    "read_artifact_schema",
    "rows_of",
]
