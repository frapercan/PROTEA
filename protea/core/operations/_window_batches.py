"""A fitting window's rows read in batches of whole proteins, each batch sized by its bytes.

A calibrated maximum's or a stratum mixture's rows on a window are every label's
out-of-fold rows side by side, ordered by protein, then term
(:func:`~protea.core.operations._maximum_rows.coded_side_by_side`). On the full corpus a
window's rows side by side do not fit the platform's training worker, so an export of them,
and the read of a cluster's fit that writes them again, take them a batch at a time
(:func:`window_batches`).

A batch is a run of whole proteins in the order of their accessions, cut where the
labels' rows of the next protein would take the batch past :data:`BATCH_BYTES`, each row
counted at the bytes the caller says a row takes side by side (``row_bytes``). A batch's
rows side by side are the window's rows side by side of its proteins, in their order, so
the batches, one after the other, are the window's rows.

Each label's rows are read twice, a run of rows at a time, their strings as dictionaries:
first their proteins, counted per protein, which cut the batches; then their proteins, terms
and scores, coded and written to a scratch folder grouped by batch, each group in the
label's order (so a repeated row keeps its last score, as it does read whole). A batch is
read back from the files mapped in memory, so only a run of a label's rows, or one batch's
rows, is held at a time.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from pathlib import Path

import numpy as np
import pyarrow as pa

from protea.core.operations._calibration_rows import Vocabulary

#: The bytes a batch of a window's rows may take side by side, as the caller counts a row.
BATCH_BYTES = 1 << 30

#: The arrays a label's rows are kept as, one file each.
_ARRAYS = ("proteins", "terms", "scores")

#: The types the arrays are kept as.
_TYPES = (np.int32, np.int32, np.float64)

#: A label's rows on the window, read as ``(label, columns, dictionary columns)``: tables
#: of a run of rows each, one after the other the label's rows in its order.
ReadRows = Callable[[str, Sequence[str], Sequence[str]], Iterable[pa.Table]]


def coded(vocabulary: Vocabulary, column: pa.ChunkedArray) -> np.ndarray:
    """Each row's code in ``vocabulary``, a dictionary chunk's values coded once."""
    parts: list[np.ndarray] = []
    for chunk in column.chunks:
        if chunk.null_count:
            raise ValueError("an out-of-fold row names every protein and term")
        if pa.types.is_dictionary(chunk.type):
            at = np.asarray(chunk.indices.to_numpy(zero_copy_only=False), dtype=np.int64)
            parts.append(vocabulary.codes(chunk.dictionary)[at])
        else:
            parts.append(vocabulary.codes(chunk))
    return np.concatenate(parts).astype(np.int32) if parts else np.zeros(0, dtype=np.int32)


class WindowBatches:
    """A window's rows grouped by batch: each label's coded rows in a folder, and where each
    batch's rows start among them."""

    def __init__(
        self, folder: Path, labels: Sequence[str], starts: dict[str, np.ndarray], count: int
    ) -> None:
        self.folder = folder
        self.labels = tuple(labels)
        self.starts = starts
        self.count = count

    def columns(self, batch: int) -> dict[str, tuple[np.ndarray, np.ndarray, np.ndarray]]:
        """Each label's rows of ``batch``, in the label's order: protein and term codes, scores."""
        out: dict[str, tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
        for index, label in enumerate(self.labels):
            start, stop = (int(v) for v in self.starts[label][batch : batch + 2])
            proteins, terms, scores = (
                self._rows(index, name, kind, start, stop)
                for name, kind in zip(_ARRAYS, _TYPES, strict=True)
            )
            out[label] = (proteins, terms, scores)
        return out

    def _rows(self, index: int, name: str, kind: type, start: int, stop: int) -> np.ndarray:
        """Rows ``[start, stop)`` of one label's array, copied from its file mapped only for
        the copy."""
        if stop <= start:
            return np.zeros(0, dtype=kind)
        mapped = np.load(self.folder / f"{index}-{name}.npy", mmap_mode="r")
        try:
            return np.array(mapped[start:stop])
        finally:
            del mapped


def protein_batches(
    rows_per_protein: np.ndarray, words: Sequence[str], row_bytes: int, budget: int
) -> tuple[np.ndarray, int]:
    """Each protein code's batch (-1 for a protein without rows) and the batches' count.

    The proteins with rows, in the order of their accessions (``words``), are cut where the
    next protein's rows would take the batch past ``budget`` bytes at ``row_bytes`` a row;
    a protein whose rows alone pass it is a batch of its own. A window without rows is one
    empty batch.
    """
    batch_of = np.full(rows_per_protein.size, -1, dtype=np.int32)
    present = np.flatnonzero(rows_per_protein).tolist()
    batch, held = 0, 0
    for code in sorted(present, key=lambda c: words[c]):
        size = int(rows_per_protein[code]) * int(row_bytes)
        if held and held + size > budget:
            batch, held = batch + 1, 0
        batch_of[code] = batch
        held += size
    return batch_of, batch + 1


def window_batches(
    read: ReadRows,
    labels: Sequence[str],
    vocabularies: tuple[Vocabulary, Vocabulary],
    row_bytes: int,
    folder: Path,
) -> WindowBatches:
    """A window's rows grouped by batch of whole proteins, under :data:`BATCH_BYTES`.

    ``read`` gives a label's rows on the window, a run at a time; ``vocabularies`` code the
    proteins and the terms; ``row_bytes`` is what a row takes side by side, as the caller
    holds it; the labels' coded rows are written to ``folder``.
    """
    proteins_vocabulary = vocabularies[0]
    folder.mkdir(parents=True, exist_ok=True)
    counted: list[np.ndarray] = []
    for label in labels:
        counts = np.zeros(0, dtype=np.int64)
        for found in read(label, ("accession",), ("accession",)):
            proteins = coded(proteins_vocabulary, found.column("accession"))
            counts = _summed(counts, np.bincount(proteins))
        counted.append(counts)
    size = len(proteins_vocabulary)
    per_label = [_summed(np.zeros(size, dtype=np.int64), counts) for counts in counted]
    rows_per_protein = np.sum(per_label, axis=0) if per_label else np.zeros(size, np.int64)
    words = proteins_vocabulary.values
    batch_of, count = protein_batches(rows_per_protein, words, row_bytes, BATCH_BYTES)
    starts: dict[str, np.ndarray] = {}
    for index, label in enumerate(labels):
        mine = per_label[index]
        present = np.flatnonzero(mine)
        sizes = np.bincount(batch_of[present], weights=mine[present], minlength=count)
        starts[label] = np.concatenate([[0], np.cumsum(sizes)]).astype(np.int64)
        tables = read(label, ("accession", "term", "score"), ("accession", "term"))
        _grouped(tables, vocabularies, (batch_of, starts[label]), folder, index)
    return WindowBatches(folder, labels, starts, count)


def _summed(held: np.ndarray, found: np.ndarray) -> np.ndarray:
    """Two counts per protein code added, the shorter one's missing codes counted as zero."""
    out = np.zeros(max(held.size, found.size), dtype=np.int64)
    out[: held.size] += held
    out[: found.size] += found
    return out


def _grouped(
    tables: Iterable[pa.Table],
    vocabularies: tuple[Vocabulary, Vocabulary],
    batches: tuple[np.ndarray, np.ndarray],
    folder: Path,
    index: int,
) -> None:
    """One label's rows, a run at a time, coded and written to its files grouped by batch.

    ``batches`` is each protein code's batch and where each batch's rows start among the
    label's. A run's rows of a batch are written after the batch's rows of the runs before,
    in their order, so each batch's rows are the label's in its order.
    """
    batch_of, starts = batches
    total = int(starts[-1])
    paths = [folder / f"{index}-{name}.npy" for name in _ARRAYS]
    if total == 0:
        for path, kind in zip(paths, _TYPES, strict=True):
            np.save(path, np.zeros(0, dtype=kind))
        return
    out = [
        np.lib.format.open_memmap(path, mode="w+", dtype=kind, shape=(total,))
        for path, kind in zip(paths, _TYPES, strict=True)
    ]
    at = starts[:-1].copy()
    for found in tables:
        proteins = coded(vocabularies[0], found.column("accession"))
        terms = coded(vocabularies[1], found.column("term"))
        scores = np.asarray(found.column("score").to_numpy(), dtype=np.float64)
        del found
        key = batch_of[proteins]
        order = np.argsort(key, kind="stable")
        present, first, sizes = np.unique(key[order], return_index=True, return_counts=True)
        for target, values in zip(out, (proteins, terms, scores), strict=True):
            ordered = values[order]
            for batch, begin, n in zip(
                present.tolist(), first.tolist(), sizes.tolist(), strict=True
            ):
                target[at[batch] : at[batch] + n] = ordered[begin : begin + n]
            del ordered
        at[present] += sizes
    if not np.array_equal(at, starts[1:]):
        raise ValueError("a label's rows were not read again as they were counted")
    for target in out:
        target.flush()
    del out


__all__ = [
    "BATCH_BYTES",
    "ReadRows",
    "WindowBatches",
    "coded",
    "protein_batches",
    "window_batches",
]
