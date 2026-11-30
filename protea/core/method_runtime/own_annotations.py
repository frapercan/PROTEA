"""Rung 1 through the image: a target's own annotations at t0, each scored 1 (ADR-D70).

A bundle of own annotations holds one file, ``own-annotations.parquet``: for each target
of the window it was built for, every term ``run_own_annotations`` writes for it (its
reconciled own terms in the admitted channels, without the roots, its denials and the
terms the window's pivot lacks), with the term's aspect, the evidence codes of the
direct annotations that imply it and its channel mask (one bit per channel, in the
order of ``protea.core.cut_photo.channels.CHANNELS``).

THE APPLY. :func:`own_annotation_rows` gives each target its terms, in the order the
table lists them, with the score 1 and the explanation the native set records:
``run_own_annotations`` calls it to write its set, and :func:`predict` calls it on the
table a bundle holds. The method is a protein's own knowledge, read by accession: a
query the table does not name has no own annotation the bundle knows of and receives
no row.

Reads and writes the parquet with pyarrow, which the image installs.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any, NamedTuple

import pyarrow as pa
import pyarrow.parquet as pq

#: The bundle's one file: the targets' own terms.
OWN_TERMS_TABLE = "own-annotations.parquet"
#: Every own term scores 1, as democafa's goa_nonexp baseline does.
SCORE = 1.0


class OwnTerm(NamedTuple):
    """One term a target holds of its own: its aspect, its codes and its channel mask.

    The mask is None when the channels were not read (a set written before them).
    """

    go_id: str
    aspect: str
    codes: tuple[str, ...]
    channel_mask: int | None


def explanation(term: OwnTerm) -> dict[str, Any]:
    """What the native set records beside the row: own, the aspect, the codes, the mask."""
    why: dict[str, Any] = {"own": True, "aspect": term.aspect, "codes": list(term.codes)}
    if term.channel_mask is not None:
        why["channel_mask"] = term.channel_mask
    return why


def own_annotation_rows(
    terms: Mapping[str, Sequence[OwnTerm]], targets: Iterable[str]
) -> Iterator[tuple[str, str, str, float, dict[str, Any]]]:
    """Each target, in order, with each of its terms, the score 1 and the explanation: the apply."""
    for target in targets:
        for term in terms.get(target, ()):
            yield target, term.go_id, term.aspect, SCORE, explanation(term)


def write_own_terms(path: Path, terms: Mapping[str, Sequence[OwnTerm]]) -> None:
    """The table a bundle holds: one row per (target, term), targets ascending, terms as given."""
    rows = [(target, term) for target in sorted(terms) for term in terms[target]]
    table = pa.table(
        {
            "accession": pa.array([a for a, _ in rows], pa.string()),
            "go_id": pa.array([t.go_id for _, t in rows], pa.string()),
            "aspect": pa.array([t.aspect for _, t in rows], pa.string()),
            "codes": pa.array([list(t.codes) for _, t in rows], pa.list_(pa.string())),
            "channel_mask": pa.array([t.channel_mask for _, t in rows], pa.int64()),
        }
    )
    pq.write_table(table, path, compression="zstd")


def read_own_terms(path: Path) -> dict[str, list[OwnTerm]]:
    """Each target's terms, in the order the table lists them."""
    table = pq.read_table(path)
    terms: dict[str, list[OwnTerm]] = {}
    columns = [
        table.column(name).to_pylist()
        for name in ("accession", "go_id", "aspect", "codes", "channel_mask")
    ]
    for accession, go_id, aspect, codes, mask in zip(*columns, strict=True):
        term = OwnTerm(go_id, aspect, tuple(codes), None if mask is None else int(mask))
        terms.setdefault(accession, []).append(term)
    return terms


def predict(bundle: Path, queries: Mapping[str, str]) -> Iterator[tuple[str, str, str, float]]:
    """Rung 1's predict path: each query's own terms, read by its accession."""
    terms = read_own_terms(bundle / OWN_TERMS_TABLE)
    for target, go_id, aspect, score, _ in own_annotation_rows(terms, queries):
        yield target, go_id, aspect, score


__all__ = [
    "OWN_TERMS_TABLE",
    "SCORE",
    "OwnTerm",
    "explanation",
    "own_annotation_rows",
    "predict",
    "read_own_terms",
    "write_own_terms",
]
