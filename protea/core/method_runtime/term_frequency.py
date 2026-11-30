"""Rung 0 through the image: term frequency's vector, the same for every query (ADR-D70).

A bundle of term frequency holds one file, ``term-frequency.parquet``: the count table
``run_term_frequency`` writes as a set's evidence artifact for a window that opens at
the bundle's cut (every counted term with its GO id, aspect, proteins, its aspect's
denominator and its score; a term counted and not kept has no score). The vector is
every term with a score, in GO id order.

THE APPLY. :func:`vector_rows` gives every target each term of the vector, in the
targets' order: ``run_term_frequency`` calls it to write its set, and :func:`predict`
calls it on the table a bundle holds, so the image and the native operation write the
same rows. A query's rows do not depend on any other query.

Reads the parquet with pyarrow, which the image installs; nothing else outside the
standard library. A count table that lists a term twice is refused.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from pathlib import Path
from typing import NamedTuple

import pyarrow.parquet as pq

from protea.core.row_alignment import lookup_by

#: The bundle's one file: the count table of the instance cut.
COUNT_TABLE = "term-frequency.parquet"

#: One row: the target, the GO id, its aspect and the score.
Row = tuple[str, str, str, float]


class Vector(NamedTuple):
    """Each term with a score, and every counted term's aspect."""

    scores: dict[str, float]
    aspect_of: dict[str, str]


def vector_rows(
    scores: Mapping[str, float], aspect_of: Mapping[str, str], targets: Iterable[str]
) -> Iterator[Row]:
    """Every target, in order, with each term of the vector in GO id order: the apply."""
    vector = sorted(scores.items())
    for target in targets:
        for go_id, score in vector:
            yield target, go_id, aspect_of[go_id], score


def read_vector(path: Path) -> Vector:
    """The vector a count table holds: the terms with a score, and every term's aspect."""
    table = pq.read_table(path, columns=["go_id", "aspect", "score"])
    columns = (table.column(name).to_pylist() for name in ("go_id", "aspect", "score"))
    terms = lookup_by(zip(*columns, strict=True), lambda row: row[0], context=f"{path.name}")
    return Vector(
        {go_id: float(score) for go_id, (_, _, score) in terms.items() if score is not None},
        {go_id: aspect for go_id, (_, aspect, _) in terms.items()},
    )


def predict(bundle: Path, queries: Mapping[str, str]) -> Iterator[Row]:
    """Rung 0's predict path: the bundle's vector for every query."""
    vector = read_vector(bundle / COUNT_TABLE)
    return vector_rows(vector.scores, vector.aspect_of, queries)


__all__ = ["COUNT_TABLE", "Row", "Vector", "predict", "read_vector", "vector_rows"]
