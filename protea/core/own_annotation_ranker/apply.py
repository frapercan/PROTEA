"""The apply of the own-annotation ranker: the trees score each candidate, then the hierarchy is restored.

One pure function, :func:`ranked_scores`, turns a feature table
(:mod:`protea.core.own_annotation_ranker.features`) into the ranker's scores. The fit
calls it with each fold model to write the out-of-fold scores, and the method runtime
image's predict path calls it with the full model on the table its bundle holds
(:mod:`protea.core.method_runtime.own_annotation_ranker`), so the scores the platform
reads and the ones the image writes come from the same code.

1. **The trees' input** (:class:`ModelInputs`): one column per feature the booster
   reads, in the booster's order. A categorical column is encoded by the categories the
   fit declares, each value its position in the list, and a value the list does not
   hold (an organism the fitting windows never saw, an empty one) is missing; every
   other column is read as a number.
2. **The score**: the booster's probability that the term becomes an experimental gain.
3. **The restoration**: per target, each candidate takes the maximum of its own score
   and the scores of its candidates below it, under the window's ancestry
   (:func:`protea.core.hierarchy_restoration.restore`, kept to the candidates). The
   ranker writes one row per candidate, the rows the own annotations method wrote; an
   ancestor that is no candidate (an aspect's root) is left to the evaluator, whose
   propagation fills it with the same maximum.

Pure: numpy, pyarrow and LightGBM, which the image installs.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import lightgbm as lgb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from protea.core.hierarchy_restoration import Ancestry, restore

#: The key columns a scored table keeps: the target, the term and its aspect.
KEYS: tuple[str, str, str] = ("accession", "go_id", "aspect")


@dataclass(frozen=True)
class ModelInputs:
    """Which column feeds each of the booster's features, and the categories of each categorical one.

    ``features`` pairs each feature name the booster declares, in its order, with the
    table column that feeds it; ``categories`` lists, per categorical column, its
    values in the order the trees number them.
    """

    features: tuple[tuple[str, str], ...]
    categories: Mapping[str, tuple[Any, ...]]

    def document(self) -> dict[str, Any]:
        """The inputs as a JSON document: what a fit records and a bundle holds."""
        return {
            "features": [{"feature": f, "column": c} for f, c in self.features],
            "categories": {c: list(v) for c, v in sorted(self.categories.items())},
        }

    @classmethod
    def from_document(cls, document: Mapping[str, Any]) -> ModelInputs:
        """The inputs a document describes."""
        return cls(
            features=tuple((str(f["feature"]), str(f["column"])) for f in document["features"]),
            categories={str(c): tuple(v) for c, v in document["categories"].items()},
        )

    def refuse_unless_booster(self, booster: lgb.Booster) -> None:
        """Refuse inputs whose features are not the booster's, in the booster's order."""
        declared = [f for f, _ in self.features]
        if list(booster.feature_name()) != declared:
            raise ValueError(
                f"the booster reads the features {booster.feature_name()}, and the inputs "
                f"name {declared}: the trees would read one column as another"
            )

    def matrix(self, table: pa.Table) -> np.ndarray:
        """The trees' input of ``table``: one row per table row, one column per feature."""
        columns = [self._column(table, column) for _, column in self.features]
        if not columns:
            return np.zeros((table.num_rows, 0), dtype=np.float64)
        return np.column_stack(columns)

    def _column(self, table: pa.Table, column: str) -> np.ndarray:
        values = table[column]
        listed = self.categories.get(column)
        if listed is None:
            return np.asarray(
                values.cast(pa.float64()).to_numpy(zero_copy_only=False), dtype=np.float64
            )
        position = {value: float(i) for i, value in enumerate(listed)}
        return np.fromiter(
            (position.get(v, np.nan) for v in values.to_pylist()),
            dtype=np.float64,
            count=table.num_rows,
        )


def booster_scores(booster: lgb.Booster, inputs: ModelInputs, table: pa.Table) -> np.ndarray:
    """The booster's probability for each row of ``table``, every tree it holds read."""
    inputs.refuse_unless_booster(booster)
    if table.num_rows == 0:
        return np.zeros(0, dtype=np.float64)
    return np.asarray(booster.predict(inputs.matrix(table)), dtype=np.float64)


def _joined_keys(accessions: pa.Array, terms: pa.Array) -> pa.Array:
    return pc.binary_join_element_wise(accessions, terms, "\t")


def restored_within_candidates(
    table: pa.Table, scores: np.ndarray, ancestry: Ancestry
) -> np.ndarray:
    """Each candidate's score after the restoration, kept to the candidates, in table order."""
    if table.num_rows == 0:
        return np.zeros(0, dtype=np.float64)
    raw = pa.table(
        {
            "protein_accession": table["accession"].cast(pa.string()),
            "go_id": table["go_id"].cast(pa.string()),
            "score": pa.array(np.asarray(scores, dtype=np.float64), pa.float64()),
        }
    )
    restored = restore(raw, ancestry)
    keys = _joined_keys(restored["protein_accession"], restored["go_id"])
    wanted = _joined_keys(raw["protein_accession"], raw["go_id"])
    where = pc.index_in(wanted, value_set=keys)
    if where.null_count:
        raise ValueError("a candidate left the restoration: its term is an alternative id")
    found = np.asarray(where.to_numpy(zero_copy_only=False), dtype=np.int64)
    values = np.asarray(restored["score"].to_numpy(zero_copy_only=False), dtype=np.float64)
    return values[found]


def ranked_scores(
    booster: lgb.Booster, inputs: ModelInputs, table: pa.Table, ancestry: Ancestry
) -> np.ndarray:
    """The ranker's score of every row of ``table``: scored, then restored within the candidates."""
    return restored_within_candidates(table, booster_scores(booster, inputs, table), ancestry)


def candidate_ancestry(rows: Iterable[tuple[str, Sequence[str]]]) -> Ancestry:
    """An ancestry from each candidate term's ancestors (as a bundle holds them), itself included."""
    listed = {str(term): {str(a) for a in above} | {str(term)} for term, above in rows}
    terms = sorted(set(listed) | {a for above in listed.values() for a in above})
    index = {term: i for i, term in enumerate(terms)}
    ancestors = tuple(
        np.asarray(sorted(index[a] for a in listed.get(term, {term})), dtype=np.int64)
        for term in terms
    )
    return Ancestry(terms=tuple(terms), ancestors=ancestors, primaries={})


def ranked_rows(
    booster: lgb.Booster, inputs: ModelInputs, table: pa.Table, ancestry: Ancestry
) -> Iterator[tuple[str, str, str, float]]:
    """``(accession, go_id, aspect, score)`` for every row of ``table``, in its order."""
    scores = ranked_scores(booster, inputs, table, ancestry)
    columns = (table[k].to_pylist() for k in KEYS)
    for (accession, go_id, aspect), score in zip(zip(*columns, strict=True), scores, strict=True):
        yield str(accession), str(go_id), str(aspect), float(score)


__all__ = [
    "KEYS",
    "ModelInputs",
    "booster_scores",
    "candidate_ancestry",
    "ranked_rows",
    "ranked_scores",
    "restored_within_candidates",
]
