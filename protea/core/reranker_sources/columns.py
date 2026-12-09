"""The columns of the contract's source families, read from the contract alone.

A light module: the export schema and the leaf-record builder import it to carry
the 57 columns as declared absent, without importing what computes them
(:mod:`protea.core.reranker_sources.features`).
"""

from __future__ import annotations

from typing import Any

from protea_contracts import CATEGORICAL_FEATURES, FEATURE_FAMILIES

#: The contract's families of the trees over the sources, in the schema's order.
SOURCE_FEATURE_FAMILIES: tuple[str, ...] = (
    "source_calibrated",
    "source_raw",
    "source_presence",
    "source_channels",
    "homology_evidence",
    "donor_admission",
    "calibrated_maximum",
    "term_information",
    "own_representation_sources",
)

#: Every column of those families, family by family in the schema's order.
SOURCE_FEATURE_COLUMNS: tuple[str, ...] = tuple(
    column for family in SOURCE_FEATURE_FAMILIES for column in FEATURE_FAMILIES[family]
)

#: The categorical columns among them: strings, null where missing.
SOURCE_CATEGORICAL_COLUMNS: tuple[str, ...] = tuple(
    column for column in SOURCE_FEATURE_COLUMNS if column in CATEGORICAL_FEATURES
)

#: The sources a sub-source can belong to: the suffixes of the ``calibrated_`` columns.
SOURCES: tuple[str, ...] = tuple(
    column.removeprefix("calibrated_")
    for column in SOURCE_FEATURE_COLUMNS
    if column.startswith("calibrated_")
)


def declared_absent_source_fields() -> dict[str, Any]:
    """Every source column at its declared-absent value: NaN, or null for a categorical.

    What a record of the retrieval-path research-dataset export carries, which runs
    no source of a stack (ADR-D45): a missing measurement, never a measured zero.
    """
    nan = float("nan")
    return {
        column: None if column in SOURCE_CATEGORICAL_COLUMNS else nan
        for column in SOURCE_FEATURE_COLUMNS
    }


__all__ = [
    "SOURCES",
    "SOURCE_CATEGORICAL_COLUMNS",
    "SOURCE_FEATURE_COLUMNS",
    "SOURCE_FEATURE_FAMILIES",
    "declared_absent_source_fields",
]
