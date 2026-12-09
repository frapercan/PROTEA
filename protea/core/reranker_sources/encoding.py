"""The source columns as the trees read them: one float per column, a categorical as its code.

A categorical column's code is its value's position among the values it can take
(:data:`CATEGORY_VALUES`), declared here once so that the export, the fit and the apply
code a value the same way; a missing value reads NaN, which the trees treat as missing.
The values are the contract's: the channels a source column reads and the several
channels of a multi-channel sub-source, the admission routes and ``no_donor``, the
identity bands, and the sources.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Any

import numpy as np

from protea.core.reranker_sources.columns import (
    SOURCE_CATEGORICAL_COLUMNS,
    SOURCE_FEATURE_COLUMNS,
    SOURCES,
)
from protea.core.reranker_sources.features import BANDS, CHANNELS_READ, ROUTES, SEVERAL_CHANNELS

_CHANNEL_VALUES: tuple[str, ...] = (*CHANNELS_READ, SEVERAL_CHANNELS)

#: Each categorical column's values, in code order.
CATEGORY_VALUES: Mapping[str, tuple[str, ...]] = MappingProxyType(
    {
        "channel_own_annotations": _CHANNEL_VALUES,
        "channel_homology_vote": _CHANNEL_VALUES,
        "channel_neighbor": _CHANNEL_VALUES,
        "donor_route": ROUTES,
        "donor_identity_band": BANDS,
        "maximum_winner": SOURCES,
    }
)
assert tuple(CATEGORY_VALUES) == SOURCE_CATEGORICAL_COLUMNS


class UnknownCategory(ValueError):
    """A categorical column holds a value it cannot take."""


def coded(column: str, values: np.ndarray) -> np.ndarray:
    """A categorical column's codes: each value's position among its values, NaN for None."""
    known = {value: float(at) for at, value in enumerate(CATEGORY_VALUES[column])}
    out = np.fromiter(
        (np.nan if v is None else known.get(v, -1.0) for v in values),
        dtype=np.float64,
        count=len(values),
    )
    unknown = np.flatnonzero(out < 0)
    if unknown.size:
        raise UnknownCategory(
            f"{column} holds {values[int(unknown[0])]!r}, not one of "
            f"{list(CATEGORY_VALUES[column])}"
        )
    return out


def as_floats(features: Mapping[str, Any]) -> dict[str, np.ndarray]:
    """Every source column as floats, in the schema's order: a categorical as its codes."""
    return {
        column: coded(column, np.asarray(features[column], dtype=object))
        if column in CATEGORY_VALUES
        else np.asarray(features[column], dtype=np.float64)
        for column in SOURCE_FEATURE_COLUMNS
    }


def category_record() -> dict[str, list[str]]:
    """The values of each categorical column in code order, as a record names them."""
    return {column: list(values) for column, values in CATEGORY_VALUES.items()}


__all__ = ["CATEGORY_VALUES", "UnknownCategory", "as_floats", "category_record", "coded"]
