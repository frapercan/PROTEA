"""The export's parity tables: its inputs' coverage per t0 category and aspect (design 3.3).

Each table is an :class:`~protea.core.input_coverage.InputTable` keyed by the t0 category,
so the read window's tables never read its truth: one over the candidate rows (whether a
token of each kind reaches the row, and whether each
per-candidate extra holds it), and one per token kind over its tokens (the categorical
fields and the numeric ones, these at a fixed precision so that a table stays small). The
tables are counted batch by batch (:class:`Tally`), then read back through
:meth:`~protea.core.input_coverage.InputTable.from_document`, which checks every count.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Mapping
from typing import Any

import numpy as np
import pandas as pd

from protea.core.input_coverage import FieldRule, InputTable, stratum_of

#: The decimals a numeric token field is tabled at.
DECIMALS: Mapping[str, int] = {
    "rank": 0,
    "distance": 3,
    "identity_global": 3,
    "identity_local": 3,
    "bits": 0,
}

#: A neighbour token's fields, which the donors beyond each row's closest share.
_NEIGHBOUR_FIELDS: Mapping[str, FieldRule] = {
    "evidence_channel": FieldRule(values="categorical"),
    "route": FieldRule(values="categorical"),
    "identity_band": FieldRule(values="categorical"),
    "sub_source": FieldRule(values="categorical"),
    "rank": FieldRule(values="numeric"),
    "distance": FieldRule(values="numeric"),
}

#: Each token kind's fields: categorical ones, then numeric ones.
TOKEN_FIELDS: Mapping[str, Mapping[str, FieldRule]] = {
    "neighbour_tokens": _NEIGHBOUR_FIELDS,
    "retrieval_depth_donors": _NEIGHBOUR_FIELDS,
    "other_neighbour_donors": _NEIGHBOUR_FIELDS,
    "homology_tokens": {
        "evidence_channel": FieldRule(values="categorical"),
        "route": FieldRule(values="categorical"),
        "identity_band": FieldRule(values="categorical"),
        "sub_source": FieldRule(values="categorical"),
        "identity_local": FieldRule(values="numeric"),
        "identity_global": FieldRule(values="numeric"),
        "bits": FieldRule(values="numeric"),
    },
    "own_tokens": {"evidence_channel": FieldRule(values="categorical")},
}


def strata(categories: pd.Series, aspects: pd.Series) -> pd.Series:
    """Each unit's stratum from its t0 category code and aspect; None where either is missing."""
    found: dict[tuple[Any, Any], str | None] = {}
    out = []
    for category, aspect in zip(categories, aspects, strict=True):
        key = (category, aspect)
        if key not in found:
            known = isinstance(category, str) and isinstance(aspect, str)
            found[key] = stratum_of(category, aspect) if known else None
        out.append(found[key])
    return pd.Series(out, index=categories.index, dtype=object)


class Tally:
    """One table's counts over batches of units: per stratum, the units and each field's counts.

    :meth:`add` takes a batch (one row per unit, its ``stratum`` and its fields), so a table
    of every token of a window never holds the tokens at once; :meth:`document` gives the
    table, read back through :meth:`InputTable.from_document`, which checks every count.
    """

    def __init__(self, name: str, unit: str, fields: Mapping[str, FieldRule]) -> None:
        self.name = name
        self.unit = unit
        self.fields = dict(fields)
        self.units: Counter[str] = Counter()
        self.present: dict[str, Counter[str]] = defaultdict(Counter)
        self.categories: dict[tuple[str, str], Counter[str]] = defaultdict(Counter)
        self.values: dict[tuple[str, str], Counter[float]] = defaultdict(Counter)

    def add(self, frame: pd.DataFrame) -> None:
        """Count a batch of units; one without a stratum is left out."""
        held = frame[frame["stratum"].notna()]
        for stratum, part in held.groupby("stratum", sort=False):
            key = str(stratum)
            self.units[key] += int(len(part))
            for name, rule in self.fields.items():
                if name in part:
                    self._count(key, name, rule, part[name])

    def _count(self, stratum: str, name: str, rule: FieldRule, values: pd.Series) -> None:
        if rule.values is None:
            self.present[stratum][name] += int(values.fillna(False).astype(bool).sum())
            return
        kept = values[values.notna()]
        if rule.values == "categorical":
            self.present[stratum][name] += int(kept.size)
            self.categories[(stratum, name)].update(kept.astype(str).value_counts().to_dict())
            return
        numbers = np.round(kept.to_numpy(dtype=np.float64), DECIMALS.get(name, 6))
        numbers = numbers[np.isfinite(numbers)] + 0.0
        distinct, counts = np.unique(numbers, return_counts=True)
        self.present[stratum][name] += int(numbers.size)
        found = self.values[(stratum, name)]
        for value, count in zip(distinct.tolist(), counts.tolist(), strict=True):
            found[float(value)] += int(count)

    def document(self, window: str) -> dict[str, Any]:
        """The table of ``window``, checked."""
        strata: dict[str, Any] = {}
        for stratum in sorted(self.units):
            strata[stratum] = {
                "units": self.units[stratum],
                "present": {k: v for k, v in sorted(self.present[stratum].items()) if v},
                "categories": {
                    name: dict(sorted(self.categories[(stratum, name)].items()))
                    for name in sorted(self.fields)
                    if self.categories.get((stratum, name))
                },
                "values": {
                    name: [[v, c] for v, c in sorted(self.values[(stratum, name)].items())]
                    for name in sorted(self.fields)
                    if self.values.get((stratum, name))
                },
            }
        document = {
            "input": self.name,
            "unit": self.unit,
            "description": "",
            "keyed_by": "t0_category",
            "fields": {f: rule.document() for f, rule in sorted(self.fields.items())},
            "windows": {window: strata} if strata else {},
        }
        return InputTable.from_document(document).document()


__all__ = ["DECIMALS", "TOKEN_FIELDS", "Tally", "strata"]
