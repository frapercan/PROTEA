"""Whether an ``IEA`` key's reference follows from its electronic kind and its with/from, checked
per snapshot (ontology and annotation history, section 4.5).

``references.parquet`` keeps the reference of every key that is not ``IEA``. Section 4.5
leaves an ``IEA`` key's reference out on an assumption it marks UNVERIFIED: at a snapshot, the
electronic kind and the with/from prefixes of an ``IEA`` row determine its reference (its
``GO_REF``). The build checks the assumption on every snapshot instead of relying on it:

- the key spill counts, per snapshot, the ``IEA`` rows of every (electronic kind, sorted
  distinct with/from prefixes, reference) (:class:`ElectronicReferences`); the manifest
  records the counts in ``snapshots[].sides`` (``electronic_references``), the table that
  decodes an ``IEA`` key's reference where the store does not hold it;
- every (snapshot, kind, prefixes) that maps to more than one reference is listed in the
  manifest (``electronic_references_kept``), and the reference of every ``IEA`` row of one of
  them is kept in ``references.parquet`` (:func:`kept_references`), as section 4.5 asks where
  the assumption fails.

So an ``IEA`` key's reference at a snapshot is the one ``references.parquet`` holds, or else
the one reference its (kind, prefixes) has at that snapshot. The prefixes are read as the
companion's census reads them (:func:`.side_values.with_from_prefixes`). Each snapshot's
choice reads only its own rows, so a view at a cut equals a build at that cut (invariant 7).

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc

from protea.core.knowledge_presence.keys import CODES, ELECTRONIC_KINDS
from protea.core.knowledge_presence.side_values import with_from_prefixes

_AUTOMATIC: Final[int] = CODES.index("IEA")
#: What an ``IEA`` row's reference is counted by, then the reference itself.
COUNTED: Final[tuple[str, ...]] = ("electronic_kind", "with_from_prefixes", "reference")


def _automatic(code: pa.Array | pa.ChunkedArray) -> pa.Array | pa.ChunkedArray:
    return pc.equal(code, pa.scalar(_AUTOMATIC, pa.uint8()))


def _probe(
    snapshot: pa.Array | pa.ChunkedArray,
    kind: pa.Array | pa.ChunkedArray,
    prefixes: pa.Array | pa.ChunkedArray,
) -> pa.Array | pa.ChunkedArray:
    """One text per row naming its (snapshot, electronic kind, with/from prefixes)."""
    return pc.binary_join_element_wise(
        pc.cast(snapshot, pa.string()), pc.cast(kind, pa.string()), prefixes, "\t"
    )


@dataclass
class ElectronicReferences:
    """Per snapshot ordinal, the ``IEA`` rows of every (kind, prefixes, reference)."""

    rows: dict[int, Counter[tuple[int, str, str]]] = field(default_factory=dict)

    def add(self, ordinal: int, keys: pa.Table) -> None:
        """One batch of a snapshot's key spill (its key columns, ``reference`` and
        ``with_from``)."""
        held = self.rows.setdefault(ordinal, Counter())
        automatic = keys.filter(_automatic(keys.column("code")))
        if automatic.num_rows == 0:
            return
        table = pa.table(
            {
                "electronic_kind": automatic.column("electronic_kind"),
                "with_from_prefixes": with_from_prefixes(automatic.column("with_from")),
                "reference": automatic.column("reference"),
            }
        )
        counted = table.group_by(list(COUNTED)).aggregate([("reference", "count")])
        for row in counted.to_pylist():
            key = (
                int(row["electronic_kind"]),
                str(row["with_from_prefixes"]),
                str(row["reference"]),
            )
            held[key] += int(row["reference_count"])

    def ambiguous(self) -> list[tuple[int, int, str, list[str]]]:
        """Every (snapshot, kind, prefixes) of more than one reference, with them, sorted."""
        found: list[tuple[int, int, str, list[str]]] = []
        for ordinal, counted in sorted(self.rows.items()):
            references: dict[tuple[int, str], list[str]] = {}
            for kind, prefixes, reference in sorted(counted):
                references.setdefault((kind, prefixes), []).append(reference)
            found.extend(
                (ordinal, kind, prefixes, held)
                for (kind, prefixes), held in sorted(references.items())
                if len(held) > 1
            )
        return found

    def ambiguous_probe(self) -> pa.Array:
        """The :func:`_probe` text of every ambiguous (snapshot, kind, prefixes)."""
        found = self.ambiguous()
        probe = _probe(
            pa.array([o for o, _, _, _ in found], pa.uint8()),
            pa.array([k for _, k, _, _ in found], pa.uint8()),
            pa.array([p for _, _, p, _ in found], pa.string()),
        )
        assert isinstance(probe, pa.Array)
        return probe

    def record(self, ordinal: int) -> list[dict[str, Any]]:
        """The manifest's ``snapshots[].sides.electronic_references`` of one snapshot."""
        return [
            {
                "electronic_kind": ELECTRONIC_KINDS[kind],
                "with_from_prefixes": prefixes,
                "reference": reference,
                "rows": rows,
            }
            for (kind, prefixes, reference), rows in sorted(self.rows.get(ordinal, {}).items())
        ]

    def kept(self, releases: Sequence[int]) -> list[dict[str, Any]]:
        """The manifest's ``electronic_references_kept``: where the assumption fails."""
        return [
            {
                "release": releases[ordinal],
                "electronic_kind": ELECTRONIC_KINDS[kind],
                "with_from_prefixes": prefixes,
                "references": references,
            }
            for ordinal, kind, prefixes, references in self.ambiguous()
        ]


def kept_references(spill: pa.Table, ambiguous: pa.Array) -> pa.Array | pa.ChunkedArray:
    """Which rows of a partition's key spill keep their reference: every row that is not
    ``IEA``, and every ``IEA`` row whose (snapshot, kind, prefixes) is ``ambiguous``."""
    others = pc.invert(_automatic(spill.column("code")))
    if len(ambiguous) == 0:
        return others
    probe = _probe(
        spill.column("snapshot"),
        spill.column("electronic_kind"),
        with_from_prefixes(spill.column("with_from")),
    )
    return pc.or_(others, pc.is_in(probe, value_set=ambiguous))


__all__ = [
    "COUNTED",
    "ElectronicReferences",
    "kept_references",
]
