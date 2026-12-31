"""Reading an ontology history store: a release's facts, a step's events, a truth check.

:func:`open_store` verifies a folder (the manifest hashes to the folder's name, every
file hashes as recorded) and refuses a store whose manifest says refused unless asked.
Every read names the GO release it reads by its ordinal and only ever tests the bits at or
before it, so a read at a snapshot never sees a later release (invariant 34, invariant 6
on the GO axis): :func:`ordinal_of` gives the ordinal a snapshot reads, ``go(s)``.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.ontology_history.facts import Fact
from protea.core.ontology_history.manifest import StoreUnverified, verify_folder
from protea.core.ontology_history.view import NO_WORD


@dataclass(frozen=True)
class Store:
    """An opened store: its folder and manifest."""

    folder: Path
    manifest: dict[str, Any]

    @property
    def mark(self) -> int:
        return int(self.manifest["mark"])


def open_store(
    folder: Path, expected_sha256: str | None = None, *, allow_refused: bool = False
) -> Store:
    """A store folder, verified; a refused store only with ``allow_refused``."""
    manifest = verify_folder(Path(folder), expected_sha256)
    if manifest.get("status") != "complete" and not allow_refused:
        raise StoreUnverified(f"store {Path(folder).name} is {manifest.get('status')}")
    return Store(Path(folder), manifest)


def ordinal_of(store: Store, snapshot: int) -> int:
    """The ordinal of the GO release a snapshot reads; a snapshot after the mark is refused."""
    if snapshot > store.mark:
        raise ValueError(f"snapshot {snapshot} is after the store's mark {store.mark}")
    for release in store.manifest["releases"]:
        if snapshot in release["snapshots"]:
            return int(release["ordinal"])
    raise ValueError(f"snapshot {snapshot} is not paired in this store")


def _present(table: Any, ordinal: int) -> Any:
    """The rows whose bit ``ordinal`` is set; no other bit is tested.

    The zero is a uint64 scalar, never a bare ``0``: Arrow has no type holding both
    uint64 and int64, so comparing a presence word against a signed zero narrows the
    word to int64, and a word with bit 63 set does not fit. That bit is set for the
    first time by a store with 64 snapshots or more.
    """
    column, bit = ("presence_low", ordinal) if ordinal < 64 else ("presence_high", ordinal - 64)
    bits = pc.bit_wise_and(table.column(column), pa.scalar(1 << bit, pa.uint64()))
    return table.filter(pc.not_equal(bits, NO_WORD))


def facts_at(store: Store, ordinal: int, kinds: Iterable[int] | None = None) -> set[Fact]:
    """The facts of the release of ``ordinal``, of ``kinds`` when given."""
    table = pq.read_table(store.folder / "ontology_facts.parquet")
    if kinds is not None:
        table = table.filter(pc.is_in(table.column("kind"), pc.cast(list(kinds), "uint8")))
    found = _present(table, ordinal)
    return {
        Fact(row["kind"], row["subject"], row["predicate"], row["object"], row["layer"])
        for row in found.select(["kind", "subject", "predicate", "object", "layer"]).to_pylist()
    }


def events_of_step(store: Store, before: int, after: int) -> list[dict[str, Any]]:
    """The events of the GO step ``before -> after`` (consecutive ordinals), in id order."""
    if before < 0 or after != before + 1:
        raise ValueError(
            f"{before} -> {after} is not a step: a step joins two consecutive ordinals, "
            "compose the steps between"
        )
    table = pq.read_table(store.folder / "ontology_events.parquet")
    found = table.filter(
        pc.and_(
            pc.equal(table.column("from_ordinal"), before),
            pc.equal(table.column("to_ordinal"), after),
        )
    )
    rows: list[dict[str, Any]] = found.to_pylist()
    return rows


def mapping_facts_at(store: Store, ordinal: int) -> set[tuple[str, str, str]]:
    """The published mapping facts of the release of ``ordinal``."""
    found = _present(pq.read_table(store.folder / "mapping_facts.parquet"), ordinal)
    columns = ["source_file", "external_id", "go_id"]
    return {tuple(row.values()) for row in found.select(columns).to_pylist()}  # type: ignore[misc]


def truth_check(store: Store, ordinal: int) -> dict[str, Any]:
    """The truth view check of the release of ``ordinal``."""
    table = pq.read_table(store.folder / "truth_view_checks.parquet")
    rows = table.filter(pc.equal(table.column("ordinal"), ordinal)).to_pylist()
    if not rows:
        raise ValueError(f"release {ordinal} has no truth check in this store")
    row: dict[str, Any] = rows[0]
    return row


__all__ = [
    "Store",
    "events_of_step",
    "facts_at",
    "mapping_facts_at",
    "open_store",
    "ordinal_of",
    "truth_check",
]
