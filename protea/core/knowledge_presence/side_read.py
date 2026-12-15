"""The reader of a store of format 2's side tables (ontology and annotation history,
section 4.4).

Every function reads one snapshot's bit and nothing after it, so flipping every later bit
leaves its output byte-identical (invariant 6), and refuses a snapshot after the store's
mark or not in it (:meth:`.store.Store.ordinal`). A store of format 1 holds no side table:
each function refuses it by name.

``side_state``
    per accession at a snapshot, its keys (as :func:`.store.read_slice` decodes them) with
    their relations, with/from, references, interacting taxa, extension sets (members
    decoded) and isoforms, and the accession's entries and any-row bits;
``relations_at``
    the (relation class, written relation) pairs of keys at a snapshot, decoded from
    ``relations.parquet`` and the snapshot's defaults;
``other_objects_at``, ``applied_mappings_at``, ``census_at``
    whole-store tables at one snapshot, for a caller that asks for that table (rows of other
    databases, the applied mappings with their rows and runs, the census);
``whole_tables_at``
    the digest and row count of each whole-store table at a snapshot, streamed batch by
    batch so memory does not grow with the store (what an instance view compares).

What these readers return is what the store holds, not what a model may read: under B7 (c)
the written relation (:data:`.side_tables.NOT_YET_INPUTS`) stays refused as an input at
instances 160 to 211 until the GPAD pilot (B13) is read, and an export that offers a side
field as an input refuses the fields named there.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import hashlib
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Sequence
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.knowledge_presence.keys import CODES, KEY_COLUMNS
from protea.core.knowledge_presence.side_tables import ENTRY_FIELDS, KEYED_VALUES
from protea.core.knowledge_presence.side_values import RELATION_CLASSES, extension_members
from protea.core.knowledge_presence.store import (
    Key,
    Store,
    present,
    read_slice,
    rows_of_accessions,
)

#: Rows a whole-store table is read in at a time.
BATCH_ROWS: Final[int] = 1_000_000
#: What a null field is written as in a row's digest text (no GAF field holds it).
_NULL: Final[str] = "\\N"
_WORD_COLUMNS: Final[tuple[str, str]] = ("presence_low", "presence_high")


def refuse_format_one(store: Store) -> None:
    if int(store.manifest.get("format", 1)) < 2:
        raise ValueError(f"store {store.folder.name} is of format 1: it holds no side table")


def _bit(
    row: dict[str, Any], ordinal: int, low: str = "presence_low", high: str = "presence_high"
) -> bool:
    return bool(((int(row[low]) | (int(row[high]) << 64)) >> ordinal) & 1)


def _word_filter(
    table: pa.Table | pa.RecordBatch,
    ordinal: int,
    low: str = "presence_low",
    high: str = "presence_high",
) -> pa.Array:
    word = table.column(low if ordinal < 64 else high)
    bit = pa.scalar(1 << (ordinal % 64), pa.uint64())
    return pc.not_equal(pc.bit_wise_and(word, bit), pa.scalar(0, pa.uint64()))


def relation_defaults_at(store: Store, ordinal: int) -> dict[int, str]:
    """Each GO id's default written relation at the snapshot of ``ordinal`` (none: empty)."""
    table = pq.read_table(store.folder / "relation_defaults.parquet")
    held = table.filter(_word_filter(table, ordinal))
    return {int(row["go_id"]): str(row["written_relation"]) for row in held.to_pylist()}


def _key_of(row: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(row[name] for name in KEY_COLUMNS)


def _stored_key(key: Key) -> tuple[Any, ...]:
    return (
        key.accession,
        int(key.go_id[3:]),
        CODES.index(key.code),
        key.negated,
        key.assigner,
        key.electronic_kind,
    )


def relations_at(
    rows: Iterable[dict[str, Any]], keys: Iterable[Key], defaults: dict[int, str], ordinal: int
) -> dict[tuple[Any, ...], list[tuple[str, str]]]:
    """The relation pairs of each key present at ``ordinal``: the pairs ``relations.parquet``
    holds at that bit, and the snapshot's default unless the key's ``default_absent`` row
    holds the bit."""
    stored: dict[tuple[Any, ...], set[tuple[str, str]]] = defaultdict(set)
    absent: set[tuple[Any, ...]] = set()
    for row in rows:
        if not _bit(row, ordinal):
            continue
        if row["default_absent"]:
            absent.add(_key_of(row))
        else:
            stored[_key_of(row)].add(
                (RELATION_CLASSES[row["relation_class"]], row["written_relation"])
            )
    found = {}
    for key in keys:
        if not present(key, ordinal):
            continue
        stored_key = _stored_key(key)
        pairs = set(stored.get(stored_key, set()))
        if stored_key not in absent:
            pairs.add((RELATION_CLASSES[0], defaults.get(stored_key[1], "")))
        found[stored_key] = sorted(pairs)
    return found


_KeyValues = dict[str, dict[tuple[Any, ...], list[str]]]


def _keyed_values(store: Store, wanted: tuple[str, ...], ordinal: int) -> _KeyValues:
    """Per keyed side table's value column, the values each key holds at ``ordinal``."""
    values: _KeyValues = {}
    for name, column in KEYED_VALUES.items():
        held: dict[tuple[Any, ...], list[str]] = defaultdict(list)
        for row in rows_of_accessions(store.folder / name, wanted):
            if _bit(row, ordinal):
                held[_key_of(row)].append(row[column])
        values[column] = held
    return values


def _described(key: Key, relations: list[tuple[str, str]], values: _KeyValues) -> dict[str, Any]:
    stored = _stored_key(key)
    return {
        "go_id": key.go_id,
        "code": key.code,
        "negated": key.negated,
        "assigner": key.assigner,
        "electronic_kind": key.electronic_kind,
        "relations": relations,
        **{column: sorted(held.get(stored, [])) for column, held in values.items()},
        "extension_members": [
            extension_members(text) for text in sorted(values["extension_set"].get(stored, []))
        ],
    }


def side_state(store: Store, release: int, accessions: Iterable[str]) -> dict[str, Any]:
    """What the side tables say of ``accessions`` at ``release`` (the module docstring)."""
    refuse_format_one(store)
    ordinal = store.ordinal(release)
    piece = read_slice(store, accessions)
    wanted = piece.accessions
    keys = [key for accession in wanted for key in piece.keys_of(accession)]
    relations = relations_at(
        rows_of_accessions(store.folder / "relations.parquet", wanted),
        keys,
        relation_defaults_at(store, ordinal),
        ordinal,
    )
    values = _keyed_values(store, wanted, ordinal)
    out: dict[str, Any] = {}
    for accession in wanted:
        held = [key for key in piece.keys_of(accession) if present(key, ordinal)]
        held.sort(key=_stored_key)
        out[accession] = {
            "keys": [_described(k, relations.get(_stored_key(k), []), values) for k in held]
        }
    for row in rows_of_accessions(store.folder / "entries.parquet", wanted):
        if _bit(row, ordinal):
            out[row["accession"]].setdefault("entries", []).append(
                [row[name] for name in ENTRY_FIELDS]
            )
    for row in rows_of_accessions(store.folder / "gaf_presence.parquet", wanted):
        if _bit(row, ordinal, "set_low", "set_high"):
            out[row["accession"]]["gaf_presence"] = {
                "in_set": True,
                "any_row": _bit(row, ordinal, "any_row_low", "any_row_high"),
            }
    return out


_Keep = Callable[[pa.RecordBatch], pa.Array]


def _held(path: Path, keep: _Keep, drop: Sequence[str]) -> Iterator[pa.Table]:
    """The rows of ``path`` that ``keep`` holds, batch by batch, without ``drop``."""
    for batch in pq.ParquetFile(path).iter_batches(BATCH_ROWS):
        yield pa.Table.from_batches([batch]).filter(keep(batch)).drop_columns(list(drop))


def _at_bit(ordinal: int) -> _Keep:
    return lambda batch: _word_filter(batch, ordinal)


def _at_snapshot(ordinal: int) -> _Keep:
    return lambda batch: pc.equal(batch.column("snapshot"), pa.scalar(ordinal, pa.uint8()))


def _at(store: Store, name: str, release: int) -> pa.Table:
    refuse_format_one(store)
    path = store.folder / name
    pieces = list(_held(path, _at_bit(store.ordinal(release)), _WORD_COLUMNS))
    if pieces:
        return pa.concat_tables(pieces)
    schema = pq.read_schema(path)
    return schema.empty_table().drop_columns(list(_WORD_COLUMNS))


def other_objects_at(store: Store, release: int) -> pa.Table:
    """The keys of rows of other databases held at ``release``."""
    return _at(store, "other_objects.parquet", release)


def applied_mappings_at(store: Store, release: int) -> pa.Table:
    """The mappings GOA applied at ``release``, with their rows and runs there."""
    refuse_format_one(store)
    ordinal = store.ordinal(release)
    counts = pq.read_table(
        store.folder / "applied_mapping_counts.parquet",
        filters=[("snapshot", "=", ordinal)],
    )
    return counts.drop_columns(["snapshot"])


def census_at(store: Store, release: int) -> pa.Table:
    """The census of ``release``'s GAF."""
    refuse_format_one(store)
    ordinal = store.ordinal(release)
    table = pq.read_table(store.folder / "census.parquet", filters=[("snapshot", "=", ordinal)])
    return table.drop_columns(["snapshot"])


def _digest(path: Path, keep: _Keep, drop: Sequence[str]) -> dict[str, Any]:
    """The sha256 and count of the rows of ``path`` that ``keep`` holds, without ``drop``,
    read batch by batch: the schema's text, then every row as its fields' text joined by a
    tab and ended by a newline (no GAF field holds either), so the digest is the rows' in
    order whatever the batches and row groups, and only one batch is held at a time."""
    schema = pq.read_schema(path)
    kept = pa.schema([f for f in schema if f.name not in drop])
    digest = hashlib.sha256(kept.to_string(show_schema_metadata=False).encode("utf-8"))
    rows = 0
    for table in _held(path, keep, drop):
        if table.num_rows == 0:
            continue
        texts = [pc.cast(column, pa.string()) for column in table.columns]
        joined = pc.binary_join_element_wise(
            *texts, "\t", null_handling="replace", null_replacement=_NULL
        )
        lines = pc.binary_join_element_wise(joined, pa.scalar(""), "\n")
        for chunk in lines.chunks if isinstance(lines, pa.ChunkedArray) else [lines]:
            _, offsets, data = chunk.buffers()
            bounds = memoryview(offsets).cast("i")
            start, end = bounds[chunk.offset], bounds[chunk.offset + len(chunk)]
            digest.update(memoryview(data)[start:end])
        rows += table.num_rows
    return {"rows": rows, "sha256": digest.hexdigest()}


def whole_tables_at(store: Store, release: int) -> dict[str, Any]:
    """The whole-store tables at ``release``, each as its rows' digest and count (they can
    hold millions of rows), streamed: what an instance view compares."""
    refuse_format_one(store)
    ordinal = store.ordinal(release)
    bit, snapshot = _at_bit(ordinal), _at_snapshot(ordinal)
    sources: dict[str, tuple[str, _Keep, tuple[str, ...]]] = {
        "other_objects": ("other_objects.parquet", bit, _WORD_COLUMNS),
        "applied_mappings": ("applied_mapping_counts.parquet", snapshot, ("snapshot",)),
        "applied_mapping_keys": ("applied_mappings.parquet", bit, _WORD_COLUMNS),
        "census": ("census.parquet", snapshot, ("snapshot",)),
    }
    found: dict[str, Any] = {
        name: _digest(store.folder / file, keep, drop)
        for name, (file, keep, drop) in sources.items()
    }
    found["relation_defaults"] = sorted(relation_defaults_at(store, ordinal).items())
    return found


__all__ = [
    "applied_mappings_at",
    "census_at",
    "other_objects_at",
    "refuse_format_one",
    "relation_defaults_at",
    "relations_at",
    "side_state",
    "whole_tables_at",
]
