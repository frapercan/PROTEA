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
    whole-store tables at a snapshot (rows of other databases, the applied mappings with
    their rows and runs, the census).

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import hashlib
from collections import defaultdict
from collections.abc import Iterable
from typing import Any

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


def refuse_format_one(store: Store) -> None:
    if int(store.manifest.get("format", 1)) < 2:
        raise ValueError(f"store {store.folder.name} is of format 1: it holds no side table")


def _bit(
    row: dict[str, Any], ordinal: int, low: str = "presence_low", high: str = "presence_high"
) -> bool:
    return bool(((int(row[low]) | (int(row[high]) << 64)) >> ordinal) & 1)


def _word_filter(
    table: pa.Table, ordinal: int, low: str = "presence_low", high: str = "presence_high"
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


def _at(store: Store, name: str, release: int) -> pa.Table:
    refuse_format_one(store)
    ordinal = store.ordinal(release)
    table = pq.read_table(store.folder / name)
    return table.filter(_word_filter(table, ordinal)).drop_columns(
        ["presence_low", "presence_high"]
    )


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


def _digest(table: pa.Table) -> str:
    """The sha256 of a table's rows in order, independent of how it is chunked."""
    sink = pa.BufferOutputStream()
    whole = table.combine_chunks().replace_schema_metadata(None)
    with pa.ipc.new_stream(sink, whole.schema) as writer:
        writer.write_table(whole)
    return hashlib.sha256(sink.getvalue().to_pybytes()).hexdigest()


def whole_tables_at(store: Store, release: int) -> dict[str, Any]:
    """The whole-store tables at ``release``, each as its rows' digest and count (they can
    hold millions of rows): what an instance view compares."""
    tables = {
        "other_objects": other_objects_at(store, release),
        "applied_mappings": applied_mappings_at(store, release),
        "applied_mapping_keys": _at(store, "applied_mappings.parquet", release),
        "census": census_at(store, release),
    }
    found: dict[str, Any] = {
        name: {"rows": table.num_rows, "sha256": _digest(table)} for name, table in tables.items()
    }
    found["relation_defaults"] = sorted(relation_defaults_at(store, store.ordinal(release)).items())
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
