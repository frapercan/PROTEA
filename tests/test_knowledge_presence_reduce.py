"""Presence words and member runs."""

from __future__ import annotations

import pyarrow as pa

from protea.core.knowledge_presence.reduce import MEMBERS_SCHEMA, RUN_FIELDS, presence_words, runs


def test_a_snapshot_sets_one_bit_of_two_words() -> None:
    low, high = presence_words(pa.array([0, 63, 64, 127], pa.uint8()))
    assert low.to_pylist() == [1, 1 << 63, 0, 0]
    assert high.to_pylist() == [0, 0, 1, 1 << 63]


def test_runs_break_on_a_change_or_a_gap() -> None:
    fields = {name: [] for name in RUN_FIELDS}
    rows = {"accession": [], "snapshot": []}
    for accession, snapshot, md5 in (
        ("P1", 0, "a"),
        ("P1", 1, "a"),
        ("P1", 2, "b"),
        ("P1", 4, "b"),
        ("P2", 0, "c"),
    ):
        rows["accession"].append(accession)
        rows["snapshot"].append(snapshot)
        for name in RUN_FIELDS:
            value = {
                "sequence_md5": md5,
                "secondary_of": None,
                "taxon_id": 9606,
                "protein_existence": 1,
            }.get(name, False)
            fields[name].append(value)
    table = runs(pa.table({**rows, **fields}))
    assert table.schema == MEMBERS_SCHEMA
    assert [(r["accession"], r["first"], r["last"]) for r in table.to_pylist()] == [
        ("P1", 0, 1),
        ("P1", 2, 2),
        ("P1", 4, 4),
        ("P2", 0, 0),
    ]
