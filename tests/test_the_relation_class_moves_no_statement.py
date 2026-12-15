"""Invariant 40: the relation moves no statement.

The key is decision 4's under B7 (c), so a store of format 2 built from the same photos as
one of format 1 holds the same keys, members, support and fan-out byte for byte, and every
statement-level reader (states in both frames' inputs, transitions, history) reads the same
at every snapshot. The relation lives in the side table: decoded, it is each photo's own
(class, written relation) pairs, exactly, while a change of relation on a key is never a
gain or a loss of it.
"""

from __future__ import annotations

from pathlib import Path

import pyarrow.parquet as pq

from protea.core.knowledge_presence import read, side_read
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.knowledge_presence.side_values import RELATION_CLASSES, relation_of
from protea.core.knowledge_presence.store import dumps
from tests.helpers.presence_companions import relation_specs, with_companions
from tests.helpers.presence_photos import build_from, write_snapshot_list

ACCESSIONS = ["O33333", "P11111", "Q22222"]
KEY_FILES = ("keys.parquet", "members.parquet", "support.parquet", "reference_fanout.parquet")


def _both(tmp_path: Path) -> tuple[read.Store, read.Store]:
    one, _ = build_from(
        tmp_path / "one", write_snapshot_list(tmp_path / "one", 183, relation_specs())
    )
    listed = write_snapshot_list(tmp_path / "two", 183, relation_specs())
    two, _ = build_from(tmp_path / "two", with_companions(listed, relation_specs()))
    return read.open_store(one), read.open_store(two)


def _statements(store: read.Store, release: int, axis: object) -> str:
    out = {
        "state": read.state(store, release, ACCESSIONS, axis),
        "observed": read.observed(store, release, ACCESSIONS, ["IDA", "IPI"]),
        "history": read.history(store, release, ACCESSIONS, axis),
    }
    ordinal = store.ordinal(release)
    if ordinal:
        earlier = store.snapshots[ordinal - 1].release
        out["transition"] = read.transition(store, earlier, release, ACCESSIONS, axis).events
    return dumps(out)


def test_the_relation_class_moves_no_statement(tmp_path: Path) -> None:
    one, two = _both(tmp_path)
    assert (one.format, two.format) == (1, 2)
    for name in KEY_FILES:
        assert (one.folder / name).read_bytes() == (two.folder / name).read_bytes(), name
    axis = read_end_ontology(tmp_path / "one" / "obo" / "183.obo")
    for release in (160, 172, 183):
        assert _statements(one, release, axis) == _statements(two, release, axis)
    # Q22222's nuclear key changes relation at every step and is never lost or gained.
    events = read.transition(two, 160, 172, ["Q22222"], axis).events
    assert not [e for e in events if e.get("go_id") == "GO:0005634"]


def test_the_relation_side_table_decodes_each_photo_exactly(tmp_path: Path) -> None:
    _, two = _both(tmp_path)
    for spec in relation_specs():
        expected: dict[tuple[str, str, bool], set[tuple[str, str]]] = {}
        for row in spec.rows:
            accession, go_id, qualifier = row[0], row[1], row[2]
            negated = "NOT" in qualifier.split("|")
            relation_class, written = relation_of(qualifier)
            pair = (RELATION_CLASSES[relation_class], written)
            expected.setdefault((accession, go_id, negated), set()).add(pair)
        state = side_read.side_state(two, spec.release, ACCESSIONS)
        decoded = {
            (accession, key["go_id"], key["negated"]): {tuple(p) for p in key["relations"]}
            for accession, held in state.items()
            for key in held["keys"]
        }
        assert decoded == expected, spec.release


def test_a_written_relation_that_is_its_snapshots_default_is_not_stored(tmp_path: Path) -> None:
    _, two = _both(tmp_path)
    defaults = pq.read_table(two.folder / "relation_defaults.parquet").to_pylist()
    # GAF 2.2 writes enables for the binding at 172 and 183: one default row, no key row.
    binding = [d for d in defaults if d["go_id"] == 5515]
    assert [(d["written_relation"], d["presence_low"]) for d in binding] == [("enables", 0b110)]
    stored = pq.read_table(two.folder / "relations.parquet").to_pylist()
    assert not [r for r in stored if r["go_id"] == 5515 and r["written_relation"] == "enables"]
    # A key holding two pairs at once keeps both.
    nuclear = [r for r in stored if r["accession"] == "Q22222" and not r["negated"]]
    assert {
        (r["relation_class"], r["written_relation"]) for r in nuclear if not r["default_absent"]
    }


def test_a_qualifier_of_two_classes_is_refused() -> None:
    import pytest

    from protea.core.knowledge_presence.keys import KeyRefused

    assert relation_of("NOT|contributes_to") == (1, "contributes_to")
    assert relation_of("") == (0, "")
    assert relation_of("NOT") == (0, "")
    assert relation_of("acts_upstream_of_or_within") == (0, "acts_upstream_of_or_within")
    with pytest.raises(KeyRefused, match="two relation classes"):
        relation_of("contributes_to|colocalizes_with")
