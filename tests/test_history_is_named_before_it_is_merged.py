"""Invariant 11: named before merged.

One naming per snapshot and axis, in the order name, distinct, presence: two raw ids that
name one term are one named key whose presence is the OR of theirs; a term reinstated on
the axis is kept at every point; a cross-aspect replaced_by moves the key to its new
aspect; a double replaced_by is dropped; the manifest's naming counts equal a recomputation.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pyarrow.parquet as pq

from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.keys import go_id_text
from protea.core.knowledge_presence.naming import naming_report
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from tests.helpers.presence_photos import TERMS, PhotoSpec, build_from, write_snapshot_list

P = "P32639"
#: GO:0016787 is obsolete in the 172 ontology only, and reinstated after.
WITHDRAWN = tuple({**t, "obsolete": True} if t["id"] == "GO:0016787" else t for t in TERMS)


def _spec(release: int, when: date, rows: list, **extra: object) -> PhotoSpec:
    return PhotoSpec(
        release,
        when,
        [(P, go, "", code, "PMID:1", "", "SGD") for go, code in rows],
        swissprot={P: "a" * 32},
        **extra,
    )


def test_history_is_named_before_it_is_merged(tmp_path: Path) -> None:
    specs = [
        _spec(160, date(2016, 11, 1), [("GO:0006413", "IDA"), ("GO:0016787", "IDA")]),
        _spec(
            172, date(2017, 11, 22), [("GO:0006412", "IDA"), ("GO:0016787", "IDA")], terms=WITHDRAWN
        ),
        _spec(
            183,
            date(2018, 11, 7),
            [("GO:0006412", "IDA"), ("GO:0000004", "IDA"), ("GO:0000002", "IDA")],
        ),
        _spec(194, date(2019, 11, 12), [("GO:0006413", "IDA"), ("GO:0016787", "IDA")]),
    ]
    folder, manifest = build_from(tmp_path, write_snapshot_list(tmp_path, 194, specs))
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    history = read.history(store, 194, [P], axis)
    assert history["eligible"] and history["points"] == [160, 172, 183, 194]
    present = {row["term"]: row["present"] for row in history["rows"]}
    assert present["GO:0006412"] == [True, True, True, True]
    assert present["GO:0016787"] == [True, True, False, True]
    assert present["GO:0006414"] == [False, False, True, False]
    assert "GO:0000002" not in present and "GO:0000003" not in present
    assert axis.live["GO:0006414"] == "P"
    keys = pq.read_table(folder / "keys.parquet").to_pylist()
    for ordinal, spec in enumerate(specs):
        ontology = read_end_ontology(tmp_path / "obo" / f"{spec.release}.obo")
        written: dict[str, int] = {}
        for key in keys:
            if (key["presence_low"] >> ordinal) & 1:
                go_id = go_id_text(key["go_id"])
                written[go_id] = written.get(go_id, 0) + 1
        assert manifest["snapshots"][ordinal]["naming"] == naming_report(ontology, written)
    assert manifest["snapshots"][1]["naming"]["by_reason"]["dropped_not_live"] == {
        "ids": 1,
        "keys": 1,
    }
    assert manifest["snapshots"][2]["naming"]["by_reason"]["dropped_not_live"] == {
        "ids": 1,
        "keys": 1,
    }
