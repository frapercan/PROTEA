"""Invariant 10: one graph per gain in the cut axis.

Identical rows under two ontologies give zero annotation gains on the cut axis; in the
window frame, which closes each end under its own ontology, every such gain is graph only.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.knowledge_presence.window import window_events
from tests.helpers.presence_photos import TERMS, PhotoSpec, build_from, write_snapshot_list

ROWS = [
    ("P11111", "GO:0006414", "", "IMP", "PMID:1", "", "UniProt"),
    ("P11111", "GO:0016787", "", "IDA", "PMID:2", "", "UniProt"),
]
#: The later ontology adds a process between GO:0006414 and its parent.
EDITED = (
    *(t for t in TERMS if t["id"] != "GO:0006414"),
    {"id": "GO:0006415", "namespace": "biological_process", "is_a": ["GO:0006412"]},
    {"id": "GO:0006414", "namespace": "biological_process", "is_a": ["GO:0006415"]},
)


def test_ontology_edits_alone_make_no_annotation_gain(tmp_path: Path) -> None:
    specs = [
        PhotoSpec(160, date(2016, 11, 1), ROWS, swissprot={"P11111": "a" * 32}),
        PhotoSpec(172, date(2017, 11, 22), ROWS, swissprot={"P11111": "a" * 32}, terms=EDITED),
    ]
    folder, _ = build_from(tmp_path, write_snapshot_list(tmp_path, 172, specs))
    store = read.open_store(folder)
    axes = (
        read_end_ontology(tmp_path / "obo" / "160.obo"),
        read_end_ontology(tmp_path / "obo" / "172.obo"),
    )
    for axis in axes:
        events = read.transition(store, 160, 172, ["P11111"], axis).events
        assert [e for e in events if e["event"] in ("gain", "loss")] == []
    window = window_events(store, 160, 172, ["P11111"], axes)
    assert window["gains"] == [] and window["removed"] == []
    # GO:0006415 is not live at t0, so the window trims it; a term live at both ends that
    # the edit makes an ancestor is a graph-only gain.
    widened = (
        *TERMS,
        {"id": "GO:0006415", "namespace": "biological_process", "is_a": ["GO:0006412"]},
    )
    early = read_end_ontology(_write(tmp_path / "early.obo", widened))
    window = window_events(store, 160, 172, ["P11111"], (early, axes[1]))
    assert {(e["term"], e["origin"]) for e in window["gains"]} == {("GO:0006415", "graph_only")}


def _write(path: Path, terms: tuple) -> Path:
    from tests.helpers.presence_photos import write_obo

    return write_obo(path, "2016-10-29", terms)
