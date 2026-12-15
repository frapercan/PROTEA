"""Invariant 49, second half: text bursts tested per GO step, attributed at declared seams.

Each text kind (name, definition, synonym, xref, comment) is tested at every GO step by the
description-length rule: named when its step-specific share saves more bits than half the
base-2 log of the step's event count, against one share pooled over the steps considered.
A burst at the step that crosses a declared pipeline seam is attributed
``instrument:ontology_format``; any other burst is recorded unattributed; none is dropped.
The store names text bursts and bulk events per instance, each from its own steps, and the
record-only kinds (header, provenance) enter neither (invariant 42).
"""

from __future__ import annotations

import math
from datetime import date

from protea.core.ontology_history.build import analyses, bulk_categories
from protea.core.ontology_history.bursts import (
    FORMAT_ATTRIBUTION,
    Seam,
    bits_saved,
    bulk_events,
    named_steps,
    text_bursts,
)
from protea.core.ontology_history.declared import read_declared
from protea.core.ontology_history.events import Event
from protea.core.ontology_history.history import History
from tests.helpers.ontology_history import DECLARED

FOLDERS = [
    date(2017, 12, 1),
    date(2018, 1, 1),
    date(2018, 2, 1),
    date(2018, 3, 6),
    date(2018, 4, 2),
]
STEPS = list(zip(FOLDERS, FOLDERS[1:], strict=False))


def _steps(synonyms: list[int], totals: list[int]) -> list[dict[str, int]]:
    return [{"synonym": s, "edge": t - s} for s, t in zip(synonyms, totals, strict=True)]


def test_ontology_text_bursts_are_attributed_at_declared_seams() -> None:
    seams = read_declared(DECLARED).seams
    assert {s.name for s in seams} == {"release_pipeline", "go_plus_reader"}
    totals = [1000, 1000, 1000, 1000]
    per_step = _steps([100, 100, 900, 100], totals)
    found = text_bursts(per_step, totals, STEPS, seams, ["name", "synonym"])
    assert [(b["event"], b["step"]) for b in found] == [("synonym", 2)]
    (burst,) = found
    assert burst["from"] == "2018-02-01" and burst["to"] == "2018-03-06"
    assert burst["seam"] in {"release_pipeline", "go_plus_reader"}
    assert burst["attribution"] == FORMAT_ATTRIBUTION


def test_a_burst_away_from_a_seam_is_kept_unattributed() -> None:
    seams = (Seam("release_pipeline", date(2018, 2, 1), date(2018, 3, 6)),)
    totals = [1000, 1000, 1000, 1000]
    found = text_bursts(_steps([100, 900, 100, 100], totals), totals, STEPS, seams, ["synonym"])
    assert [(b["step"], b["seam"], b["attribution"]) for b in found] == [(1, "", "")]


def test_a_constant_share_names_no_burst() -> None:
    assert named_steps([(100, 1000)] * 4) == []
    # A small excess on a small step costs more bits than it saves.
    assert named_steps([(1, 10), (1, 10), (2, 10)]) == []
    saved = bits_saved(900, 1000, 0.3)
    assert saved > 0.5 * math.log2(1000)


def test_bursts_are_named_per_instance_from_its_own_steps() -> None:
    per_step = [{"edge_added|is_a": 10, "xref_removed|": 10}] * 3 + [
        {"edge_added|is_a": 10, "xref_removed|": 500}
    ]
    # The instance whose last step is before the burst names nothing from it.
    assert bulk_events(per_step, 2) == []
    named = bulk_events(per_step, 3)
    # Named in order of bits saved: the burst first; the other category's share, higher
    # before the burst than over all four steps, is named at those steps too.
    assert (named[0]["category"], named[0]["step"]) == ("xref_removed|", 3)
    assert {(b["category"], b["step"]) for b in named[1:]} == {
        ("edge_added|is_a", step) for step in (0, 1, 2)
    }


def _history(names: list[int], snapshots: list[int]) -> History:
    """Five releases, four steps of 1,000 fact-level events, ``names[i]`` of them names."""
    history = History()
    history.release_rows = [{"folder": folder} for folder in FOLDERS]
    history.release_records = [
        {"ordinal": i, "folder": f.isoformat(), "snapshots": [s], "plus_source_stale": False}
        for i, (f, s) in enumerate(zip(FOLDERS, snapshots, strict=True))
    ]
    history.file_names = [None] * len(FOLDERS)
    history.steps = [
        {"from": i, "to": i + 1, "fact_events_by_kind": {"name": n, "edge": 1000 - n}}
        for i, n in enumerate(names)
    ]
    return history


def test_text_bursts_are_named_per_instance_from_its_own_steps() -> None:
    # Instance 160 reads the steps up to its release (ordinal 2): its null share pools the
    # names of steps 0 and 1 only, so step 1 is a burst; instance 177 reads all four steps,
    # whose pooled share (including step 3's burst) hides step 1 and names step 3.
    history = _history([10, 50, 10, 400], [150, 155, 160, 170, 177])
    found = analyses(history, read_declared(DECLARED), 177)
    assert sorted(found["text_bursts"]) == ["160", "177"]
    assert [b["step"] for b in found["text_bursts"]["160"]] == [1]
    assert [b["step"] for b in found["text_bursts"]["177"]] == [3]
    # A later burst never reaches an earlier instance.
    assert (
        found["text_bursts"]["160"]
        == analyses(
            _history([10, 50, 10, 10], [150, 155, 160, 170, 177]), read_declared(DECLARED), 177
        )["text_bursts"]["160"]
    )


def test_record_only_kinds_enter_no_bulk_category_and_no_total() -> None:
    history = _history([10, 10, 10, 10], [150, 155, 160, 170, 177])
    provenance = Event("fact", "provenance_added", "GO:1", "creation_date", "x", 0, 19)
    header = Event("fact", "header_removed", "", "data-version", "x", 0, 0)
    edge = Event("fact", "edge_added", "GO:1", "is_a", "GO:2", 0, 10)
    history.events = [(0, 1, provenance), (0, 1, header), (0, 1, edge)]
    assert bulk_categories(history)[0] == {"edge_added|is_a": 1}
    # The text-burst denominators leave the record-only kinds out: 1,000 provenance events
    # at step 3 would otherwise dilute its share of names.
    history.steps[3]["fact_events_by_kind"] = {"name": 400, "edge": 600, "provenance": 1000}
    found = analyses(history, read_declared(DECLARED), 177)["text_bursts"]["177"]
    assert [(b["step"], b["step_events"]) for b in found] == [(3, 1000)]
