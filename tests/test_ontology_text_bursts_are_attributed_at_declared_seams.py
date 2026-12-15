"""Invariant 49, second half: text bursts tested per GO step, attributed at declared seams.

Each text kind (name, definition, synonym, xref, comment) is tested at every GO step by the
description-length rule: named when its step-specific share saves more bits than half the
base-2 log of the step's event count, against one share pooled over the steps considered.
A burst at the step that crosses a declared pipeline seam is attributed
``instrument:ontology_format``; any other burst is recorded unattributed; none is dropped.
"""

from __future__ import annotations

import math
from datetime import date

from protea.core.ontology_history.bursts import (
    FORMAT_ATTRIBUTION,
    Seam,
    bits_saved,
    bulk_events,
    named_steps,
    text_bursts,
)
from protea.core.ontology_history.declared import read_declared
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
