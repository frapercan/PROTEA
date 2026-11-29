"""The pick among a choice's candidates on hand-built fitting-window images (decision 10).

Out on a loss of 0.01 or more in some cell; among the rest the most cells gaining
0.01 or more, then the largest smallest gain, then the declared order; the reference
stays when nothing gains. A gain of exactly 0.01 counts, read in units of the fourth
decimal so no rounding error decides a pick.
"""

from __future__ import annotations

import pytest

from protea.core.operating_point.choice import CandidateImage, pick_on_images, rendered_units

CELLS = ("NK:MFO", "NK:BPO", "LK:CCO")


def _image(label: str, *values: float) -> CandidateImage:
    return CandidateImage(label, dict(zip(CELLS, values, strict=True)))


REFERENCE = _image("ref", 0.30, 0.40, 0.50)


def test_a_candidate_losing_in_some_cell_is_out_however_much_it_gains() -> None:
    pick = pick_on_images(
        [REFERENCE, _image("big", 0.50, 0.60, 0.49), _image("small", 0.31, 0.40, 0.50)],
        "ref",
        ["ref", "big", "small"],
    )
    rows = {r.label: r for r in pick.rows}
    assert rows["big"].out and rows["big"].cells_gaining == 2
    assert pick.picked == "small"


def test_the_most_cells_gaining_wins_then_the_largest_smallest_gain() -> None:
    images = [
        REFERENCE,
        _image("one-big", 0.40, 0.40, 0.50),
        _image("two-small", 0.31, 0.41, 0.50),
        _image("two-even", 0.32, 0.42, 0.505),
    ]
    pick = pick_on_images(images, "ref", ["ref", "one-big", "two-small", "two-even"])
    assert pick.picked == "two-even"
    assert {r.label: r.smallest_gain for r in pick.rows}["two-even"] == pytest.approx(0.005)


def test_ties_go_to_the_declared_order() -> None:
    images = [REFERENCE, _image("b", 0.31, 0.40, 0.50), _image("a", 0.31, 0.40, 0.50)]
    assert pick_on_images(images, "ref", ["ref", "b", "a"]).picked == "b"
    assert pick_on_images(images, "ref", ["ref", "a", "b"]).picked == "a"


def test_the_reference_stays_when_no_candidate_gains() -> None:
    pick = pick_on_images(
        [REFERENCE, _image("flat", 0.305, 0.4099, 0.50), _image("worse", 0.29, 0.40, 0.50)],
        "ref",
        ["ref", "flat", "worse"],
    )
    assert pick.reference_stays and pick.picked == "ref"
    assert "reference stays" in pick.reason and "worse" in pick.reason
    assert pick.document()["table"][0]["label"] == "ref"


def test_a_gain_of_exactly_one_hundredth_counts() -> None:
    assert rendered_units(0.41) - rendered_units(0.40) == 100
    pick = pick_on_images([REFERENCE, _image("edge", 0.31, 0.40, 0.50)], "ref", ["ref", "edge"])
    assert pick.picked == "edge"
    assert pick.rows[1].gains_by_cell["NK:MFO"] == pytest.approx(0.01)


def test_a_declaration_out_of_shape_is_refused() -> None:
    with pytest.raises(ValueError, match="reference"):
        pick_on_images([REFERENCE, _image("a", 0.3, 0.4, 0.5)], "ref", ["a", "ref"])
    with pytest.raises(ValueError, match="once"):
        pick_on_images([REFERENCE, _image("a", 0.3, 0.4, 0.5)], "ref", ["ref"])
    with pytest.raises(ValueError, match="different cells"):
        pick_on_images([REFERENCE, CandidateImage("a", {"NK:MFO": 0.3})], "ref", ["ref", "a"])
    with pytest.raises(ValueError, match="not one of the candidates"):
        pick_on_images([REFERENCE], "other", ["other"])
