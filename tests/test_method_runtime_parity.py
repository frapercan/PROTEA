"""check_method_parity on synthetic sets: equal, and each kind of difference, named.

The function is pure (ADR-D70): it reads two sides already read, compares their rows in the
contract's spelling (the score at nine significant digits) and the facts they record, and
names every difference it finds.
"""

from __future__ import annotations

import hashlib
from dataclasses import replace

import pytest

from protea.core.method_runtime import verbs
from protea.core.method_runtime.parity import (
    DIFFERENCE_KINDS,
    ParitySide,
    canonical_line,
    canonical_sha256,
    check_method_parity,
)

METHOD_ID = "0b4f2a6e-1c2d-5e3f-8a9b-0c1d2e3f4a5b"
ROOT = "a" * 64
FACTS = {
    "instance_release": 211,
    "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
    "annotation_set_id": "11111111-1111-4111-8111-111111111111",
    "ontology_snapshot_id": "22222222-2222-4222-8222-222222222222",
    "population": "33333333-3333-4333-8333-333333333333",
}
ROWS = (
    ("P1", "GO:0000001", "P", 0.5),
    ("P1", "GO:0000004", "C", 1.0),
    ("P2", "GO:0000003", "F", 1 / 3),
)


def _native(**over: object) -> ParitySide:
    side = ParitySide("homology-top-hit", "9c7d8e1f-2a3b-5c4d-8e5f-6a7b8c9d0e1f", ROWS, FACTS)
    return replace(side, **over)


def _image(**over: object) -> ParitySide:
    receipt = {"image_digest": "sha256:" + "e" * 64, "bundle_sha256": ROOT, "method_id": METHOD_ID}
    side = ParitySide(
        "top-hit-211-reviewed-experimental-truth-container", METHOD_ID, ROWS, FACTS, receipt
    )
    return replace(side, **over)


def test_equal_sets_are_equal_byte_for_byte() -> None:
    # The image side's score read back from its nine digits, in another order.
    image_rows = tuple(reversed([(p, g, a, float(f"{s:.9g}")) for p, g, a, s in ROWS]))
    report = check_method_parity(_native(), _image(rows=image_rows))
    assert report.equal and report.differences == ()
    assert report.lines == {"native": 3, "image": 3}
    assert report.sha256["native"] == report.sha256["image"]
    lines = "".join(canonical_line(r) for r in sorted(ROWS))
    assert report.sha256["native"] == hashlib.sha256(lines.encode()).hexdigest()
    assert report.document()["equal"] is True and report.document()["differences"] == {}


def test_a_line_is_the_prediction_files_line() -> None:
    """The canonical line is what predict writes for the row, without the header."""
    queries = {"P2": "M"}
    assert (
        verbs._checked_row(ROWS[2], queries)
        == canonical_line(ROWS[2])
        == ("P2\tGO:0000003\tF\t0.333333333\n")
    )


def _kinds(report: object) -> list[tuple[str, str]]:
    return [(d.kind, d.about) for d in report.differences]  # type: ignore[attr-defined]


def test_a_row_on_one_side_only_is_named_on_its_side() -> None:
    report = check_method_parity(_native(), _image(rows=ROWS[:2] + (("P3", "GO:1", "P", 0.2),)))
    assert _kinds(report) == [
        ("only_in_native", "P2 GO:0000003"),
        ("only_in_image", "P3 GO:1"),
    ]
    first = report.differences[0]
    assert (first.native, first.image) == ("P2\tGO:0000003\tF\t0.333333333\n", None)


def test_a_score_or_an_aspect_that_differs_is_named_with_both_values() -> None:
    moved = (ROWS[0], ("P1", "GO:0000004", "F", 1.0), ("P2", "GO:0000003", "F", 0.3333334))
    report = check_method_parity(_native(), _image(rows=moved))
    assert _kinds(report) == [("aspect", "P1 GO:0000004"), ("score", "P2 GO:0000003")]
    score = report.differences[1]
    assert (score.native, score.image) == ("0.333333333", "0.3333334")
    assert report.counts() == {"aspect": 1, "score": 1}


def test_a_difference_below_the_ninth_digit_is_no_difference() -> None:
    near = ROWS[:2] + (("P2", "GO:0000003", "F", 1 / 3 + 1e-12),)
    assert check_method_parity(_native(), _image(rows=near)).equal


def test_a_pair_given_twice_is_named() -> None:
    report = check_method_parity(_native(), _image(rows=ROWS + (ROWS[0],)))
    assert _kinds(report) == [("repeated", "P1 GO:0000001")]


@pytest.mark.parametrize("fact", sorted(FACTS))
def test_a_fact_that_differs_is_named(fact: str) -> None:
    report = check_method_parity(_native(), _image(facts={**FACTS, fact: "another"}))
    assert _kinds(report) == [("fact", fact)]
    assert report.differences[0].image == "another"


def test_a_fact_the_native_side_does_not_state_is_a_difference() -> None:
    facts = {k: v for k, v in FACTS.items() if k != "evaluation_set_id"}
    report = check_method_parity(_native(facts=facts), _image(facts=facts))
    assert _kinds(report) == [("fact", "evaluation_set_id")]


def test_a_side_read_under_its_current_code_is_stated_and_is_no_difference() -> None:
    """A side whose method row stores an earlier spelling is compared under its current code
    (``protea.core.method_parity.side_of`` resolves it); the report names each resolution,
    side by side, and a report that resolved nothing says so."""
    plain = check_method_parity(_native(), _image())
    assert plain.earlier_codes == {} and plain.document()["earlier_codes"] == {}
    native = _native(
        method_code="term-frequency-direct-reviewed-experimental",
        earlier_code="term-frequency-lafa-direct",
    )
    image = _image(
        method_code="term-frequency-direct-reviewed-experimental-container",
        earlier_code="term-frequency-lafa-direct-container",
    )
    report = check_method_parity(native, image)
    assert report.equal and report.differences == ()
    assert report.document()["earlier_codes"] == {
        "native": {
            "earlier": "term-frequency-lafa-direct",
            "current": "term-frequency-direct-reviewed-experimental",
        },
        "image": {
            "earlier": "term-frequency-lafa-direct-container",
            "current": "term-frequency-direct-reviewed-experimental-container",
        },
    }


def test_the_image_side_is_the_native_code_run_through_the_image() -> None:
    """An image code reproduces the native code this revision declares for it: the native
    code plus -container, or a code that names its donors. Every native code says what its
    method is, so the native code a content name replaced is reproduced by no image code."""
    for other in ("homology-bits-container", "bits-identity-211-experimental-truth-container", "x"):
        report = check_method_parity(_native(), _image(method_code=other))
        assert _kinds(report) == [("code", "the image-run method's code")]
    experimental = check_method_parity(
        _native(), _image(method_code="top-hit-211-experimental-truth-container")
    )
    assert experimental.equal
    native = _native(method_code="term-frequency-direct-reviewed-experimental")
    image = _image(method_code="term-frequency-direct-reviewed-experimental-container")
    assert check_method_parity(native, image).equal
    # The native code the content name replaced, and its spelling through the image, are
    # no method's this revision runs.
    earlier = check_method_parity(_native(method_code="term-frequency-lafa-direct"), image)
    assert _kinds(earlier) == [("code", "the image-run method's code")]
    retired = check_method_parity(
        native, _image(method_code="term-frequency-lafa-direct-container")
    )
    assert _kinds(retired) == [("code", "the image-run method's code")]


@pytest.mark.parametrize(
    ("receipt", "about"),
    [
        ({"image_digest": None}, "image_digest"),
        ({"bundle_sha256": "abc"}, "bundle_sha256"),
        ({"method_id": "9c7d8e1f-2a3b-5c4d-8e5f-6a7b8c9d0e1f"}, "method_id"),
        ({"method_id": "not-an-id"}, "method_id"),
    ],
)
def test_the_receipt_names_the_image_the_bundle_and_the_method(
    receipt: dict[str, object], about: str
) -> None:
    image = _image()
    report = check_method_parity(_native(), _image(receipt={**image.receipt, **receipt}))
    assert _kinds(report) == [("receipt", about)]


def test_every_difference_is_named_in_the_order_of_its_kind() -> None:
    report = check_method_parity(
        _native(),
        _image(
            method_code="x",
            facts={**FACTS, "population": "other"},
            receipt={},
            rows=(ROWS[0], ROWS[0], ("P1", "GO:0000004", "P", 0.9), ("P9", "GO:9", "P", 0.1)),
        ),
    )
    kinds = [d.kind for d in report.differences]
    assert kinds == sorted(kinds, key=DIFFERENCE_KINDS.index)
    assert set(kinds) == set(DIFFERENCE_KINDS)
    assert len(report.document()["listed"]) == len(report.differences)


def test_a_restricted_comparison_reads_those_proteins_and_not_the_population() -> None:
    asked = {"population": "a subset of the targets", "evaluation_set_id": None}
    subset = _image(rows=(ROWS[2],), facts={**FACTS, **asked})
    report = check_method_parity(_native(), subset, proteins={"P2"})
    assert report.equal and report.restricted_to == 1
    assert report.lines == {"native": 1, "image": 1}
    missing = check_method_parity(_native(), _image(rows=()), proteins={"P2"})
    assert _kinds(missing) == [("only_in_native", "P2 GO:0000003")]


def test_the_canonical_sha256_does_not_depend_on_order() -> None:
    assert canonical_sha256(ROWS) == canonical_sha256(tuple(reversed(ROWS)))
    assert canonical_sha256(ROWS, {"P2"}) == canonical_sha256((ROWS[2],))
