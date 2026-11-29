"""The shared fold assignment: protein groups, the seeded fold of a group, and its digest.

Two accessions that share a sequence at any cut of the instance are one group, so
they fall in one fold; an accession whose sequence changed between cuts links both
sequences' groups; a group's fold is the seeded sha256 of its smallest accession; the
digest names the assignment whatever order its edges were read in; and a fit refuses
an input fitted under another assignment.
"""

from __future__ import annotations

import hashlib
import uuid

import pytest

from protea.core.calibration.folds import (
    FoldsDiffer,
    assign_folds,
    assignment_digest,
    group_fold,
    protein_groups,
    refuse_other_assignment,
)

SEED = "ladder-folds-1"

#: (accession, sequence md5) edges over three cuts: A and B are twins at one cut; C's
#: sequence changed from s3 to s4, and D holds s4 at another cut; E has no sequence.
EDGES = [
    ("A", "s1"),
    ("B", "s1"),
    ("C", "s3"),
    ("C", "s4"),
    ("D", "s4"),
    ("E", None),
    ("F", "s6"),
]


def test_twins_share_a_group_and_a_fold() -> None:
    groups = protein_groups(EDGES)
    assert groups["A"] == groups["B"] == "A"
    folds = assign_folds(EDGES, seed=SEED, count=5).folds
    assert folds["A"] == folds["B"]


def test_an_accession_whose_sequence_changed_links_both_sequences() -> None:
    groups = protein_groups(EDGES)
    assert groups["C"] == groups["D"] == "C"
    assert groups["E"] == "E" and groups["F"] == "F"


def test_a_group_takes_the_seeded_fold_of_its_smallest_accession() -> None:
    expected = int(hashlib.sha256(f"{SEED}|C".encode()).hexdigest(), 16) % 5
    assignment = assign_folds(EDGES, seed=SEED, count=5)
    assert group_fold("C", SEED, 5) == expected
    assert assignment.folds["D"] == expected
    assert assignment.groups == 4 and assignment.largest_group == 2


def test_the_digest_is_the_assignment_whatever_order_it_was_read_in() -> None:
    forward = assign_folds(EDGES, seed=SEED, count=5)
    backward = assign_folds(list(reversed(EDGES)), seed=SEED, count=5)
    assert forward.digest == backward.digest == assignment_digest(forward.folds)
    lines = "".join(f"{a},{f}\n" for a, f in sorted(forward.folds.items()))
    assert forward.digest == hashlib.sha256(lines.encode()).hexdigest()
    other = assign_folds(EDGES, seed="ladder-folds-2", count=5)
    assert other.digest != forward.digest or other.folds == forward.folds


def test_an_accession_no_photo_holds_is_its_own_group() -> None:
    assignment = assign_folds(EDGES, seed=SEED, count=5)
    assert assignment.fold_of("ZZZ") == group_fold("ZZZ", SEED, 5)
    assert assignment.outside(["A", "ZZZ", "ZZZ"]) == 1
    assert list(assignment.folds_of(["A", "B"])) == [assignment.folds["A"]] * 2


def test_the_record_names_seed_count_photos_and_digest() -> None:
    photo = str(uuid.uuid4())
    assignment = assign_folds(EDGES, seed=SEED, count=5, photos=[(photo, 211)])
    record = assignment.record()
    assert record["seed"] == SEED and record["count"] == 5
    assert record["photo_ids"] == [photo] and record["photo_releases"] == [211]
    assert record["digest"] == assignment.digest and record["accessions"] == 6


def test_an_input_fitted_under_another_assignment_is_refused() -> None:
    assignment = assign_folds(EDGES, seed=SEED, count=5)
    refuse_other_assignment(assignment.record(), assignment, what="weights x")
    with pytest.raises(FoldsDiffer, match="another fold assignment"):
        refuse_other_assignment({**assignment.record(), "digest": "0" * 64}, assignment, what="x")
    with pytest.raises(FoldsDiffer):
        refuse_other_assignment({**assignment.record(), "seed": "other"}, assignment, what="x")


def test_a_single_fold_is_no_assignment() -> None:
    with pytest.raises(ValueError, match="at least two folds"):
        group_fold("A", SEED, 1)
