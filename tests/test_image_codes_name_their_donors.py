"""Through the image, the arms that share a native code are named by their donors (ADR-D58).

A native homology transfer keeps its donors in its set's receipt, so the ladder's arms of
the top hit and of S2 that differ only in their donors share one native code, one native
method, at one cut. Through the runtime image each arm's donors are in its bundle, so each
is a method of its own, and a method's short name is its code and its cut, unique among
methods (ADR-D58). The author decided on 2026-11-30 that the donors go in the code, named
by what they are: ``<rule>-<cut>-<who donates>-<evidence>-container``.

The arms are the native arms of rungs 0, 1, 2a and 2b that the ladder's toy windows read
(19 arms), and rung 12b's two segment encoders (2 arms): each with its native operation's
payload or, for a nearest-neighbour arm, the code its configuration and donors name, and,
for a homology or nearest-neighbour arm, its donors (the cut, the flag rule of its donor
set, none for every member, and the evidence channels its policy admits). The tests hold
that:

- every arm finds exactly one image-run method, the one the export would pick;
- arms that share a native code find distinct image-run codes, each naming its donors;
- every image-run method a code names donors for is some arm's, and no plain code is
  left for a native code whose arms differ in their donors;
- no image-run code carries an evaluation's name: every native code says what its method
  is (renamed by its content on 2026-11-30), so an image-run code not named by its donors is
  its native code plus ``-container``;
- ADR-D58's rule then holds at cut 211: the image-run methods' short names are distinct
  and fit, where the native methods of those arms share one.
"""

from __future__ import annotations

import uuid
from collections import defaultdict
from dataclasses import dataclass
from typing import Any

import pytest

from protea.core.contracts.method import Family, InstanceCut, MethodSpec, Pin
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.methods import (
    DECLARED,
    DeclaredDonors,
    MethodDeclaration,
    configuration_code,
    image_declaration,
)
from protea.core.operations import run_homology_transfer as homology
from protea.core.operations import run_own_annotations as own
from protea.core.operations import run_term_frequency as frequency
from protea.infrastructure.orm.models.method.method import SHORT_NAME_MAX, method_short_name

WINDOW = "4228a366-3dc4-4c30-b4a4-287482a59edf"
SNAPSHOT = uuid.UUID("5c1a2b3c-0000-4000-8000-000000000211")
TRUTH = ("truth",)
RECIPE = ("truth", "curated", "phylogenetic", "orthology_electronic", "reviewed_field_electronic")
#: The donor sets of the ladder's stage S2, by their flag rule (any_of, all_of).
REVIEWED_EXPERIMENTAL = ((), ("truth", "superset"))
LEVEL = {
    1: (("truth",), ()),
    2: (("truth", "superset"), ()),
    3: (("truth", "superset", "curated"), ()),
}
EVERY_MEMBER: tuple[tuple[str, ...], tuple[str, ...]] = ((), ())


@dataclass(frozen=True)
class Arm:
    """A native arm of the ladder: its name, its native code, and its donors when it has any."""

    key: str
    native_code: str
    donors: DeclaredDonors | None = None


def _homology(key: str, rule: dict[str, Any], members: tuple, channels: tuple) -> Arm:
    payload = homology.RunHomologyTransferPayload.model_validate(
        {"evaluation_set_id": WINDOW, "multiplicity": "accession", **rule}
    )
    donors = DeclaredDonors(211, frozenset(members[0]), frozenset(members[1]), frozenset(channels))
    return Arm(key, homology.method_code(payload), donors)


S1 = {"rule": "bitscore_vote", "denominator": "any_aspect"}
S2 = {"rule": "bitscore_identity_vote", "identity": "global", "denominator": "any_aspect"}
TOP_HIT = {"rule": "top_hit_identity", "identity": "local"}

#: The ladder's native arms of rungs 0, 1, 2a and 2b, each keyed by what it is.
ARMS: tuple[Arm, ...] = (
    *(
        Arm(key, frequency.method_code(frequency.RunTermFrequencyPayload.model_validate(p)))
        for key, p in (
            (
                "term frequency, direct rows",
                {
                    "evaluation_set_id": WINDOW,
                    "population": "reviewed_experimental",
                    "variant": "direct",
                },
            ),
            (
                "term frequency, propagated",
                {
                    "evaluation_set_id": WINDOW,
                    "population": "reviewed_experimental",
                    "variant": "propagated",
                },
            ),
        )
    ),  # fmt: skip
    Arm("own annotations, every own channel", own.method_code(True, None)),
    Arm("own annotations, recipe channels", own.method_code(True, own.RECIPE_OWN_CHANNELS)),
    _homology("top hit, reviewed experimental donors", TOP_HIT, REVIEWED_EXPERIMENTAL, TRUTH),
    _homology("top hit, experimental donors", TOP_HIT, LEVEL[1], TRUTH),
    _homology("bits, experimental donors, truth", S1, LEVEL[1], TRUTH),
    _homology("bits-identity, experimental donors, truth", S2, LEVEL[1], TRUTH),
    _homology(
        "bits-identity same aspect, experimental donors, truth",
        {**S2, "denominator": "same_aspect"},
        LEVEL[1],
        TRUTH,
    ),
    _homology(
        "bits-identity top 100, experimental donors, truth",
        {**S2, "hit_cap": 100},
        LEVEL[1],
        TRUTH,
    ),
    *(
        _homology(f"bits-identity, breadth {n}, recipe channels", S2, LEVEL[n], RECIPE)
        for n in (1, 2, 3)
    ),
    _homology("bits-identity, every member, recipe channels", S2, EVERY_MEMBER, RECIPE),
    *(_homology(f"bits-identity, every member, {c}", S2, EVERY_MEMBER, (c,)) for c in RECIPE),
    # Rung 12b: the segment encoder pretrained on the full UniRef50 sample, read as its
    # configuration and donors name it (its sets carry no method row).
    Arm(
        "segment encoder, every member, recipe channels",
        configuration_code(
            "jepa-segments/6ef9e94010ae" + "0" * 52,
            DeclaredDonors(211, frozenset(), frozenset(), frozenset(RECIPE)),
        ),
        DeclaredDonors(211, frozenset(), frozenset(), frozenset(RECIPE)),
    ),
    # Rung 12b: the encoder the route carries into its bundles, with the same donors.
    Arm(
        "carried segment encoder, every member, recipe channels",
        configuration_code(
            "jepa-segments/e35a0d966b26" + "0" * 52,
            DeclaredDonors(211, frozenset(), frozenset(), frozenset(RECIPE)),
        ),
        DeclaredDonors(211, frozenset(), frozenset(), frozenset(RECIPE)),
    ),
)

#: What each arm's image-run method is called: the native code plus -container, or, for an
#: arm sharing its native code, what its donors are (the author's choice of 2026-11-30).
EXPECTED: dict[str, str] = {
    "term frequency, direct rows": "term-frequency-direct-reviewed-experimental-container",
    "term frequency, propagated": "term-frequency-propagated-reviewed-experimental-container",
    "own annotations, every own channel": "own-annotations-nonexp-own-graph-container",
    "own annotations, recipe channels": "own-annotations-recipe-channels-own-graph-container",
    "top hit, reviewed experimental donors": "top-hit-211-reviewed-experimental-truth-container",
    "top hit, experimental donors": "top-hit-211-experimental-truth-container",
    "bits, experimental donors, truth": "homology-bits-container",
    "bits-identity, experimental donors, truth": "bits-identity-211-experimental-truth-container",
    "bits-identity same aspect, experimental donors, truth": (
        "homology-bits-identity-same-aspect-container"
    ),
    "bits-identity top 100, experimental donors, truth": (
        "homology-bits-identity-top-100-container"
    ),
    "bits-identity, breadth 1, recipe channels": "bits-identity-211-experimental-recipe-container",
    "bits-identity, breadth 2, recipe channels": (
        "bits-identity-211-experimental-or-reviewed-recipe-container"
    ),
    "bits-identity, breadth 3, recipe channels": (
        "bits-identity-211-plus-curated-inference-recipe-container"
    ),
    "bits-identity, every member, recipe channels": (
        "bits-identity-211-every-member-recipe-container"
    ),
    "bits-identity, every member, truth": "bits-identity-211-every-member-truth-container",
    "bits-identity, every member, curated": "bits-identity-211-every-member-curated-container",
    "bits-identity, every member, phylogenetic": (
        "bits-identity-211-every-member-phylogenetic-container"
    ),
    "bits-identity, every member, orthology_electronic": (
        "bits-identity-211-every-member-orthology-container"
    ),
    "bits-identity, every member, reviewed_field_electronic": (
        "bits-identity-211-every-member-reviewed-field-container"
    ),
    "segment encoder, every member, recipe channels": (
        "jepa-segments-6ef9e94010ae-211-every-member-recipe-container"
    ),
    "carried segment encoder, every member, recipe channels": (
        "jepa-segments-e35a0d966b26-211-every-member-recipe-container"
    ),
}


def _image(arm: Arm) -> MethodDeclaration:
    return image_declaration(arm.native_code, arm.donors)


def _sharing() -> dict[str, list[Arm]]:
    """The arms of every native code that more than one arm shares."""
    by_code: dict[str, list[Arm]] = defaultdict(list)
    for arm in ARMS:
        by_code[arm.native_code].append(arm)
    return {code: arms for code, arms in by_code.items() if len(arms) > 1}


def test_the_ladder_has_its_twenty_one_arms_and_two_native_codes_shared() -> None:
    """Rungs 0 to 2b's nineteen arms and rung 12b's two segment encoders."""
    assert len(ARMS) == 21 and set(EXPECTED) == {a.key for a in ARMS}
    assert len({a.key for a in ARMS}) == 21
    assert {code: len(arms) for code, arms in _sharing().items()} == {
        "homology-top-hit": 2,
        "homology-bits-identity": 10,
    }


@pytest.mark.parametrize("arm", ARMS, ids=lambda a: a.key)
def test_every_arm_finds_its_one_image_run_method(arm: Arm) -> None:
    declared = _image(arm)
    assert declared.code == EXPECTED[arm.key]
    assert declared.reproduces == arm.native_code


def test_arms_sharing_a_native_code_find_distinct_codes_that_name_their_donors() -> None:
    for native_code, arms in _sharing().items():
        found = [_image(arm) for arm in arms]
        assert len({d.code for d in found}) == len(arms), native_code
        rule = native_code.removeprefix("homology-")
        for arm, declared in zip(arms, found, strict=True):
            assert declared.donors == arm.donors
            assert declared.code.startswith(f"{rule}-211-") and declared.code.endswith("-container")


def test_no_image_code_carries_an_evaluations_name() -> None:
    """Every image-run code says what its method is: a donor-named code by its rule, its cut,
    its donors and its evidence, any other by its native code, which says what it is too;
    none by an evaluation's name."""
    for code, declared in DECLARED.items():
        assert not any(word in code for word in ("lafa", "cafa", "benchmark", "campaign"))
        if declared.donors is not None:
            assert f"-{declared.donors.cut_release}-" in code


def test_a_code_not_named_by_its_donors_is_its_native_code_through_the_image() -> None:
    """Every native code says what its method is, so no image-run code needs a content name
    of its own: one not named by its donors is the native code it reproduces plus
    ``-container``, but a count map's, which keeps its units, its lexicon and its frame and
    leaves its exclusion and depth to its declaration and its bundle's reading (the native
    code with ``-container`` would not fit a compartment's key), and a regime calibration's
    source's, the fit's code plus the source's name, since the fit's sources share its code."""
    plain = {code: d for code, d in DECLARED.items() if d.donors is None}
    maps = {code: d.reproduces for code, d in plain.items() if code.startswith("count-map-")}
    sources = {code: d for code, d in plain.items() if d.source_label is not None}
    others = {code: d for code, d in plain.items() if code not in maps and code not in sources}
    assert others and all(code == f"{d.reproduces}-container" for code, d in others.items())
    assert sources and all(
        d.reproduces.startswith("regime-calibration-")
        and code.startswith(f"{d.reproduces}-")
        and code.endswith("-container")
        and code != f"{d.reproduces}-container"
        for code, d in sources.items()
    )
    assert maps == {
        "count-map-themes-lexico-93k-own-graph-container": (
            "count-map-themes-lexico-93k-own-graph-accession-grid"
        ),
        "count-map-families-permissive-lexico-93k-own-graph-container": (
            "count-map-families-permissive-lexico-93k-own-graph-accession-grid"
        ),
        "count-map-themes-lexico-final-own-graph-container": (
            "count-map-themes-lexico-final-own-graph-accession-grid"
        ),
        "count-map-families-permissive-lexico-final-own-graph-container": (
            "count-map-families-permissive-lexico-final-own-graph-accession-grid"
        ),
    }


def test_the_same_donors_at_another_cut_find_no_code() -> None:
    arm = next(a for a in ARMS if a.key == "top hit, experimental donors")
    assert arm.donors is not None
    elsewhere = DeclaredDonors(227, arm.donors.any_of, arm.donors.all_of, arm.donors.channels)
    with pytest.raises(BundleRefused, match="none of them names the donors"):
        image_declaration(arm.native_code, elsewhere)


def test_every_code_that_names_donors_is_an_arms_and_no_plain_code_is_left() -> None:
    reached = {_image(arm).code for arm in ARMS}
    named = {code for code, d in DECLARED.items() if d.donors is not None}
    assert named <= reached
    for native_code in _sharing():
        assert f"{native_code}-container" not in DECLARED


def _spec(code: str, runtime: str, pin_sha256: str) -> MethodSpec:
    """A method at cut 211, as build_method_bundle or the native operation writes one."""
    return MethodSpec(
        family=Family.EXPLAINABLE_UNITS,
        code=code,
        instance=InstanceCut(211, SNAPSHOT),
        recipe={"rule": "the native recipe"},
        pins=(Pin("bundle" if runtime == "container" else "photo", pin_sha256, ()),),
        runtime=runtime,  # type: ignore[arg-type]
        explains=False,
    )


def test_adr_d58_holds_at_cut_211_once_the_donors_are_in_the_code() -> None:
    """One code at one cut is one method: the image-run methods of the ladder's arms have 21
    distinct short names that fit, where the native methods of the shared codes have one."""
    image = [_spec(_image(a).code, "container", f"{i:064x}") for i, a in enumerate(ARMS)]
    short = [method_short_name(spec) for spec in image]
    assert len(set(short)) == len(ARMS)
    assert all(len(name) <= SHORT_NAME_MAX for name in short)
    for native_code, arms in _sharing().items():
        native = {method_short_name(_spec(native_code, "native", "a" * 64)) for _ in arms}
        assert native == {f"{native_code}-211"}, "the native arms share one method"
