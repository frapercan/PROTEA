"""Through the image, the arms that share a native code are named by their donors (ADR-D58).

A native homology transfer keeps its donors in its set's receipt, so the ladder's arms of
the top hit and of S2 that differ only in their donors share one native code, one native
method, at one cut. Through the runtime image each arm's donors are in its bundle, so each
is a method of its own, and a method's short name is its code and its cut, unique among
methods (ADR-D58). The author decided that the donors go in the code: every arm that
shares a native code with another arm takes its name in the ladder, which names its
donors, plus ``-container``.

The arms are the native arms of rungs 0, 1, 2a and 2b that the ladder's toy windows read
(the driver's stage S4, 19 arms): each with its native operation's payload and, for a
homology arm, its donors (the flag rule of its donor set, none for every member, and the
evidence channels its policy admits). The tests hold that:

- every arm finds exactly one image-run method, the one the export would pick;
- arms that share a native code find distinct image-run codes, each naming its donors;
- every image-run method a code names donors for is some arm's, and no plain code is
  left for a native code whose arms differ in their donors;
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
from protea.core.method_runtime.methods import (
    DECLARED,
    DeclaredDonors,
    MethodDeclaration,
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
    donors = DeclaredDonors(frozenset(members[0]), frozenset(members[1]), frozenset(channels))
    return Arm(key, homology.method_code(payload), donors)


S1 = {"rule": "bitscore_vote", "denominator": "any_aspect"}
S2 = {"rule": "bitscore_identity_vote", "identity": "global", "denominator": "any_aspect"}
TOP_HIT = {"rule": "top_hit_identity", "identity": "local"}

#: The ladder's native arms of rungs 0, 1, 2a and 2b (the driver's stage S4).
ARMS: tuple[Arm, ...] = (
    *(
        Arm(key, frequency.method_code(frequency.RunTermFrequencyPayload.model_validate(p)))
        for key, p in (
            (
                "term-frequency-lafa-direct",
                {
                    "evaluation_set_id": WINDOW,
                    "population": "reviewed_experimental",
                    "variant": "lafa_direct",
                },
            ),
            (
                "term-frequency-propagated",
                {
                    "evaluation_set_id": WINDOW,
                    "population": "reviewed_experimental",
                    "variant": "propagated",
                },
            ),
        )
    ),  # fmt: skip
    Arm("own-annotations-literal", own.method_code(True, None)),
    Arm("own-annotations-recipe", own.method_code(True, own.RECIPE_OWN_CHANNELS)),
    _homology("top-hit-identity-lafa-donors", TOP_HIT, REVIEWED_EXPERIMENTAL, TRUTH),
    _homology("top-hit-identity-cafa5-donors", TOP_HIT, LEVEL[1], TRUTH),
    _homology("homology-s1-level-1-truth", S1, LEVEL[1], TRUTH),
    _homology("homology-s2-level-1-truth", S2, LEVEL[1], TRUTH),
    _homology(
        "homology-s2-same-aspect-level-1-truth",
        {**S2, "denominator": "same_aspect"},
        LEVEL[1],
        TRUTH,
    ),
    _homology("homology-s2-top-100-level-1-truth", {**S2, "hit_cap": 100}, LEVEL[1], TRUTH),
    *(_homology(f"homology-s2-level-{n}-recipe-channels", S2, LEVEL[n], RECIPE) for n in (1, 2, 3)),
    _homology("homology-s2-toy-recipe", S2, EVERY_MEMBER, RECIPE),
    *(
        _homology(f"homology-s2-channel-{c.replace('_', '-')}", S2, EVERY_MEMBER, (c,))
        for c in RECIPE
    ),
)

#: What each arm's image-run method is called: the native code plus -container, or, for an
#: arm sharing its native code, its own name (the toy recipe's by its donors, level 4).
EXPECTED: dict[str, str] = {
    "term-frequency-lafa-direct": "term-frequency-lafa-direct-container",
    "term-frequency-propagated": "term-frequency-propagated-reviewed-experimental-container",
    "own-annotations-literal": "own-annotations-nonexp-lafa-container",
    "own-annotations-recipe": "own-annotations-recipe-channels-lafa-container",
    "top-hit-identity-lafa-donors": "top-hit-identity-lafa-donors-container",
    "top-hit-identity-cafa5-donors": "top-hit-identity-cafa5-donors-container",
    "homology-s1-level-1-truth": "homology-bits-container",
    "homology-s2-level-1-truth": "homology-s2-level-1-truth-container",
    "homology-s2-same-aspect-level-1-truth": "homology-bits-identity-same-aspect-container",
    "homology-s2-top-100-level-1-truth": "homology-bits-identity-top-100-container",
    "homology-s2-level-1-recipe-channels": "homology-s2-level-1-recipe-channels-container",
    "homology-s2-level-2-recipe-channels": "homology-s2-level-2-recipe-channels-container",
    "homology-s2-level-3-recipe-channels": "homology-s2-level-3-recipe-channels-container",
    "homology-s2-toy-recipe": "homology-s2-level-4-recipe-channels-container",
    "homology-s2-channel-truth": "homology-s2-channel-truth-container",
    "homology-s2-channel-curated": "homology-s2-channel-curated-container",
    "homology-s2-channel-phylogenetic": "homology-s2-channel-phylogenetic-container",
    "homology-s2-channel-orthology-electronic": (
        "homology-s2-channel-orthology-electronic-container"
    ),
    "homology-s2-channel-reviewed-field-electronic": (
        "homology-s2-channel-reviewed-field-electronic-container"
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


def test_the_ladder_has_its_nineteen_arms_and_two_native_codes_shared() -> None:
    assert len(ARMS) == 19 and set(EXPECTED) == {a.key for a in ARMS}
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
        for arm, declared in zip(arms, found, strict=True):
            assert declared.donors == arm.donors
            assert not declared.code.startswith(f"{native_code}-container")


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
    """One code at one cut is one method: the image-run methods of the ladder's arms have 19
    distinct short names that fit, where the native methods of the shared codes have one."""
    image = [_spec(_image(a).code, "container", f"{i:064x}") for i, a in enumerate(ARMS)]
    short = [method_short_name(spec) for spec in image]
    assert len(set(short)) == len(ARMS)
    assert all(len(name) <= SHORT_NAME_MAX for name in short)
    for native_code, arms in _sharing().items():
        native = {method_short_name(_spec(native_code, "native", "a" * 64)) for _ in arms}
        assert native == {f"{native_code}-211"}, "the native arms share one method"
