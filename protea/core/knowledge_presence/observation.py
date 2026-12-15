"""The observation mask, per code (section 4.2).

A photo admits as members every accession of its GAF that holds a truth or a curated
inference row (a ``NOT`` row admits too) and, in a full photo, the UniRef50 neighbours.
Hence what absence means:

- the 13 truth codes and the 9 curated-inference codes (:data:`ALWAYS_OBSERVED_CODES`)
  are observed for EVERY accession at every snapshot: an accession holding such a row is a
  member, so a non-member holds none;
- ``IBA``, ``IBD``, ``IEA`` and ``ND`` (:data:`MEMBER_OBSERVED_CODES`) are observed for the
  members of the snapshot only. An accession that is not a member is censored there,
  neither gained nor lost (invariant 8).

**One member rule.** Full photos add UniRef50 neighbours as members and truth-only photos
do not, so history and transitions read the truth-only rule (:data:`TRUTH_ONLY`: in
Swiss-Prot, or holding a truth or curated row) at every snapshot, and full and
truth-only snapshots observe the same population (invariant 25). The photo's own rule
(:data:`PHOTO`, every member) is available by name.

**A group's mask.** A (protein, evidence group) pair is observed at a snapshot when every
code of the group is: the truth and curated groups always, every other group for members
only (the phylogenetic group holds ``IBA`` and ``IBD`` beside ``IKR`` and ``IRD``).

Standard library only.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Final

from protea.core.cut_photo.formats import (
    AUTOMATIC_CODE,
    CURATED_INFERENCE_CODES,
    NO_DATA_CODE,
    PROPAGATED_CODES,
    TRUTH_CODES,
)

#: Codes observed for every accession at every snapshot.
ALWAYS_OBSERVED_CODES: Final[frozenset[str]] = TRUTH_CODES | CURATED_INFERENCE_CODES
#: Codes observed only for the snapshot's members.
MEMBER_OBSERVED_CODES: Final[frozenset[str]] = PROPAGATED_CODES | {AUTOMATIC_CODE, NO_DATA_CODE}
#: The groups every accession is observed in at every snapshot.
ALWAYS_OBSERVED_GROUPS: Final[frozenset[str]] = frozenset({"truth", "curated"})

#: The member rules: the truth-only rule history and transitions read, and the photo's own.
TRUTH_ONLY: Final[str] = "truth_only"
PHOTO: Final[str] = "photo"
MEMBER_RULES: Final[dict[str, tuple[str, ...]]] = {
    TRUTH_ONLY: ("superset", "truth", "curated"),
    PHOTO: ("superset", "truth", "curated", "neighbour"),
}


def is_member(flags: Mapping[str, Any] | None, rule: str = TRUTH_ONLY) -> bool:
    """Whether a member run's flags make the accession a member under ``rule``.

    ``flags`` None (no run covers the snapshot) is not a member.
    """
    if rule not in MEMBER_RULES:
        raise ValueError(f"member rule {rule!r} is not one of {sorted(MEMBER_RULES)}")
    return flags is not None and any(bool(flags[flag]) for flag in MEMBER_RULES[rule])


def code_observed(code: str, member: bool) -> bool:
    """Whether a row of ``code`` would be seen for an accession that is (or not) a member."""
    if code in ALWAYS_OBSERVED_CODES:
        return True
    if code in MEMBER_OBSERVED_CODES:
        return member
    raise ValueError(f"evidence code {code!r} is in no observation class")


def group_observed(group: str, member: bool) -> bool:
    """Whether a (protein, evidence group) pair is observed: every code of the group is."""
    return group in ALWAYS_OBSERVED_GROUPS or member


__all__ = [
    "ALWAYS_OBSERVED_CODES",
    "ALWAYS_OBSERVED_GROUPS",
    "MEMBER_OBSERVED_CODES",
    "MEMBER_RULES",
    "PHOTO",
    "TRUTH_ONLY",
    "code_observed",
    "group_observed",
    "is_member",
]
