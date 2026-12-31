"""The attribution rule per transition: one primary class, flags, every matching rule.

The ontology and annotation history addendum, 6.2, and 3.3 for the electronic and
phylogenetic rules; decision B10 (a): deterministic, nothing fitted. Every event of a step
(gain, loss, upgrade or downgrade, flicker, recoded, censored) gets:

- one **primary class**, that of the first rule in :data:`RULES` that matches;
- the **bitmask of every rule that matches** (bit ``order - 1``), so the effect of the
  order is measured and reported, never assumed (invariant 45);
- any number of **flags** (:data:`FLAGS`), which never change the class.

Rules 4 and 5 hold only at a declared scope step or format seam itself (``scope_step``,
``format_seam``): a coarser step of a store that contains one carries the flag
``seam_inside_step`` and its events are left to the later rules.

A rule reads only what :class:`EventInputs` holds, and the assembler
(:mod:`.inputs`) fills it from the stores at or before the step's later snapshot alone
(invariant 46). The last rule always matches: an event no other rule explains is
``unattributed``, a failure of the rules counted and reviewed before any reading, never
hidden as world knowledge (the critique, issue 3). A needed input missing is
``unresolved`` (rule 14), also counted and listed.

**The evidence group stays a signal.** Rules 8 to 13 read the group to choose the
mechanism; no class or flag removes an event from the store, the population or the scored
truth.

**A withdrawn inference is a world event, not an instrument one.** Rule 12 gives a curated
gain ``world:new_assertion`` and its retraction ``world:withdrawn_inference``: a curator
takes back a statement about this protein, and measured on the built store the statement
does not survive it (no channel holds the term afterwards in 92.2 % of cases, and the term
was never in the truth set at either end in 86.8 %). It is named in the world family for
that reason, which leaves the instrument share untouched; the finer split by whether
measurement ever corroborated the statement needs an input the rules do not hold.

**A tier move is a different grain, not an unexplained event.** ``evidence_upgrade`` and
``evidence_downgrade`` are emitted once per (protein, term) with the statement's best
channel attached, not once per channel that observed a change, which is why the joint table
gives every one of them exactly one channel where a gain draws up to six. The move itself
is always caused by a gain or a loss of the same (protein, term) at the same step, on the
very channel whose tier moved: measured over the six densest and the six sparsest steps of
the built store, 99.97 % of tier moves have one and 99.95 % have one that the rules
explain. Rule 1 therefore gives them ``statement:tier_move``, a class that names the grain
rather than a cause, because the cause is on another row and this row is not a verdict.

**An absence of data is a statement, and its channel had no rule.** Every other channel has
a rule of its own; ``no_data`` was the one that never did, which is why 100 % of its gains
and losses fell to rule 15 and made up 90.3 % of what the failure review list held on the
reading population after ADR-D77 and ADR-D78. The values were already there: ``origin`` is
``new_assertion`` on 100 % of those gains and ``cause`` is ``retraction`` on 100 % of those
losses, and only the channel gate of rule 13 kept the rule from reaching them. Rule 13 now
reads both channels that speak about measurement, the one that records one and the one that
records that there is none, and gives ``world:no_data_declared`` and
``world:no_data_withdrawn``. The family is ``world`` and not ``statement`` because these
rows are per channel like any gain or loss: ``statement`` is for a row at a different grain,
which is the distinction ADR-D78 exists to hold.

Standard library only.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Final, NamedTuple

#: The primary classes, in the order of the rules that give them.
PRIMARY_CLASSES: Final[tuple[str, ...]] = (
    "censored",
    "statement:tier_move",
    "instrument:ontology",
    "instrument:identity",
    "instrument:scope",
    "instrument:format",
    "instrument:recoding",
    "instrument:ontology_rule",
    "instrument:mapping",
    "world:propagated",
    "instrument:ontology_inference",
    "instrument:signature_release",
    "world:sequence_change",
    "world:entry_curation",
    "instrument:orthology_pipeline",
    "instrument:phylogenetic_release",
    "world:withdrawn_inference",
    "world:new_assertion",
    "world:negation",
    "world:retraction",
    "world:no_data_declared",
    "world:no_data_withdrawn",
    "unresolved",
    "unattributed",
)
#: The families of :data:`PRIMARY_CLASSES`, in bit order (bit ``i`` of a families mask is
#: ``FAMILIES[i]``). Derived from the classes themselves, so a class added to the tuple
#: above cannot leave a family unnamed: the part before the colon is the family, and a
#: class with no colon is its own.
FAMILIES: Final[tuple[str, ...]] = tuple(sorted({name.split(":")[0] for name in PRIMARY_CLASSES}))


#: The flags, in bit order (bit ``i`` of a flags mask is ``FLAGS[i]``).
FLAGS: Final[tuple[str, ...]] = (
    "campaign_block",
    "bulk_retraction",
    "new_code",
    "archive_gap",
    "unpublished_at_step",
    "mixed_support",
    "sequence_unknown",
    "lineage_unknown",
    "merges_unknown",
    "members_unresolved",
    "ontology_lag",
    "same_day_pairing",
    "ontology_history_unread",
    "seam_inside_step",
)
#: The events a step holds (the knowledge-state design, 5.4), and a relation-class change
#: a reader of the side tables may add (invariant 40: never a gain or a loss of the key).
EVENTS: Final[tuple[str, ...]] = (
    "gain",
    "loss",
    "flicker",
    "recoded",
    "evidence_upgrade",
    "evidence_downgrade",
    "censored",
    "relation_class_changed",
)
ELECTRONIC_GROUPS: Final[frozenset[str]] = frozenset(
    {"orthology_electronic", "reviewed_field_electronic", "signature_electronic"}
)
IDENTITY_CAUSES: Final[frozenset[str]] = frozenset(
    {"protein_merged", "protein_left", "group_change"}
)
IDENTITY_ORIGINS: Final[frozenset[str]] = frozenset({"merged_in", "group_downgrade"})
#: How a supporting (key, with/from item) pair's applied fact moved over the step.
APPLIED_STATES: Final[tuple[str, ...]] = ("changed", "stable", "unknown")
#: A protein's sequence over the step, by its md5 at both ends.
SEQUENCE_STATES: Final[tuple[str, ...]] = ("same", "changed", "unknown")
_CHANGES: Final[frozenset[str]] = frozenset({"gain", "loss"})
#: The events emitted once per (protein, term) rather than once per channel: the statement
#: is held at both ends and its highest tier moved, which is a summary of the gain or loss
#: that moved it and carries the statement's best channel rather than the one that saw it.
_TIER_MOVES: Final[frozenset[str]] = frozenset({"evidence_upgrade", "evidence_downgrade"})


@dataclass(frozen=True)
class Support:
    """What rules 8 to 12 read of the keys that support an event's term.

    ``applied``: one state per (supporting key, with/from item) of an ``IEA`` or ``IBA``
    key, whether its applied fact (item, GO id) is new at the later end for a gain or gone
    there for a loss (``changed``), held at both ends (``stable``) or not readable
    (``unknown``: a store without side tables, an item-less key). ``inter_ontology``: a
    supporting key's with/from names a GO term (GO_REF:0000108); ``source_term_new``: the
    protein's own key on that term is new at the step. ``sequence``: the protein's md5 at
    both ends. ``member_propagated``: a resolved member of a phylogenetic key first held
    the term experimentally after the previous change of the applied (node, term) fact and
    at or before the later end; ``members_unresolved``: some member ids are not UniProtKB
    accessions the store holds. ``source_gained``: a curated key's with/from accession held
    the term experimentally at or before the later end.
    """

    applied: tuple[str, ...] = ()
    inter_ontology: bool = False
    source_term_new: bool = False
    sequence: str = "unknown"
    member_propagated: bool = False
    members_unresolved: bool = False
    source_gained: bool = False


@dataclass(frozen=True)
class EventInputs:
    """Everything the rules read of one event, all of it known at its later snapshot."""

    event: str
    group: str | None = None
    origin: str | None = None
    cause: str | None = None
    left_membership: bool = False
    merges_known: bool = True
    graph_only_event_ids: tuple[int, ...] = ()
    scope_step: bool = False
    format_seam: bool = False
    ontology_rule_event_ids: tuple[int, ...] = ()
    lineage_unknown: bool = False
    support: Support | None = None
    step_flags: frozenset[str] = field(default_factory=frozenset)
    event_flags: frozenset[str] = field(default_factory=frozenset)


class Match(NamedTuple):
    """A rule's class for an event, and the ontology events it names."""

    primary: str
    event_ids: tuple[int, ...] = ()


Rule = Callable[[EventInputs], Match | None]


def _event_kind(x: EventInputs) -> Match | None:
    """The two event kinds whose row carries no verdict on a cause, by the kind alone.

    ``censored``: the channel was not observed at both ends, so nothing about the term can
    be read from the step. A tier move: the row is one per (protein, term) and not one per
    channel, and what moved the tier is a gain or a loss of the same pair on the channel
    whose tier moved, attributed on its own row. Naming the grain is the whole of the
    class: a tier move inherits whatever that row was given, and the rules cannot read it
    from here, since :class:`EventInputs` holds one event and never its neighbours.
    """
    if x.event == "censored":
        return Match("censored")
    if x.event in _TIER_MOVES:
        return Match("statement:tier_move")
    return None


def _ontology(x: EventInputs) -> Match | None:
    if (x.event == "gain" and x.origin == "graph_only") or (
        x.event == "loss" and x.cause == "ontology"
    ):
        return Match("instrument:ontology", x.graph_only_event_ids)
    return None


def _identity(x: EventInputs) -> Match | None:
    if (x.event == "loss" and x.cause in IDENTITY_CAUSES) or (
        x.event == "gain" and x.origin in IDENTITY_ORIGINS
    ):
        return Match("instrument:identity")
    return None


def _scope(x: EventInputs) -> Match | None:
    # A protein outside Swiss-Prot that stops being a member leaves with all its rows:
    # its membership changed at the step and nothing else of it did. ``scope_step`` holds
    # only at a declared scope step itself; a coarser step that contains one is flagged
    # ``seam_inside_step`` and left to the later rules.
    if x.scope_step and x.event == "loss" and x.left_membership:
        return Match("instrument:scope")
    return None


def _format(x: EventInputs) -> Match | None:
    if x.format_seam and x.event in ("recoded", "relation_class_changed"):
        return Match("instrument:format")
    return None


def _recoding(x: EventInputs) -> Match | None:
    return Match("instrument:recoding") if x.event == "recoded" else None


def _ontology_rule(x: EventInputs) -> Match | None:
    if x.event in _CHANGES and x.ontology_rule_event_ids:
        return Match("instrument:ontology_rule", x.ontology_rule_event_ids)
    return None


def _mapping(x: EventInputs) -> Match | None:
    if x.group in ELECTRONIC_GROUPS and x.event in _CHANGES and x.support is not None:
        if "changed" in x.support.applied:
            return Match("instrument:mapping")
    return None


def _inter_ontology(x: EventInputs) -> Match | None:
    if x.event in _CHANGES and x.support is not None and x.support.inter_ontology:
        if x.support.source_term_new:
            return Match("world:propagated")
        return Match("instrument:ontology_inference")
    return None


_STABLE_BY_GROUP: Final[dict[str, str]] = {
    "reviewed_field_electronic": "world:entry_curation",
    "orthology_electronic": "instrument:orthology_pipeline",
}
_BY_SEQUENCE: Final[dict[str, str]] = {
    "same": "instrument:signature_release",
    "changed": "world:sequence_change",
    "unknown": "unresolved",
}


def _electronic_stable(x: EventInputs) -> Match | None:
    if x.group not in ELECTRONIC_GROUPS or x.event not in _CHANGES or x.support is None:
        return None
    applied = x.support.applied
    if not applied or any(state != "stable" for state in applied):
        return None
    if x.group in _STABLE_BY_GROUP:
        return Match(_STABLE_BY_GROUP[x.group])
    return Match(_BY_SEQUENCE[x.support.sequence])


def _phylogenetic(x: EventInputs) -> Match | None:
    if x.group == "phylogenetic" and x.event in _CHANGES and x.support is not None:
        if x.support.member_propagated:
            return Match("world:propagated")
        return Match("instrument:phylogenetic_release")
    return None


def _curated(x: EventInputs) -> Match | None:
    if x.group != "curated":
        return None
    if x.event == "gain":
        if x.support is not None and x.support.source_gained:
            return Match("world:propagated")
        return Match("world:new_assertion")
    # The symmetric loss. A curated gain is a world event here, so a curated retraction
    # having had no class was an omission in the table rather than a position: it is a
    # statement being taken back, by a curator, on this protein.
    #
    # Two guards, and neither is free. ``merges_known`` is required because rule 14 comes
    # later and a loss whose merges are unknown may be the merge rather than the
    # withdrawal, which stays ``unresolved``. And a coarse step that CONTAINS a declared
    # scope seam is left alone: ``seam_inside_step`` says the step's changes cannot be
    # told apart from the seam's, which is why rules 4 and 5 stand down there, and a
    # withdrawal cannot be claimed where a scope change would look the same.
    if (
        x.event == "loss"
        and x.cause == "retraction"
        and x.merges_known
        and "seam_inside_step" not in x.event_flags
        and "seam_inside_step" not in x.step_flags
    ):
        return Match("world:withdrawn_inference")
    return None


_TRUTH_LOSSES: Final[dict[str, str]] = {
    "negation": "world:negation",
    "retraction": "world:retraction",
    "sequence_changed": "world:sequence_change",
}


def _truth(x: EventInputs) -> Match | None:
    if x.group != "truth":
        return None
    # A gain no origin explains (``unexplained``) is a failure the review lists, never
    # hidden as world knowledge: it falls through to ``unattributed``.
    if x.event == "gain" and x.origin != "unexplained":
        return Match("world:new_assertion")
    if x.event == "loss" and x.cause in _TRUTH_LOSSES:
        return Match(_TRUTH_LOSSES[x.cause])
    return None


def _no_data(x: EventInputs) -> Match | None:
    """The curation record stating that an aspect has no biological data to record.

    ``ND`` is the one evidence code that reports an absence, and it sits on an aspect root
    because GO puts it there, not because this model assumes it: GORULE:0000011 is
    implemented as a hard filter, so the root is where a release carries ND even though
    submitted data still violates the rule. Measured over thirty steps of the built store,
    ten in each of three density bands, every ND event is on a root in each population taken
    on its own, 1,508 of 1,508 on the training population and 1,012 of 1,012 on the reading
    one; the two are not nested and are never summed. A census of the whole series, at the
    key grain rather than the event grain, puts 96,263 of 96,269 ND keys on a root, with no
    exception at all over releases 157 to 211, and ADR-D79 names the six and the release
    after which they stop.

    The root is held by several channels at once, so withdrawing ND usually leaves the
    protein holding that root: in all six band-by-population cells the root stays held by
    another channel after at least 81.6 % of ND losses. Where the root is held by a
    prediction alone at the end that matters, nothing is contradicted, since a prediction is
    not biological data; that is 67.5 % of the reading population's probed events, weighted
    by the three bands' four-cut shares. Those steps are the accession-ordered first 30, 40
    and 60 of the 373 slices, so each band is a prefix and not a sample, and the 1,012 events
    read are about 4 % of the ND pairs those steps hold at cut 211. ND arriving where a
    measurement already holds the root is 1 of the 1,012 ND events on the reading population
    and 5 of the 1,508 on the training one. The rule ADR-D79 reads
    on that pairing, GORULE:0000054, is of status approved with no implementation and no row
    in the current release's rule-violation report: report is what that rule's type field
    says it is, not an activity anything performs, and the rule forbids nothing.

    The class therefore names what the row IS, a curator's statement about data
    availability appearing or disappearing, and claims nothing about the knowledge: in
    18.1 % of these events on the reading population the root's presence does change, and no
    rule can tell which, because :class:`EventInputs` never holds what the other channels of
    the pair hold.
    """
    if x.group != "no_data":
        return None
    if x.event == "gain" and x.origin == "new_assertion":
        return Match("world:no_data_declared")
    if x.event == "loss" and x.cause == "retraction":
        return Match("world:no_data_withdrawn")
    return None


def _measurement_or_its_absence(x: EventInputs) -> Match | None:
    """What the curation record says about measurement: that there is one, or that there
    is none.

    One rule for the two channels that speak about measurement itself, rather than a
    sixteenth rule, so ``otherwise`` keeps the number 15 that every reading of the review
    list so far cites. The two are disjoint by channel and neither can answer for the
    other.
    """
    return _truth(x) or _no_data(x)


def _missing_input(x: EventInputs) -> Match | None:
    if x.event == "loss" and not x.merges_known:
        return Match("unresolved")
    if x.event in _CHANGES and (x.group in ELECTRONIC_GROUPS or x.group == "phylogenetic"):
        support = x.support
        if support is None or not support.applied or set(support.applied) == {"unknown"}:
            return Match("unresolved")
    return None


def _otherwise(_x: EventInputs) -> Match:
    return Match("unattributed")


class RuleRow(NamedTuple):
    """One row of the rule table: its order (its bit is ``order - 1``), name and classes."""

    order: int
    name: str
    classes: tuple[str, ...]
    rule: Rule


#: The rule table of 6.2, in order; the first match gives the primary class.
RULES: Final[tuple[RuleRow, ...]] = (
    RuleRow(1, "event_kind", ("censored", "statement:tier_move"), _event_kind),
    RuleRow(2, "ontology", ("instrument:ontology",), _ontology),
    RuleRow(3, "identity", ("instrument:identity",), _identity),
    RuleRow(4, "scope", ("instrument:scope",), _scope),
    RuleRow(5, "format", ("instrument:format",), _format),
    RuleRow(6, "recoding", ("instrument:recoding",), _recoding),
    RuleRow(7, "ontology_rule", ("instrument:ontology_rule",), _ontology_rule),
    RuleRow(8, "mapping", ("instrument:mapping",), _mapping),
    RuleRow(
        9,
        "inter_ontology",
        ("world:propagated", "instrument:ontology_inference"),
        _inter_ontology,
    ),
    RuleRow(
        10,
        "electronic_stable",
        (
            "instrument:signature_release",
            "world:sequence_change",
            "world:entry_curation",
            "instrument:orthology_pipeline",
            "unresolved",
        ),
        _electronic_stable,
    ),
    RuleRow(
        11,
        "phylogenetic",
        ("world:propagated", "instrument:phylogenetic_release"),
        _phylogenetic,
    ),
    RuleRow(
        12,
        "curated_inference",
        ("world:propagated", "world:new_assertion", "world:withdrawn_inference"),
        _curated,
    ),
    RuleRow(
        13,
        "measurement_or_its_absence",
        (
            "world:new_assertion",
            "world:negation",
            "world:retraction",
            "world:sequence_change",
            "world:no_data_declared",
            "world:no_data_withdrawn",
        ),
        _measurement_or_its_absence,
    ),
    RuleRow(14, "missing_input", ("unresolved",), _missing_input),
    RuleRow(15, "otherwise", ("unattributed",), _otherwise),
)


@dataclass(frozen=True)
class Attribution:
    """One event's attribution: its class, the events it names, its flags and rules."""

    primary: str
    event_ids: tuple[int, ...]
    flags: int
    matching_rules: int
    first_rule: int

    def flag_names(self) -> tuple[str, ...]:
        return tuple(name for bit, name in enumerate(FLAGS) if self.flags >> bit & 1)

    def rule_orders(self) -> tuple[int, ...]:
        return tuple(r.order for r in RULES if self.matching_rules >> (r.order - 1) & 1)


def flags_mask(names: frozenset[str] | set[str]) -> int:
    """The bitmask of flag names; an unknown name is refused."""
    unknown = set(names) - set(FLAGS)
    if unknown:
        raise ValueError(f"unknown flags {sorted(unknown)}")
    return sum(1 << FLAGS.index(name) for name in names)


def event_flags(x: EventInputs) -> frozenset[str]:
    """The flags an event's own inputs raise (the step's and the blocks' are added apart)."""
    found = set(x.step_flags) | set(x.event_flags)
    support = x.support
    if not x.merges_known:
        found.add("merges_unknown")
    if x.lineage_unknown:
        found.add("lineage_unknown")
    if support is not None and x.event in _CHANGES:
        applied = set(support.applied)
        if "changed" in applied and applied - {"changed"}:
            found.add("mixed_support")
        if x.group == "signature_electronic" and support.sequence == "unknown":
            found.add("sequence_unknown")
        if x.group == "phylogenetic" and support.members_unresolved:
            found.add("members_unresolved")
    return frozenset(found)


def attribute(x: EventInputs) -> Attribution:
    """The attribution of one event: every rule tried, the first match its class."""
    if x.event not in EVENTS:
        raise ValueError(f"unknown event {x.event!r}")
    first: tuple[int, Match] | None = None
    matching = 0
    for row in RULES:
        found = row.rule(x)
        if found is None:
            continue
        if found.primary not in row.classes:
            raise AssertionError(f"rule {row.name} gave {found.primary!r}")
        matching |= 1 << (row.order - 1)
        if first is None:
            first = (row.order, found)
    assert first is not None  # the last rule always matches
    order, match = first
    return Attribution(match.primary, match.event_ids, flags_mask(event_flags(x)), matching, order)


__all__ = [
    "APPLIED_STATES",
    "ELECTRONIC_GROUPS",
    "EVENTS",
    "FLAGS",
    "PRIMARY_CLASSES",
    "RULES",
    "SEQUENCE_STATES",
    "Attribution",
    "EventInputs",
    "Match",
    "RuleRow",
    "Support",
    "attribute",
    "event_flags",
    "flags_mask",
]
