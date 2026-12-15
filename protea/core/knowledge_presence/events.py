"""Events between two snapshots, on the cut axis (section 5.4).

A transition is read for a protein observed at both ends in each evidence group; a pair
unobserved at one end is censored, neither gained nor lost (:mod:`.observation`).

**Gains** (absent at t0, present in the later TARGET state, :func:`.states.target_state`),
each with one origin, the first that matches:

``merged_in``
    the term was held at t0, in the same group, by an accession that is a secondary of
    this one at t1: the counterpart of a ``protein_merged`` loss, never a new assertion;
``new_assertion``
    a key new at t1 supports it;
``group_upgrade``
    it was held at t0 in a weaker evidence group (the photo's channel order);
``negation_lifted``
    a ``NOT`` key had taken it out at t0;
``group_downgrade``
    it was held at t0 only in a stronger group: an entry that left Swiss-Prot moves its
    field translations from the reviewed field group to the signature group;
``unexplained``
    none of these; no gain should reach it, and a count here is a failure to review.

The window frame adds ``graph_only`` (:mod:`.window`). Each gain is a ``first_appearance``
(never held at any earlier observed snapshot) or a ``reassertion``, with the number of
earlier snapshots that observed the pair (its censoring depth). The action of a
``new_assertion`` (evidence group, code, assigner, electronic kind of its new key) is a
later fact: every event carries ``known_at``, the later snapshot (invariant 15).
Within one view, the history a gain's kind and depth read is folded once per snapshot
(:meth:`SliceView.history_before`), so a run of atomic steps computes each snapshot's
states once.

**Losses** (present at t0, absent at t1, untouched states at both ends), each with one
cause, the first that matches (invariant 13):

``protein_left``
    in Swiss-Prot at t0, absent from the paired Swiss-Prot release at t1 and no secondary
    accession there (decision 26: only a Swiss-Prot entry can be seen to leave);
``protein_merged``
    a secondary accession at t1;
``sequence_changed``
    the sequence md5 differs, known at both ends;
``negation``
    a ``NOT`` key at t1 on the term or an ancestor;
``group_change``
    every key that supported the term at t0 is still present at t1 and another evidence
    group of the protein holds the term at t1: the statement moved group, as a field
    translation does when its entry enters Swiss-Prot (the loss-side counterpart of
    ``group_upgrade`` and ``group_downgrade``);
``retraction``
    the rest. ``negation`` also takes a term that lost its support only because a
    denial took the terms under it out. A protein outside Swiss-Prot that stops being a member leaves the photo
    with all its rows, so a deleted entry and a retracted statement cannot be told apart:
    such a loss is a retraction flagged ``left_membership`` (invariant 27).

Also: ``flicker`` (held at both ends, absent at an observed snapshot between), ``recoded``
(held at both ends and named by keys of its own at both ends, with another set of
(code, assigner) pairs: a signal, never a target),
``evidence_upgrade`` and ``evidence_downgrade`` (held at both ends while the statement's
highest tier changes; tiers: truth, curated, phylogenetic, electronic, no data) and
``censored``. Every event of a step carries the knowledge category at t0 of its protein
and aspect, read on the truth group, both binding flags, its horizon in days, steps and
band (:data:`HORIZON_BANDS`), and ``merges_known_t1``: whether the later snapshot's
secondary accessions were read (decision 5 (b)). Where they were not, a merged entry
reads as ``protein_left`` or ``retraction`` and its primary's inherited terms as
``new_assertion``; the flag keeps those steps apart in every count.

Standard library only.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Final

from protea.core.cut_photo.channels import CHANNELS
from protea.core.knowledge_presence.keys import GROUP_RANK, evidence_group
from protea.core.knowledge_presence.naming import Namer
from protea.core.knowledge_presence.observation import (
    TRUTH_ONLY,
    code_observed,
    group_observed,
    is_member,
)
from protea.core.knowledge_presence.states import (
    EMPTY,
    Graph,
    GroupState,
    binding_only,
    by_aspect,
    group_state,
    target_state,
)
from protea.core.knowledge_presence.store import Key, Run, Slice, Store, present

GAIN_ORIGINS: Final[tuple[str, ...]] = (
    "merged_in",
    "new_assertion",
    "group_upgrade",
    "negation_lifted",
    "group_downgrade",
    "unexplained",
)
LOSS_CAUSES: Final[tuple[str, ...]] = (
    "protein_left",
    "protein_merged",
    "sequence_changed",
    "negation",
    "group_change",
    "retraction",
)
#: Horizon bands, by the most days a band holds, after the spans of section 5.5: a hole
#: (0), a series step (median 28.5 days), a pair of photos (311 to 728 days) and a
#: fitting or confirmation window (1,039 to 1,295 days).
HORIZON_BANDS: Final[tuple[tuple[str, int | None], ...]] = (
    ("hole", 0),
    ("within_half_a_year", 183),
    ("within_two_years", 730),
    ("beyond_two_years", None),
)


def horizon_band(days: int) -> str:
    """The band of :data:`HORIZON_BANDS` a horizon in days falls in."""
    for name, most in HORIZON_BANDS:
        if most is None or days <= most:
            return name
    raise AssertionError("the last band has no bound")


#: The statement-level tiers, highest first: the three electronic groups are one tier.
TIER: Final[dict[str, int]] = {
    "truth": 0,
    "curated": 1,
    "phylogenetic": 2,
    "orthology_electronic": 3,
    "reviewed_field_electronic": 3,
    "signature_electronic": 3,
    "no_data": 4,
}
#: Knowledge categories at t0 of a (protein, aspect), read on the truth group.
CATEGORIES: Final[tuple[str, ...]] = ("no_knowledge", "limited_knowledge", "partial_knowledge")


class SliceView:
    """One slice's states on one axis, each (snapshot, protein, group) computed once."""

    def __init__(
        self, store: Store, piece: Slice, graph: Graph, member_rule: str = TRUTH_ONLY
    ) -> None:
        self.store = store
        self.piece = piece
        self.graph = graph
        self.namer = Namer(graph.ontology)
        self.member_rule = member_rule
        self.binding = graph.binding_terms()
        self._states: dict[int, dict[str, dict[str, GroupState]]] = {}
        self._aspects: dict[tuple[str, int], frozenset[str]] = {}
        #: Per (accession, group): the closed terms at every observed snapshot before
        #: ``_history_upto``, and how many such snapshots observed the pair.
        self._history: dict[tuple[str, str], tuple[set[str], int]] = {}
        self._history_upto = 0

    def run(self, accession: str, ordinal: int) -> Run | None:
        return self.piece.run_at(accession, ordinal)

    def member(self, accession: str, ordinal: int) -> bool:
        run = self.run(accession, ordinal)
        return is_member(run.flags() if run else None, self.member_rule)

    def observed(self, accession: str, group: str, ordinal: int) -> bool:
        return group_observed(group, self.member(accession, ordinal))

    def keys_at(self, accession: str, ordinal: int) -> list[Key]:
        return [key for key in self.piece.keys_of(accession) if present(key, ordinal)]

    def group_of(self, key: Key, ordinal: int) -> str:
        run = self.run(key.accession, ordinal)
        return evidence_group(key.code, key.electronic_kind, bool(run and run.superset))

    def states(self, ordinal: int) -> dict[str, dict[str, GroupState]]:
        """Every protein's states of the slice at ``ordinal``, by group."""
        if ordinal not in self._states:
            self._states[ordinal] = self._compute(ordinal)
        return self._states[ordinal]

    def state(self, accession: str, group: str, ordinal: int) -> GroupState:
        return self.states(ordinal).get(accession, {}).get(group, EMPTY)

    def _compute(self, ordinal: int) -> dict[str, dict[str, GroupState]]:
        found: dict[str, dict[str, GroupState]] = {}
        for accession in self.piece.keys:
            by_group: dict[str, tuple[list[tuple[int, str]], list[str]]] = {}
            for index, key in enumerate(self.piece.keys_of(accession)):
                if not present(key, ordinal):
                    continue
                positives, negations = by_group.setdefault(self.group_of(key, ordinal), ([], []))
                if key.negated:
                    negations.append(key.go_id)
                else:
                    positives.append((index, key.go_id))
            found[accession] = {
                group: group_state(self.graph, self.namer, positives, negations)
                for group, (positives, negations) in by_group.items()
            }
        return found

    def _fold(self, ordinal: int) -> None:
        for accession in self.piece.keys:
            held = self.states(ordinal).get(accession, {})
            for group in CHANNELS:
                if not self.observed(accession, group, ordinal):
                    continue
                union, depth = self._history.get((accession, group), (set(), 0))
                union |= held.get(group, EMPTY).closed
                self._history[(accession, group)] = (union, depth + 1)

    def history_before(self, accession: str, group: str, ordinal: int) -> tuple[set[str], int]:
        """The terms the pair held at any observed snapshot before ``ordinal``, and how
        many snapshots before ``ordinal`` observed it.

        Folded once per snapshot while the reads move forward; a read behind the fold is
        computed directly.
        """
        if ordinal < self._history_upto:
            union: set[str] = set()
            depth = 0
            for earlier in range(ordinal):
                if self.observed(accession, group, earlier):
                    depth += 1
                    union |= self.state(accession, group, earlier).closed
            return union, depth
        self._fold_until(ordinal)
        return self._history.get((accession, group), (set(), 0))

    def _fold_until(self, ordinal: int) -> None:
        while self._history_upto < ordinal:
            self._fold(self._history_upto)
            self._history_upto += 1

    def forget_before(self, ordinal: int) -> None:
        """Fold the history up to ``ordinal`` and drop the states of every earlier snapshot."""
        self._fold_until(ordinal)
        for earlier in [o for o in self._states if o < ordinal]:
            del self._states[earlier]
        for key in [k for k in self._aspects if k[1] < ordinal]:
            del self._aspects[key]

    def groups(self, accession: str, ordinals: Iterable[int]) -> list[str]:
        """The groups the protein holds a state in at any of ``ordinals``, in channel order."""
        held = {group for ordinal in ordinals for group in self.states(ordinal).get(accession, {})}
        return [group for group in CHANNELS if group in held]

    def truth_aspects(self, accession: str, ordinal: int) -> frozenset[str]:
        """The aspects the protein's truth group holds a term in at ``ordinal``."""
        found = self._aspects.get((accession, ordinal))
        if found is None:
            closed = self.state(accession, "truth", ordinal).closed
            found = frozenset(
                aspect for aspect, terms in by_aspect(closed, self.namer).items() if terms
            )
            self._aspects[(accession, ordinal)] = found
        return found


@dataclass
class Transition:
    """The events of one pair of snapshots for one slice, and what was counted beside them."""

    earlier: int
    later: int
    horizon_days: int
    horizon_steps: int
    events: list[dict[str, Any]] = field(default_factory=list)
    blocks_at_t0: Counter[tuple[str, str]] = field(default_factory=Counter)
    blocks_gone: Counter[tuple[str, str]] = field(default_factory=Counter)


def category(view: SliceView, accession: str, aspect: str, ordinal: int) -> str:
    """The knowledge category at ``ordinal`` of a (protein, aspect), read on the truth group."""
    held = view.truth_aspects(accession, ordinal)
    if not held:
        return CATEGORIES[0]
    return CATEGORIES[2] if aspect in held else CATEGORIES[1]


#: Every field an event carries, so every event of every kind has the same columns.
EVENT_FIELDS: Final[tuple[str, ...]] = (
    "accession",
    "earlier",
    "later",
    "horizon_days",
    "horizon_steps",
    "horizon_band",
    "known_at",
    "merges_known_t1",
    "group",
    "aspect",
    "term",
    "event",
    "origin",
    "cause",
    "kind",
    "history_depth",
    "left_membership",
    "action_group",
    "action_code",
    "action_assigner",
    "action_electronic_kind",
    "tier_from",
    "tier_to",
    "category_t0",
    "binding_only_function_t0",
    "binding_only_function_t1",
    "at_risk",
    "swissprot_same_sequence",
)


@dataclass(frozen=True)
class Ends:
    """What one protein is at the two ends of a pair."""

    accession: str
    earlier: int
    later: int
    member_t0: bool
    member_t1: bool
    in_swissprot_t0: bool
    left_swissprot: bool
    secondary_at_t1: bool
    sequence_changed: bool
    swissprot_same_sequence: bool
    merged_into_it: tuple[str, ...]
    merges_known_t1: bool = True


def ends(view: SliceView, accession: str, pair: tuple[int, int], merged: Sequence[str]) -> Ends:
    """The protein's membership, Swiss-Prot status, sequence and merges at both ends."""
    earlier, later = pair
    run0, run1 = view.run(accession, earlier), view.run(accession, later)
    in0 = bool(run0 and run0.in_swissprot)
    in1 = bool(run1 and run1.in_swissprot)
    secondary = bool(run1 and run1.secondary_of)
    md5 = (run0.sequence_md5 if run0 else None, run1.sequence_md5 if run1 else None)
    return Ends(
        accession=accession,
        earlier=earlier,
        later=later,
        member_t0=view.member(accession, earlier),
        member_t1=view.member(accession, later),
        in_swissprot_t0=in0,
        left_swissprot=in0 and not in1 and not secondary,
        secondary_at_t1=secondary,
        sequence_changed=None not in md5 and md5[0] != md5[1],
        swissprot_same_sequence=in0 and in1 and None not in md5 and md5[0] == md5[1],
        merged_into_it=tuple(merged),
        merges_known_t1=view.store.snapshots[later].merges_known,
    )


def _action_order(view: SliceView, key: Key, ordinal: int) -> tuple[int, str, str, int]:
    return (GROUP_RANK[view.group_of(key, ordinal)], key.code, key.assigner, key.electronic_kind)


def gain_origin(view: SliceView, at: Ends, group: str, term: str) -> tuple[str, Key | None]:
    """A gain's origin, the first that matches (the module docstring), and its new key."""
    for secondary in at.merged_into_it:
        if term in view.state(secondary, group, at.earlier).closed:
            return "merged_in", None
    keys = view.piece.keys_of(at.accession)
    later = view.state(at.accession, group, at.later)
    new = [keys[i] for i in sorted(later.support.get(term, ())) if not present(keys[i], at.earlier)]
    if new:
        return "new_assertion", min(new, key=lambda key: _action_order(view, key, at.later))
    held = [
        other
        for other in CHANNELS
        if other != group and term in view.state(at.accession, other, at.earlier).closed
    ]
    if any(GROUP_RANK[other] > GROUP_RANK[group] for other in held):
        return "group_upgrade", None
    if term in view.state(at.accession, group, at.earlier).unnegated:
        return "negation_lifted", None
    if held:
        return "group_downgrade", None
    return "unexplained", None


def gain_kind(view: SliceView, at: Ends, group: str, term: str) -> tuple[str, int]:
    """``first_appearance`` or ``reassertion``, and how many snapshots up to t0 observed the pair."""
    union, depth = view.history_before(at.accession, group, at.earlier)
    if view.observed(at.accession, group, at.earlier):
        depth += 1
    return ("reassertion" if term in union else "first_appearance"), depth


def moved_group(view: SliceView, at: Ends, group: str, term: str) -> bool:
    """Whether a term lost in ``group`` only moved: every key that supported it at t0 is
    present at t1, and another group of the protein holds it at t1."""
    keys = view.piece.keys_of(at.accession)
    supporting = view.state(at.accession, group, at.earlier).support.get(term, frozenset())
    if not supporting or not all(present(keys[i], at.later) for i in supporting):
        return False
    return any(
        other != group and term in view.state(at.accession, other, at.later).closed
        for other in CHANNELS
    )


def loss_cause(view: SliceView, at: Ends, group: str, term: str) -> str:
    """A loss's cause, the first that matches (invariant 13)."""
    later = view.state(at.accession, group, at.later)
    if at.left_swissprot:
        return "protein_left"
    if at.secondary_at_t1:
        return "protein_merged"
    if at.sequence_changed:
        return "sequence_changed"
    if term in later.denied or term in later.unnegated:
        return "negation"
    if moved_group(view, at, group, term):
        return "group_change"
    return "retraction"


def recoded(view: SliceView, at: Ends, group: str, term: str) -> bool:
    """Whether a term named by keys of its own at both ends changed its (code, assigner) set.

    Only the keys that name the term count: a new key on a child would otherwise recode
    every ancestor of it.
    """
    keys = view.piece.keys_of(at.accession)
    sets = [
        {
            (keys[i].code, keys[i].assigner)
            for i in view.state(at.accession, group, o).direct.get(term, ())
        }
        for o in (at.earlier, at.later)
    ]
    return bool(sets[0]) and bool(sets[1]) and sets[0] != sets[1]


def _flickered(view: SliceView, at: Ends, group: str, term: str) -> bool:
    return any(
        view.observed(at.accession, group, ordinal)
        and term not in view.state(at.accession, group, ordinal).closed
        for ordinal in range(at.earlier + 1, at.later)
    )


class _Emitter:
    """Builds the events of one protein and group with the fields they share."""

    def __init__(self, view: SliceView, result: Transition, at: Ends, group: str) -> None:
        self.view, self.result, self.at, self.group = view, result, at, group
        snapshots = view.store.snapshots
        before = view.state(at.accession, group, at.earlier).closed
        after = view.state(at.accession, group, at.later).closed
        self.shared = {
            **dict.fromkeys(EVENT_FIELDS),
            "accession": at.accession,
            "earlier": snapshots[at.earlier].release,
            "later": snapshots[at.later].release,
            "horizon_days": result.horizon_days,
            "horizon_steps": result.horizon_steps,
            "horizon_band": horizon_band(result.horizon_days),
            "known_at": snapshots[at.later].release,
            "merges_known_t1": at.merges_known_t1,
            "group": group,
            "binding_only_function_t0": binding_only(before, view.namer, view.binding),
            "binding_only_function_t1": binding_only(after, view.namer, view.binding),
            "at_risk": at.member_t0,
            "swissprot_same_sequence": at.swissprot_same_sequence,
        }

    def emit(self, term: str, event: str, **fields: Any) -> None:
        aspect = self.view.namer.aspect(term)
        self.result.events.append(
            {
                **self.shared,
                "aspect": aspect,
                "term": term,
                "event": event,
                "category_t0": category(self.view, self.at.accession, aspect, self.at.earlier),
                **fields,
            }
        )


def _gains(emitter: _Emitter, gained: Iterable[str]) -> None:
    view, at, group = emitter.view, emitter.at, emitter.group
    for term in sorted(gained):
        origin, key = gain_origin(view, at, group, term)
        kind, depth = gain_kind(view, at, group, term)
        action = {}
        if key is not None:
            action = {
                "action_group": view.group_of(key, at.later),
                "action_code": key.code,
                "action_assigner": key.assigner,
                "action_electronic_kind": key.electronic_kind,
            }
        emitter.emit(term, "gain", origin=origin, kind=kind, history_depth=depth, **action)


def group_events(view: SliceView, at: Ends, group: str, result: Transition) -> None:
    """Every event of one protein in one evidence group."""
    before = view.state(at.accession, group, at.earlier)
    after = view.state(at.accession, group, at.later)
    emitter = _Emitter(view, result, at, group)
    if not (
        view.observed(at.accession, group, at.earlier)
        and view.observed(at.accession, group, at.later)
    ):
        for term in sorted(before.closed | after.closed):
            emitter.emit(term, "censored")
        return
    _gains(emitter, target_state(after.closed, view.namer, view.binding) - before.closed)
    for term in sorted(before.closed - after.closed):
        cause = loss_cause(view, at, group, term)
        left = cause == "retraction" and not at.in_swissprot_t0 and not at.member_t1
        emitter.emit(term, "loss", cause=cause, left_membership=left)
    for term in sorted(before.closed & after.closed):
        if _flickered(view, at, group, term):
            emitter.emit(term, "flicker")
        if recoded(view, at, group, term):
            emitter.emit(term, "recoded")


def _tier(view: SliceView, accession: str, term: str, ordinal: int) -> int | None:
    tiers = [
        TIER[group] for group in CHANNELS if term in view.state(accession, group, ordinal).closed
    ]
    return min(tiers) if tiers else None


def tier_events(view: SliceView, at: Ends, result: Transition) -> None:
    """Upgrades and downgrades of a statement held at both ends by a member at both ends."""
    if not (at.member_t0 and at.member_t1):
        return
    terms: set[str] = set()
    for group in CHANNELS:
        terms |= view.state(at.accession, group, at.earlier).closed
    for term in sorted(terms):
        was, now = (
            _tier(view, at.accession, term, at.earlier),
            _tier(view, at.accession, term, at.later),
        )
        if was is None or now is None or was == now:
            continue
        best = min(
            (g for g in CHANNELS if term in view.state(at.accession, g, at.later).closed),
            key=GROUP_RANK.__getitem__,
        )
        emitter = _Emitter(view, result, at, best)
        emitter.emit(
            term,
            "evidence_upgrade" if now < was else "evidence_downgrade",
            tier_from=was,
            tier_to=now,
        )


def count_blocks(view: SliceView, at: Ends, result: Transition) -> None:
    """Keys at t0 per (assigner, code) block, and those gone at t1, where t1 observes them."""
    for key in view.keys_at(at.accession, at.earlier):
        if not code_observed(key.code, at.member_t1):
            continue
        block = (key.assigner, key.code)
        result.blocks_at_t0[block] += 1
        if not present(key, at.later):
            result.blocks_gone[block] += 1


def transition(
    view: SliceView,
    accessions: Sequence[str],
    pair: tuple[int, int],
    merged: Mapping[str, Sequence[str]],
) -> Transition:
    """The events of ``accessions`` between the snapshots of ordinals ``pair`` (t0 < t1).

    ``merged`` maps an accession to its secondary accessions at t1, whose keys and runs
    the view's slice must hold too.
    """
    earlier, later = pair
    if not earlier < later:
        raise ValueError(f"a transition needs t0 before t1, got ordinals {earlier} and {later}")
    snapshots = view.store.snapshots
    result = Transition(
        earlier=snapshots[earlier].release,
        later=snapshots[later].release,
        horizon_days=(snapshots[later].goa_date - snapshots[earlier].goa_date).days,
        horizon_steps=later - earlier,
    )
    for accession in sorted(accessions):
        at = ends(view, accession, pair, merged.get(accession, ()))
        for group in view.groups(accession, (earlier, later)):
            group_events(view, at, group, result)
        tier_events(view, at, result)
        count_blocks(view, at, result)
    return result


__all__ = [
    "CATEGORIES",
    "EVENT_FIELDS",
    "GAIN_ORIGINS",
    "HORIZON_BANDS",
    "LOSS_CAUSES",
    "TIER",
    "Ends",
    "SliceView",
    "Transition",
    "category",
    "ends",
    "gain_kind",
    "gain_origin",
    "group_events",
    "horizon_band",
    "loss_cause",
    "moved_group",
    "recoded",
    "tier_events",
    "transition",
]
