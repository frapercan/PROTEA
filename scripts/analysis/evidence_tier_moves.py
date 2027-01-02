"""Whether an evidence tier event is a change that no other event of the step reports.

54.3 % of the failure review list is ``evidence_upgrade`` / ``evidence_downgrade``: a
statement held at both ends whose highest tier moved. No instrument rule reaches them,
because every one of those rules is gated on ``event in _CHANGES`` = {gain, loss}, so they
all fall to rule 15 and are listed as failures.

Before naming anything, the question is whether they ARE a change of their own. A tier move
means some channel's closed set for that term changed, and ``group_events`` emits a gain or
a loss per channel, so the move ought to be reported elsewhere in the same step already.
This measures that directly, with the deployed code: for every tier event, what else the
same (protein, term) emitted in the same transition, and what class each of those got.

The built store cannot answer it: the joint table's committee key holds the event NAME, so
a tier event and a gain of the same (protein, term) are two different rows of it.

**The original run left no log, and its invocation is recorded only in part.** ADR-D78
states the design, the six densest and the six sparsest steps of the axis and six slices,
31,458 tier moves, but not which releases those twelve steps were, so reproducing it exactly
needs the density ranking recomputed first. What exists instead is an independent reading of
2027-01-01 over ten releases of the no_data probe's middle band and the first 40 of 373
slices, kept as ``cargas/observation-probes/evidence-tier-moves-20270101T123425.log``.

It agrees with the record on different proteins, different steps and 72,759 tier events
against the record's 31,458: **rule 1 names every one of them** ``statement:tier_move``, and
**99.90 % sit beside a gain or a loss of the same (protein, term) that is itself explained**
against the record's 99.95 %, while 99.95 % of them were emitted by the very channel whose
tier moved against the record's 99.97 %. The residue is 41 events (0.06 %) beside an
unexplained change and 30 (0.04 %) beside no change at all, against the record's 5 and 10.
The move itself is overwhelmingly one direction, electronic to phylogenetic at 70.82 %, and
its commonest co-located cause is ``instrument:phylogenetic_release`` at 43.09 %.

That agreement is the measurement behind reading a tier move at a grain of its own: the cause
is on another row of the same step, not missing. ``slices`` takes ``pieces[0:slices]`` of the
accession order, so it is a prefix and never a sample.

**Every reading before 2027-01-02 answered for one population and did not say so.** The loop
restricts each step to the accessions that are truth-only members at the earlier end, which
is ``at_risk``, the population a model is trained on, while every event it reads already
carries ``swissprot_same_sequence``, the reading population the measurement contract states
its figures on. It now counts each tier event into the populations it belongs to and reports
a full set of tables for each. The two are never summed and never share a row.

The tier move is much less rare in the reading population than a curated withdrawal is: over
the first three slices of releases 148 and 205 it is 288 of 876, **32.9 %**, against about two
per cent for curated retraction losses on a short prefix. That is what one expects of an
event that happens on curated and reviewed entries, which skew towards Swiss-Prot, and it
means a prefix reading of this probe is less lopsided than a prefix reading of the committee
one. It is still a prefix.

Inside this probe the reading population is a subset of the one at risk, because the loop only
ever looks at truth-only members at the earlier end. **That does not make the two populations
nested**, and nothing here may be read as saying they are.

Usage: evidence_tier_moves.py <presence> <ontology history> <obo> <cut>
       <releases, comma separated> <slices>
"""

from __future__ import annotations

import argparse
import collections
import dataclasses
import time
from pathlib import Path
from typing import Final

from protea.core.knowledge_presence import counts
from protea.core.knowledge_presence.events import TIER, SliceView, transition
from protea.core.knowledge_presence.observation import TRUTH_ONLY
from protea.core.knowledge_presence.store import open_store, read_slice
from protea.core.observation_model.attribute import (
    SLICE_SIZE,
    instance_of,
    make_pass,
)
from protea.core.observation_model.build import checked_axis
from protea.core.observation_model.inputs import event_inputs, slice_sides
from protea.core.observation_model.ontology_steps import OntologySteps
from protea.core.observation_model.relation_events import relation_events, relation_rows
from protea.core.observation_model.rules import attribute

TIER_NAME = {0: "truth", 1: "curated", 2: "phylogenetic", 3: "electronic", 4: "no_data"}
TIER_EVENTS = ("evidence_upgrade", "evidence_downgrade")

AT_RISK: Final[str] = "at_risk"
SAME_SEQUENCE: Final[str] = "swissprot_same_sequence"
POPULATIONS: Final[tuple[str, ...]] = (AT_RISK, SAME_SEQUENCE)


@dataclasses.dataclass
class Tally:
    """One population's six tables, its examples, and the tier events they were built from."""

    moves: collections.Counter[str] = dataclasses.field(default_factory=collections.Counter)
    company: collections.Counter[str] = dataclasses.field(default_factory=collections.Counter)
    explained: collections.Counter[str] = dataclasses.field(default_factory=collections.Counter)
    classes: collections.Counter[str] = dataclasses.field(default_factory=collections.Counter)
    own: collections.Counter[str] = dataclasses.field(default_factory=collections.Counter)
    where: collections.Counter[str] = dataclasses.field(default_factory=collections.Counter)
    lone: list[str] = dataclasses.field(default_factory=list)
    seen: int = 0


def _populations_of(event: dict) -> tuple[str, ...]:
    """The populations one event belongs to, both of them when the protein is in the reading
    set: this probe only ever looks at truth-only members at the earlier end, so here the
    reading population is a subset of the one at risk. That is a property of this probe's
    scope and not of the two populations, which are not nested in general."""
    if event[SAME_SEQUENCE]:
        return POPULATIONS
    return (AT_RISK,)


def _show(title: str, counter: collections.Counter, total: int, width: int = 62) -> None:
    """One table, largest first, each row as a share of its own population's tier events."""
    print(f"\n=== {title} ===")
    for key, n in sorted(counter.items(), key=lambda kv: -kv[1]):
        print(f"  {str(key):{width}s} {n:>9,}  {100 * n / max(total, 1):6.2f}%")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("presence", type=Path, help="the knowledge presence store folder")
    parser.add_argument(
        "ontology", type=Path, help="the ontology history store folder of the same mark"
    )
    parser.add_argument(
        "obo", type=Path, help="the obo file the presence store read for the cut's snapshot"
    )
    parser.add_argument("cut", type=int, help="the release the instance is cut at")
    parser.add_argument("releases", help="the releases to read, comma separated")
    parser.add_argument(
        "slices",
        type=int,
        help="how many slices of the accession order to read, counted from the first",
    )
    args = parser.parse_args()
    releases = [int(a) for a in args.releases.split(",")]
    n_slices = args.slices
    t0 = time.time()
    store = open_store(args.presence)
    axis, _sha = checked_axis(store, args.cut, args.obo)
    run = make_pass(store, axis, instance_of(store, args.cut), OntologySteps(args.ontology))
    candidates = counts.ever_at_risk(store, args.cut)
    order = [snap.release for snap in store.snapshots]
    ordinals = [order.index(r) for r in releases]
    pieces = [candidates[s : s + SLICE_SIZE] for s in range(0, len(candidates), SLICE_SIZE)]
    print(
        f"opened {time.time() - t0:.1f}s; {len(pieces)} slices; releases {releases} "
        f"= indices {ordinals}; probing {n_slices} slices",
        flush=True,
    )

    tallies = {population: Tally() for population in POPULATIONS}
    events_seen = 0
    for which in range(n_slices):
        piece = pieces[which]
        secondaries = sorted(
            {s for o in range(args.cut + 1) for a in piece for s in run.links.get(o, {}).get(a, ())}
        )
        view = SliceView(store, read_slice(store, [*piece, *secondaries]), run.graph, TRUTH_ONLY)
        sides = slice_sides(store, view, run.instance.last, run.reads)
        relations = relation_rows(store, sorted(piece))
        for ordinal in ordinals:
            at_risk = [a for a in piece if view.member(a, ordinal)]
            if not at_risk:
                continue
            later = run.links.get(ordinal + 1, {})
            merged = {a: later[a] for a in at_risk if a in later}
            pair = (ordinal, ordinal + 1)
            result = transition(view, at_risk, pair, merged)
            context = run.contexts[ordinal]
            everything = [
                *result.events,
                *relation_events(view, relations, at_risk, pair, merged),
            ]
            attributed = []
            for event in everything:
                inputs, _read = event_inputs(view, sides, event, context, pair)
                attributed.append((event, attribute(inputs)))
            events_seen += len(attributed)
            by_pair: dict[tuple[str, str], list] = collections.defaultdict(list)
            for event, found in attributed:
                by_pair[(event["accession"], event["term"])].append((event, found))
            for (_acc, _term), group in by_pair.items():
                for event, found in group:
                    if event["event"] not in TIER_EVENTS:
                        continue
                    here = [tallies[name] for name in _populations_of(event)]
                    for tally in here:
                        tally.seen += 1
                    was, now = event["tier_from"], event["tier_to"]
                    for tally in here:
                        tally.moves[f"{TIER_NAME[was]:13s} -> {TIER_NAME[now]}"] += 1
                        tally.own[f"{found.primary} (rule {found.first_rule})"] += 1
                    others = [
                        (other, verdict)
                        for other, verdict in group
                        if other is not event and other["event"] not in TIER_EVENTS
                    ]
                    names = sorted({o["event"] for o, _v in others})
                    for tally in here:
                        tally.company["+".join(names) if names else "NOTHING ELSE"] += 1
                    changes = [
                        (o, v) for o, v in others if o["event"] in ("gain", "loss", "censored")
                    ]
                    if not changes:
                        for tally in here:
                            tally.explained["no gain, loss or censored of the same pair"] += 1
                        held = {
                            end: sorted(
                                g
                                for g in TIER
                                if event["term"] in view.state(event["accession"], g, o).closed
                            )
                            for end, o in (("t0", ordinal), ("t1", ordinal + 1))
                        }
                        example = (
                            f"{event['accession']} {event['term']} {event['event']} "
                            f"{TIER_NAME[was]}->{TIER_NAME[now]} on {event['group']} "
                            f"step {event['earlier']}->{event['later']} "
                            f"aspect {event['aspect']} | t0 {held['t0']} | t1 {held['t1']} "
                            f"| others {sorted((o['event'], o['group']) for o, _v in others)}"
                        )
                        for tally in here:
                            tally.lone.append(example)
                    elif any(
                        not v.primary.startswith(("unattributed", "unresolved"))
                        for _o, v in changes
                    ):
                        for tally in here:
                            tally.explained["a gain/loss of the same pair IS explained"] += 1
                    else:
                        for tally in here:
                            tally.explained["a gain/loss of the same pair, itself unexplained"] += 1
                    for other, verdict in changes:
                        for tally in here:
                            tally.classes[
                                f"{other['event']:9s} on {other['group']:26s} {verdict.primary}"
                            ] += 1
                    moved = {TIER_NAME[was], TIER_NAME[now]}
                    hit = {
                        "electronic" if TIER[o["group"]] == 3 else o["group"] for o, _v in changes
                    }
                    verdict_where = (
                        "the channel whose tier moved emitted it"
                        if hit & moved
                        else ("another channel emitted it" if hit else "nobody emitted it")
                    )
                    for tally in here:
                        tally.where[verdict_where] += 1
        print(
            f"  slice {which}: {tallies[AT_RISK].seen:,} at risk, "
            f"{tallies[SAME_SEQUENCE].seen:,} read, of {events_seen:,} events, "
            f"{time.time() - t0:.1f}s",
            flush=True,
        )

    for population, tally in tallies.items():
        print(
            f"\n### {population}: {tally.seen:,} tier events of {events_seen:,} events, "
            f"cut {args.cut}, releases {releases}, {n_slices} of {len(pieces)} slices ###"
        )
        _show("the tier move", tally.moves, tally.seen)
        _show("what the tier event itself was given", tally.own, tally.seen)
        _show("what else the same (protein, term) emitted at the step", tally.company, tally.seen)
        _show("is the same pair's presence change explained", tally.explained, tally.seen)
        _show("which channel reported the presence change", tally.where, tally.seen)
        _show(
            "the co-located gains and losses, by channel and class", tally.classes, tally.seen, 76
        )
        if tally.lone:
            print(f"\n=== every tier event standing alone ({len(tally.lone)}) ===")
            for line in tally.lone[:40]:
                print(f"  {line}")
    print(f"\ntotal {time.time() - t0:.1f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
