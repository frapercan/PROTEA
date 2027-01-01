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

**The original run of this probe was not recorded.** The figure it produced reached a landed
decision record, but its output went to a terminal and not to a file, so there is no log to
point at and the releases and slice count it was called with are not known. That is why the
probe is here: the figure is re-derivable from the store, and any re-reading must say which
releases and how many slices it read, because the answer depends on both. ``slices`` takes
``pieces[0:slices]`` of the accession order, so it is a prefix and never a sample.

A re-reading of 2027-01-01 does have a log, kept as
``cargas/observation-probes/evidence-tier-moves-20270101T123425.log`` with the command, both
store sha256 and the code revision in its first lines. Over **72,759 tier events of
1,397,834 events** (5.2 %), at cut 211, on the same middle band and the same 40-slice prefix
as the committee reading, so the two are read on the same proteins: **rule 1 names every one
of them** ``statement:tier_move``, and **99.90 % sit beside a gain or a loss of the same
(protein, term) that is itself explained**. Only 41 events (0.06 %) sit beside an
unexplained change and only 30 (0.04 %) beside no change at all. In 99.95 % the channel
whose tier moved is the channel that reported the presence change. The move itself is
overwhelmingly one direction, electronic to phylogenetic at 70.82 %, and its commonest
co-located cause is ``instrument:phylogenetic_release`` at 43.09 %.

This is the measurement behind reading a tier move at a grain of its own: the cause is on
another row of the same step, not missing.

Usage: evidence_tier_moves.py <presence> <ontology history> <obo> <cut>
       <releases, comma separated> <slices>
"""

from __future__ import annotations

import argparse
import collections
import time
from pathlib import Path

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

    moves: collections.Counter[str] = collections.Counter()
    company: collections.Counter[str] = collections.Counter()
    explained: collections.Counter[str] = collections.Counter()
    classes: collections.Counter[str] = collections.Counter()
    own: collections.Counter[str] = collections.Counter()
    where: collections.Counter[str] = collections.Counter()
    lone: list[str] = []
    events_seen = 0
    tiers_seen = 0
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
                    tiers_seen += 1
                    was, now = event["tier_from"], event["tier_to"]
                    moves[f"{TIER_NAME[was]:13s} -> {TIER_NAME[now]}"] += 1
                    own[f"{found.primary} (rule {found.first_rule})"] += 1
                    others = [
                        (other, verdict)
                        for other, verdict in group
                        if other is not event and other["event"] not in TIER_EVENTS
                    ]
                    names = sorted({o["event"] for o, _v in others})
                    company["+".join(names) if names else "NOTHING ELSE"] += 1
                    changes = [
                        (o, v) for o, v in others if o["event"] in ("gain", "loss", "censored")
                    ]
                    if not changes:
                        explained["no gain, loss or censored of the same pair"] += 1
                        held = {
                            end: sorted(
                                g
                                for g in TIER
                                if event["term"] in view.state(event["accession"], g, o).closed
                            )
                            for end, o in (("t0", ordinal), ("t1", ordinal + 1))
                        }
                        lone.append(
                            f"{event['accession']} {event['term']} {event['event']} "
                            f"{TIER_NAME[was]}->{TIER_NAME[now]} on {event['group']} "
                            f"step {event['earlier']}->{event['later']} "
                            f"aspect {event['aspect']} | t0 {held['t0']} | t1 {held['t1']} "
                            f"| others {sorted((o['event'], o['group']) for o, _v in others)}"
                        )
                    elif any(
                        not v.primary.startswith(("unattributed", "unresolved"))
                        for _o, v in changes
                    ):
                        explained["a gain/loss of the same pair IS explained"] += 1
                    else:
                        explained["a gain/loss of the same pair, itself unexplained"] += 1
                    for other, verdict in changes:
                        classes[
                            f"{other['event']:9s} on {other['group']:26s} {verdict.primary}"
                        ] += 1
                    moved = {TIER_NAME[was], TIER_NAME[now]}
                    hit = {
                        "electronic" if TIER[o["group"]] == 3 else o["group"] for o, _v in changes
                    }
                    where[
                        "the channel whose tier moved emitted it"
                        if hit & moved
                        else ("another channel emitted it" if hit else "nobody emitted it")
                    ] += 1
        print(
            f"  slice {which}: {tiers_seen:,} tier events of {events_seen:,}, "
            f"{time.time() - t0:.1f}s",
            flush=True,
        )

    def show(title: str, counter: collections.Counter, width: int = 62) -> None:
        print(f"\n=== {title} ===")
        for key, n in sorted(counter.items(), key=lambda kv: -kv[1]):
            print(f"  {str(key):{width}s} {n:>9,}  {100 * n / max(tiers_seen, 1):6.2f}%")

    print(
        f"\n### {tiers_seen:,} tier events of {events_seen:,} events, cut {args.cut}, "
        f"releases {releases}, {n_slices} of {len(pieces)} slices ###"
    )
    show("the tier move", moves)
    show("what the tier event itself was given", own)
    show("what else the same (protein, term) emitted at the step", company)
    show("is the same pair's presence change explained", explained)
    show("which channel reported the presence change", where)
    show("the co-located gains and losses, by channel and class", classes, 76)
    if lone:
        print(f"\n=== every tier event standing alone ({len(lone)}) ===")
        for line in lone[:40]:
            print(f"  {line}")
    print(f"\ntotal {time.time() - t0:.1f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
