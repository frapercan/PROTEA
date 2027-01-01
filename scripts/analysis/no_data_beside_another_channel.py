"""Whether a no_data gain or loss is a change that another channel of the step reports.

After ADR-D77 and ADR-D78 the failure review list is 2,933,962 pairs on the training
population, and 90.3 % of what remains on the reading population is the ``no_data``
channel: 114,946 pairs, 73,658 losses against 41,288 gains. Those three figures are
derived by applying the landed rules to a store built before them, not read from a
built store's own manifest. ``NO_DATA_CODE = "ND"`` is a curator's explicit statement that no
biological data is available, so an ND loss is the inverse of a knowledge loss, and the
question is whether the knowledge that replaced it is reported elsewhere in the same step.

**The co-location is expected at a different grain from the tier moves.** A tier move's
cause was a gain or a loss of the same (protein, term). ND is a statement about an ASPECT,
so if the convention holds it sits on the aspect's root term and the knowledge that replaces
it is on some OTHER term of the same aspect. This measures both: the same (protein, term)
first, because assuming the grain is how the tier moves were misread for a month, and then
the same (protein, aspect).

Nothing here is reimplemented: the loop is the loop of ``attribute.attributed_steps``, and
the verdicts are the deployed rules.

Provenance of the figures ADR-D79 quotes. Three bands of the release axis were read, each
with its own command, against the presence store whose manifest hashes to
``ff2af41b5e1a5a2dea86232649cb4c4b1b6530cd87a0fa0047028b3f04f438d4``, the ontology history
store ``b8bcf927b489c59e4bf8900183a2542e4c1572a0777d7bfb7097be42ac10e82d`` and the obo whose
sha256 is ``91eae63f06163aea5072d1d7c8d34a1f0cdf6295b23b527297bce4ac89dd022a``, at cut 211::

    no_data_beside_another_channel.py PRESENCE ONTOLOGY OBO 211 \
      133,132,120,163,139,122,162,145,123,138 30     # the densest band
    no_data_beside_another_channel.py PRESENCE ONTOLOGY OBO 211 \
      119,128,131,146,148,157,168,174,180,205 40     # the middle band
    no_data_beside_another_channel.py PRESENCE ONTOLOGY OBO 211 \
      121,156,160,170,172,183,190,196,202,204 60     # the tail band

The output of those three runs is kept beside the store, not only in this file's history, as
``cargas/no-data-probe/sonda-nd-{densos,medio,cola}-20261230.log``.

**The slices are a prefix, not a sample.** ``slices`` takes ``pieces[0:slices]`` of the
accession order, so 30, 40 and 60 are nested prefixes of the same 373, and every accession
read falls in the A0 to A2 range. The thirty steps of the densest band hold 76.4 % of the
reading population's ND pairs, but the run read 1,012 events against 26,681 ND pairs of that
population at cut 211, about 4 %. No figure taken from one band generalises to the axis, and
no two bands are drawn from independent sets.

Usage: no_data_beside_another_channel.py <presence> <ontology history> <obo> <cut>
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
from protea.core.observation_model.attribute import SLICE_SIZE, instance_of, make_pass
from protea.core.observation_model.build import checked_axis
from protea.core.observation_model.inputs import event_inputs, slice_sides
from protea.core.observation_model.ontology_steps import OntologySteps
from protea.core.observation_model.relation_events import relation_events, relation_rows
from protea.core.observation_model.rules import attribute

#: The three aspect roots, to test whether ND sits on them rather than to assume it.
ROOTS = {"GO:0008150": "P", "GO:0003674": "F", "GO:0005575": "C"}
CHANGES = ("gain", "loss")
#: Every channel that carries a measurement or an inference, which is every channel but ND.
REAL = tuple(g for g in TIER if g != "no_data")
POPULATIONS = ("at_risk", "swissprot_same_sequence")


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

    # Every tally is per population: the two are not nested and are never summed.
    terms: dict[str, collections.Counter[str]] = {p: collections.Counter() for p in POPULATIONS}
    own: dict[str, collections.Counter[str]] = {p: collections.Counter() for p in POPULATIONS}
    same_pair: dict[str, collections.Counter[str]] = {p: collections.Counter() for p in POPULATIONS}
    same_aspect: dict[str, collections.Counter[str]] = {
        p: collections.Counter() for p in POPULATIONS
    }
    partner: dict[str, collections.Counter[str]] = {p: collections.Counter() for p in POPULATIONS}
    survives: dict[str, collections.Counter[str]] = {p: collections.Counter() for p in POPULATIONS}
    seen: dict[str, int] = {p: 0 for p in POPULATIONS}
    lone: dict[str, list[str]] = {p: [] for p in POPULATIONS}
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
            by_aspect: dict[tuple[str, str], list] = collections.defaultdict(list)
            for event, found in attributed:
                by_pair[(event["accession"], event["term"])].append((event, found))
                by_aspect[(event["accession"], event["aspect"])].append((event, found))

            for event, found in attributed:
                if event["group"] != "no_data" or event["event"] not in CHANGES:
                    continue
                for population in POPULATIONS:
                    if not event.get(population):
                        continue
                    seen[population] += 1
                    nd = event["event"]
                    term = event["term"]
                    terms[population][
                        f"{term} ({ROOTS[term]} root)" if term in ROOTS else "some other term"
                    ] += 1
                    own[population][f"{nd:5s} {found.primary} (rule {found.first_rule})"] += 1

                    # The knowledge that should replace an ND loss, or that an ND gain
                    # should replace: the OPPOSITE change on a channel that measures.
                    want = "gain" if nd == "loss" else "loss"

                    def opposite(
                        bucket: list,
                        event: dict = event,  # noqa: B006
                        want: str = want,
                    ) -> list:
                        return [
                            (o, v)
                            for o, v in bucket
                            if o is not event and o["event"] == want and o["group"] in REAL
                        ]

                    # What becomes of the TERM itself, which is the question the
                    # co-location misses: ND is one channel's hold on the aspect root, and
                    # the root can be held by several channels at once. GO's own rule is
                    # that ND means no data, so ND beside a real annotation is a
                    # contradiction, and withdrawing it changes no knowledge at all.
                    other_held = {
                        end: sorted(
                            g
                            for g in TIER
                            if g != "no_data"
                            and term in view.state(event["accession"], g, o).closed
                        )
                        for end, o in (("t0", ordinal), ("t1", ordinal + 1))
                    }

                    # WHICH channel holds it decides what ND means. ND beside a truth or
                    # curated statement contradicts GO's own rule that ND means no data.
                    # ND beside a prediction alone does not: a curator saying nothing is
                    # known about an aspect, while InterPro or an orthologue predicts
                    # something, is coherent, and would make ND a statement about
                    # curatable evidence rather than about the term.
                    def company_of(rest: list[str]) -> str:
                        if not rest:
                            return "nothing else"
                        best = min(TIER[g] for g in rest)
                        return (
                            "a measurement (truth)"
                            if best == 0
                            else "a curated inference"
                            if best == 1
                            else "a prediction only (phylogenetic or electronic)"
                        )

                    rest = other_held["t1" if nd == "loss" else "t0"]
                    verb = "withdrawn, the root was left with" if nd == "loss" else "added beside"
                    survives[population][
                        f"{nd:5s}: ND {verb} {company_of(rest)}"
                        if rest
                        else (
                            "loss : ND withdrawn and the root leaves the protein entirely"
                            if nd == "loss"
                            else "gain : ND added to a root nothing else held"
                        )
                    ] += 1

                    here = opposite(by_pair[(event["accession"], term)])
                    there = opposite(by_aspect[(event["accession"], event["aspect"])])
                    same_pair[population][
                        f"{nd:5s} -> a {want} of the same (protein, term) on a real channel"
                        if here
                        else f"{nd:5s} -> NOTHING on the same (protein, term)"
                    ] += 1
                    if there:
                        explained = any(
                            not v.primary.startswith(("unattributed", "unresolved"))
                            for _o, v in there
                        )
                        same_aspect[population][
                            f"{nd:5s} -> a {want} elsewhere in the aspect, "
                            f"{'explained' if explained else 'itself unexplained'}"
                        ] += 1
                        for other, verdict in there:
                            partner[population][
                                f"{nd:5s} -> {want:4s} on {other['group']:26s} {verdict.primary}"
                            ] += 1
                    else:
                        same_aspect[population][f"{nd:5s} -> NOTHING anywhere in the aspect"] += 1
                        held = {
                            end: sorted(
                                g
                                for g in TIER
                                if term in view.state(event["accession"], g, o).closed
                            )
                            for end, o in (("t0", ordinal), ("t1", ordinal + 1))
                        }
                        lone[population].append(
                            f"{event['accession']} {term} {nd} aspect {event['aspect']} "
                            f"step {event['earlier']}->{event['later']} | t0 {held['t0']} "
                            f"| t1 {held['t1']} | the aspect's other events "
                            f"{sorted({(o['event'], o['group']) for o, _v in by_aspect[(event['accession'], event['aspect'])] if o is not event})}"
                        )
        print(
            f"  slice {which}: at_risk {seen['at_risk']:,}, reading "
            f"{seen['swissprot_same_sequence']:,} of {events_seen:,} events, "
            f"{time.time() - t0:.1f}s",
            flush=True,
        )

    print(
        f"\n### no_data gains and losses, cut {args.cut}, releases {releases}, "
        f"{n_slices} of {len(pieces)} slices, {events_seen:,} events ###"
    )
    for population in POPULATIONS:
        n = seen[population]
        print(f"\n########## {population}: {n:,} no_data gains and losses ##########")
        if not n:
            continue

        def show(title: str, counter: collections.Counter, width: int = 70, n: int = n) -> None:
            print(f"  --- {title}")
            for key, k in sorted(counter.items(), key=lambda kv: -kv[1]):
                print(f"    {str(key):{width}s} {k:>8,}  {100 * k / n:6.2f}%")

        show("what becomes of the aspect root itself", survives[population], 74)
        show("the term the ND statement sits on", terms[population])
        show("what the ND event itself was given", own[population])
        show("the same (protein, term): the grain the tier moves used", same_pair[population])
        show("the same (protein, aspect): the grain ND should use", same_aspect[population])
        show("the co-located change, by channel and class", partner[population], 78)
        if lone[population]:
            print(
                f"  --- every ND event with nothing anywhere in its aspect ({len(lone[population])})"
            )
            for line in lone[population][:30]:
                print(f"    {line}")
    print(f"\ntotal {time.time() - t0:.1f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
