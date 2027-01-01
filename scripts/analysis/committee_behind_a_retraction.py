"""What the committee of a withdrawn curated inference really holds.

My earlier reading filtered the joint table to committees whose family mask is EXACTLY
{unattributed}, which by construction excludes every transition where the truth channel
also emitted something, and then I described that subset as though it were the whole. This
measures the committee directly on re-derived events: for each curated retraction loss, is
there a truth-group loss of the same (accession, term) in the same step, was the term in
the truth set at either end, and does any channel still hold it afterwards.

**The original run of this probe was not recorded.** The figure it produced reached a landed
decision record, but its output went to a terminal and not to a file, so there is no log to
point at and the releases and slice count it was called with are not known. That is why the
probe is here: the figure is re-derivable from the store, and any re-reading must say which
releases and how many slices it read, because the answer depends on both. ``slices`` takes
``pieces[0:slices]`` of the accession order, so it is a prefix and never a sample.

A re-reading of 2027-01-01 does have a log, kept as
``cargas/observation-probes/committee-behind-a-retraction-20270101T120415.log`` with the
command, the store sha256 and the code revision in its first lines. Over **245,022 curated
retraction losses**, at cut 211, on the ten releases of the no_data probe's middle band and
the first 40 of 373 slices: **98.97 % leave the term held by nothing at all**, and of the
1.03 % that survive the largest share is phylogenetic at 0.28 %. The truth channel emitted
nothing in the same step in 78.92 % of them and also lost the term in 21.08 %, and that
second figure is reached independently by the next table, which counts 51,656 terms in the
truth set at the earlier end and out of it at the later one.

Usage: committee_behind_a_retraction.py <presence> <obo> <cut>
       <releases, comma separated> <slices>
"""

from __future__ import annotations

import argparse
import collections
import time
from pathlib import Path

from protea.core.knowledge_presence import counts
from protea.core.knowledge_presence.events import CHANNELS, SliceView, transition
from protea.core.knowledge_presence.observation import TRUTH_ONLY
from protea.core.knowledge_presence.states import Graph
from protea.core.knowledge_presence.store import open_store, read_slice
from protea.core.observation_model.build import checked_axis


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("presence", type=Path, help="the knowledge presence store folder")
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
    graph = Graph(axis)
    links = counts.secondary_links(store)
    candidates = counts.ever_at_risk(store, args.cut)
    order = [snap.release for snap in store.snapshots]
    ordinals = [order.index(r) for r in releases]
    size = counts.SLICE_SIZE
    pieces = [candidates[s : s + size] for s in range(0, len(candidates), size)]
    print(
        f"opened {time.time() - t0:.1f}s; {len(pieces)} slices; releases {releases} "
        f"= indices {ordinals}; probing {n_slices} slices",
        flush=True,
    )

    committee: collections.Counter[str] = collections.Counter()
    truthset: collections.Counter[str] = collections.Counter()
    after: collections.Counter[str] = collections.Counter()
    per_release: collections.Counter[tuple[int, str]] = collections.Counter()
    seen = 0
    for which in range(n_slices):
        piece = pieces[which]
        secondaries = sorted(
            {s for o in range(args.cut + 1) for a in piece for s in links.get(o, {}).get(a, ())}
        )
        view = SliceView(store, read_slice(store, [*piece, *secondaries]), graph, TRUTH_ONLY)
        for release, ordinal in zip(releases, ordinals, strict=True):
            at_risk = [a for a in piece if view.member(a, ordinal)]
            if not at_risk:
                continue
            nxt = links.get(ordinal + 1, {})
            merged = {a: nxt[a] for a in at_risk if a in nxt}
            result = transition(view, at_risk, (ordinal, ordinal + 1), merged)
            losses_by_group: dict[str, set[tuple[str, str]]] = collections.defaultdict(set)
            for event in result.events:
                if event["event"] == "loss":
                    losses_by_group[event["group"]].add((event["accession"], event["term"]))
            truth_losses = losses_by_group["truth"]
            for event in result.events:
                if (
                    event["group"] != "curated"
                    or event["event"] != "loss"
                    or event.get("cause") != "retraction"
                ):
                    continue
                acc, term = event["accession"], event["term"]
                pair = (acc, term)
                has_truth = pair in truth_losses
                committee[
                    "the truth channel ALSO lost it"
                    if has_truth
                    else "the truth channel emitted nothing"
                ] += 1
                per_release[(release, "with a truth loss" if has_truth else "alone")] += 1
                before = term in view.state(acc, "truth", ordinal).closed
                now = term in view.state(acc, "truth", ordinal + 1).closed
                truthset[
                    f"truth t0 {'yes' if before else 'no '} -> t1 {'yes' if now else 'no '}"
                ] += 1
                held = [
                    g
                    for g in CHANNELS
                    if g != "curated" and term in view.state(acc, g, ordinal + 1).closed
                ]
                after["still held by " + (",".join(held) if held else "NOTHING")] += 1
                seen += 1
        print(f"  slice {which}: {seen:,} so far, {time.time() - t0:.1f}s", flush=True)

    def show(title: str, c: collections.Counter) -> None:
        print(f"\n=== {title} ===")
        for key, n in sorted(c.items(), key=lambda kv: -kv[1]):
            print(f"  {str(key):58s} {n:>9,}  {100 * n / max(seen, 1):6.2f}%")

    print(
        f"\n### {seen:,} curated retraction losses, cut {args.cut}, releases {releases}, "
        f"{n_slices} of {len(pieces)} slices ###"
    )
    show("is the truth channel in the same committee", committee)
    show("the term in the truth set, at both ends", truthset)
    show("who still holds the term after the withdrawal", after)
    show("per release", per_release)
    print(f"\ntotal {time.time() - t0:.1f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
