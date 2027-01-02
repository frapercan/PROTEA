"""What the committee of a withdrawn curated inference really holds.

My earlier reading filtered the joint table to committees whose family mask is EXACTLY
{unattributed}, which by construction excludes every transition where the truth channel
also emitted something, and then I described that subset as though it were the whole. This
measures the committee directly on re-derived events: for each curated retraction loss, is
there a truth-group loss of the same (accession, term) in the same step, was the term in
the truth set at either end, and does any channel still hold it afterwards.

**The original run left no log, but its invocation is recorded.** ADR-D77 states it in
prose: 251,480 curated retraction losses over releases 148, 175 and 205 on cut 211, six
slices of 373. Running exactly that against the same store reproduces the figure, 251,480,
and the 10.61 % truth-channel co-loss the record cites beside it. That run is kept as
``cargas/observation-probes/committee-reproducing-D77-20270101T135757.log``.

A second, independent reading of 2027-01-01 took ten releases of the no_data probe's middle
band and the first 40 of 373 slices, 245,022 curated retraction losses, and is kept as
``cargas/observation-probes/committee-behind-a-retraction-20270101T120415.log``. There,
**98.97 % of withdrawals leave the term held by nothing at all**; of the 1.03 % that survive
the largest share is phylogenetic at 0.28 %. The truth channel emitted nothing in 78.92 % and
also lost the term in 21.08 %, and that second figure is reached independently by the next
table, which counts 51,656 terms in the truth set at the earlier end and out of it at the
later one.

``slices`` takes ``pieces[0:slices]`` of the accession order, so it is a prefix and never a
sample, and the two readings above are on different bands and different prefixes.

**A resumed run is exact and not an approximation.** Every slice is independent: ``pieces``
is a partition of the accession order, the view is rebuilt per slice, each accession is
counted in the one slice that holds it, and the only state crossing slices is four additive
counters. So continuing a killed run from its checkpoint and adding the remaining slices
gives the same counts as one uninterrupted run, which is why ``--resume`` exists rather than
a flag to re-read a prefix already read. It refuses a checkpoint whose cut, releases or
slice count are not this invocation's, because two prefixes of different windows added
together are a number belonging to neither.

**Neither reading is the phenomenon's, and a third run cannot fix that by being longer.**
The two above differ in release set and in depth at once. Audited on 2027-01-02, the
release set is what moves the figures and depth is not: per release the truth-channel share
runs from 0.18 % to 26.49 % over the six releases either run reads more than a thousand of,
while the one release both read deeply moves 23.79 % to 24.03 % when its sample nearly
doubles. A pooled share is therefore a property of which releases the window holds. So this
script writes ``--checkpoint``, one JSON object per slice carrying every counter as it
stands, which makes a long run survivable and, more to the point, turns a run into a
convergence series: the reader can see at which prefix each share stops moving instead of
taking the last one on faith. A share that never stops moving is a share of the window.

Usage: committee_behind_a_retraction.py <presence> <obo> <cut>
       <releases, comma separated> <slices> [--checkpoint PATH] [--resume PATH]
"""

from __future__ import annotations

import argparse
import collections
import json
import os
import time
from pathlib import Path

from protea.core.knowledge_presence import counts
from protea.core.knowledge_presence.events import CHANNELS, SliceView, transition
from protea.core.knowledge_presence.observation import TRUTH_ONLY
from protea.core.knowledge_presence.states import Graph
from protea.core.knowledge_presence.store import open_store, read_slice
from protea.core.observation_model.build import checked_axis


def _checkpoint(path: Path, record: dict) -> None:
    """Append one slice's counters, flushed and fsynced so a kill leaves whole lines.

    Appended rather than overwritten: the series is the point, since a share that is still
    moving at the last slice is a share of the window and not of the phenomenon. One line is
    written per call and the handle is closed, so a reader can follow a run in progress.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, sort_keys=True) + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def _read_checkpoint(path: Path, cut: int, releases: list[int], asked: int) -> dict:
    """Return the last whole record of a checkpoint, refusing one of another window.

    The last line of a killed run can be torn, so only lines that parse are taken and the
    last of those is the state to continue from. The refusals matter more than the reading:
    adding slices of one window to counters of another makes a total that is not the sum of
    its parts, which is the one thing every reading here is built to refuse.
    """
    records = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            records.append(json.loads(line))
        except ValueError:
            continue
    if not records:
        raise SystemExit(f"{path} holds no whole record to resume from")
    last = records[-1]
    for name, mine, theirs in (
        ("cut", cut, last["cut"]),
        ("releases", releases, last["releases"]),
        ("slices", asked, last["slices_asked"]),
    ):
        if mine != theirs:
            raise SystemExit(
                f"refusing to resume {path}: it was written for {name} {theirs}, "
                f"this run asks for {mine}"
            )
    for field in ("committee", "truthset", "after", "per_release"):
        if sum(last[field].values()) != last["seen"]:
            raise SystemExit(
                f"refusing to resume {path}: its {field} sums to "
                f"{sum(last[field].values())}, not the {last['seen']} losses it records"
            )
    return last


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
    parser.add_argument(
        "--checkpoint",
        type=Path,
        default=None,
        help="write one JSON object per slice here, each carrying every counter so far",
    )
    parser.add_argument(
        "--resume",
        type=Path,
        default=None,
        help="continue the run this checkpoint records, reading only the slices it is missing",
    )
    args = parser.parse_args()
    if args.resume is not None and args.checkpoint is None:
        args.checkpoint = args.resume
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
    first = 0
    if args.resume is not None:
        done = _read_checkpoint(args.resume, args.cut, releases, n_slices)
        first = done["slice"] + 1
        seen = done["seen"]
        committee.update(done["committee"])
        truthset.update(done["truthset"])
        after.update(done["after"])
        for key, n in done["per_release"].items():
            release, _, where = key.partition("|")
            per_release[(int(release), where)] += n
        t0 -= done["elapsed"]
        print(
            f"resumed from {args.resume}: slices 0..{done['slice']} already read, "
            f"{seen:,} losses, {done['elapsed']:.1f}s spent; reading {n_slices - first} more",
            flush=True,
        )
        if first >= n_slices:
            print("nothing left to read: the checkpoint already holds every slice asked for")
            return 0
    for which in range(first, n_slices):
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
        if args.checkpoint is not None:
            _checkpoint(
                args.checkpoint,
                {
                    "slice": which,
                    "slices_asked": n_slices,
                    "slices_available": len(pieces),
                    "cut": args.cut,
                    "releases": releases,
                    "seen": seen,
                    "elapsed": round(time.time() - t0, 1),
                    "committee": dict(committee),
                    "truthset": dict(truthset),
                    "after": dict(after),
                    "per_release": {f"{r}|{w}": n for (r, w), n in per_release.items()},
                },
            )

    def show(title: str, c: collections.Counter) -> None:
        print(f"\n=== {title} ===")
        for key, n in sorted(c.items(), key=lambda kv: -kv[1]):
            print(f"  {str(key):58s} {n:>9,}  {100 * n / max(seen, 1):6.2f}%")

    how = f", resumed at slice {first}" if first else ""
    print(
        f"\n### {seen:,} curated retraction losses, cut {args.cut}, releases {releases}, "
        f"{n_slices} of {len(pieces)} slices{how} ###"
    )
    show("is the truth channel in the same committee", committee)
    show("the term in the truth set, at both ends", truthset)
    show("who still holds the term after the withdrawal", after)
    show("per release", per_release)
    print(f"\ntotal {time.time() - t0:.1f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
