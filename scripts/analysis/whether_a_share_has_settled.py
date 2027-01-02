"""Read a committee probe checkpoint as a series rather than as a final table.

Three readings of the same probe over three different windows gave three different answers,
10.61 %, 21.08 % and 16.78 % for one share, and the audit of ADR-D77 established that the
driver is the release set and not the depth. A single pooled share is therefore a property
of its window until something shows it has stopped moving, and the only thing that can show
that is the series the probe writes one line per slice.

So this prints three things that a final table alone cannot say.

**Whether each share has settled**, as the movement of that share over the closing 10, 40 and
100 slices. A share still travelling over the last 40 is a share of the window.

**That the aggregate is weighted.** The slices differ in size by orders of magnitude and so do
the releases inside them, so a pooled share is a mass-weighted average and not a rate. The
five releases carrying the most withdrawals are printed with their own shares beside the
pooled one, which is how a pooled figure that is correct for the axis turns out to be wrong
for a release.

**The per-release spread**, as quartiles over the releases with at least a thousand
withdrawals, beside the unweighted mean and the mass-weighted aggregate. When the two means
disagree, the aggregate is a composition and the median is the rate, and a record that quotes
one while reading it as the other is quoting a number it does not have.

Usage: whether_a_share_has_settled.py <checkpoint.jsonl>
"""

import json
import statistics as st
import sys
from collections import defaultdict

SHARES = {
    "committee: the truth channel ALSO lost it": ("committee", "the truth channel ALSO lost it"),
    "truth set: t0 no  -> t1 no ": ("truthset", "truth t0 no  -> t1 no "),
    "truth set: t0 yes -> t1 yes": ("truthset", "truth t0 yes -> t1 yes"),
    "after: still held by NOTHING": ("after", "still held by NOTHING"),
}


AT_RISK = "at_risk"


def _view(record: dict, population: str) -> dict:
    """One population's counters, from either shape a checkpoint line can have.

    A line written before the probe split its counters carries one population at the top
    level, the one at risk. Asking such a line for the reading population is refused rather
    than answered with the other population's numbers.
    """
    if "populations" in record:
        return record["populations"][population]
    if population != AT_RISK:
        raise SystemExit(
            f"this checkpoint was written before the probe split its counters by population, "
            f"so it holds no count for {population}"
        )
    return record


def _populations_in(record: dict) -> tuple[str, ...]:
    """The populations a checkpoint carries, in the order the probe writes them."""
    if "populations" in record:
        return tuple(record["populations"])
    return (AT_RISK,)


def main() -> int:
    path = sys.argv[1]
    recs = []
    for line in open(path, encoding="utf-8"):
        try:
            recs.append(json.loads(line))
        except ValueError:
            continue
    for population in _populations_in(recs[-1]):
        _report(recs, population)
    return 0


def _report(recs: list[dict], population: str) -> None:
    """Every table of one population, and never a figure of two populations in one row."""
    head = recs[-1]
    last = _view(head, population)
    n = last["seen"]
    print(f"\n##################  population: {population}  ##################")
    print(
        f"slices {recs[0]['slice']}..{head['slice']} of {head['slices_asked']} asked, "
        f"{head['slices_available']} available | {n:,} curated retraction losses | "
        f"{head['elapsed'] / 3600:.2f} h"
    )
    complete = head["slice"] + 1 == head["slices_asked"]
    print(f"the reading is {'COMPLETE' if complete else 'PARTIAL'}")

    for field in ("committee", "truthset", "after"):
        print(f"\n=== {field} ===")
        for k, v in sorted(last[field].items(), key=lambda kv: -kv[1]):
            print(f"  {k:<58} {v:>10,}  {100 * v / n:6.2f}%")

    print("\n=== has each share stopped moving? ===")
    print(f"  {'share':<44} {'final':>8} {'last 10':>9} {'last 40':>9} {'last 100':>9}")
    for label, (field, key) in SHARES.items():
        views = [_view(r, population) for r in recs]
        series = [100 * v[field].get(key, 0) / v["seen"] for v in views if v["seen"]]
        final = series[-1]
        spans = []
        for w in (10, 40, 100):
            tail = series[-w:] if len(series) >= w else series
            spans.append(max(tail) - min(tail))
        print(f"  {label:<44} {final:>7.2f}% {spans[0]:>8.2f}p {spans[1]:>8.2f}p {spans[2]:>8.2f}p")
    print("  (p = percentage points of movement inside that window; a share that still moves")
    print("   over the last 40 slices is a share of the window and not of the phenomenon)")

    per = defaultdict(lambda: defaultdict(int))
    for k, v in last["per_release"].items():
        r, _, w = k.partition("|")
        per[int(r)][w] += v
    rel = [(r, d["alone"] + d["with a truth loss"], d["with a truth loss"]) for r, d in per.items()]
    total = sum(t for _, t, _ in rel)
    print("\n=== the aggregate is weighted, the releases are not ===")
    print(f"  releases read: {len(rel)} | withdrawals: {total:,}")
    print(f"  mass-weighted committee share: {100 * sum(c for _, _, c in rel) / total:.4f} %")
    heavy = sorted(rel, key=lambda t: -t[1])[:5]
    print("  the five releases that carry the mass:")
    for r, t, c in heavy:
        print(
            f"    release {r}: {t:>9,} ({100 * t / total:5.2f} % of the mass), "
            f"committee {100 * c / t:7.4f} %"
        )
    print(f"    together: {100 * sum(t for _, t, _ in heavy) / total:.2f} % of all the mass")
    big = [(r, t, c) for r, t, c in rel if t >= 1000]
    ps = sorted(100 * c / t for _, t, c in big)
    print(f"  per release, the {len(big)} releases with n >= 1000:")
    print(
        f"    min {ps[0]:.4f}  q1 {ps[len(ps) // 4]:.4f}  median {st.median(ps):.4f}  "
        f"q3 {ps[3 * len(ps) // 4]:.4f}  max {ps[-1]:.4f}"
    )
    print(
        f"    unweighted mean {st.fmean(ps):.4f}  (mass-weighted "
        f"{100 * sum(c for _, _, c in rel) / total:.4f})"
    )


if __name__ == "__main__":
    raise SystemExit(main())
