#!/usr/bin/env python3
"""Check that the measure's name never sits beside a number without saying which measure.

Six different measures share the name "Fmax" in this project's sources: the evaluator's
grid maximum, its weighted variant, the thresholded ``f_micro_w`` the measurement contract
declares primary, the panel's headline, a competition's own figure, and the lab instrument
that scores without closing the graph. A number written as "Fmax 0.7291" therefore tells a
reader nothing, and two such numbers cannot be compared or subtracted. ``concepts.json``
records the conflict in its own words: "Weighted Fmax names two measures; the headline of the
panel differs from the platform's."

The cleanup ran on 2026-12-24 (#1506) and nothing has guarded it since, so this gate exists to
keep it clean rather than to find it dirty again.

The rule, which is the one the diary stated when the cleanup was done: the name is BARE when it
appears beside a number and nothing on that line says which measure it is. The word is fine as an
identifier -- a stored key, a label, a path, a macro, a cross-reference -- and fine in prose that
quotes no figure. What is not fine is a name next to a value.

A line passes when it carries a qualifier: a stored key (``f_micro_w``, ``fmax``, ``fmax_w``), or
a word that picks one measure out of the six (weighted, micro, oracle, per-cell, grid).

Allowlist
---------
Historical pages record figures taken before the measurement contract existed, and the measure
behind such a figure cannot be restated without re-reading the frame it was taken on. Those lines
are listed below with the reason, in the pattern of ``check_doc_refs.py``: the gate still catches
every NEW bare use. An allowlist entry is the file and the line's exact stripped text, so editing
the line retires the entry and forces it to be looked at again.

Usage:
    poetry run python scripts/check_measure_is_named.py [root ...]

Exits 0 if no violations are found, 1 otherwise.
"""

from __future__ import annotations

import pathlib
import re
import sys

#: The name, as a word. Case is ignored.
NAME = re.compile(r"\b(?:F-?max|F[- ]measure)\b", re.IGNORECASE)

#: A figure of this measure: a decimal below one, with at least two places, or a percentage.
#: That is what a score on this metric is. A version number (``2.10``) and a bare ratio
#: (``3.00x``) are deliberately not figures here, so a line quoting one beside a bare name is
#: not caught. The 2026-12-24 cleanup found no such line, and a figure at or above one is
#: outside this measure's range anyway.
NUMBER = re.compile(r"(?<![\w.])0?\.\d{2,}|\b\d{1,3}(?:\.\d+)?\s*%")

#: What says which measure. The stored keys, and the words that pick one of the six.
#: ``per cell`` is NOT here: it says how a figure is reported, not which measure it is.
QUALIFIER = re.compile(
    r"\bf_?micro_?w\b|\bfmax_w\b|``fmax``|weighted|ponderad|micro|oracle|grid",
    re.IGNORECASE,
)

#: Where a published figure can appear. Given as a default and not as a fixed scope: a root may
#: be named on the command line, and the gate reports what it scanned.
DEFAULT_ROOTS: tuple[str, ...] = ("docs/source",)

#: Which files in those roots hold published prose.
SUFFIXES: tuple[str, ...] = (".rst",)

#: (path, the line's exact stripped text): a figure whose measure the record does not state.
#: Each entry carries why it cannot simply be named.
ALLOWED: dict[tuple[str, str], str] = {
    (
        "docs/source/adr/D38-neural-head-deferred-dataset-pack-pivot.rst",
        "95.6% coverage). Its internal Fmax estimate at epoch-end is 0.119 (cafaeval",
    ): "an internal epoch-end estimate of a retired head, not a result of the evaluator",
    (
        "docs/source/adr/D38-neural-head-deferred-dataset-pack-pivot.rst",
        "least 0.005 Fmax units below a retrained neural head on the same",
    ): "a margin stated in units of the measure, before the contract named one",
    (
        "docs/source/adr/D38-neural-head-deferred-dataset-pack-pivot.rst",
        "10-epoch run, ~01:30 UTC ETA, internal Fmax 0.119 (cafaeval",
    ): "the same internal estimate, in the run note",
    (
        "docs/source/complexity/history/anc2vec.rst",
        "the default GO embedding until a full-text Fmax gain greater than 0.005",
    ): "a condition written in 2025 against whichever measure that study read",
    (
        "docs/source/historical/reproduction_guide.rst",
        "Differences between the two variants are within ±0.011 Fmax across all nine",
    ): "a historical reproduction guide; the frame it was read on is not restated",
    (
        "docs/source/historical/reproduction_guide.rst",
        "Pannzer2 posts the highest apparent Fmax in the benchmark (e.g. NK-MFO 0.717),",
    ): "an external tool's own reported figure, not ours to rename",
    (
        "docs/source/historical/sealed-board/ablation.rst",
        "was used to resolve the training pairs) produced Fmax differences of 0.03 to",
    ): "a sealed board; its pages are a record and are not edited",
    (
        "docs/source/insights.rst",
        "ablation, dropping ``anc2vec_query`` cost 0.2565 Fmax on nk-bpo and 0.1524 on",
    ): "a study_v9 ablation delta, taken before the contract existed",
    (
        "docs/source/adr/D12-fexp-qa-reproduction.rst",
        "- Replay drill (1 % Fmax tolerance) verifies reproducibility of any",
    ): "a replay tolerance, which bounds a drill rather than reporting a reading",
    (
        "docs/source/historical/pre-v227.rst",
        "outperforms the embedding-only baseline by 1.5\u20134 % Fmax across all cells.",
    ): "a relative gain on a pre-227 frame; the measure behind it is not restated",
    (
        "docs/source/historical/reproduction_guide.rst",
        "improving the ``embedding_only`` baseline by +1.5 % to +4 % Fmax. Every scoring",
    ): "the same pre-227 relative gain, in the reproduction guide",
    (
        "docs/source/insights.rst",
        "under-divided. On the 220 to 230 benchmark this dragged PK Fmax by 30-40%.",
    ): "a relative effect diagnosed on the 220 to 230 benchmark, before the contract",
}


def roots_from(argv: list[str]) -> list[pathlib.Path]:
    """The roots to scan: those named, or the default."""
    named = [pathlib.Path(a) for a in argv[1:]]
    return named or [pathlib.Path(r) for r in DEFAULT_ROOTS]


def bare_lines(root: pathlib.Path) -> tuple[list[tuple[str, int, str]], int]:
    """Every line under ``root`` where the name sits beside a figure unqualified."""
    found: list[tuple[str, int, str]] = []
    scanned = 0
    for path in sorted(root.rglob("*")):
        if path.suffix not in SUFFIXES or not path.is_file():
            continue
        scanned += 1
        text = path.read_text(encoding="utf-8", errors="replace")
        for number, line in enumerate(text.splitlines(), 1):
            if not NAME.search(line) or not NUMBER.search(line):
                continue
            if QUALIFIER.search(line):
                continue
            found.append((str(path), number, line.strip()))
    return found, scanned


def main(argv: list[str]) -> int:
    roots = roots_from(argv)
    missing = [r for r in roots if not r.exists()]
    if missing:
        named = ", ".join(str(m) for m in missing)
        print(f"check_measure_is_named: no such root: {named}")
        return 1

    violations: list[tuple[str, int, str]] = []
    excused = 0
    scanned = 0
    for root in roots:
        found, n = bare_lines(root)
        scanned += n
        for path, number, line in found:
            if (path, line) in ALLOWED:
                excused += 1
                continue
            violations.append((path, number, line))

    where = ", ".join(str(r) for r in roots)
    print(
        f"check_measure_is_named: {scanned} files scanned under {where}, {excused} allowed by name"
    )
    if not violations:
        print("check_measure_is_named: no bare measure name beside a figure")
        return 0

    print(
        f"\ncheck_measure_is_named: {len(violations)} line(s) write the measure's name beside\n"
        "a figure without saying which of the six measures it is. Name it with the stored key\n"
        "in double backticks (``f_micro_w``, ``fmax``, ``fmax_w``) or with the word that picks\n"
        "one out, or add the line to ALLOWED with the reason it cannot be named.\n"
    )
    for path, number, line in violations:
        print(f"  {path}:{number}\n    {line}")
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
