#!/usr/bin/env python3
"""Report the public names a pull request introduces that the pinned semantic model does not record.

The names gate of ADR-D67, decision 16, run as a report (WP-S4): a new name is
accepted by the author and recorded in the semantic model before the code that
carries it merges. The model's own report, ``scripts/names_absent_from_the_model.py``
in the model's repository, lists every name a revision of PROTEA declares that the
model does not record: operations, payload fields, weights kinds, tables, columns,
declared keys and declared values. Hundreds predate the model, so this script runs
that report twice, on the base and on the head, against the model PROTEA pins, and
prints only the names absent at the head and not at the base: the backlog never
shows, only what the pull request adds.

The model is a checkout of the pinned tag (``protea/core/semantic_model/pin.json``):
its commit must be the pinned commit and its ``data/concepts.yaml`` must hash to the
pinned source sha256, so the report reads exactly the model the platform vendors.

It exits 0 whatever it finds. With ``--strict`` it exits 1 when the head introduces
a name the model does not record, which is how the gate becomes blocking.

Usage::

    python scripts/new_names_absent_from_the_model.py --model ../semantic-model \\
        --base origin/develop --head HEAD [--summary "$GITHUB_STEP_SUMMARY"] [--strict]
"""

from __future__ import annotations

import argparse
import hashlib
import re
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from protea.core.semantic_model import read_pin  # noqa: E402

#: The model's report, relative to a checkout of the model.
REPORT = Path("scripts") / "names_absent_from_the_model.py"
#: A section of the report: ``## Operation: 18 absent of 86`` and the like.
SECTION = re.compile(r"^## (?P<kind>[A-Z][a-z ]+): \d+ absent of \d+")
#: An absent name and where PROTEA declares it: ``- `name`: places``.
ABSENT = re.compile(r"^- `(?P<name>[^`]+)`: (?P<places>.*)$")


def model_problems(model: Path) -> list[str]:
    """Why ``model`` is not a checkout of the pinned model; empty when it is."""
    pin = read_pin()
    problems = []
    done = subprocess.run(
        ["git", "-C", str(model), "rev-parse", "HEAD"], capture_output=True, text=True, check=False
    )
    if done.returncode != 0 or done.stdout.strip() != pin.commit:
        problems.append(f"{model} is not at the pinned commit {pin.commit} ({pin.tag})")
    source = model / pin.files[0].source
    if not source.is_file():
        problems.append(f"{source} is missing")
    elif hashlib.sha256(source.read_bytes()).hexdigest() != pin.files[0].source_sha256:
        problems.append(f"{source} does not hash to the pinned source sha256")
    if not (model / REPORT).is_file():
        problems.append(f"{model / REPORT} is missing")
    return problems


def absent_names(model: Path, protea: Path, ref: str) -> dict[str, dict[str, str]]:
    """The names the model's report finds absent at ``ref``, by kind, with their places."""
    done = subprocess.run(
        [
            sys.executable,
            str(model / REPORT),
            "--protea",
            str(protea),
            "--ref",
            ref,
            "--concepts",
            str(model / read_pin().files[0].source),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if done.returncode != 0:
        raise SystemExit(f"the model's report failed on {ref}: {done.stderr.strip()}")
    return parse_report(done.stdout)


def parse_report(text: str) -> dict[str, dict[str, str]]:
    """The absent names of a report, by kind: ``{"operation": {"name": "places"}}``."""
    found: dict[str, dict[str, str]] = defaultdict(dict)
    kind = None
    for line in text.splitlines():
        if line.startswith("## "):
            match = SECTION.match(line)
            kind = match.group("kind").lower() if match else None
            continue
        match = ABSENT.match(line)
        if kind is not None and match:
            found[kind][match.group("name")] = match.group("places")
    return dict(found)


def introduced(
    base: dict[str, dict[str, str]], head: dict[str, dict[str, str]]
) -> dict[str, dict[str, str]]:
    """The names absent at the head and not at the base, by kind."""
    new = {}
    for kind, names in head.items():
        added = {n: p for n, p in names.items() if n not in base.get(kind, {})}
        if added:
            new[kind] = added
    return new


def render(new: dict[str, dict[str, str]], base: str, head: str) -> str:
    pin = read_pin()
    count = sum(len(names) for names in new.values())
    lines = [
        "# Names gate: new names absent from the semantic model",
        "",
        f"Pinned model: {pin.tag} ({pin.commit[:8]}). Base {base}, head {head}.",
        "",
    ]
    if not count:
        lines.append(
            "No public name this pull request introduces is missing from the pinned model."
        )
        return "\n".join(lines) + "\n"
    lines += [
        f"{count} public name(s) this pull request introduces are not recorded in the pinned",
        "model. Each needs the author's acceptance and a model release before this merges",
        "(ADR-D67, decision 16; docs/source/architecture/naming.rst).",
        "",
    ]
    for kind, names in sorted(new.items()):
        lines += [f"## {kind.capitalize()}: {len(names)}", ""]
        lines += [f"- `{name}`: {places}" for name, places in sorted(names.items())]
        lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--model", type=Path, required=True, help="a checkout of the pinned tag")
    parser.add_argument("--base", required=True, help="the revision the pull request merges into")
    parser.add_argument("--head", required=True, help="the revision it brings")
    parser.add_argument("--protea", type=Path, default=ROOT, help="the PROTEA repository")
    parser.add_argument("--summary", type=Path, help="also append the report to this file")
    parser.add_argument("--strict", action="store_true", help="exit 1 when a name is introduced")
    args = parser.parse_args(argv)
    problems = model_problems(args.model)
    if problems:
        raise SystemExit("; ".join(problems))
    new = introduced(
        absent_names(args.model, args.protea, args.base),
        absent_names(args.model, args.protea, args.head),
    )
    text = render(new, args.base, args.head)
    sys.stdout.write(text)
    if args.summary:
        with args.summary.open("a", encoding="utf-8") as summary:
            summary.write(text)
    return 1 if args.strict and new else 0


if __name__ == "__main__":
    sys.exit(main())
