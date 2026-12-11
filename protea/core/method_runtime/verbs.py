"""The three verbs of the method runtime image, and its one entry point.

``python -m protea.core.method_runtime <verb>``, the image's entry point (ADR-D70):

``describe [--method CODE] [--bundle DIR]``
    Without a method, the codes this revision's runtime declares one by one (a fit of
    the own-annotation ranker is declared by the form of its code, which ``--method``
    answers for). With one, the method's document: the contract version, the revision
    seal, the method (code, family, runtime, whether it explains), the files its bundle
    holds and what each is, the device it runs on, its determinism class and the
    prediction file's columns. With a bundle, the bundle is verified first and its root
    sha256, its instance and its files are added. Reads nothing but the image and the
    bundle.

``build --method CODE --inputs DIR/manifest.json --out DIR``
    Packages the inputs the manifest lists into a bundle and prints its record
    (:func:`protea.core.method_runtime.bundle.build_bundle`). Never fits: a bundle
    holds the outputs of a fit registered on the platform, or label-free inputs.

``predict --bundle DIR --query_file FASTA --output TSV [--method_id UUID]``
    Verifies the bundle before it reads a query, runs the method's predict path on
    the queries and writes the platform form: a TSV with a header (protein, go_id,
    aspect, score, the score at nine significant digits) and, beside it, the record
    of the run (``predictions.json`` for ``predictions.tsv``): the method's code as
    its name, the instance release as its cut, the method id when the caller gives
    it, the bundle's root sha256, the query file and its sha256, the TSV's sha256 and
    rows, how many queries were read and how many received a row, and the revision
    seal.

No verb opens a network connection. Exit status: 0 done, 1 refused (the reason on
standard error), 2 a call the command line does not take.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from protea.core.file_stage import file_sha256, write_record
from protea.core.method_runtime.bundle import build_bundle, verify_bundle
from protea.core.method_runtime.contract import (
    CONTRACT_VERSION,
    PREDICTION_COLUMNS,
    SCORE_SIGNIFICANT_DIGITS,
    BundleRefused,
    revision_seal,
    score_text,
)
from protea.core.method_runtime.methods import DECLARED, Predictor, declaration

#: The determinism class every method of this revision declares: the same bundle and
#: queries give the same bytes, and a query's rows do not depend on the other queries.
#: The image's tests check both; neither is a promise.
SAME_BYTES = "same-bytes"
#: The aspects a prediction row may carry.
ASPECTS: frozenset[str] = frozenset({"P", "F", "C"})


def describe_document(code: str | None, bundle: Path | None) -> dict[str, Any]:
    """The ``describe`` document (see the module docstring)."""
    head = {"contract_version": CONTRACT_VERSION, "revision_seal": revision_seal()}
    verified = verify_bundle(bundle) if bundle is not None else None
    if verified is not None:
        built_for = str(verified.record["method"]["code"])
        if code is not None and code != built_for:
            raise BundleRefused(f"the bundle was built for {built_for!r}, not for {code!r}")
        code = built_for
    if code is None:
        return {**head, "methods": sorted(DECLARED)}
    document = {
        **head,
        **declaration(code).document(),
        "determinism": SAME_BYTES,
        "output": {
            "columns": list(PREDICTION_COLUMNS),
            "score_significant_digits": SCORE_SIGNIFICANT_DIGITS,
        },
    }
    if verified is not None:
        document["bundle"] = {
            "bundle_sha256": verified.record["bundle_sha256"],
            "instance": verified.inputs.document()["instance"],
            "files": verified.record["files"],
        }
    return document


def read_queries(path: Path) -> dict[str, str]:
    """The query FASTA as accession to sequence, in file order.

    The accession is a header's first word, or the part between its first two bars in
    UniProt's ``db|ACCESSION|name`` form. A repeated accession is refused: a row names
    its protein, so two queries under one name could not be told apart.
    """
    queries: dict[str, list[str]] = {}
    current: list[str] | None = None
    with path.open(encoding="ascii", errors="strict") as handle:
        for raw in handle:
            line = raw.strip()
            if line.startswith(">"):
                words = line[1:].split()
                head = words[0] if words else ""
                parts = head.split("|")
                accession = parts[1] if len(parts) >= 3 else head
                if not accession or accession in queries:
                    raise BundleRefused(f"{path} names the query {accession!r} twice or not at all")
                current = queries[accession] = []
            elif line and current is not None:
                current.append(line.upper())
    return {accession: "".join(lines) for accession, lines in queries.items()}


def _checked_row(row: Sequence[Any], queries: Mapping[str, str]) -> str:
    """One prediction row as a TSV line, refused unless it answers a query with a score."""
    protein, go_id, aspect, score = row
    if protein not in queries:
        raise BundleRefused(f"the method wrote a row for {protein!r}, which no query names")
    if aspect not in ASPECTS:
        raise BundleRefused(f"the row ({protein}, {go_id}) has the aspect {aspect!r}")
    value = float(score)
    if not (math.isfinite(value) and 0.0 <= value <= 1.0):
        raise BundleRefused(f"the row ({protein}, {go_id}) has the score {score!r}")
    return f"{protein}\t{go_id}\t{aspect}\t{score_text(value)}\n"


def predict(
    bundle: Path,
    query_file: Path,
    output: Path,
    method_id: str | None = None,
    predictor: Predictor | None = None,
) -> dict[str, Any]:
    """Run a method from its bundle on the queries; returns the record written beside the TSV.

    ``predictor`` replaces the method's declared predict path (a test's toy method);
    without one, the declaration's is used, and a method declared without a predict
    path is refused before any query is read.
    """
    verified = verify_bundle(bundle)
    code = str(verified.record["method"]["code"])
    run = predictor or declaration(code).predict
    if run is None:
        raise BundleRefused(f"this revision's runtime has no predict path for {code}")
    queries = read_queries(query_file)
    output.parent.mkdir(parents=True, exist_ok=True)
    rows, answered = 0, set[str]()
    with output.open("w", encoding="ascii", newline="\n") as handle:
        handle.write("\t".join(PREDICTION_COLUMNS) + "\n")
        for row in run(bundle, queries):
            handle.write(_checked_row(row, queries))
            rows += 1
            answered.add(row[0])
    record = {
        "contract_version": CONTRACT_VERSION,
        "name": code,
        "cut": verified.inputs.release,
        "method_id": method_id,
        "bundle_sha256": verified.record["bundle_sha256"],
        "query_file": [str(query_file), file_sha256(query_file)],
        "predictions": {"sha256": file_sha256(output), "rows": rows},
        "queries": {"read": len(queries), "with_rows": len(answered)},
        "revision_seal": revision_seal(),
    }
    write_record(output.with_suffix(".json"), record)
    return record


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m protea.core.method_runtime",
        description="The method runtime's three verbs (ADR-D70).",
    )
    verbs = parser.add_subparsers(dest="verb", required=True)
    describe = verbs.add_parser("describe", help="what the runtime or a method declares")
    describe.add_argument("--method", default=None)
    describe.add_argument("--bundle", type=Path, default=None)
    build = verbs.add_parser("build", help="package an inputs folder into a bundle")
    build.add_argument("--method", required=True)
    build.add_argument("--inputs", type=Path, required=True, help="the inputs manifest")
    build.add_argument("--out", type=Path, required=True)
    run = verbs.add_parser("predict", help="run a method from its bundle on a query FASTA")
    run.add_argument("--bundle", type=Path, required=True)
    run.add_argument("--query_file", type=Path, required=True)
    run.add_argument("--output", type=Path, required=True)
    run.add_argument("--method_id", default=None)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """The entry point: 0 done, 1 refused, 2 a call the command line does not take."""
    args = _parser().parse_args(argv)
    try:
        if args.verb == "describe":
            document = describe_document(args.method, args.bundle)
        elif args.verb == "build":
            document = build_bundle(args.inputs, args.out, declaration(args.method))
        else:
            document = predict(args.bundle, args.query_file, args.output, args.method_id)
    except (BundleRefused, OSError, ValueError) as refused:
        print(f"{args.verb}: refused: {refused}", file=sys.stderr, flush=True)
        return 1
    print(json.dumps(document, indent=2, sort_keys=True), flush=True)
    return 0


__all__ = ["ASPECTS", "SAME_BYTES", "describe_document", "main", "predict", "read_queries"]
