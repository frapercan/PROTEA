"""Rungs 2a and 2b through the image: a query scored from the donors its sequence hits (ADR-D70).

A bundle of a homology transfer holds what ``run_homology_transfer`` gathers at the cut
for the targets of the window the bundle was built for (:class:`Gathered`), in four
files:

- ``transfer-rule.json``: the rule and its variants (``rule``, ``identity``,
  ``denominator``, ``multiplicity``, ``hit_cap``), the ``self_exclusion`` and, as a
  record, the ``donor_policy`` the donors were admitted by;
- ``hits.parquet``: each target sequence's hits of the cut's homology table
  (``query_md5``, ``target_md5``, ``fident``, ``alnlen``, ``evalue``, ``bits``), the
  first ``hit_cap`` by bit score when the rule caps them;
- ``donors.parquet``: each admitted donor's state at t0 by the sequence it donates
  through (``md5``, ``accession``, ``go_id``, ``aspect``), roots out; a donor with no
  state does not vote and is not listed;
- ``sequences.parquet``: per sequence the transfer reads (``md5``, ``length``,
  ``self_bits``), its length when the rule reads global identity and its self score
  when the rule weighs by bit score.

THE APPLY. :func:`predict` reads each query's sequence md5 from its residues, gathers
the bundle's hits, donors, states and self scores as the native operation gathers them
from the store, and runs :func:`protea.core.homology.transfer.score_all`, the apply
``run_homology_transfer`` runs. A query whose sequence the bundle does not hold has no
hit and receives no row, and a query with an empty sequence is a target without a
sequence, as the native operation counts one. A query's rows read its own sequence's
hits, donors and states only.

Reads and writes the parquet with pyarrow, which the image installs.
"""

from __future__ import annotations

import hashlib
from collections import defaultdict
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.file_stage import read_record, write_record
from protea.core.homology.transfer import (
    DonorRows,
    Gathered,
    Hit,
    TransferRule,
    rule_code,
    score_all,
)
from protea.core.method_runtime.bundle import INPUTS_FILE
from protea.core.method_runtime.contract import BundleRefused
from protea.core.row_alignment import lookup_by

RULE_FILE = "transfer-rule.json"
HITS_FILE = "hits.parquet"
DONORS_FILE = "donors.parquet"
SEQUENCES_FILE = "sequences.parquet"
#: The bundle's files, in the order a bundle lists them.
FILES: tuple[str, ...] = (RULE_FILE, HITS_FILE, DONORS_FILE, SEQUENCES_FILE)

#: One row: the target, the GO id, its aspect and the score.
Row = tuple[str, str, str, float]


def rule_document(
    rule: TransferRule, self_exclusion: str, donor_policy: Mapping[str, Any]
) -> dict[str, Any]:
    """What ``transfer-rule.json`` holds."""
    return {
        "rule": rule.rule,
        "identity": rule.identity,
        "denominator": rule.denominator,
        "multiplicity": rule.multiplicity,
        "hit_cap": rule.hit_cap,
        "self_exclusion": self_exclusion,
        "donor_policy": dict(donor_policy),
    }


def write_transfer_inputs(
    folder: Path,
    data: Gathered,
    rule: TransferRule,
    self_exclusion: str,
    donor_policy: Mapping[str, Any],
) -> dict[str, Path]:
    """The four files of a bundle, from what a native run gathered; their paths by name."""
    folder.mkdir(parents=True, exist_ok=True)
    write_record(folder / RULE_FILE, rule_document(rule, self_exclusion, donor_policy))
    hits = [(query, hit) for query in sorted(data.hits) for hit in data.hits[query]]
    pq.write_table(
        pa.table(
            {
                "query_md5": pa.array([q for q, _ in hits], pa.string()),
                "target_md5": pa.array([h.md5 for _, h in hits], pa.string()),
                "fident": pa.array([h.fident for _, h in hits], pa.float64()),
                "alnlen": pa.array([h.alnlen for _, h in hits], pa.int64()),
                "evalue": pa.array([h.evalue for _, h in hits], pa.float64()),
                "bits": pa.array([h.bits for _, h in hits], pa.float64()),
            }
        ),
        folder / HITS_FILE,
        compression="zstd",
    )
    states, go_ids, aspects = data.states
    donors = [
        (md5, accession, term)
        for md5 in sorted(data.donors)
        for accession in data.donors[md5]
        if states.get(accession)
        for term in sorted(states[accession])
    ]
    pq.write_table(
        pa.table(
            {
                "md5": pa.array([m for m, _, _ in donors], pa.string()),
                "accession": pa.array([a for _, a, _ in donors], pa.string()),
                "go_id": pa.array([go_ids[t] for _, _, t in donors], pa.string()),
                "aspect": pa.array([aspects[t] for _, _, t in donors], pa.string()),
            }
        ),
        folder / DONORS_FILE,
        compression="zstd",
    )
    self_bits = data.self_bits or {}
    md5s = sorted(set(data.lengths) | set(self_bits))
    pq.write_table(
        pa.table(
            {
                "md5": pa.array(md5s, pa.string()),
                "length": pa.array([data.lengths.get(m) for m in md5s], pa.int64()),
                "self_bits": pa.array([self_bits.get(m) for m in md5s], pa.float64()),
            }
        ),
        folder / SEQUENCES_FILE,
        compression="zstd",
    )
    return {name: folder / name for name in FILES}


def read_rule(bundle: Path, native_code: str) -> tuple[TransferRule, str]:
    """The rule and the self exclusion a bundle holds, refused unless it is the rule of the
    native method its image-run method reproduces (``native_code``)."""
    document = read_record(bundle / RULE_FILE)
    rule = TransferRule(
        document["rule"],
        document.get("identity"),
        document.get("denominator"),
        document.get("multiplicity", "accession"),
        document.get("hit_cap"),
    )
    if rule_code(rule) != native_code:
        code = str(read_record(bundle / INPUTS_FILE)["method"])
        raise BundleRefused(
            f"the bundle of {code} holds the rule of {rule_code(rule)}, and {code} reproduces "
            f"{native_code}: a bundle applies the rule of the native method its code reproduces"
        )
    exclusion = str(document["self_exclusion"])
    if exclusion not in ("accession", "sequence"):
        raise BundleRefused(f"the self exclusion {exclusion!r} is neither accession nor sequence")
    return rule, exclusion


def _hits(bundle: Path, wanted: set[str], hit_cap: int | None) -> dict[str, list[Hit]]:
    """The bundle's hits of the wanted sequences, best bit score first, ``hit_cap`` kept."""
    table = pq.read_table(bundle / HITS_FILE)
    found: dict[str, list[Hit]] = defaultdict(list)
    columns = [
        table.column(name).to_pylist()
        for name in ("query_md5", "target_md5", "fident", "alnlen", "evalue", "bits")
    ]
    for query, target, fident, alnlen, evalue, bits in zip(*columns, strict=True):
        if query in wanted:
            found[query].append(Hit(target, float(fident), int(alnlen), bits, evalue, False))
    ordered = {
        query: sorted(hits, key=lambda h: (-(h.bits or 0.0), h.md5))
        for query, hits in found.items()
    }
    if hit_cap is None:
        return ordered
    return {query: hits[:hit_cap] for query, hits in ordered.items()}


def _donors(bundle: Path) -> tuple[dict[str, list[str]], DonorRows]:
    """The donors behind each sequence and their states as term indices over sorted GO ids."""
    table = pq.read_table(bundle / DONORS_FILE)
    md5s, accessions, go_ids, aspects = (
        table.column(name).to_pylist() for name in ("md5", "accession", "go_id", "aspect")
    )
    pairs = set(zip(go_ids, aspects, strict=True))
    aspect_of = {
        go_id: aspect
        for go_id, (_, aspect) in lookup_by(
            pairs, lambda pair: pair[0], context=f"the aspects of {DONORS_FILE}"
        ).items()
    }
    terms = sorted(aspect_of)
    index = {go_id: i for i, go_id in enumerate(terms)}
    donors: dict[str, list[str]] = defaultdict(list)
    states: dict[str, set[int]] = defaultdict(set)
    for md5, accession, go_id in zip(md5s, accessions, go_ids, strict=True):
        if accession not in states:
            donors[md5].append(accession)
        states[accession].add(index[go_id])
    return (
        {md5: sorted(found) for md5, found in donors.items()},
        DonorRows(
            {a: frozenset(found) for a, found in states.items()},
            terms,
            [aspect_of[go_id] for go_id in terms],
        ),
    )


def _sequences(bundle: Path) -> tuple[dict[str, int], dict[str, float]]:
    table = pq.read_table(bundle / SEQUENCES_FILE)
    md5s, lengths, bits = (
        table.column(name).to_pylist() for name in ("md5", "length", "self_bits")
    )
    return (
        {m: int(n) for m, n in zip(md5s, lengths, strict=True) if n is not None},
        {m: float(b) for m, b in zip(md5s, bits, strict=True) if b is not None},
    )


def read_transfer_inputs(
    bundle: Path, queries: Mapping[str, str], native_code: str
) -> tuple[Gathered, TransferRule, str]:
    """What the native operation would gather for these queries, read from the bundle."""
    rule, exclusion = read_rule(bundle, native_code)
    md5_of = {
        accession: hashlib.md5(sequence.encode(), usedforsecurity=False).hexdigest()
        for accession, sequence in queries.items()
        if sequence
    }
    donors, states = _donors(bundle)
    lengths, self_bits = _sequences(bundle)
    if rule.identity == "global":
        # A query's own residues give its length, which global identity reads: the photo's
        # sequence for a target the bundle holds, its own for any other.
        for accession, md5 in md5_of.items():
            lengths.setdefault(md5, len(queries[accession]))
    data = Gathered(
        targets=list(queries),
        md5_of=md5_of,
        hits=_hits(bundle, set(md5_of.values()), rule.hit_cap),
        donors=donors,
        states=states,
        self_bits=self_bits if rule.is_vote else None,
        lengths=lengths,
    )
    return data, rule, exclusion


def transfer_rows(data: Gathered, rule: TransferRule, self_exclusion: str) -> Iterator[Row]:
    """Each scored (target, term) of the apply as a prediction row."""
    go_ids, aspects = data.states.go_ids, data.states.aspects
    for accession, _voters, terms in score_all(data, rule, self_exclusion):
        for term in terms:
            yield accession, go_ids[term.term], aspects[term.term], term.score


def predict(bundle: Path, queries: Mapping[str, str], *, native_code: str) -> Iterator[Row]:
    """Rungs 2a and 2b's predict path: the apply on what the bundle holds for these queries.

    ``native_code`` is the native method the image-run method reproduces, which its
    declaration binds: the bundle must hold that method's rule.
    """
    data, rule, exclusion = read_transfer_inputs(bundle, queries, native_code)
    return transfer_rows(data, rule, exclusion)


__all__ = [
    "DONORS_FILE",
    "FILES",
    "HITS_FILE",
    "RULE_FILE",
    "SEQUENCES_FILE",
    "Row",
    "predict",
    "read_rule",
    "read_transfer_inputs",
    "rule_document",
    "transfer_rows",
    "write_transfer_inputs",
]
