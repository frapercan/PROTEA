"""The predict paths of rungs 0, 1, 2a and 2b, run in-process through the image's verbs.

Each declared method's predict path reads its bundle and calls the one apply its native
operation calls (ADR-D70). Here each bundle is built from synthetic files, as the image's
``build`` verb builds one, and run through ``verbs.predict`` as the image runs it:

- the rows are the apply's rows on the same inputs, written in the platform form;
- a query's rows depend on that query alone: 120 queries, and any subset of them gives
  the whole run's rows restricted to it;
- two runs write the same bytes;
- a bundle whose files disagree with its method is refused.
"""

from __future__ import annotations

import dataclasses
import hashlib
from collections.abc import Mapping
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core.homology.transfer import DonorRows, Gathered, Hit, TransferRule
from protea.core.method_runtime import homology_transfer, own_annotations, term_frequency, verbs
from protea.core.method_runtime.bundle import (
    BundleInput,
    InputsManifest,
    build_bundle,
    write_inputs_manifest,
)
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.methods import DECLARED, declaration
from protea.core.method_runtime.parity import canonical_sha256

SNAPSHOT = "5c1a2b3c-0000-4000-8000-000000000211"
PHOTO = "cut_photo:4f2c6f0e-8a5b-4b0e-9a3e-2d6f1c0b7a11"


def _bundle(folder: Path, code: str, files: Mapping[str, Path]) -> Path:
    """Build ``code``'s bundle from these files, as the image's build verb does."""
    inputs = folder / "inputs"
    inputs.mkdir(parents=True)
    listed = []
    for path, source in files.items():
        (inputs / path).write_bytes(source.read_bytes())
        blob = source.read_bytes()
        listed.append(BundleInput(path, hashlib.sha256(blob).hexdigest(), len(blob), (PHOTO,)))
    manifest = write_inputs_manifest(inputs, InputsManifest(code, 211, SNAPSHOT, tuple(listed)))
    build_bundle(manifest, folder / "bundle", declaration(code))
    return folder / "bundle"


def _queries(path: Path, queries: Mapping[str, str]) -> Path:
    path.write_text("".join(f">{a}\n" + (f"{s}\n" if s else "") for a, s in queries.items()))
    return path


def _predict(bundle: Path, folder: Path, queries: Mapping[str, str]) -> tuple[list[tuple], bytes]:
    """Run predict on the queries; the rows it wrote, and the TSV's bytes."""
    folder.mkdir(parents=True, exist_ok=True)
    tsv = folder / "predictions.tsv"
    verbs.predict(bundle, _queries(folder / "queries.fasta", queries), tsv)
    lines = tsv.read_text().splitlines()[1:]
    rows = [(p, g, a, float(s)) for p, g, a, s in (line.split("\t") for line in lines)]
    return rows, tsv.read_bytes()


def _independent(bundle: Path, tmp: Path, queries: Mapping[str, str]) -> list[tuple]:
    """Every query's rows read alone equal the whole run's; two runs write the same bytes."""
    rows, first = _predict(bundle, tmp / "all", queries)
    _, again = _predict(bundle, tmp / "again", queries)
    assert first == again
    accessions = list(queries)
    for name, part in (("head", accessions[:100]), ("odd", accessions[1::2])):
        alone, _ = _predict(bundle, tmp / name, {a: queries[a] for a in part})
        assert canonical_sha256(alone) == canonical_sha256(rows, set(part))
    return rows


# Rung 0 -------------------------------------------------------------------------------


def _count_table(path: Path) -> Path:
    """A count table as run_term_frequency writes it: a counted term may have no score."""
    table = pa.table(
        {
            "go_id": ["GO:0000001", "GO:0000003", "GO:0000004", "GO:0000099"],
            "aspect": ["P", "F", "C", "P"],
            "proteins": pa.array([3, 2, 1, 1], pa.int64()),
            "denominator": pa.array([7, 7, 7, 7], pa.int64()),
            "score": pa.array([3 / 7, 2 / 7, 1 / 7, None], pa.float64()),
        }
    )
    pq.write_table(table, path, compression="zstd")
    return path


@pytest.mark.parametrize(
    "code", [c for c in DECLARED if c.startswith("term-frequency-")], ids=lambda c: c
)
def test_term_frequency_gives_every_query_the_vector(tmp_path: Path, code: str) -> None:
    table = _count_table(tmp_path / "table.parquet")
    bundle = _bundle(tmp_path / "b", code, {"term-frequency.parquet": table})
    queries = {f"Q{i:03d}": "MKV" * (i % 3) for i in range(120)}
    rows = _independent(bundle, tmp_path, queries)
    vector = term_frequency.read_vector(table)
    assert rows == [
        (q, g, a, float(f"{s:.9g}"))
        for q, g, a, s in term_frequency.vector_rows(vector.scores, vector.aspect_of, queries)
    ]
    assert len(rows) == 120 * 3 and not any(g == "GO:0000099" for _, g, _, _ in rows)


# Rung 1 -------------------------------------------------------------------------------

OWN = {
    "T1": [
        own_annotations.OwnTerm("GO:0000001", "P", ("IEA",), 1 << 3),
        own_annotations.OwnTerm("GO:0000004", "C", ("ISS",), 1 << 1),
    ],
    "T2": [own_annotations.OwnTerm("GO:0000006", "F", ("IBA", "IEA"), 0b1100)],
}


def test_own_terms_are_written_and_read_back_as_they_were() -> None:
    import tempfile

    with tempfile.TemporaryDirectory(dir=Path(__file__).parent) as folder:
        path = Path(folder) / "own.parquet"
        own_annotations.write_own_terms(path, OWN)
        assert own_annotations.read_own_terms(path) == OWN
    unmasked = {"T9": [own_annotations.OwnTerm("GO:1", "P", (), None)]}
    rows = list(own_annotations.own_annotation_rows(unmasked, ["T9"]))
    assert rows == [("T9", "GO:1", "P", 1.0, {"own": True, "aspect": "P", "codes": []})]


@pytest.mark.parametrize(
    "code", [c for c in DECLARED if c.startswith("own-annotations-")], ids=lambda c: c
)
def test_own_annotations_give_each_query_its_own_terms(tmp_path: Path, code: str) -> None:
    table = tmp_path / own_annotations.OWN_TERMS_TABLE
    terms = {**OWN, **{f"Q{i:03d}": OWN["T1"][: i % 3] for i in range(118)}}
    own_annotations.write_own_terms(table, terms)
    bundle = _bundle(tmp_path / "b", code, {own_annotations.OWN_TERMS_TABLE: table})
    queries = {a: "M" for a in [*sorted(terms), "NOT-IN-THE-BUNDLE"]}
    rows = _independent(bundle, tmp_path, queries)
    assert rows == [
        (t, g, a, s) for t, g, a, s, _ in own_annotations.own_annotation_rows(terms, queries)
    ]
    assert ("T2", "GO:0000006", "F", 1.0) in rows
    assert not any(p == "NOT-IN-THE-BUNDLE" for p, *_ in rows)


# Rungs 2a and 2b ----------------------------------------------------------------------


def _md5(sequence: str) -> str:
    return hashlib.md5(sequence.encode()).hexdigest()


SEQUENCES = {f"Q{i:03d}": "M" + "ACDEFGHIKL"[i % 10] * (40 + i % 7) for i in range(120)}
SEQUENCES["Q010"] = SEQUENCES["Q000"]
DONOR_SEQUENCES = {f"D{i}": "M" + "W" * (30 + i) for i in range(6)}


def _gathered() -> Gathered:
    """What a native run would gather for 120 targets: hits, twins, donors and states."""
    md5_of = {a: _md5(s) for a, s in SEQUENCES.items()}
    donors_md5 = {a: _md5(s) for a, s in DONOR_SEQUENCES.items()}
    hits = {
        md5: [
            Hit(donors_md5[f"D{(i + k) % 6}"], 0.3 + 0.1 * k, 50 + k, 40.0 + 7 * k + i, 1e-9, False)
            for k in range(3)
        ]
        for i, md5 in enumerate(sorted(set(md5_of.values())))
    }
    go_ids = ["GO:0000001", "GO:0000003", "GO:0000004", "GO:0000006"]
    aspects = ["P", "F", "C", "F"]
    states = {f"D{i}": frozenset({i % 4, (i + 1) % 4}) for i in range(6)}
    # Q000 and Q010 share a sequence: each is the other's twin.
    states |= {"Q000": frozenset({0}), "Q010": frozenset({2, 3})}
    donors = {md5: [a] for a, md5 in donors_md5.items()}
    donors[md5_of["Q000"]] = ["Q000", "Q010"]
    lengths = {m: 41 for m in set(md5_of.values()) | set(donors_md5.values())}
    # Every sequence has a self score but three: the last three by md5, never the twins'
    # (a twin without a self score sits out a vote, and the twin test needs it to vote).
    # Sorted, so which three does not depend on the process's hash seed.
    self_bits = {
        m: 90.0 for m in [md5_of["Q000"], *sorted(set(md5_of.values()) - {md5_of["Q000"]})[:-3]]
    }
    return Gathered(
        targets=sorted(SEQUENCES),
        md5_of=md5_of,
        hits=hits,
        donors=donors,
        states=DonorRows(states, go_ids, aspects),
        self_bits=self_bits,
        lengths=lengths,
    )


#: The rule of each native homology code the runtime's methods reproduce.
RULE_OF = {
    "homology-top-hit": TransferRule("top_hit_identity", "local"),
    "homology-bits": TransferRule("bitscore_vote", None, "any_aspect"),
    "homology-bits-identity": TransferRule("bitscore_identity_vote", "global", "any_aspect"),
    "homology-bits-identity-same-aspect": TransferRule(
        "bitscore_identity_vote", "global", "same_aspect"
    ),
    "homology-bits-identity-top-100": TransferRule(
        "bitscore_identity_vote", "global", "any_aspect", hit_cap=100
    ),
}
#: Every declared image-run code of a homology transfer, with the rule it reproduces: the
#: arms named by their donors share the rule of their native code.
RULES = {
    code: RULE_OF[declared.reproduces]
    for code, declared in DECLARED.items()
    if declared.reproduces.startswith("homology-")
}


def test_every_declared_homology_method_has_its_rule() -> None:
    assert set(RULE_OF) == {d.reproduces for c, d in DECLARED.items() if c in RULES}
    assert len(RULES) == 15


@pytest.mark.parametrize("code", sorted(RULES))
def test_a_homology_bundle_scores_as_the_native_apply(tmp_path: Path, code: str) -> None:
    rule, data = RULES[code], _gathered()
    if not rule.is_vote:
        data = dataclasses.replace(data, self_bits=None)
    files = homology_transfer.write_transfer_inputs(
        tmp_path / "files", data, rule, "accession", {"donor_set_id": None}
    )
    bundle = _bundle(tmp_path / "b", code, files)
    queries = {**SEQUENCES, "NO-SEQUENCE": "", "UNKNOWN": "MPPPP"}
    rows = _independent(bundle, tmp_path, queries)
    native = list(homology_transfer.transfer_rows(data, rule, "accession"))
    assert canonical_sha256(rows) == canonical_sha256(native) and len(rows) > 100
    assert {p for p, *_ in rows} >= {"Q000", "Q010"}
    assert not any(p in ("NO-SEQUENCE", "UNKNOWN") for p, *_ in rows)


def test_a_bundle_whose_rule_is_not_its_codes_is_refused(tmp_path: Path) -> None:
    data = _gathered()
    files = homology_transfer.write_transfer_inputs(
        tmp_path / "files", data, RULES["homology-bits-container"], "accession", {}
    )
    bundle = _bundle(tmp_path / "b", "top-hit-211-reviewed-experimental-truth-container", files)
    with pytest.raises(BundleRefused, match="holds the rule of homology-bits, and"):
        _predict(bundle, tmp_path / "run", {"Q000": SEQUENCES["Q000"]})


def test_sequence_exclusion_takes_the_twin_out(tmp_path: Path) -> None:
    data, rule = _gathered(), RULES["homology-bits-container"]
    found: dict[str, list[tuple]] = {}
    for exclusion in ("accession", "sequence"):
        files = homology_transfer.write_transfer_inputs(
            tmp_path / exclusion, data, rule, exclusion, {}
        )
        bundle = _bundle(tmp_path / f"b-{exclusion}", "homology-bits-container", files)
        rows, _ = _predict(bundle, tmp_path / f"run-{exclusion}", {"Q000": SEQUENCES["Q000"]})
        native = list(homology_transfer.transfer_rows(data, rule, exclusion))
        assert canonical_sha256(rows) == canonical_sha256(native, {"Q000"})
        found[exclusion] = rows
    assert found["accession"] != found["sequence"], "the twin Q010 votes for Q000 by accession"
