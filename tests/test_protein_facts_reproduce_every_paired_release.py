"""Invariant 43: every paired flat file reproduced.

At each paired release the store holds exactly the facts its flat-file pass wrote, so the
counts per family equal the parse; it holds Swiss-Prot entries only (an accession the
release's flat file does not hold never reads from Swiss-Prot); and a fact seen through a
GAF comes only from the rows, at that snapshot, of a member outside Swiss-Prot. A release
whose pass counted other facts, and a Swiss-Prot member the paired flat file lacks, refuse
the store.
"""

from __future__ import annotations

import json
import re
from collections import Counter
from pathlib import Path

import pyarrow.parquet as pq

from protea.core.protein_facts.families import family_name, with_from_fact
from protea.core.protein_facts.files import FACTS, SEEN
from protea.core.protein_facts.read import facts_at, open_store, present
from tests.helpers.protein_facts_photos import (
    A0,
    N7,
    P1,
    P1_NEW_FAMILIES,
    P1_OLD_FAMILIES,
    R6,
    build,
    scenario,
    write_list,
)


def _at(path: Path, ordinal: int) -> set[tuple[str, int, str]]:
    return {
        (row["accession"], row["family"], row["value"])
        for row in pq.read_table(path).to_pylist()
        if present(row["presence_low"], row["presence_high"], ordinal)
    }


def _pass_folder(list_path: Path, release: int) -> Path:
    declared = json.loads(list_path.read_text())
    entry = next(e for e in declared["snapshots"] if e["release"] == release)
    return Path(entry.get("flat_file_pass") or entry["photo"])


def test_protein_facts_reproduce_every_paired_release(tmp_path: Path) -> None:
    specs = scenario()
    list_path = write_list(tmp_path, 183, specs)
    folder, manifest = build(tmp_path, list_path)
    assert manifest["status"] == "complete", manifest["refusals"]
    store = open_store(folder)
    first_paired = {}
    for spec in specs:
        first_paired.setdefault(spec.uniprot.release, spec.release)
    for release in store.releases:
        pass_folder = _pass_folder(list_path, first_paired[release["release"]])
        held = _at(folder / FACTS, release["ordinal"])
        written = pq.read_table(pass_folder / "protein_facts.parquet").to_pylist()
        assert held == {(r["accession"], r["family"], r["value"]) for r in written}
        # The counts per family equal the parse: the pass's own count, and the store's.
        record = manifest["uniprot_releases"][release["ordinal"]]
        parsed = json.loads((pass_folder / "secondaries.json").read_text())["protein_facts"]
        counted = Counter(family_name(family) for _, family, _ in held)
        assert record["facts_by_family_stored"] == dict(counted) == parsed["by_family"]
        assert record["reproduced"]
        # Swiss-Prot entries only: the accessions are the flat file's primary accessions.
        existence = (pass_folder / "protein_existence.tsv").read_text().splitlines()[1:]
        assert {accession for accession, _, _ in held} == {
            line.split("\t")[0] for line in existence
        }
    # The hand counts of the old and the current layouts.
    for release, expected in ((160, P1_OLD_FAMILIES), (183, P1_NEW_FAMILIES)):
        facts = facts_at(store, release, [P1])["proteins"][P1]
        assert facts["source"] == "swiss_prot"
        assert dict(Counter(family for family, _ in facts["facts"])) == expected


def test_facts_seen_through_a_gaf_come_only_from_member_rows_at_their_snapshot(
    tmp_path: Path,
) -> None:
    specs = scenario()
    folder, _ = build(tmp_path, write_list(tmp_path, 183, specs))
    store = open_store(folder)
    for spec in specs:
        expected = set()
        for accession, _code, with_from in spec.rows:
            if accession in spec.swiss_prot:
                continue
            for entry in re.split(r"[|,]", with_from):
                fact = with_from_fact(entry)
                if fact is not None:
                    expected.add((accession, *fact))
        assert _at(folder / SEEN, store.snapshot(spec.release)["ordinal"]) == expected
    # N77777 is seen at 172 only; R66666's rows name nothing a family reads: masked.
    assert facts_at(store, 172, [N7])["proteins"][N7]["source"] == "seen_through_gaf"
    assert facts_at(store, 183, [N7])["proteins"][N7]["source"] == "masked"
    assert facts_at(store, 165, [R6])["proteins"][R6]["source"] == "masked"
    # P11111's own electronic row names InterPro, but P11111 reads from Swiss-Prot only.
    seen_accessions = {accession for accession, _, _ in _at(folder / SEEN, 0)}
    assert P1 not in seen_accessions and A0 in seen_accessions
    record = {s["release"]: s for s in store.manifest["snapshots"]}[165]
    assert (record["members"], record["seen_through_gaf"], record["masked"]) == (5, 1, 1)
    assert record["mask_rate"] == 0.2
    # The entries no family reads are counted by database, outside members' rows only.
    assert record["with_from_unread"] == {"Ensembl": 1, "UniProtKB": 1}
    last = {s["release"]: s for s in store.manifest["snapshots"]}[183]
    assert last["with_from_unread"] == {"UniProtKB": 1}


def test_a_release_whose_pass_counted_other_facts_refuses_the_store(tmp_path: Path) -> None:
    list_path = write_list(tmp_path, 183, scenario())
    record_path = _pass_folder(list_path, 172) / "secondaries.json"
    record = json.loads(record_path.read_text())
    record["protein_facts"]["by_family"]["keyword"] += 1
    record_path.write_text(json.dumps(record))
    _, manifest = build(tmp_path, list_path)
    assert manifest["status"] == "refused"
    assert manifest["refusals"]["releases_not_reproduced"] == ["2017_10"]


def test_a_swiss_prot_member_the_flat_file_lacks_refuses_the_store(tmp_path: Path) -> None:
    specs = scenario()
    specs[2].swiss_prot.append("Z99999")
    specs[2].rows.append(("Z99999", "IDA", ""))
    _, manifest = build(tmp_path, write_list(tmp_path, 183, specs))
    assert manifest["status"] == "refused"
    assert manifest["refusals"]["swiss_prot_members_without_facts"] == [172]
