"""Invariant 44: prefix and instance view on the UniProt axis (invariants 6 and 7 extended).

Prefix: every reading at a snapshot is byte-identical after a random flip of every bit
of a later paired release (the Swiss-Prot facts) and of every bit of a later snapshot (the
facts seen through a GAF). Instance view: the store's view at a snapshot t equals, file by
file and byte for byte, the store built with mark t from the same list, with the same
records and the same readings, at every t, including a snapshot that shares its paired
release with a later one.
"""

from __future__ import annotations

import random
import shutil
from dataclasses import replace
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core.protein_facts.build import main
from protea.core.protein_facts.files import FACTS, SEEN
from protea.core.protein_facts.read import ProteinFactsStore, dumps, facts_at, open_store
from protea.core.protein_facts.view import compare_view
from tests.helpers.protein_facts_photos import (
    A0,
    N7,
    O3,
    P1,
    Q2,
    R6,
    build,
    scenario,
    write_list,
)

ACCESSIONS = [P1, Q2, O3, A0, N7, R6]


def _flip_above(path: Path, ordinal: int, seed: int) -> None:
    table = pq.read_table(path)
    draw = random.Random(seed)
    low, high = [], []
    for word_low, word_high in zip(
        table.column("presence_low").to_pylist(),
        table.column("presence_high").to_pylist(),
        strict=True,
    ):
        presence = word_low | (word_high << 64)
        for bit in range(ordinal + 1, 128):
            if draw.random() < 0.5:
                presence ^= 1 << bit
        low.append(presence & ((1 << 64) - 1))
        high.append(presence >> 64)
    for name, words in (("presence_low", low), ("presence_high", high)):
        index = table.schema.get_field_index(name)
        table = table.set_column(index, name, pa.array(words, pa.uint64()))
    pq.write_table(table, path)


def _flipped(store: ProteinFactsStore, release: int, target: Path) -> ProteinFactsStore:
    row = store.snapshot(release)
    shutil.copytree(store.folder, target)
    _flip_above(target / FACTS, int(row["uniprot_ordinal"]), release)
    _flip_above(target / SEEN, int(row["ordinal"]), release + 1)
    return replace(store, folder=target)


def test_protein_facts_prefix_and_instance_view_on_the_uniprot_axis(tmp_path: Path) -> None:
    list_path = write_list(tmp_path, 183, scenario())
    folder, _ = build(tmp_path, list_path)
    store = open_store(folder)
    for release in (160, 165, 172):
        flipped = _flipped(store, release, tmp_path / f"flipped-{release}")
        assert dumps(facts_at(flipped, release, ACCESSIONS)) == dumps(
            facts_at(store, release, ACCESSIONS)
        )
    for mark in (160, 165, 172):
        built, _ = build(tmp_path, list_path, mark, out=tmp_path / "views")
        record = compare_view(store, open_store(built), tmp_path / "view-work")
        assert record["status"] == "equal", record


def test_the_prefix_check_is_not_vacuous(tmp_path: Path) -> None:
    folder, _ = build(tmp_path, write_list(tmp_path, 183, scenario()))
    store = open_store(folder)
    early, late = facts_at(store, 160, [P1]), facts_at(store, 183, [P1])
    assert ["entry_version", "150"] in early["proteins"][P1]["facts"]
    assert ["entry_version", "175"] in late["proteins"][P1]["facts"]
    # Flipping the bits at and below a snapshot's own release does change its reading.
    target = tmp_path / "flipped-at"
    shutil.copytree(store.folder, target)
    _flip_above(target / FACTS, -1, 7)
    changed = replace(store, folder=target)
    assert dumps(facts_at(changed, 160, [P1])) != dumps(early)


@pytest.mark.parametrize("rows_per_partition", [1, 3, 1_000])
def test_a_store_is_the_same_bytes_however_its_build_is_cut(
    tmp_path: Path, rows_per_partition: int
) -> None:
    list_path = write_list(tmp_path, 183, scenario())
    whole, _ = build(tmp_path, list_path, out=tmp_path / "whole", rows_per_partition=10_000)
    cut, _ = build(tmp_path, list_path, out=tmp_path / "cut", rows_per_partition=rows_per_partition)
    assert whole.name == cut.name
    for name in (FACTS, SEEN):
        assert (whole / name).read_bytes() == (cut / name).read_bytes()


def test_the_command_compares_every_view_it_is_asked_for(tmp_path: Path) -> None:
    list_path = write_list(tmp_path, 183, scenario(), separate_pass=(165,))
    assert main(["passes", "--snapshots", str(list_path), "--workers", "2"]) == 0
    argv = ["store", "--snapshots", str(list_path), "--out", str(tmp_path / "out")]
    argv += ["--work", str(tmp_path / "work"), "--revision", "0" * 40, "--code-dir", "."]
    argv += ["--view-marks", "160,165,172", "--views-out", str(tmp_path / "views")]
    assert main(argv) == 0
    (record,) = (tmp_path / "out" / "183").glob("*.instance-views.json")
    assert '"status": "equal"' in record.read_text(encoding="utf-8")
