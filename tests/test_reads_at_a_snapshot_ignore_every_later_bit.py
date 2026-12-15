"""Invariant 6: prefix invariance, mutation form.

Every read at t is byte-identical after a random flip of every presence bit above t.
"""

from __future__ import annotations

import random
import shutil
from dataclasses import replace
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.knowledge_presence.store import Store, dumps
from protea.core.knowledge_presence.window import window_events
from tests.helpers.presence_photos import A0, N7, O3, P1, P4, P5, Q2, R6, scenario_store

ACCESSIONS = [P1, Q2, A0, O3, P4, P5, R6, N7]


def _flipped(store: Store, ordinal: int, target: Path) -> Store:
    shutil.copytree(store.folder, target)
    table = pq.read_table(target / "keys.parquet")
    draw = random.Random(ordinal)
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
    table = table.set_column(
        table.schema.get_field_index("presence_low"), "presence_low", pa.array(low, pa.uint64())
    )
    table = table.set_column(
        table.schema.get_field_index("presence_high"), "presence_high", pa.array(high, pa.uint64())
    )
    pq.write_table(table, target / "keys.parquet")
    return replace(store, folder=target)


def _reads(store: Store, release: int, axis: object) -> str:
    out = {
        "state": read.state(store, release, ACCESSIONS, axis),
        "observed": read.observed(store, release, ACCESSIONS, ["IDA", "IEA", "ISS"]),
        "members": read.members(store, release, ACCESSIONS),
        "history": read.history(store, release, ACCESSIONS, axis),
    }
    ordinal = store.ordinal(release)
    if ordinal:
        earlier = store.snapshots[ordinal - 1].release
        out["transition"] = read.transition(store, earlier, release, ACCESSIONS, axis).events
        out["window"] = window_events(store, earlier, release, ACCESSIONS, (axis, axis))
        out["counts"] = read.counts(store, ACCESSIONS, axis, release)
        out["action_vocabulary"] = read.action_vocabulary(store, release, ACCESSIONS, axis)
    return dumps(out)


def test_reads_at_a_snapshot_ignore_every_later_bit(tmp_path: Path) -> None:
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    for release in (160, 172, 183):
        flipped = _flipped(store, store.ordinal(release), tmp_path / f"flipped-{release}")
        assert _reads(flipped, release, axis) == _reads(store, release, axis)


def _flipped_history(folder: Path, ordinal: int, target: Path) -> Path:
    """The ontology history store's presence files with every bit above ``ordinal`` drawn anew."""
    shutil.copytree(folder, target)
    draw = random.Random(ordinal)
    for name in ("ontology_facts.parquet", "mapping_facts.parquet", "go_ref_facts.parquet"):
        table = pq.read_table(target / name)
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
        for column, values in (("presence_low", low), ("presence_high", high)):
            table = table.set_column(
                table.schema.get_field_index(column), column, pa.array(values, pa.uint64())
            )
        pq.write_table(table, target / name)
    return target


def test_reads_at_a_go_release_ignore_every_later_bit(tmp_path: Path) -> None:
    """Invariant 34: the ontology history's reads at a release are prefix-invariant."""
    from protea.core.ontology_history import read as history_read
    from tests.helpers.ontology_history import scenario_store as history_store

    code, folder = history_store(tmp_path / "history")
    assert code == 0 and folder is not None
    store = history_read.open_store(folder)

    def reads(opened: history_read.Store, ordinal: int) -> str:
        out = {
            "facts": sorted(history_read.facts_at(opened, ordinal)),
            "mappings": sorted(history_read.mapping_facts_at(opened, ordinal)),
            "truth": history_read.truth_check(opened, ordinal),
        }
        if ordinal:
            out["events"] = history_read.events_of_step(opened, ordinal - 1, ordinal)
        return dumps(out)

    for ordinal in range(3):
        before = reads(store, ordinal)
        target = _flipped_history(folder, ordinal, tmp_path / f"flipped-{ordinal}")
        flipped = history_read.Store(target, store.manifest)
        assert reads(flipped, ordinal) == before
        assert history_read.facts_at(flipped, ordinal + 1) != history_read.facts_at(
            store, ordinal + 1
        )
