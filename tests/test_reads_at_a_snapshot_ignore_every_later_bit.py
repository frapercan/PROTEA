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
