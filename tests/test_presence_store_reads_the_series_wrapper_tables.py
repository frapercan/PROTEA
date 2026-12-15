"""The store reads the tables the series wrapper writes, under the roles its lists give.

The photos here carry ``secondaries.tsv`` and ``protein_existence.tsv`` written by the
wrapper's own writer (:func:`protea.core.cut_photo.secondaries._write_tables`, through
``tests/helpers/presence_photos.py``), so a header renamed on either side fails here. The
release lists' roles (``loaded_photo``, ``lattice``, ``series``, ``back_extension``) are
read and recorded as the store's (``photo``, ``lattice``, ``series``); a list that omits a
table its photo records is refused, never read as unknown merges.
"""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from protea.core.cut_photo.secondaries import (
    PROTEIN_EXISTENCE,
    PROTEIN_EXISTENCE_COLUMNS,
    SECONDARIES,
    SECONDARIES_COLUMNS,
)
from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.snapshots import STORE_ROLE, StoreRefused
from tests.helpers.presence_photos import (
    P1,
    P4,
    Q2,
    build_from,
    scenario_specs,
    write_snapshot_list,
)

LIST_ROLES = {160: "loaded_photo", 172: "back_extension", 183: "lattice", 194: "series"}


def test_the_store_reads_both_tables_as_the_wrapper_writes_them(tmp_path: Path) -> None:
    specs = [replace(spec, role=LIST_ROLES[spec.release]) for spec in scenario_specs()]
    snapshot_list = write_snapshot_list(tmp_path, 194, specs)
    photo = Path(json.loads(snapshot_list.read_text())["snapshots"][0]["photo"])
    assert (photo / SECONDARIES).read_text().splitlines()[0] == "\t".join(SECONDARIES_COLUMNS)
    assert (photo / PROTEIN_EXISTENCE).read_text().splitlines()[0] == "\t".join(
        PROTEIN_EXISTENCE_COLUMNS
    )
    folder, manifest = build_from(tmp_path, snapshot_list)
    assert manifest["status"] == "complete"
    store = read.open_store(folder)
    assert [s.kind for s in store.snapshots] == ["photo", "series", "lattice", "series"]
    assert all(s.merges_known for s in store.snapshots)
    levels = {
        row["accession"]: row["protein_existence"] for row in read.members(store, 160, [P1, Q2])
    }
    assert levels == {P1: 1, Q2: 2}
    (merged,) = [row for row in read.members(store, 183, [P4]) if row["accession"] == P4]
    assert merged["secondary_of"] == [P1]
    kinds = pq.read_table(folder / "snapshots.parquet", columns=["kind"]).column("kind")
    assert set(kinds.to_pylist()) <= set(STORE_ROLE.values())


def test_an_unknown_role_is_refused(tmp_path: Path) -> None:
    specs = [replace(spec, role="neighbour") for spec in scenario_specs()]
    with pytest.raises(StoreRefused, match="role"):
        build_from(tmp_path, write_snapshot_list(tmp_path, 194, specs))


@pytest.mark.parametrize("omitted", ["secondaries", "protein_existence"])
def test_a_list_that_omits_a_recorded_table_is_refused(tmp_path: Path, omitted: str) -> None:
    snapshot_list = write_snapshot_list(tmp_path, 194, scenario_specs())
    declared = json.loads(snapshot_list.read_text())
    declared["snapshots"][2][omitted] = None
    snapshot_list.write_text(json.dumps(declared))
    with pytest.raises(StoreRefused, match="omits"):
        build_from(tmp_path, snapshot_list)
