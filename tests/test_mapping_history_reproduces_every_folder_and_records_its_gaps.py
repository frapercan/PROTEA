"""Invariant 35: every mapping folder reproduced, gaps recorded, never filled.

The mapping facts with bit ``r`` set are exactly the parse of release ``r``'s mapping
files; a folder without a file holds no fact of it and a row marked absent; a release
without an ``external2go`` folder holds no mapping fact and every name seen before it is a
row marked absent in an absent folder. File names are kept as written.
"""

from __future__ import annotations

from pathlib import Path

import pyarrow.parquet as pq

from protea.core.ontology_history import read
from protea.core.ontology_history.mappings import mapping_line, read_mapping_folder
from tests.helpers.ontology_history import FOLDERS, scenario_store


def test_mapping_history_reproduces_every_folder_and_records_its_gaps(tmp_path: Path) -> None:
    code, folder = scenario_store(tmp_path)
    assert code == 0 and folder is not None
    store = read.open_store(folder)
    for ordinal, name in enumerate(FOLDERS):
        files = read_mapping_folder(tmp_path / "archive" / name / "ontology" / "external2go")
        expected = set().union(*(m.facts for m in files)) if files else set()
        assert read.mapping_facts_at(store, ordinal) == expected, name
    rows = pq.read_table(folder / "mapping_files.parquet").to_pylist()
    by_release = {(r["ordinal"], r["file"]): r for r in rows}
    # The README is no mapping file; names are kept as written.
    assert {r["file"] for r in rows} == {"ec2go", "spkw2go", "uniprotkb_kw2go"}
    # The release without an external2go folder: every name seen before, absent, folder absent.
    gap = [r for r in rows if r["ordinal"] == 2]
    assert {r["file"] for r in gap} == {"ec2go", "spkw2go", "uniprotkb_kw2go"}
    assert all(not r["folder_present"] and not r["present"] and not r["facts"] for r in gap)
    # A file gone from a folder that exists: absent, the folder present.
    gone = by_release[(3, "spkw2go")]
    assert gone["folder_present"] and not gone["present"] and gone["sha256"] == ""
    # A name first seen later has no row before it.
    assert (0, "uniprotkb_kw2go") not in by_release
    held = by_release[(1, "ec2go")]
    assert held["present"] and held["facts"] == 2 and held["version_lines"].startswith("!")


def test_a_mapping_line_names_its_external_id_and_go_id() -> None:
    line = "InterPro:IPR000003 Retinoid X receptor/HNF4 > GO:DNA binding ; GO:0003677"
    assert mapping_line(line) == ("InterPro:IPR000003", "GO:0003677")
    assert mapping_line("EC:1 > GO:oxidoreductase activity ; GO:0016491") == ("EC:1", "GO:0016491")
    assert mapping_line("no mapping here") is None
