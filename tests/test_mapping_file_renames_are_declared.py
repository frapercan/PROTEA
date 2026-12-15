"""Invariant 37: mapping-file renames declared (invariant 12's form).

Between consecutive releases that hold the mapping folder, a file that vanishes while
another appears must be explained, by its declared alias group or by a declared source
change; an unexplained pair refuses the store. A file that only vanishes or only appears
is a source that stopped or started, listed without refusing. A reader applies an alias
only once both names were seen.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

from protea.core.ontology_history.declared import (
    file_aliases_seen_by,
    pairs_seen_by,
    read_declared,
)
from protea.core.ontology_history.mappings import file_continuity
from tests.helpers.ontology_history import DECLARED, scenario_store

GROUPS = (("spkw2go", "uniprotkb_kw2go"),)


def test_mapping_file_renames_are_declared() -> None:
    names = [{"spkw2go", "ec2go"}, None, {"uniprotkb_kw2go", "ec2go"}]
    folders = ["2012-06-01", "2012-07-01", "2012-08-01"]
    explained = file_continuity(names, folders, GROUPS, {})
    assert [entry["undeclared"] for entry in explained] == [[]]
    assert explained[0]["from"] == "2012-06-01" and explained[0]["to"] == "2012-08-01"
    undeclared = file_continuity(names, folders, (), {})
    assert undeclared[0]["undeclared"] == ["spkw2go", "uniprotkb_kw2go"]
    declared = file_continuity(names, folders, (), {"spkw2go": "retired", "uniprotkb_kw2go": "new"})
    assert declared[0]["undeclared"] == []
    # Only vanishing, or only appearing, is listed and refuses nothing.
    stopped = file_continuity([{"a2go", "b2go"}, {"a2go"}], folders[:2], (), {})
    assert stopped[0]["vanished"] == ["b2go"] and stopped[0]["undeclared"] == []


def test_an_undeclared_rename_refuses_the_store(tmp_path: Path) -> None:
    declared = tmp_path / "declared"
    shutil.copytree(DECLARED, declared)
    aliases = declared / "mapping_file_aliases.tsv"
    aliases.write_text("group\tname\n", encoding="utf-8")
    archive = tmp_path / "archive" / "2016-04-01" / "external2go"
    code, folder = scenario_store(tmp_path, declared=str(declared))
    assert code == 0 and folder is not None
    # The scenario's spkw2go only vanishes: listed, not refused. A new file appearing at
    # the same step makes the pair undeclared.
    (archive / "keywords2go").write_text("KW:1 x > GO:x ; GO:0000001\n", encoding="utf-8")
    shutil.rmtree(tmp_path / "stores")
    code, folder = scenario_store(tmp_path, declared=str(declared))
    assert code == 3 and folder is not None
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["status"] == "refused"
    assert manifest["refusals"] == ["mapping files 2016-02-01->2016-04-01: keywords2go, spkw2go"]


def test_a_reader_applies_an_alias_only_once_both_names_were_seen() -> None:
    tables = read_declared(DECLARED)
    first_seen = {"spkw2go": 0, "uniprotkb_kw2go": 30}
    assert file_aliases_seen_by(tables.alias_groups, first_seen, 29) == {}
    assert file_aliases_seen_by(tables.alias_groups, first_seen, 30) == {
        "uniprotkb_kw2go": "spkw2go"
    }


def test_a_reader_applies_a_go_ref_renumbering_only_once_both_ids_were_seen() -> None:
    # The renumbering table is read from the 2022-07-01 catalogue, after the cuts: a pair
    # applies at a release only when both of its ids were seen by then, and an id made
    # obsolete (no successor) once it was.
    renumbering = read_declared(DECLARED).renumbering
    assert renumbering["GO_REF:0000037"] == "GO_REF:0000043"
    assert renumbering["GO_REF:0000049"] == ""
    first_seen = {"GO_REF:0000037": 2, "GO_REF:0000043": 5, "GO_REF:0000049": 4}
    assert pairs_seen_by(renumbering, first_seen, 1) == {}
    assert pairs_seen_by(renumbering, first_seen, 4) == {"GO_REF:0000049": ""}
    assert pairs_seen_by(renumbering, first_seen, 5) == {
        "GO_REF:0000037": "GO_REF:0000043",
        "GO_REF:0000049": "",
    }
