"""The training set's two forms, as the cluster stage reads them.

A manifest that names no form is the form ``dates``, read as it always was; one of the form
``presence`` lists its own files (``direct_rows.parquet`` in place of ``dated_rows.parquet``,
and the three the form adds), and its past is read in one of two declared arms: as exported,
the real past with the pairs the cut lost, or ``held_at_cut``, the pairs the cut's state also
holds. The form ``dates``, whose past is inside the cut's state already, refuses that arm.
A past with removals is calibrated on the pairs the cut still holds, the removals counted
apart.
"""

from __future__ import annotations

import hashlib
import json
import shutil
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core.knowledge_presence import export_form
from protea.core.world_model import files
from protea.core.world_model.cut_inputs import (
    InputsRefused,
    ManifestRefused,
    earlier_pairs,
    read_cut,
    side_of,
)
from protea.core.world_model.examples.calibration import gain_categories, removal_counts
from tests.helpers.world_model_export import SmallExport, write_small_export


def _presence_copy(small: SmallExport, root: Path) -> tuple[Path, tuple[str, str]]:
    """The small export rewritten in the form ``presence``, its past holding one pair the
    cut's state does not: returned beside the folder."""
    work = root / "presence-work"
    shutil.copytree(small.folder, work)
    dated = pq.read_table(work / files.DATED_ROWS)
    pq.write_table(dated.select(["accession", "go_id", "code"]), work / files.DIRECT_ROWS)
    (work / files.DATED_ROWS).unlink()
    states = pq.read_table(work / files.STATES).to_pylist()
    earlier = pq.read_table(work / files.EARLIER_STATES).to_pylist()
    members = pq.read_table(work / files.MEMBERS).column("accession").to_pylist()
    terms = pq.read_table(work / files.TERMS).column("go_id").to_pylist()
    held = {(r["accession"], r["go_id"]) for r in states}
    lost = next((members[0], t) for t in terms if (members[0], t) not in held)
    rows = [{**r, "held_at_cut": True} for r in earlier]
    rows.append({"accession": lost[0], "go_id": lost[1], "held_at_cut": False})
    schema = export_form.EARLIER_STATES_SCHEMA
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), work / files.EARLIER_STATES)
    for name, empty in (
        (files.STATES_BY_GROUP, export_form.STATES_BY_GROUP_SCHEMA),
        (files.HISTORY, export_form.HISTORY_SCHEMA),
        (files.TRANSITIONS, export_form.TRANSITIONS_SCHEMA),
    ):
        pq.write_table(empty.empty_table(), work / name)
    manifest = json.loads((work / files.MANIFEST).read_text())
    manifest["form"] = files.PRESENCE_FORM
    manifest["files"] = {
        name: hashlib.sha256((work / name).read_bytes()).hexdigest()
        for name in files.PRESENCE_FILES
        if name != files.MANIFEST
    }
    (work / files.MANIFEST).write_text(json.dumps(manifest, indent=1, sort_keys=True))
    sha = hashlib.sha256((work / files.MANIFEST).read_bytes()).hexdigest()
    folder = root / "presence" / sha
    folder.parent.mkdir()
    work.rename(folder)
    return folder, lost


def test_a_manifest_names_its_form_and_each_form_its_files() -> None:
    assert files.form_of({}) == files.DATES_FORM
    assert files.form_of({"form": "presence"}) == files.PRESENCE_FORM
    with pytest.raises(files.TrainingSetRefused):
        files.form_of({"form": "intersected"})
    presence = set(files.files_of(files.PRESENCE_FORM))
    assert files.DATED_ROWS not in presence and files.DIRECT_ROWS in presence
    assert {files.STATES_BY_GROUP, files.HISTORY, files.TRANSITIONS} <= presence
    assert files.files_of(files.DATES_FORM) == files.FILES
    assert files.rows_file(files.PRESENCE_FORM) == files.DIRECT_ROWS


def test_a_presence_folder_is_read_in_both_arms_of_its_past(tmp_path: Path) -> None:
    small = write_small_export(tmp_path / "small")
    folder, lost = _presence_copy(small, tmp_path)
    cut = read_cut(folder, small.term_codes)
    assert cut.form == files.PRESENCE_FORM
    members = side_of(cut, cut.tables[files.MEMBERS])
    row = members.accessions.index(lost[0])
    term = cut.go_ids.index(lost[1])
    exported = set(zip(*earlier_pairs(cut, members), strict=True))
    kept = set(zip(*earlier_pairs(cut, members, "held_at_cut"), strict=True))
    assert (row, term) in exported and (row, term) not in kept
    assert kept == exported - {(row, term)}
    with pytest.raises(InputsRefused):
        earlier_pairs(cut, members, "intersected")


def test_the_dates_form_refuses_the_held_at_cut_arm(tmp_path: Path) -> None:
    small = write_small_export(tmp_path / "small")
    cut = read_cut(small.folder, small.term_codes)
    assert cut.form == files.DATES_FORM
    members = side_of(cut, cut.tables[files.MEMBERS])
    with pytest.raises(InputsRefused):
        earlier_pairs(cut, members, "held_at_cut")


def test_a_presence_folder_without_its_files_is_refused(tmp_path: Path) -> None:
    small = write_small_export(tmp_path / "small")
    folder, _lost = _presence_copy(small, tmp_path)
    manifest = json.loads((folder / files.MANIFEST).read_text())
    del manifest["files"][files.HISTORY]
    (folder / files.MANIFEST).write_text(json.dumps(manifest, indent=1, sort_keys=True))
    sha = hashlib.sha256((folder / files.MANIFEST).read_bytes()).hexdigest()
    with pytest.raises(ManifestRefused, match="history"):
        read_cut(folder, small.term_codes, sha)


def test_a_past_with_removals_is_calibrated_on_what_the_cut_still_holds() -> None:
    terms = pa.table(
        {
            "go_id": ["GO:0003674", "GO:0003824", "GO:0005488", "GO:0016787"],
            "aspect": ["F", "F", "F", "F"],
            "parents": [[], ["GO:0003674"], ["GO:0003674"], ["GO:0003824"]],
            "information_accretion": [0.0, 1.0, 1.0, 1.0],
        }
    )
    go_ids, graph, _frame = files.ontology(terms)
    at = {g: i for i, g in enumerate(go_ids)}

    def pairs(found: dict[int, list[str]]) -> tuple[np.ndarray, np.ndarray]:
        flat = [(r, at[t]) for r, ts in found.items() for t in ts]
        return np.asarray([r for r, _ in flat]), np.asarray([t for _, t in flat])

    root = "GO:0003674"
    current = pairs({0: [root, "GO:0003824", "GO:0016787"], 1: [root, "GO:0003824"]})
    # Protein 1's past held a term the cut lost: a removal, never a known term of its gain.
    earlier = pairs({0: [root, "GO:0003824"], 1: [root, "GO:0005488"]})
    gains = gain_categories(current, earlier, graph, 2)
    assert gains.counts() == (0, 0, 2)
    known = set(zip(gains.known[0].tolist(), gains.known[1].tolist(), strict=True))
    assert (1, at["GO:0005488"]) not in known
    assert (0, at["GO:0003824"]) in known and (1, at[root]) in known
    assert removal_counts(current, earlier, graph) == {"pairs": 1, "proteins": 1}
    # A past inside the cut's state, as the form dates writes it, has no removal.
    inside = pairs({0: [root, "GO:0003824"], 1: [root]})
    assert removal_counts(current, inside, graph) == {"pairs": 0, "proteins": 0}


def test_the_removals_the_cut_binding_rule_alone_made_are_counted_apart() -> None:
    from types import SimpleNamespace

    from protea.core.operations._world_model_presence_form import removals_by_binding_rule

    terms = pa.table(
        {
            "go_id": ["GO:0003674", "GO:0005488", "GO:0005515", "GO:0016787"],
            "parents": [[], ["GO:0003674"], ["GO:0005488"], ["GO:0003674"]],
        }
    )
    # A's cut function side was binding alone, which the cut's per-state rule took; B lost a
    # hydrolase for real. Only A's binding terms (the root aside) are the rule's.
    states = SimpleNamespace(binding_only_function=frozenset({"A"}))
    earlier = pa.Table.from_pylist(
        [
            {"accession": "A", "go_id": "GO:0005515", "held_at_cut": False},
            {"accession": "A", "go_id": "GO:0005488", "held_at_cut": False},
            {"accession": "A", "go_id": "GO:0003674", "held_at_cut": False},
            {"accession": "B", "go_id": "GO:0016787", "held_at_cut": False},
            {"accession": "B", "go_id": "GO:0005515", "held_at_cut": True},
        ],
        schema=export_form.EARLIER_STATES_SCHEMA,
    )
    found = removals_by_binding_rule(terms, states, earlier)  # type: ignore[arg-type]
    assert found == {"pairs": 2, "proteins": 1}
