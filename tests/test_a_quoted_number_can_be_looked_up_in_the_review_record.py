"""The review record: a quoted number looked up rather than trusted.

A number in a decision record is a count of something, on one population, at one grain, out of
one denominator, under one filter. The record these tests cover carries all five together, from
a verified store, so the four that a quoted figure leaves out can be recovered. What is checked
here is not that the arithmetic runs: it is that the record cannot quietly say something false.
It exists only for a store whose every file hashes as recorded; its counts agree with the
build's own, reached down a second code path that pools one key differently; it never pools the
two populations nor the two frames; a class with no verdicts is named as absent rather than
dropped; and a share of nothing is not written as zero, nor a small share rounded into one.
"""

from __future__ import annotations

import io
import json
from contextlib import redirect_stderr
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from protea.core.knowledge_presence.store import Store
from protea.core.observation_model import build
from protea.core.observation_model.files import MANIFEST, ObservationStoreUnverified
from protea.core.observation_model.review_record import (
    OWN_AXIS_WARNING,
    POPULATIONS,
    class_cells,
    review_record,
    write_review_record,
)
from protea.core.observation_model.rules import PRIMARY_CLASSES
from protea.core.observation_model.tally import FRAMES
from tests.helpers import observation_model as scenario

ROOT = Path(__file__).resolve().parents[1]
#: The scenario's instances, in the order the build reads them.
CUTS = (183, 194)


def _counts_rows(folder: Path) -> list[dict[str, Any]]:
    """The attribution counts of a store as rows, read the way the record reads them."""
    return pq.read_table(folder / "attribution_counts.parquet").to_pylist()


def _argv(store: Store, root: Path, ontology: Path, out: Path) -> list[str]:
    axes = [f"{cut}={root / 'obo' / f'{cut}.obo'}" for cut in CUTS]
    return [
        "--store",
        str(store.folder),
        "--ontology-history",
        str(ontology),
        *[item for axis in axes for item in ("--axis", axis)],
        "--out",
        str(out),
        "--revision",
        "0" * 40,
        "--code-dir",
        str(ROOT),
        "--job-id",
        "1",
        "--processes",
        "1",
    ]


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, dict[str, Any]]:
    """One build of the scenario: the store it wrote and the summary it reported."""
    root = tmp_path_factory.mktemp("presence")
    store = scenario.presence_store(root)
    out = tmp_path_factory.mktemp("out")
    ontology = scenario.ontology_store(out / "ontology").store.folder
    said = io.StringIO()
    with redirect_stderr(said):
        summary = build.build(build._arguments(_argv(store, root, ontology, out / "store")))
    return Path(summary["store"]), summary


@pytest.fixture(scope="module")
def record(built: tuple[Path, dict[str, Any]]) -> dict[str, Any]:
    folder, _summary = built
    return review_record(folder)


def test_a_record_exists_only_for_a_store_whose_every_file_hashes_as_recorded(
    built: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    """The verification is the record's whole claim to provenance, so it is not optional."""
    folder, _summary = built
    assert review_record(folder)["store"]["manifest_sha256"] == folder.name

    tampered = tmp_path / folder.name
    tampered.mkdir()
    for path in folder.iterdir():
        tampered.joinpath(path.name).write_bytes(path.read_bytes())
    target = tampered / "attribution_counts.parquet"
    target.write_bytes(target.read_bytes() + b"\0")
    with pytest.raises(ObservationStoreUnverified):
        review_record(tampered)


def test_pooling_the_frames_reproduces_the_count_the_build_reported(
    built: tuple[Path, dict[str, Any]], record: dict[str, Any]
) -> None:
    """The same counts down two code paths, one of which pools a key the other separates.

    ``pairs_by_population_and_class`` groups by population and class over both frames together;
    the record groups by instance, frame, population and class. Neither calls the other, so
    pooling the record's frames and instances must land on the build's own numbers for the
    agreement to mean anything.
    """
    _folder, summary = built
    pooled: dict[str, dict[str, int]] = {}
    for cell in record["channel_verdict_cells"]:
        into = pooled.setdefault(cell["population"], {})
        for name, counts in cell["by_primary_class"].items():
            into[name] = into.get(name, 0) + counts["channel_verdicts"]

    reported: dict[str, dict[str, int]] = {}
    for instance in summary["instances"].values():
        for population, classes in instance["pairs_by_population_and_class"].items():
            into = reported.setdefault(population, {})
            for name, pairs in classes.items():
                into[name] = into.get(name, 0) + pairs

    assert pooled == reported, "the record and the build's own line disagree"
    assert pooled, "the scenario attributed nothing, so the comparison proved nothing"


def test_the_protein_steps_of_each_instance_are_the_ones_the_build_reported(
    built: tuple[Path, dict[str, Any]], record: dict[str, Any]
) -> None:
    """Recomputed from the manifest's steps, not copied from the line it has to agree with."""
    _folder, summary = built
    for name, instance in record["review_numbers"]["instances"].items():
        told = summary["instances"][name]
        assert instance["cut_axis_protein_steps"] == told["cut_axis_protein_steps"]
        assert instance["unattributed_pairs"] == told["unattributed_pairs"]
        assert instance["unresolved_pairs"] == told["unresolved_pairs"]


def test_no_cell_pools_the_two_populations_or_the_two_frames(record: dict[str, Any]) -> None:
    """Each cell is one instance, one frame and one population, and says so on its face."""
    for group in ("channel_verdict_cells", "transition_cells"):
        seen = set()
        for cell in record[group]:
            assert cell["population"] in POPULATIONS, cell["population"]
            assert cell["frame"] in FRAMES, cell["frame"]
            key = (cell["instance"], cell["frame"], cell["population"])
            assert key not in seen, f"{group} holds {key} twice"
            seen.add(key)
        assert seen, f"{group} is empty"


def test_the_frames_a_population_is_not_observed_on_are_declared_not_silent(
    record: dict[str, Any],
) -> None:
    """The own-axis frame is on the training population alone, and the record says it is."""
    observed = {(pair["frame"], pair["population"]) for pair in record["populations"]["observed"]}
    assert ("own_axis", "swissprot_same_sequence") not in observed
    assert record["populations"]["own_axis_warning"] == OWN_AXIS_WARNING
    in_cells = {(cell["frame"], cell["population"]) for cell in record["channel_verdict_cells"]}
    assert in_cells == observed, "the cells and the declared list of what was observed differ"


def test_a_class_with_no_verdicts_is_named_absent_rather_than_dropped(
    record: dict[str, Any],
) -> None:
    """Present plus absent is every class, so a missing name is never an unanswered question."""
    for cell in record["channel_verdict_cells"]:
        named = set(cell["by_primary_class"]) | set(cell["absent_classes"])
        assert named == set(PRIMARY_CLASSES), cell["instance"]
        assert not set(cell["by_primary_class"]) & set(cell["absent_classes"])
        assert all(counts["channel_verdicts"] > 0 for counts in cell["by_primary_class"].values())


def test_a_share_is_never_written_as_a_zero_it_does_not_mean(record: dict[str, Any]) -> None:
    """Zero is reserved for zero: a share of nothing is absent, and a small one stays small."""
    for cell in record["channel_verdict_cells"]:
        assert cell["n"] == sum(
            counts["channel_verdicts"] for counts in cell["by_primary_class"].values()
        )
        for name, counts in cell["by_primary_class"].items():
            share = counts["share_of_channel_verdicts"]
            assert share is not None and share > 0, f"{name} has verdicts and no share"
            assert share == counts["channel_verdicts"] / cell["n"]
    for cell in record["transition_cells"]:
        assert cell["n"] == sum(counts["transitions"] for counts in cell["by_event"].values())
        assert cell["channel_verdicts_per_transition"] >= 1, "a transition drew no verdict"


def test_the_classes_are_the_stores_own_and_not_the_running_codes(
    built: tuple[Path, dict[str, Any]], record: dict[str, Any]
) -> None:
    """A store the code has moved past is read through its vocabulary, and the gap is named.

    The scenario's store is built by this very revision, so the two agree here; what is checked
    is that the record answers the question at all, and that a class only one side has is
    reported rather than dropped or crashed on.
    """
    folder, _summary = built
    assert record["store"]["primary_classes_are_the_running_codes"] is True
    assert record["store"]["primary_classes_only_the_store_has"] == []
    assert record["store"]["primary_classes_only_the_code_has"] == []

    manifest = json.loads((folder / MANIFEST).read_text(encoding="utf-8"))
    stored = manifest["vocabulary"]["primary_classes"]
    assert stored == list(PRIMARY_CLASSES), "the fixture cannot show the disagreement case"

    # A store whose vocabulary holds a class this code does not: ordered by the store's list,
    # named absent where it has no verdicts, and never an exception.
    invented = [*stored, "instrument:a_class_this_code_does_not_have"]
    cells = class_cells(_counts_rows(folder), invented)
    assert cells and all(invented[-1] in cell["absent_classes"] for cell in cells), (
        "a class only the store has went missing from the cells"
    )


def test_the_record_is_written_under_the_mark_it_is_of(
    built: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    """The file names its mark, and holds the store it came from, so two cannot be confused."""
    folder, _summary = built
    path = write_review_record(folder, tmp_path / "data")
    written = json.loads(path.read_text(encoding="utf-8"))
    assert path.name == f"observation-review-{written['store']['mark']}.json"
    assert written["store"]["folder"] == folder.name
    assert written["read"]["knowledge_presence_manifest_sha256"]
    assert written == review_record(folder), "the written record is not the derived one"
    assert (folder / MANIFEST).is_file()
