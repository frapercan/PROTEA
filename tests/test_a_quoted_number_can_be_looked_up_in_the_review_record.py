"""The review record: a quoted number looked up rather than trusted.

A number in a decision record is a count of something, on one population, at one grain, out of
one denominator, under one filter. The record these tests cover carries all five together, from
a verified store, so the four that a quoted figure leaves out can be recovered. What is checked
here is not that the arithmetic runs: it is that the record cannot quietly say something false.
It exists only for a store whose every file hashes as recorded; its counts agree with the
build's own, reached down a second code path that pools two keys differently; it never pools the
two populations, the two frames, nor the two grains that ADR-D78 found in one file; a class with
no rows is named as absent rather than dropped; and a share of nothing is not written as zero,
nor a small share rounded into one.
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
    CLASSES_FIXED_BY_POPULATION,
    FIXED_CLASS_WARNING,
    OWN_AXIS_WARNING,
    POPULATIONS,
    UNITS,
    class_cells,
    review_record,
    write_review_record,
)
from protea.core.observation_model.rules import (
    PRIMARY_CLASSES,
    SEQUENCE_STATES,
    _BY_SEQUENCE,
)
from protea.core.observation_model.shares import STATEMENT_GRAIN_EVENTS, SharesRefused
from protea.core.observation_model.tally import FRAMES
from tests.helpers import observation_model as scenario

ROOT = Path(__file__).resolve().parents[1]
#: The scenario's instances, in the order the build reads them.
CUTS = (183, 194)
#: The record's two sets of class cells and the grain each one is read at. One file holds both,
#: so every check that walks the cells has to walk both and keep their counts apart.
GRAIN_OF: dict[str, str] = {"channel_verdict_cells": "channel", "statement_cells": "statement"}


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


def test_pooling_the_frames_and_the_grains_reproduces_the_count_the_build_reported(
    built: tuple[Path, dict[str, Any]], record: dict[str, Any]
) -> None:
    """The same counts down two code paths, one of which pools two keys the other separates.

    ``pairs_by_population_and_class`` groups by population and class over both frames and both
    grains together; the record groups by instance, frame, population, grain and class. Neither
    calls the other, so pooling the record's frames, instances and grains must land on the
    build's own numbers for the agreement to mean anything.

    Pooling both sets of cells here is also what proves the split is a partition: a row dropped
    from one set without landing in the other, or counted in both, shows up as a disagreement
    with a number neither set produced.
    """
    _folder, summary = built
    pooled: dict[str, dict[str, int]] = {}
    for group, grain in GRAIN_OF.items():
        for cell in record[group]:
            into = pooled.setdefault(cell["population"], {})
            for name, counts in cell["by_primary_class"].items():
                into[name] = into.get(name, 0) + counts[UNITS[grain][1]]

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


def test_no_cell_pools_the_two_populations_the_two_frames_or_the_two_grains(
    record: dict[str, Any],
) -> None:
    """Each cell is one instance, one frame, one population and one grain, and says so."""
    for group in (*GRAIN_OF, "transition_cells"):
        seen = set()
        for cell in record[group]:
            assert cell["population"] in POPULATIONS, cell["population"]
            assert cell["frame"] in FRAMES, cell["frame"]
            if group in GRAIN_OF:
                assert cell["grain"] == GRAIN_OF[group], (group, cell["grain"])
                assert cell["counts"] == UNITS[cell["grain"]][0]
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
    in_cells = {(cell["frame"], cell["population"]) for group in GRAIN_OF for cell in record[group]}
    assert in_cells == observed, "the cells and the declared list of what was observed differ"


def test_a_class_whose_rule_decides_its_population_is_named_as_such(
    record: dict[str, Any],
) -> None:
    """Three classes hold every pair or none of it in the reading population, by their rule.

    Rule 10 maps a step's sequence state onto a primary class, and the sequence is known at
    both ends exactly when the protein is in Swiss-Prot at both ends, which is the reading
    population's own predicate. A reader comparing the share of one of those classes across
    the populations is reading the denominator and nothing else, so the record names them
    rather than leaving the coincidence to be noticed.

    What is pinned here is the mapping and not a count. A count of them in this scenario would
    be zero on both sides and the assertion would pass while saying nothing, whereas the claim
    is about which classes that rule can produce: if a sequence state is added, renamed or
    mapped elsewhere, the warning stops being true and this fails.
    """
    assert record["populations"]["fixed_class_warning"] == FIXED_CLASS_WARNING
    named = record["populations"]["fixed_by_population"]
    assert named == CLASSES_FIXED_BY_POPULATION
    unknown = sorted(set(named) - set(PRIMARY_CLASSES))
    assert not unknown, f"the warning names classes the model does not have: {unknown}"

    assert set(_BY_SEQUENCE) == set(SEQUENCE_STATES), (
        "rule 10 no longer maps every sequence state, so some state reaches another class"
    )
    assert set(named) == set(_BY_SEQUENCE.values()), (
        "the classes named as fixed by the population are no longer the ones rule 10 reads "
        "the sequence for"
    )
    assert _BY_SEQUENCE["same"] == "instrument:signature_release"
    assert _BY_SEQUENCE["changed"] == "world:sequence_change"
    assert _BY_SEQUENCE["unknown"] == "unresolved"


def test_a_class_with_no_verdicts_is_named_absent_rather_than_dropped(
    record: dict[str, Any],
) -> None:
    """Present plus absent is every class, so a missing name is never an unanswered question."""
    for group, grain in GRAIN_OF.items():
        unit = UNITS[grain][1]
        for cell in record[group]:
            named = set(cell["by_primary_class"]) | set(cell["absent_classes"])
            assert named == set(PRIMARY_CLASSES), (group, cell["instance"])
            assert not set(cell["by_primary_class"]) & set(cell["absent_classes"])
            assert all(counts[unit] > 0 for counts in cell["by_primary_class"].values())


def test_a_share_is_never_written_as_a_zero_it_does_not_mean(record: dict[str, Any]) -> None:
    """Zero is reserved for zero: a share of nothing is absent, and a small one stays small."""
    for group, grain in GRAIN_OF.items():
        unit = UNITS[grain][1]
        for cell in record[group]:
            assert cell["n"] == sum(counts[unit] for counts in cell["by_primary_class"].values()), (
                group
            )
            for name, counts in cell["by_primary_class"].items():
                share = counts[f"share_of_{unit}"]
                assert share is not None and share > 0, f"{name} has {unit} and no share"
                assert share == counts[unit] / cell["n"]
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


class TestOneFileHoldsTwoGrainsAndTheRecordKeepsThemApart:
    """ADR-D78 found a second grain inside ``attribution_counts``, and this is the consequence.

    A tier move is written once per (protein, term); every other event once per channel that
    held the term. A cell holding both reports an ``n`` that counts neither and divides every
    class in it by that number, which is the one error this record exists to prevent. What is
    checked here is that the two sets of cells partition the table, that each names its own
    grain and quotes its figures under a key carrying the unit, and that a cell of both grains
    is refused rather than returned.
    """

    def test_the_two_sets_of_cells_partition_the_table(
        self, built: tuple[Path, dict[str, Any]], record: dict[str, Any]
    ) -> None:
        """Every row lands in exactly one set, and the two add up to the table they came from."""
        folder, _summary = built
        rows = _counts_rows(folder)
        assert rows, "the scenario attributed nothing, so the partition proved nothing"
        in_table = sum(row["pairs"] for row in rows)
        in_cells = sum(cell["n"] for group in GRAIN_OF for cell in record[group])
        assert in_cells == in_table, "the two sets of cells are not the table"
        for group, grain in GRAIN_OF.items():
            assert record[group], f"{group} is empty, so its side of the split is untested"
            at_grain = sum(
                row["pairs"]
                for row in rows
                if (row["event"] in STATEMENT_GRAIN_EVENTS) == (grain == "statement")
            )
            assert sum(cell["n"] for cell in record[group]) == at_grain, group

    def test_a_statement_cell_holds_the_tier_moves_and_a_channel_cell_holds_none(
        self, built: tuple[Path, dict[str, Any]], record: dict[str, Any]
    ) -> None:
        """Named by the event, so the split cannot drift from the events it is a split of."""
        folder, _summary = built
        moves: dict[tuple[Any, ...], int] = {}
        others: dict[tuple[Any, ...], int] = {}
        for row in _counts_rows(folder):
            into = moves if row["event"] in STATEMENT_GRAIN_EVENTS else others
            key = (row["instance"], row["frame"], row["population"])
            into[key] = into.get(key, 0) + row["pairs"]
        assert moves, "the scenario has no tier move, so this check is vacuous"
        for group, expected in (("statement_cells", moves), ("channel_verdict_cells", others)):
            got = {
                (cell["instance"], cell["frame"], cell["population"]): cell["n"]
                for cell in record[group]
            }
            assert got == expected, group

    def test_the_unit_is_in_the_key_a_figure_is_quoted_under(self, record: dict[str, Any]) -> None:
        """A number looked up here carries its unit in its own name, not in prose beside it."""
        assert UNITS == {
            "channel": ("channel verdicts", "channel_verdicts"),
            "statement": ("statements", "statements"),
        }
        for group, grain in GRAIN_OF.items():
            prose, unit = UNITS[grain]
            other = next(name for key, (_, name) in UNITS.items() if key != grain)
            for cell in record[group]:
                assert cell["counts"] == prose
                for counts in cell["by_primary_class"].values():
                    assert set(counts) == {unit, "proteins", f"share_of_{unit}"}
                    assert other not in counts or other == unit

    def test_a_cell_of_both_grains_is_refused_rather_than_returned(
        self, built: tuple[Path, dict[str, Any]]
    ) -> None:
        """The refusal is the point: a grain this reader does not know is not quietly pooled."""
        folder, _summary = built
        rows = _counts_rows(folder)
        for grain in ("both", "pair", "", "CHANNEL"):
            with pytest.raises(SharesRefused) as refused:
                class_cells(rows, PRIMARY_CLASSES, grain)
            assert "counts neither" in str(refused.value)

    def test_the_record_says_the_file_holds_two_grains(self, record: dict[str, Any]) -> None:
        """The sentence travels with the figures, because a count is not interpretable alone."""
        said = record["grains"]["attribution_counts.parquet"]
        assert "two grains" in said and "tier move" in said
        assert "a count of one of them is not a count of the other" in said
