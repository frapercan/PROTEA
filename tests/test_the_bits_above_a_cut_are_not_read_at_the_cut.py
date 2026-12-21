"""Invariant 6: what a store holds above a cut is not read at the cut.

``protea.core.knowledge_presence.view`` takes an instance view by clearing the bits after the
cut, which is the weak form of the invariant. The strong form is that those bits may hold any
value, and this pass reads it by filling them with declared patterns and contrasting the view of
the mutated store against a store built at the mark.

The two tests that carry the weight here are not the ones that read ``equal``. They are
:func:`test_the_mutation_changes_the_bytes_it_claims_to_change`, because a mutation that did
nothing would make every reading pass while measuring nothing, and
:func:`test_a_cut_below_the_mark_is_read_and_so_differs`, because a comparison that could never
say ``differs`` is not a comparison. The pass also stays outside the builder's import closure,
asserted here, since that is the reason it can be run against a store built earlier at all.
"""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core.knowledge_presence import build, prefix_invariance
from protea.core.knowledge_presence.manifest import builder_files, file_sha256
from protea.core.knowledge_presence.store import open_store
from protea.core.knowledge_presence.view import mask_words, view_file
from tests.helpers.presence_photos import scenario_specs, write_snapshot_list

ROOT = Path(__file__).resolve().parents[1]
MARKS = "160,172,183"
REVISION = "0" * 40


def _build(tmp_path: Path) -> int:
    """The store of the scenario and the builds of its three views, in one job."""
    return build.main(
        [
            "--snapshots",
            str(write_snapshot_list(tmp_path, 194, scenario_specs())),
            "--out",
            str(tmp_path / "stores"),
            "--work",
            str(tmp_path / "work"),
            "--revision",
            REVISION,
            "--job-id",
            "1",
            "--view-marks",
            MARKS,
            "--views-out",
            str(tmp_path / "views"),
        ]
    )


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path]:
    """The scenario built once: its folder and the store's own folder."""
    tmp_path = tmp_path_factory.mktemp("prefix-invariance")
    assert _build(tmp_path) == 0
    store = next(p for p in (tmp_path / "stores" / "194").iterdir() if p.is_dir())
    return tmp_path, store


def _pass(
    tmp_path: Path,
    store: Path,
    *,
    marks: str,
    patterns: str = ",".join(prefix_invariance.PATTERNS),
    revision: str = REVISION,
    job: str = "2",
) -> int:
    return prefix_invariance.main(
        [
            "--store",
            str(store),
            "--snapshots",
            str(tmp_path / "snapshots.json"),
            "--out",
            str(tmp_path / "stores"),
            "--work",
            str(tmp_path / "work-prefix"),
            "--revision",
            revision,
            "--code-dir",
            str(ROOT),
            "--job-id",
            job,
            "--view-marks",
            marks,
            "--views-out",
            str(tmp_path / "views"),
            "--patterns",
            patterns,
        ]
    )


def _record(store: Path) -> dict:
    target = store.parent / f"{store.name}{prefix_invariance.RECORD_SUFFIX}"
    return json.loads(target.read_text(encoding="utf-8"))


def test_every_pattern_reads_equal_at_a_mark_whose_build_is_on_disk(
    built: tuple[Path, Path],
) -> None:
    tmp_path, store = built
    assert _pass(tmp_path, store, marks="160") == 0
    record = _record(store)
    assert record["status"] == "equal"
    read = record["marks"]["160"]
    assert read["reused"] is True
    assert set(read["patterns"]) == set(prefix_invariance.PATTERNS)
    for pattern, entry in read["patterns"].items():
        assert entry["status"] == "equal", pattern
        assert entry["disagreeing"] == []
        assert entry["files_compared"] >= 2


def test_the_mutation_changes_the_bytes_it_claims_to_change(built: tuple[Path, Path]) -> None:
    """A mutation that did nothing would make every reading pass and measure nothing."""
    tmp_path, store = built
    opened = open_store(store)
    ordinal = opened.ordinal(160)
    last = len(opened.snapshots) - 1
    folder = tmp_path / "mutation-proof"
    folder.mkdir(exist_ok=True)
    source = store / "keys.parquet"
    changed = []
    for pattern in prefix_invariance.PATTERNS:
        copy = prefix_invariance.mutated_copy(
            source, folder / f"{pattern}-keys.parquet", ordinal, pattern, last
        )
        changed.append(file_sha256(copy) != file_sha256(source))
    assert all(changed), "a pattern left the file as it was"


def test_the_mutation_leaves_the_bits_up_to_the_cut_alone() -> None:
    """Bit 63 and bit 127 are the ones a signed cast would refuse: both must survive."""
    table = pa.table(
        {
            "presence_low": pa.array([1 << 63, 0b1011, 0], pa.uint64()),
            "presence_high": pa.array([1 << 63, 0, 1], pa.uint64()),
        }
    )
    for pattern in prefix_invariance.PATTERNS:
        mutated = prefix_invariance.mutate_words(table, 63, pattern)
        assert (
            mutated.column("presence_low").to_pylist() == table.column("presence_low").to_pylist()
        )
        assert (
            mutated.column("presence_high").to_pylist() != table.column("presence_high").to_pylist()
        )
    whole = prefix_invariance.mutate_words(table, 127, "ones")
    assert whole.column("presence_high").to_pylist() == table.column("presence_high").to_pylist()


def test_the_mutation_above_the_word_boundary_keeps_the_low_word_whole() -> None:
    """Mark 194 of the series store sits at ordinal 73, and no scenario mark reaches that far.

    Two regimes exist and both must be read. Below ordinal 64 the whole high word and the top of
    the low word are above the cut, so the mutation crosses the word boundary; at or above it the
    low word is kept whole and only part of the high word is above the cut. The scenario's marks
    all sit in the first regime, so the second is read here, on a row whose high word carries
    bits on both sides of the cut: without one above, every pattern would agree with ``ones``,
    since the complement of nothing is everything.
    """
    low_mask, high_mask = mask_words(73)
    assert low_mask == (1 << 64) - 1, "the low word is kept whole at ordinal 73"
    assert high_mask == 0x3FF, "ten bits of the high word are at or below the cut, 64 to 73"
    table = pa.table(
        {
            "presence_low": pa.array([0xDEADBEEFCAFEBABE], pa.uint64()),
            "presence_high": pa.array([0b11 | (1 << 40)], pa.uint64()),
        }
    )
    low = table.column("presence_low").to_pylist()
    high = table.column("presence_high").to_pylist()[0]
    words = {}
    for pattern in prefix_invariance.PATTERNS:
        mutated = prefix_invariance.mutate_words(table, 73, pattern)
        assert mutated.column("presence_low").to_pylist() == low, pattern
        raised = mutated.column("presence_high").to_pylist()[0]
        assert raised & high_mask == high & high_mask, pattern
        assert raised != high, pattern
        words[pattern] = raised
    assert len(set(words.values())) == len(prefix_invariance.PATTERNS), words


def test_a_cut_below_the_mark_is_read_and_so_differs(built: tuple[Path, Path]) -> None:
    """A comparison that can never say differs is not a comparison.

    Mutating at an ordinal below the mark's own puts a pattern into bits the view at the mark
    keeps, so the view of that file must stop hashing as the build's.
    """
    tmp_path, store = built
    opened = open_store(store)
    ordinal = opened.ordinal(183)
    assert ordinal >= 1, "the mark read here must have a snapshot before it"
    builds = sorted(p for p in (tmp_path / "views" / "183").iterdir() if p.is_dir())
    recorded = json.loads((builds[0] / "manifest.json").read_text(encoding="utf-8"))["files"]
    folder = tmp_path / "mutation-below"
    folder.mkdir(exist_ok=True)
    copy = prefix_invariance.mutated_copy(
        store / "keys.parquet",
        folder / "keys.parquet",
        ordinal - 1,
        "ones",
        len(opened.snapshots) - 1,
    )
    viewed = view_file(copy, ordinal, folder / "viewed.parquet")
    assert viewed != recorded["keys.parquet"]


def test_the_record_is_merged_and_never_shortened(built: tuple[Path, Path]) -> None:
    """A run that reads one mark must not drop the marks an earlier run read."""
    tmp_path, store = built
    assert _pass(tmp_path, store, marks="160", patterns="ones", job="3") == 0
    assert _pass(tmp_path, store, marks="172", patterns="ones", job="4") == 0
    record = _record(store)
    assert sorted(record["marks"]) == ["160", "172"]
    assert record["marks"]["160"]["job_id"] == "3"
    assert record["marks"]["172"]["job_id"] == "4"
    assert record["status"] == "equal"


def test_a_builder_that_is_not_the_stores_refuses_before_anything_is_read(
    built: tuple[Path, Path], capsys: pytest.CaptureFixture[str]
) -> None:
    tmp_path, store = built
    assert _pass(tmp_path, store, marks="160", revision="1" * 40) == 2
    said = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert said["status"] == "refused" and "revision" in said["reason"]


def test_a_mark_the_store_has_no_snapshot_at_refuses(
    built: tuple[Path, Path], capsys: pytest.CaptureFixture[str]
) -> None:
    tmp_path, store = built
    assert _pass(tmp_path, store, marks="160,165") == 2
    said = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert said["status"] == "refused" and "165" in said["reason"]


def test_a_pattern_that_is_not_declared_refuses(
    built: tuple[Path, Path], capsys: pytest.CaptureFixture[str]
) -> None:
    tmp_path, store = built
    assert _pass(tmp_path, store, marks="160", patterns="ones,sorteado") == 2
    said = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert said["status"] == "refused" and "sorteado" in said["reason"]


def test_the_files_mutated_are_those_that_carry_state_above_a_cut(
    built: tuple[Path, Path],
) -> None:
    _, store = built
    opened = open_store(store)
    names = prefix_invariance.files_to_mutate(opened)
    assert "keys.parquet" in names
    assert prefix_invariance.RUN_FILE in names
    assert "snapshots.parquet" not in names, "a file keyed by ordinal holds rows, not bits"
    for name in names:
        if name == prefix_invariance.RUN_FILE:
            continue
        schema = pq.ParquetFile(store / name).schema_arrow
        assert prefix_invariance.word_columns(schema), name


def test_the_pass_is_outside_the_builders_import_closure() -> None:
    """Writing this into view.py would change the builder of every store built afterwards.

    The guards this pass shares with ``instance_views`` are asserted here as well. They sit in
    their own module and the closure is what keeps them harmless: it is reached by imports, so a
    module the builder does not import can grow without touching the builder, and one it does
    import cannot. The pass being outside says nothing about a module the pass imports, which is
    why the shared one is named here too.
    """
    files = builder_files(ROOT)
    assert "protea/core/knowledge_presence/prefix_invariance.py" not in files
    assert "protea/core/knowledge_presence/instance_views.py" not in files
    assert "protea/core/knowledge_presence/reading_a_built_store.py" not in files
    assert "protea/core/knowledge_presence/view.py" in files
