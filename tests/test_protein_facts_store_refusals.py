"""What a protein facts store refuses to be built from, and the passes its job runs.

A store is refused for a mark after the platform's, a snapshot after the mark, a photo
that is not complete, of another release, of an unknown kind or that does not hash as it
records, a UniProt release at or after the ceiling or published after its GOA date, a
pass of another archive or written before protein facts, a facts table that is not the
one recorded, a release recorded with two archives, two snapshots sharing a release or a
GOA date, releases out of the order of their GOA dates, more snapshots or releases than
two presence words hold, and pairings that go back as the snapshots go forward. The job's
passes write into their own folders, never into a photo, once per folder; an archive
without the flat file masks its Swiss-Prot members.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest

from protea.core.knowledge_presence.manifest import StoreUnverified
from protea.core.marks import UNIPROT_CEILING
from protea.core.protein_facts.build import main
from protea.core.protein_facts.passes import missing_passes
from protea.core.protein_facts.read import facts_at, open_store
from protea.core.protein_facts.sources import (
    ProteinFactsRefused,
    ordered,
    read_list,
    resolve,
    uniprot_axis,
)
from tests.helpers.protein_facts_photos import (
    P1,
    RELEASE_2016,
    RELEASE_2017,
    ReleaseSpec,
    build,
    scenario,
    write_list,
)


def _edit_json(path: Path, change: Callable[[dict[str, Any]], None]) -> None:
    record = json.loads(path.read_text())
    change(record)
    path.write_text(json.dumps(record))


def _photo(list_path: Path, release: int) -> Path:
    declared = json.loads(list_path.read_text())
    return Path(next(e["photo"] for e in declared["snapshots"] if e["release"] == release))


def _refused(tmp_path: Path, list_path: Path, said: str, mark: int | None = None) -> None:
    with pytest.raises(ProteinFactsRefused, match=said):
        build(tmp_path, list_path, mark)


def test_a_mark_after_the_platform_s_is_refused(tmp_path: Path) -> None:
    list_path = write_list(tmp_path, 228, scenario())
    _refused(tmp_path, list_path, "after the platform's mark")


def test_a_snapshot_after_the_mark_is_refused(tmp_path: Path) -> None:
    _refused(tmp_path, write_list(tmp_path, 172, scenario()), "after the mark 172")


def test_a_photo_that_is_not_complete_is_refused(tmp_path: Path) -> None:
    list_path = write_list(tmp_path, 183, scenario())
    _edit_json(_photo(list_path, 172) / "photo.json", lambda p: p.update(status="refused"))
    _refused(tmp_path, list_path, "not complete")


def test_photo_rows_that_do_not_hash_as_recorded_are_refused(tmp_path: Path) -> None:
    list_path = write_list(tmp_path, 183, scenario())
    (_photo(list_path, 165) / "rows.parquet").write_bytes(b"not the rows")
    _refused(tmp_path, list_path, "does not hash as its photo records")


@pytest.mark.parametrize(
    ("release", "change", "said"),
    [
        # Nothing later than the snapshot: a UniProt release from the ceiling on, or one
        # published after the snapshot's GOA date (172 is cut on 2017-11-22).
        (
            172,
            lambda p: p["sources"]["uniprot"].update(published="2017-11-23"),
            "published on 2017-11-23, after the GOA date 2017-11-22",
        ),
        (
            172,
            lambda p: p["sources"]["uniprot"].update(release=UNIPROT_CEILING),
            f"at or after {UNIPROT_CEILING}",
        ),
        # 165 cut on 160's date, and 165 cut after 172.
        (165, lambda p: p.update(cut_date="2016-11-01"), r"share a goa_date: \['2016-11-01'\]"),
        (165, lambda p: p.update(cut_date="2017-12-01"), "not in the order of their GOA dates"),
        (165, lambda p: p.update(cut_release=166), "is the photo of 166"),
        (165, lambda p: p.update(kind="unknown"), "of 165 is of kind unknown"),
    ],
    ids=[
        "uniprot-published-after-goa-date",
        "uniprot-release-at-ceiling",
        "goa-date-repeated",
        "goa-dates-out-of-order",
        "photo-of-another-release",
        "photo-of-unknown-kind",
    ],
)
def test_a_photo_that_does_not_fit_its_place_is_refused(
    tmp_path: Path, release: int, change: Callable[[dict[str, Any]], None], said: str
) -> None:
    list_path = write_list(tmp_path, 183, scenario())
    _edit_json(_photo(list_path, release) / "photo.json", change)
    _refused(tmp_path, list_path, said)


def test_two_snapshots_of_one_release_are_refused(tmp_path: Path) -> None:
    list_path = write_list(tmp_path, 183, scenario())
    _edit_json(list_path, lambda d: d["snapshots"].append(dict(d["snapshots"][1])))
    _refused(tmp_path, list_path, r"share a release: \['165'\]")


def test_more_snapshots_or_releases_than_two_presence_words_hold_are_refused(
    tmp_path: Path,
) -> None:
    list_path = write_list(tmp_path, 183, scenario())
    _, sources = read_list(list_path)
    one = resolve(sources[0], 183)
    many = [
        replace(
            one,
            release=1_000 + day,
            goa_date=one.goa_date + timedelta(days=day),
            uniprot_release=f"{2_000 + day // 12}_{day % 12 + 1:02d}",
            uniprot_published=one.uniprot_published + timedelta(days=day),
        )
        for day in range(129)
    ]
    with pytest.raises(ProteinFactsRefused, match="129 snapshots; two presence words hold 128"):
        ordered(many)
    with pytest.raises(ProteinFactsRefused, match="129 releases; two presence words hold 128"):
        uniprot_axis(many)
    assert len(uniprot_axis(many[:128])) == 128


def test_a_pass_of_another_archive_is_refused(tmp_path: Path) -> None:
    list_path = write_list(tmp_path, 183, scenario())
    _edit_json(
        _photo(list_path, 172) / "secondaries.json", lambda r: r.update(archive_sha256="0" * 64)
    )
    _refused(tmp_path, list_path, "read the archive")


def test_a_pass_written_before_protein_facts_is_refused(tmp_path: Path) -> None:
    list_path = write_list(tmp_path, 183, scenario())
    _edit_json(
        _photo(list_path, 172) / "secondaries.json",
        lambda r: r["outputs"].pop("protein_facts.parquet"),
    )
    _refused(tmp_path, list_path, "run it again")


def test_a_facts_table_that_is_not_the_recorded_one_is_refused(tmp_path: Path) -> None:
    list_path = write_list(tmp_path, 183, scenario())
    _edit_json(
        _photo(list_path, 183) / "photo.json",
        lambda p: p["outputs"].update({"protein_facts.parquet": "0" * 64}),
    )
    _refused(tmp_path, list_path, "its photo records")


def test_pairings_that_go_back_in_time_are_refused(tmp_path: Path) -> None:
    specs = scenario()
    specs[1] = replace(specs[1], uniprot=RELEASE_2017)
    specs[2] = replace(specs[2], uniprot=RELEASE_2016)
    # 165 (GOA 2017-03-01) cannot pair 2017_10, published after it; keep the dates honest.
    specs[1] = replace(specs[1], goa_date=date(2017, 11, 1))
    _refused(tmp_path, write_list(tmp_path, 183, specs), "go back")


def test_one_release_with_two_archives_is_refused(tmp_path: Path) -> None:
    specs = scenario()
    other = ReleaseSpec(RELEASE_2016.release, RELEASE_2016.published, RELEASE_2016.flat_file)
    specs[1] = replace(specs[1], uniprot=other)
    list_path = write_list(tmp_path, 183, specs)
    _edit_json(
        _photo(list_path, 165) / "photo.json",
        lambda p: p["sources"]["uniprot"].update(published="2016-10-06"),
    )
    _refused(tmp_path, list_path, "two dates, archives or facts tables")


def test_a_refused_store_opens_only_when_asked(tmp_path: Path) -> None:
    list_path = write_list(tmp_path, 183, scenario())
    _edit_json(
        _photo(list_path, 172) / "secondaries.json",
        lambda r: r["protein_facts"]["by_family"].update(keyword=99),
    )
    folder, manifest = build(tmp_path, list_path)
    assert manifest["status"] == "refused"
    with pytest.raises(StoreUnverified, match="refused"):
        open_store(folder)
    assert open_store(folder, allow_refused=True).mark == 183


def test_a_store_is_keyed_by_its_inputs(tmp_path: Path) -> None:
    list_path = write_list(tmp_path, 183, scenario())
    first, _ = build(tmp_path, list_path, out=tmp_path / "one")
    second, _ = build(tmp_path, list_path, out=tmp_path / "two")
    assert first.name == second.name
    (first / "snapshots.parquet").write_bytes(b"changed")
    with pytest.raises(StoreUnverified):
        open_store(first)


class TestThePasses:
    def test_the_job_runs_each_missing_pass_once_into_its_own_folder(self, tmp_path: Path) -> None:
        list_path = write_list(tmp_path, 183, scenario(), separate_pass=(160, 165))
        _, sources = read_list(list_path)
        (job,) = missing_passes(sources)
        assert job.source.out == tmp_path / "passes" / "2016_10"
        assert main(["passes", "--snapshots", str(list_path), "--workers", "3"]) == 0
        assert (tmp_path / "passes" / "2016_10" / "protein_facts.parquet").is_file()
        assert not (_photo(list_path, 160) / "protein_facts.parquet").exists()
        # A folder that holds the pass already is left as it is.
        assert missing_passes(read_list(list_path)[1]) == []
        folder, manifest = build(tmp_path, list_path)
        assert manifest["status"] == "complete"
        assert facts_at(open_store(folder), 165, [P1])["proteins"][P1]["source"] == "swiss_prot"

    def test_passes_of_several_folders_run_in_fresh_workers(self, tmp_path: Path) -> None:
        list_path = write_list(tmp_path, 183, scenario(), separate_pass=(160, 172, 183))
        assert len(missing_passes(read_list(list_path)[1])) == 3
        assert main(["passes", "--snapshots", str(list_path), "--workers", "2"]) == 0
        for release in ("2016_10", "2017_10", "2018_10"):
            assert (tmp_path / "passes" / release / "protein_facts.parquet").is_file()
        assert build(tmp_path, list_path)[1]["status"] == "complete"

    def test_an_archive_with_no_pass_folder_is_refused(self, tmp_path: Path) -> None:
        list_path = write_list(tmp_path, 183, scenario(), separate_pass=(160,))
        _edit_json(list_path, lambda d: d["snapshots"][0].pop("flat_file_pass"))
        assert main(["passes", "--snapshots", str(list_path)]) == 2

    def test_an_archive_that_is_not_the_photo_s_is_refused(self, tmp_path: Path) -> None:
        list_path = write_list(tmp_path, 183, scenario(), separate_pass=(160,))
        _edit_json(
            _photo(list_path, 160) / "photo.json",
            lambda p: p["sources"]["uniprot"].update(archive_sha256="0" * 64),
        )
        assert main(["passes", "--snapshots", str(list_path), "--workers", "1"]) == 2

    def test_the_store_command_names_a_refusal(self, tmp_path: Path, capsys: Any) -> None:
        list_path = write_list(tmp_path, 183, scenario(), separate_pass=(160,))
        argv = ["store", "--snapshots", str(list_path), "--out", str(tmp_path / "out")]
        argv += ["--work", str(tmp_path / "work"), "--revision", "0" * 40]
        assert main(argv) == 2
        assert "holds no flat-file pass record" in capsys.readouterr().out


def test_an_archive_without_the_flat_file_masks_its_swiss_prot_members(tmp_path: Path) -> None:
    specs = scenario()[:2]
    bare = ReleaseSpec(RELEASE_2016.release, RELEASE_2016.published, None)
    specs = [replace(spec, uniprot=bare) for spec in specs]
    folder, manifest = build(tmp_path, write_list(tmp_path, 165, specs))
    assert manifest["status"] == "complete", manifest["refusals"]
    record = manifest["snapshots"][0]
    assert (record["swiss_prot_members"], record["masked"]) == (3, 3)
    assert manifest["uniprot_releases"][0]["flat_file_read"] is False
    assert facts_at(open_store(folder), 160, [P1])["proteins"][P1]["source"] == "masked"
