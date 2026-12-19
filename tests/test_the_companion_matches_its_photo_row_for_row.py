"""Invariant 38: the companion matches its photo.

The photo companion (ontology and annotation history, section 4.3) reads the photo's own GAF
once more: the GAF must hash as the photo recorded, and the identity multiset recounted
from its member rows must equal the one of the photo's ``rows.parquet``, which the real rows
pass writes here from the same lines. A photo that lost a row, or a GAF that is not the
photo's, is never verified, so the login node keeps the raw GAF (decision B1 (a)).
"""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from protea.core.cut_photo.companion import (
    CompanionRefused,
    GafRead,
    PresenceSet,
    companion_current,
    companion_pass,
    presence_pass,
    verify,
)
from protea.core.cut_photo.companion_records import verified_record
from tests.helpers.companion_photos import gaf_lines, row, write_photo


def _built(tmp_path: Path, lines: list[str] | None = None) -> tuple[Path, Path, str, dict]:
    lines = lines or gaf_lines()
    photo = tmp_path / "photos" / "142"
    sha = write_photo(photo, lines)
    out = photo / "companion"
    chosen = PresenceSet(name="lattice", declared={"P11111": 125, "P44444": 142}, paired={"P44444"})
    record = companion_pass(
        iter(lines),
        photo=photo,
        out=out,
        read=GafRead(142, sha, "r"),
        chosen=chosen,
    )
    return photo, out, sha, record


def test_the_companion_recounts_the_photos_rows_identity_for_identity(tmp_path: Path) -> None:
    photo, out, sha, record = _built(tmp_path)
    alignment = record["alignment"]
    assert alignment["equal"]
    assert alignment["gaf"]["rows"] == pq.read_metadata(photo / "rows.parquet").num_rows == 9
    assert companion_current(out, sha)
    # The pass's own measures, which size the cluster's requests.
    assert record["resources"]["peak_rss_bytes"] > 0 and record["resources"]["wall_seconds"] >= 0
    assert verify(out, sha, "lattice", "r") == []
    verified = json.loads((out / verified_record("lattice")).read_text())
    assert verified["gaf_sha256"] == sha
    assert set(verified["records"]) == {"companion.json", "gaf_presence.lattice.json"}


def test_the_companion_keeps_what_the_photo_drops(tmp_path: Path) -> None:
    _, out, _, record = _built(tmp_path)
    entries = pq.read_table(out / "entries.parquet").to_pylist()
    symbols = {(e["accession"], e["symbol"]): e["rows"] for e in entries}
    assert symbols[("P22222", "OTHER_SYMBOL")] == 1 and symbols[("P22222", "SYM_P22222")] == 2
    extras = pq.read_table(out / "row_extras.parquet").to_pylist()
    by_kind = {(e["extension"], e["isoform"]): e["rows"] for e in extras}
    # The two rows differing only by their date share an identity: one key, two rows.
    assert by_kind == {("part_of(CL:0000057)", ""): 2, ("", "UniProtKB:P22222-2"): 1}
    others = pq.read_table(out / "other_objects_rows.parquet").to_pylist()
    assert [o["db"] for o in others] == ["ComplexPortal", "RNAcentral"]
    assert all(len(o) == 17 for o in others)
    mappings = pq.read_table(out / "applied_mappings.parquet").to_pylist()
    key = {(m["reference"], m["with_from_item"], m["go_id"], m["negated"]): m for m in mappings}
    interpro = key[("GO_REF:0000002", "InterPro:IPR000001", "GO:0003824", "")]
    assert (interpro["rows"], interpro["runs"]) == (3, 3)
    assert key[("GO_REF:0000002", "InterPro:IPR000001", "GO:0016787", "NOT")]["rows"] == 1
    assert key[("GO_REF:0000033", "PANTHER:PTN000001", "GO:0006412", "")]["code"] == "IBA"
    assert record["counts"]["applied_mapping_order_breaks"] >= 1
    assert set(record["files"]) == {
        "entries.parquet",
        "row_extras.parquet",
        "other_objects_rows.parquet",
        "census.parquet",
        "applied_mappings.parquet",
    }


def test_a_photo_that_lost_a_row_is_never_verified(tmp_path: Path) -> None:
    lines = gaf_lines()
    photo = tmp_path / "photos" / "142"
    sha = write_photo(photo, lines)
    rows = pq.read_table(photo / "rows.parquet")
    pq.write_table(rows.slice(1), photo / "rows.parquet")
    out = photo / "companion"
    chosen = PresenceSet(name="lattice", declared={"P11111": 125})
    record = companion_pass(
        iter(lines),
        photo=photo,
        out=out,
        read=GafRead(142, sha, "r"),
        chosen=chosen,
    )
    assert not record["alignment"]["equal"]
    problems = verify(out, sha, "lattice", "r")
    assert any("invariant 38" in p for p in problems)
    assert not (out / verified_record("lattice")).exists()
    # Its files hash as recorded, yet it is not current: a later run reads the GAF again.
    assert not companion_current(out, sha)


def test_a_gaf_that_is_not_the_photos_is_refused(tmp_path: Path) -> None:
    lines = gaf_lines()
    photo = tmp_path / "photos" / "142"
    write_photo(photo, lines)
    with pytest.raises(CompanionRefused, match="the photo recorded"):
        companion_pass(
            iter(lines),
            photo=photo,
            out=photo / "companion",
            read=GafRead(142, "0" * 64, "r"),
        )


def test_a_companion_file_changed_after_it_was_written_is_not_verified(tmp_path: Path) -> None:
    _, out, sha, _ = _built(tmp_path)
    (out / "entries.parquet").write_bytes(b"changed")
    assert any("entries.parquet" in p for p in verify(out, sha, "lattice", "r"))
    assert any("GAF" in p for p in verify(out, "f" * 64, "lattice", "r"))


def test_no_companion_table_depends_on_the_row_dates(tmp_path: Path) -> None:
    """Invariant 3 holds: shuffled member-row dates leave every member-derived table as is."""
    _, out, _, _ = _built(tmp_path / "a")
    shuffled = [
        line.replace("\t20150101\t", "\t20991231\t") if line.startswith("UniProtKB") else line
        for line in gaf_lines()
    ]
    _, again, _, _ = _built(tmp_path / "b", shuffled)
    # other_objects_rows.parquet keeps every column, the date included (4.3): it is the one
    # content file outside invariant 42.
    for name in (
        "entries.parquet",
        "row_extras.parquet",
        "census.parquet",
        "applied_mappings.parquet",
        "gaf_presence.lattice.parquet",
    ):
        assert (out / name).read_bytes() == (again / name).read_bytes(), name


def test_the_entries_hold_the_same_in_any_accession_order(tmp_path: Path) -> None:
    """Written per run when the accessions come in order, summed again when the order breaks."""
    _, out, _, record = _built(tmp_path / "a")
    lines = gaf_lines()
    head = [line for line in lines if line.startswith("!")]
    body = [line for line in lines if not line.startswith("!")]
    ordered = sorted(body, key=lambda line: line.split("\t")[1] if "\t" in line else "")
    _, again, _, in_order = _built(tmp_path / "b", head + ordered)
    assert record["counts"]["entry_order_breaks"] >= 1
    assert in_order["counts"]["entry_order_breaks"] == 0
    assert record["counts"]["accessions_with_entries"] == 3
    assert in_order["counts"]["accessions_with_entries"] == 3
    entries = pq.read_table(out / "entries.parquet").to_pylist()
    assert entries == pq.read_table(again / "entries.parquet").to_pylist()
    assert entries == sorted(entries, key=lambda e: tuple(e.values()))


def test_the_any_row_scan_alone_gives_the_companions_answer(tmp_path: Path) -> None:
    _, out, sha, _ = _built(tmp_path)
    chosen = PresenceSet(name="series", declared={"P11111": 125, "P44444": 142}, paired={"P44444"})
    presence_pass(iter(gaf_lines()), out=out, chosen=chosen, read=GafRead(142, sha, "r"))
    lattice = pq.read_table(out / "gaf_presence.lattice.parquet").to_pylist()
    series = pq.read_table(out / "gaf_presence.series.parquet").to_pylist()
    assert lattice == series
    assert {r["accession"]: r["any_row"] for r in series} == {"P11111": True, "P44444": False}


def test_a_short_member_line_is_read_as_the_rows_pass_reads_it(tmp_path: Path) -> None:
    lines = [*gaf_lines()[:-1], row("P33333", "GO:0005515", "IDA", "PMID:9")[:-3] + "\n"]
    _, _, _, record = _built(tmp_path, lines)
    assert record["alignment"]["equal"]
