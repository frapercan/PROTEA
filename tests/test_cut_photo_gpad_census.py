"""The GPAD and GPI census of a GOA release: counts only (decision B13 (a)).

Three small gzipped files of one release, written as GOA writes them: the census counts
every row of each, aligns the GPAD rows with the GAF's on their shared identity (an
isoform named in the GAF's column 17 is GPAD's object), reads GPAD's relation and
negation, its ECO ids beside the GAF's codes, its property keys, and finds which
model-organism ids of the GAF's phylogenetic rows the GPI names. The GPI is read in the
layout its ``!gpi-version`` header names (GOA writes 1.1, nine columns with no DB column;
GO's specification 1.2 writes ten, DB first), and a file of another version, or without its
version header, is refused before the GAF is read.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from protea.core.cut_photo.gpad_census import CensusRefused, gpad_census, main, read_header

GAF = [
    "!gaf-version: 2.1",
    "UniProtKB\tP11111\tA\t\tGO:0005515\tPMID:1\tIPI\tUniProtKB:P22222\tF\t\t\tprotein\ttaxon:9606\t20200101\tUniProt\t\t",
    "UniProtKB\tP11111\tA\tNOT\tGO:0005634\tGO_REF:0000033\tIBA\tPANTHER:PTN1|MGI:MGI:7\tC\t\t\tprotein\ttaxon:9606\t20200101\tGO_Central\t\t",
    "UniProtKB\tP33333\tB\t\tGO:0008150\tGO_REF:0000002\tIEA\tInterPro:IPR1\tP\t\t\tprotein\ttaxon:9606\t20200101\tInterPro\t\tUniProtKB:P33333-2",
    "UniProtKB\tP33333\tB\t\tGO:0003674\tGO_REF:0000033\tIBA\tPANTHER:PTN2|FB:FBgn9\tF\t\t\tprotein\ttaxon:9606\t20200101\tGO_Central\t\t",
]
GPAD = [
    "!gpa-version: 1.1",
    "UniProtKB\tP11111\tenables\tGO:0005515\tPMID:1\tECO:0000353\tUniProtKB:P22222\t\t20200101\tUniProt\t\tgo_evidence=IPI",
    "UniProtKB\tP11111\tNOT|part_of\tGO:0005634\tGO_REF:0000033\tECO:0000318\tPANTHER:PTN1|MGI:MGI:7\t\t20200101\tGO_Central\t\tgo_evidence=IBA",
    "UniProtKB\tP33333-2\tinvolved_in\tGO:0008150\tGO_REF:0000002\tECO:0000256\tInterPro:IPR1\t\t20200101\tInterPro\toccurs_in(CL:1)\t",
    "UniProtKB\tP33333\tenables\tGO:0003674\tGO_REF:0000033\tECO:0000318\tPANTHER:PTN2|FB:FBgn9\t\t20200101\tGO_Central\t\tgo_evidence=IBA|contributor=x",
]
GPI = [
    "!gpi-version: 1.2",
    "UniProtKB\tP11111\tA\tAlpha\t\tprotein\ttaxon:9606\t\tMGI:MGI:7|Ensembl:ENSG1\tdb_subset=Swiss-Prot",
    "UniProtKB\tP33333\tB\tBeta\t\tprotein\ttaxon:9606\t\t\tdb_subset=TrEMBL",
    "UniProtKB\tP33333-2\tB\tBeta\t\tprotein\ttaxon:9606\tUniProtKB:P33333\t\tdb_subset=TrEMBL",
]
#: The same rows as GOA writes GPI 1.1: no DB column (the ``!namespace`` header names it),
#: DB_Xref(s) in column 8, properties in column 9. The header lines are GOA's own.
GPI_1_1 = [
    "!gpi-version: 1.1",
    "!namespace: UniProtKB",
    "!",
    "!   name                   required? cardinality   GAF column #  Example content",
    "!   DB_Object_ID           required \t1             2/17          Q4VCS5-1",
    "!   Parent_Object_ID       optional  0 or 1        -             UniProtKB:Q4VCS5",
    "!   DB_Xref(s)             optional  0 or greater  -             WB:WBGene00000035",
    "!",
    *(line.split("\t", 1)[1] for line in GPI[1:]),
]


def _gz(path: Path, lines: list[str]) -> Path:
    path.write_bytes(gzip.compress(("\n".join(lines) + "\n").encode(), mtime=0))
    return path


def _counts(out: Path, table: str) -> dict[tuple[str, ...], int]:
    rows = pq.read_table(out / "gpad_census.parquet").to_pylist()
    return {
        tuple(r[f"key_{i}"] for i in range(1, 5) if r[f"key_{i}"]): r["rows"]
        for r in rows
        if r["table"] == table
    }


def _files(tmp_path: Path, gpad: list[str] = GPAD, gpi: list[str] = GPI) -> tuple[Path, Path, Path]:
    return (
        _gz(tmp_path / "goa_uniprot_all.gaf.142.gz", GAF),
        _gz(tmp_path / "gp_association.goa_uniprot.142.gz", gpad),
        _gz(tmp_path / "gp_information.goa_uniprot.142.gz", gpi),
    )


def test_the_census_counts_every_row_and_aligns_gpad_with_the_gaf(tmp_path: Path) -> None:
    gaf, gpad, gpi = _files(tmp_path)
    out = tmp_path / "census"
    record = gpad_census(gaf, gpad, gpi, release=142, out=out, revision="rev")
    assert record["totals"] == {"gaf_rows": 4, "gpad_rows": 4, "gpi_rows": 3}
    assert record["versions"] == {"gaf": "2.1", "gpad": "1.1", "gpi": "1.2"}
    assert record["alignment"]["equal"], record["alignment"]
    assert all(k["equal"] for k in record["alignment"]["by_key"])
    assert json.loads((out / "gpad_census.json").read_text())["release"] == 142
    assert _counts(out, "gpad_relation_by_negation") == {
        ("enables",): 2,
        ("part_of", "NOT"): 1,
        ("involved_in",): 1,
    }
    assert _counts(out, "gpad_object_kind") == {
        ("UniProtKB", "entry"): 3,
        ("UniProtKB", "isoform"): 1,
    }
    assert _counts(out, "gpad_property_keys") == {("go_evidence",): 3, ("contributor",): 1, (): 1}
    assert _counts(out, "gpad_eco_by_go_evidence_property")[("ECO:0000318", "IBA")] == 2
    assert _counts(out, "iba_model_organism_ids") == {
        ("MGI", "named_in_gpi"): 1,
        ("FB", "not_named_in_gpi"): 1,
    }


def test_a_row_gpad_does_not_hold_breaks_the_alignment(tmp_path: Path) -> None:
    gaf, gpad, gpi = _files(tmp_path, GPAD[:-1])
    record = gpad_census(gaf, gpad, gpi, release=142, out=tmp_path / "census", revision="")
    assert not record["alignment"]["equal"]
    assert (record["alignment"]["gaf"]["rows"], record["alignment"]["gpad"]["rows"]) == (4, 3)
    # Per joint key, the census says where: only the GO_Central IBA key differs.
    by_key = {
        (k["database"], k["assigner"], k["reference_class"], k["negation"]): k
        for k in record["alignment"]["by_key"]
    }
    differing = [key for key, k in by_key.items() if not k["equal"]]
    assert differing == [("UniProtKB", "GO_Central", "GO_REF:0000033", "")]
    assert by_key[differing[0]]["gaf"]["rows"] == 1 and by_key[differing[0]]["gpad"]["rows"] == 0
    assert (record["alignment"]["keys"], record["alignment"]["keys_equal"]) == (4, 3)


def test_the_command_line_writes_the_census(tmp_path: Path, capsys: object) -> None:
    gaf, gpad, gpi = _files(tmp_path)
    out = tmp_path / "census"
    args = ["--gaf", str(gaf), "--gpad", str(gpad), "--gpi", str(gpi), "--out", str(out)]
    assert main([*args, "--release", "142"]) == 0
    assert (out / "gpad_census.json").is_file() and (out / "gpad_census.parquet").is_file()


@pytest.mark.parametrize("gpi", [GPI_1_1, GPI], ids=["gpi_1_1", "gpi_1_2"])
def test_each_gpi_version_is_read_in_its_own_layout(tmp_path: Path, gpi: list[str]) -> None:
    gaf, gpad, gpi_path = _files(tmp_path, gpi=gpi)
    out = tmp_path / "census"
    record = gpad_census(gaf, gpad, gpi_path, release=142, out=out, revision="")
    assert record["versions"]["gpi"] == gpi[0].split(": ")[1]
    assert record["totals"]["gpi_rows"] == 3
    # Keyed by database and object type, never by accession and taxon.
    assert _counts(out, "gpi_database_by_object_type") == {("UniProtKB", "protein"): 3}
    # The cross-references, never the properties column.
    assert _counts(out, "gpi_cross_reference_prefixes") == {
        ("Ensembl",): 1,
        ("MGI",): 1,
        (): 2,
    }
    assert _counts(out, "iba_model_organism_ids") == {
        ("MGI", "named_in_gpi"): 1,
        ("FB", "not_named_in_gpi"): 1,
    }


def _many_proteins(n: int) -> list[str]:
    rows = (
        f"Q{i:05d}\tS{i}\tName {i}\tS{i}_SYN\tprotein\ttaxon:{9606 + i}\t\tEnsembl:ENSG{i}"
        "\tdb_subset=TrEMBL"
        for i in range(n)
    )
    return [*GPI_1_1[:2], *rows]


def test_the_census_holds_no_structure_per_protein(tmp_path: Path) -> None:
    """A GPI of many proteins, each with its own accession and taxon, adds no census key."""
    sizes = {}
    for n in (50, 5000):
        folder = tmp_path / str(n)
        folder.mkdir()
        gaf, gpad, gpi = _files(folder, gpi=_many_proteins(n))
        out = folder / "census"
        gpad_census(gaf, gpad, gpi, release=142, out=out, revision="")
        rows = pq.read_table(out / "gpad_census.parquet").to_pylist()
        sizes[n] = len(rows)
        assert _counts(out, "gpi_database_by_object_type") == {("UniProtKB", "protein"): n}
        assert _counts(out, "gpi_cross_reference_prefixes") == {("Ensembl",): n}
        keys = {r[f"key_{i}"] for r in rows for i in range(1, 5)}
        assert not any(key.startswith(("Q0", "taxon:", "db_subset")) for key in keys)
    assert sizes[50] == sizes[5000]


REFUSED = [
    ("gpi", ["!gpi-version: 2.0"], "is gpi-version 2.0; the census reads 1.1, 1.2 only"),
    ("gpi", [line for line in GPI if not line.startswith("!")], "has no !gpi-version header"),
    ("gpi", [GPI_1_1[0], *GPI_1_1[2:]], "with no !namespace header"),
    ("gpad", ["!gpa-version: 1.0", *GPAD[1:]], "is gpa-version 1.0; the census reads 1.1 only"),
    ("gpad", ["!gpad-version: 2.0"], "has no !gpa-version header"),
]


@pytest.mark.parametrize(("kind", "lines", "reason"), REFUSED)
def test_a_version_the_census_does_not_read_is_refused_before_the_gaf(
    tmp_path: Path, kind: str, lines: list[str], reason: str
) -> None:
    _, gpad, gpi = _files(tmp_path, **{kind: lines})
    # The GAF is never opened: the headers are read first.
    gaf = tmp_path / "not_fetched.gaf.gz"
    out = tmp_path / "census"
    with pytest.raises(CensusRefused, match=reason.replace(".", r"\.")):
        gpad_census(gaf, gpad, gpi, release=142, out=out, revision="")
    assert not out.exists()


def test_the_command_line_prints_the_refusal(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    gaf, gpad, gpi = _files(tmp_path, gpi=["!gpi-version: 2.0"])
    out = tmp_path / "census"
    args = ["--gaf", str(gaf), "--gpad", str(gpad), "--gpi", str(gpi), "--out", str(out)]
    assert main([*args, "--release", "142"]) == 2
    assert capsys.readouterr().out.startswith("REFUSED: gp_information.goa_uniprot.142.gz is")
    assert not out.exists()


def test_a_blank_line_before_the_version_header_is_read_past(tmp_path):
    """A blank line among the header lines does not end the header."""
    path = tmp_path / "blank.gpi.gz"
    with gzip.open(path, "wt") as handle:
        handle.write("\n!gpi-version: 1.1\n!namespace: UniProtKB\nP12345\tSYM\n")
    header = read_header(path)
    assert header["gpi-version"] == "1.1"
    assert header["namespace"] == "UniProtKB"
