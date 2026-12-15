"""The GPAD and GPI census of a GOA release: counts only (decision B13 (a)).

Three small gzipped files of one release, written as GOA writes them: the census counts
every row of each, aligns the GPAD rows with the GAF's on their shared identity (an
isoform named in the GAF's column 17 is GPAD's object), reads GPAD's relation and
negation, its ECO ids beside the GAF's codes, its property keys, and finds which
model-organism ids of the GAF's phylogenetic rows the GPI names.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import pyarrow.parquet as pq

from protea.core.cut_photo.gpad_census import gpad_census, main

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
    "UniProtKB\tP11111\tA\tAlpha\t\tprotein\ttaxon:9606\t\tMGI:MGI:7|Ensembl:ENSG1\t",
    "UniProtKB\tP33333\tB\tBeta\t\tprotein\ttaxon:9606\t\t\t",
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


def _files(tmp_path: Path, gpad: list[str] = GPAD) -> tuple[Path, Path, Path]:
    return (
        _gz(tmp_path / "goa_uniprot_all.gaf.142.gz", GAF),
        _gz(tmp_path / "gp_association.goa_uniprot.142.gz", gpad),
        _gz(tmp_path / "gp_information.goa_uniprot.142.gz", GPI),
    )


def test_the_census_counts_every_row_and_aligns_gpad_with_the_gaf(tmp_path: Path) -> None:
    gaf, gpad, gpi = _files(tmp_path)
    out = tmp_path / "census"
    record = gpad_census(gaf, gpad, gpi, release=142, out=out, revision="rev")
    assert record["totals"] == {"gaf_rows": 4, "gpad_rows": 4, "gpi_rows": 2}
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
