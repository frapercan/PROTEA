"""A small GAF and the truth-only photo the real rows pass builds from it, for the photo
companion's tests (ontology and annotation history, section 4.3).

The photo's ``rows.parquet`` is written by :func:`protea.core.cut_photo.rows.rows_pass` on
the same lines, so a companion that recounts the identities differently from the photo's
own pass is caught. The GAF holds member rows of every kind the companion keeps (an
annotation extension, an isoform, a negation, a row repeated with another date), rows of a
protein outside the members, rows of other databases, a short member line and a blank
line.
"""

from __future__ import annotations

import gzip
import hashlib
import json
from collections.abc import Sequence
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.cut_photo.measure import PassSource
from protea.core.cut_photo.rows import rows_pass

MEMBERS = ("P11111", "P22222", "P33333")
SWISSPROT = ("P11111", "P22222", "P33333", "P44444")


def gaf_line(*columns: str) -> str:
    return "\t".join(columns) + "\n"


def row(
    accession: str,
    go_id: str,
    code: str,
    reference: str,
    with_from: str = "",
    *,
    qualifier: str = "",
    db: str = "UniProtKB",
    assigner: str = "UniProt",
    when: str = "20150101",
    extension: str = "",
    isoform: str = "",
    symbol: str = "",
) -> str:
    """One 17-column GAF 2.1 line."""
    return gaf_line(
        db,
        accession,
        symbol or f"SYM_{accession}",
        qualifier,
        go_id,
        reference,
        code,
        with_from,
        "F",
        f"name of {accession}",
        f"syn1|syn2 of {accession}",
        "protein",
        "taxon:9606",
        when,
        assigner,
        extension,
        isoform,
    )


def gaf_lines() -> list[str]:
    return [
        "!gaf-version: 2.1\n",
        "!Generated: 2015-04-20 10:00\n",
        row(
            "P11111",
            "GO:0005515",
            "IPI",
            "PMID:1",
            "UniProtKB:P22222",
            extension="part_of(CL:0000057)",
        ),
        row(
            "P11111",
            "GO:0005515",
            "IPI",
            "PMID:1",
            "UniProtKB:P22222",
            extension="part_of(CL:0000057)",
            when="20150202",
        ),
        row(
            "P11111", "GO:0003824", "IEA", "GO_REF:0000002", "InterPro:IPR000001|InterPro:IPR000002"
        ),
        row("P11111", "GO:0016787", "IEA", "GO_REF:0000002", "InterPro:IPR000001", qualifier="NOT"),
        row("P22222", "GO:0003824", "IEA", "GO_REF:0000002", "InterPro:IPR000001"),
        row(
            "P22222",
            "GO:0006412",
            "IBA",
            "GO_REF:0000033",
            "PANTHER:PTN000001|UniProtKB:Q99999",
            isoform="UniProtKB:P22222-2",
        ),
        row("P22222", "GO:0006412", "EXP", "PMID:2", symbol="OTHER_SYMBOL"),
        row("A0A001", "GO:0003824", "IEA", "GO_REF:0000002", "InterPro:IPR000001"),
        row("A0A002", "GO:0016787", "IEA", "GO_REF:0000002", "InterPro:IPR000002"),
        row("P11111", "GO:0003824", "IEA", "GO_REF:0000002", "InterPro:IPR000002"),
        row("CPX-1", "GO:0005634", "IDA", "PMID:3", db="ComplexPortal", assigner="ComplexPortal"),
        row("URS0001", "GO:0005634", "IEA", "GO_REF:0000002", "Rfam:RF00001", db="RNAcentral"),
        gaf_line(
            "UniProtKB",
            "P33333",
            "S3",
            "",
            "GO:0005634",
            "PMID:4",
            "IDA",
            "",
            "C",
            "n",
            "s",
            "protein",
            "taxon:9606",
            "20150101",
            "UniProt",
        ),
        "\n",
    ]


def gaf_bytes(lines: Sequence[str]) -> bytes:
    return gzip.compress("".join(lines).encode(), mtime=0)


def write_photo(folder: Path, lines: Sequence[str], release: int = 142) -> str:
    """The truth-only photo of ``lines`` in ``folder``; returns the GAF's sha256."""
    folder.mkdir(parents=True, exist_ok=True)
    accessions = sorted(MEMBERS)
    pq.write_table(
        pa.table(
            {
                "accession": accessions,
                "superset": [True] * len(accessions),
                "truth": [False] * len(accessions),
                "curated": [False] * len(accessions),
                "neighbour": [False] * len(accessions),
                "cluster": pa.array([None] * len(accessions), pa.string()),
                "md5": ["0" * 32] * len(accessions),
            }
        ),
        folder / "members.parquet",
    )
    pq.write_table(
        pa.table({"accession": list(SWISSPROT), "md5": ["0" * 32] * 4, "sequence": ["M"] * 4}),
        folder / "sequences.parquet",
    )
    source = PassSource(
        release=release,
        published=date(2015, 4, 27),
        cut_release=release,
        cut_date=date(2015, 4, 27),
        out=folder,
    )
    rows_pass(iter(lines), members_path=folder / "members.parquet", source=source)
    gaf_sha = hashlib.sha256(gaf_bytes(lines)).hexdigest()
    photo = {
        "kind": "truth_only",
        "status": "complete",
        "cut_release": release,
        "sources": {"goa": {"sha256": gaf_sha}},
    }
    (folder / "photo.json").write_text(json.dumps(photo), encoding="utf-8")
    return gaf_sha


def write_ended(folder: Path, status: str = "complete") -> None:
    """The snapshot manifest the series job leaves once a release has ended."""
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "snapshot.json").write_text(json.dumps({"status": status}), encoding="utf-8")
