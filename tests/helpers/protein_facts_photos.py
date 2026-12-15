"""Tiny Swiss-Prot flat files, archives, photos and declared lists for the protein facts store.

The flat files are written as UniProt writes them, in the old layouts (a feature key in
columns 6 to 13, ``P12345:GENE; NbExp=1`` interactions, no Rhea ids) and the current ones
(``FT   DOMAIN          41..156``, ``P69905; P68871: HBB; NbExp=12``, ``Xref=Rhea:...``).
Each archive is shaped as UniProt's ``uniprot_sprot-only`` archive and read by the real
secondary-accession pass, which writes the protein facts table into the photo's folder (or
the folder a list declares), so the store is built from what the pass writes.

A photo here holds the two files the store reads (``members.parquet`` and ``rows.parquet``)
and its ``photo.json``: the cut, the GOA date and the GAF's own generation date, the paired
UniProt release with its archive's sha256, and the sha256 of each output.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import io
import json
import tarfile
from dataclasses import dataclass, field, replace
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.cut_photo.measure import PassSource
from protea.core.cut_photo.secondaries import secondaries_pass
from protea.core.protein_facts.build import request_from_list
from protea.core.protein_facts.store import build_store

ROOT = Path(__file__).resolve().parents[2]

P1, Q2, O3, A0, N7, R6 = "P11111", "Q22222", "O33333", "A0A000A0A0", "N77777", "R66666"

#: P11111 in the old layouts: every family the flat file gives, and lines no family reads
#: (DR PDB, DR GO, DR EMBL, a free-text comment); an old location qualifier, a cross-species
#: partner as the old layout wrote it, a Gene3D id with its old prefix and a TIGRFAMs id.
P1_OLD = """ID   ONE_HUMAN               Reviewed;         120 AA.
AC   P11111; Q99999;
DT   01-JAN-1990, integrated into UniProtKB/Swiss-Prot.
DT   01-JAN-1990, sequence version 1.
DT   05-OCT-2016, entry version 150.
DE   RecName: Full=Kinase one;
DE            EC=2.7.11.1;
OS   Homo sapiens (Human).
OC   Eukaryota; Metazoa; Chordata; Craniata; Vertebrata; Euteleostomi;
OC   Mammalia; Primates; Hominidae; Homo.
OX   NCBI_TaxID=9606;
RN   [1]
RX   PubMed=1000001; DOI=10.1000/one;
RX   MEDLINE=99999; PubMed=1000002;
CC   -!- FUNCTION: Phosphorylates things. Cytoplasm. Nucleus.
CC   -!- SUBCELLULAR LOCATION: Cytoplasm (By similarity). Nucleus
CC       {ECO:0000269|PubMed:1000001}.
CC       Note=Moves to the nucleus on stress.
CC   -!- INTERACTION:
CC       Self; NbExp=2; IntAct=EBI-1, EBI-1;
CC       Q22222:TWO; NbExp=3; IntAct=EBI-1, EBI-2;
CC       P0C6X7:rep (xeno); NbExp=1; IntAct=EBI-1, EBI-9;
CC   -!- CATALYTIC ACTIVITY: ATP + a protein = ADP + a phosphoprotein.
CC   -----------------------------------------------------------------------
CC   Copyrighted by the UniProt Consortium, see https://www.uniprot.org/terms
CC   -----------------------------------------------------------------------
DR   EMBL; X00001; CAA00001.1; -; mRNA.
DR   PDB; 1ABC; X-ray; 2.00 A; A=1-120.
DR   InterPro; IPR000719; Prot_kinase_dom.
DR   InterPro; IPR011009; Kinase-like_dom_sf.
DR   Pfam; PF00069; Pkinase; 1.
DR   PROSITE; PS50011; PROTEIN_KINASE_DOM; 1.
DR   SMART; SM00220; S_TKc; 1.
DR   TIGRFAMs; TIGR00001; TIGR00001; 1.
DR   Gene3D; G3DSA:1.10.510.10; -; 1.
DR   SUPFAM; SSF56112; SSF56112; 1.
DR   Reactome; R-HSA-0000001; A pathway.
DR   UniPathway; UPA00001; -.
DR   GO; GO:0004674; F:protein serine/threonine kinase activity; IDA:UniProtKB.
PE   1: Evidence at protein level;
KW   3D-structure; ATP-binding; Kinase;
KW   Transferase.
FT   CHAIN         1    120       Kinase one.
FT                                /FTId=PRO_0000000001.
FT   DOMAIN       10    110       Protein kinase.
FT   HELIX        20     30
FT   STRAND       40     45
FT   BINDING      50     50       ATP.
SQ   SEQUENCE   120 AA;  13000 MW;  0123456789ABCDEF CRC64;
     MKVLAAGGMK VLAAGGMKVL
//
"""

#: P11111 in the current layouts, a release later: a new entry version, a keyword fewer,
#: an evidence tag on a keyword, interaction lines with both accessions (a cross-species
#: partner and a chain among them), Rhea ids, the TIGRFAMs id under NCBIfam.
P1_NEW = """ID   ONE_HUMAN               Reviewed;         120 AA.
AC   P11111; Q99999;
DT   01-JAN-1990, integrated into UniProtKB/Swiss-Prot.
DT   01-JAN-1990, sequence version 1.
DT   07-NOV-2018, entry version 175.
DE   RecName: Full=Kinase one;
DE            EC=2.7.11.1 {ECO:0000269|PubMed:1000001};
OS   Homo sapiens (Human).
OC   Eukaryota; Metazoa; Chordata; Craniata; Vertebrata; Euteleostomi;
OC   Mammalia; Primates; Hominidae; Homo.
OX   NCBI_TaxID=9606 {ECO:0000312|EMBL:CAA00001.1};
RN   [1]
RX   PubMed=1000001; DOI=10.1000/one;
CC   -!- SUBCELLULAR LOCATION: [Isoform 1]: Cell membrane; Single-pass membrane
CC       protein {ECO:0000255}. Cytoplasm.
CC   -!- INTERACTION:
CC       P11111; P11111: ONE; NbExp=2; IntAct=EBI-1, EBI-1;
CC       P11111-2; O33333-1: THREE; NbExp=1; IntAct=EBI-3, EBI-4;
CC       P11111; Q9BYF1: ACE2; Xeno; NbExp=6; IntAct=EBI-1, EBI-5;
CC       P11111; PRO_0000449623 [P0DTD1]: rep; Xeno; NbExp=3; IntAct=EBI-1,
CC       EBI-6;
CC   -!- CATALYTIC ACTIVITY:
CC       Reaction=ATP + L-seryl-[protein] = ADP + H(+) + O-phospho-L-seryl-
CC         [protein]; Xref=Rhea:RHEA:17989, Rhea:RHEA-COMP:9863,
CC         ChEBI:CHEBI:15378; EC=2.7.11.1;
DR   InterPro; IPR000719; Prot_kinase_dom.
DR   Pfam; PF00069; Pkinase; 2.
DR   PANTHER; PTHR24345; PTHR24345; 1.
DR   NCBIfam; TIGR00001; TIGR00001; 1.
DR   Gene3D; 1.10.510.10; -; 1.
DR   PDB; 1ABC; X-ray; 2.00 A; A=1-120.
PE   1: Evidence at protein level;
KW   ATP-binding {ECO:0000255|HAMAP-Rule:MF_00001}; Kinase;
KW   Transferase.
FT   CHAIN           1..120
FT                   /note="Kinase one"
FT                   /id="PRO_0000000001"
FT   DOMAIN          10..110
FT                   /note="Protein kinase"
FT   TURN            60..62
SQ   SEQUENCE   120 AA;  13000 MW;  0123456789ABCDEF CRC64;
     MKVLAAGGMK VLAAGGMKVL
//
"""

#: The fact families P1_OLD and P1_NEW give, counted by hand from the text above.
P1_OLD_FAMILIES = {
    "entry_version": 1,
    "sequence_version": 1,
    "protein_existence": 1,
    "keyword": 4,
    "ec_number": 1,
    "subcellular_location": 2,
    "interpro": 2,
    "pfam": 1,
    "signature": 3,
    "pathway": 2,
    "organism": 1,
    "taxon": 1,
    "lineage": 1,
    "interaction_partner": 3,
    "literature": 2,
    "feature_key": 3,
    "secondary_structure_key": 2,
    "structure_classification": 2,
}
P1_NEW_FAMILIES = {
    "entry_version": 1,
    "sequence_version": 1,
    "protein_existence": 1,
    "keyword": 3,
    "ec_number": 1,
    "subcellular_location": 2,
    "interpro": 1,
    "pfam": 1,
    "signature": 2,
    "reaction": 1,
    "organism": 1,
    "taxon": 1,
    "lineage": 1,
    "interaction_partner": 4,
    "literature": 1,
    "feature_key": 2,
    "secondary_structure_key": 1,
    "structure_classification": 1,
}


def small_entry(accession: str, entry_version: int, keyword: str, *, host: bool = False) -> str:
    """An entry with a few lines: versions, existence, one keyword, a taxon and a host."""
    lines = [
        f"ID   {accession}_TEST               Reviewed;         10 AA.",
        f"AC   {accession};",
        "DT   01-JAN-2000, sequence version 1.",
        f"DT   01-JAN-2016, entry version {entry_version}.",
        "OS   Mus musculus (Mouse).",
        "OC   Eukaryota; Metazoa; Chordata.",
        "OX   NCBI_TaxID=10090;",
    ]
    if host:
        lines.append("OH   NCBI_TaxID=9606; Homo sapiens (Human).")
    lines += [
        "PE   2: Evidence at transcript level;",
        f"KW   {keyword}.",
        "SQ   SEQUENCE   10 AA;  1000 MW;  0123456789ABCDEF CRC64;",
        "     MKVLAAGGMK",
        "//",
    ]
    return "\n".join(lines) + "\n"


def archive(folder: Path, name: str, flat_file: str | None) -> Path:
    """An archive shaped as ``uniprot_sprot-only``: the flat file (when given) and a FASTA."""
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    members = {"uniprot_sprot.fasta.gz": b">sp|X|X\nM\n"}
    if flat_file is not None:
        members = {"uniprot_sprot.dat.gz": flat_file.encode(), **members}
    with tarfile.open(path, "w:gz") as tar:
        for member, content in members.items():
            data = gzip.compress(content, mtime=0)
            info = tarfile.TarInfo(member)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return path


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


@dataclass
class ReleaseSpec:
    """A paired UniProt release: its name, publication date and flat file."""

    release: str
    published: date
    flat_file: str | None


@dataclass
class SnapshotSpec:
    """A synthetic snapshot: its GOA release and date, its paired release and its rows.

    ``rows`` are ``(accession, evidence code, with/from)``; every accession a row names is
    a member, a member in Swiss-Prot when the paired flat file holds its entry (or when
    listed in ``swiss_prot_extra``, which the flat file does not hold).
    """

    release: int
    goa_date: date
    uniprot: ReleaseSpec
    rows: list[tuple[str, str, str]]
    swiss_prot: list[str] = field(default_factory=list)
    date_generated: str = ""
    role: str = "lattice"


def write_photo(root: Path, spec: SnapshotSpec, archive_path: Path) -> Path:
    """The photo of ``spec`` under ``root/<release>/photo``, with its manifest, and no pass."""
    folder = root / str(spec.release) / "photo"
    folder.mkdir(parents=True, exist_ok=True)
    accessions = sorted({row[0] for row in spec.rows} | set(spec.swiss_prot))
    pq.write_table(
        pa.table(
            {
                "accession": accessions,
                "superset": [a in spec.swiss_prot for a in accessions],
                "truth": [False] * len(accessions),
            }
        ),
        folder / "members.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "accession": [row[0] for row in spec.rows],
                "go_id": ["GO:0003674"] * len(spec.rows),
                "code": [row[1] for row in spec.rows],
                "with_from": [row[2] for row in spec.rows],
            }
        ),
        folder / "rows.parquet",
    )
    url = f"https://example.org/uniprot_sprot-only{spec.uniprot.release}.tar.gz"
    photo = {
        "photo": "cut-photo",
        "kind": "truth_only",
        "cut_release": spec.release,
        "cut_date": spec.goa_date.isoformat(),
        "status": "complete",
        "outputs": {name: sha256(folder / name) for name in ("members.parquet", "rows.parquet")},
        "sources": {
            "goa": {"release": spec.release, "date_generated": spec.date_generated},
            "uniprot": {
                "release": spec.uniprot.release,
                "published": spec.uniprot.published.isoformat(),
                "url": url,
                "archive_sha256": sha256(archive_path),
            },
        },
        "revision": "test",
    }
    (folder / "photo.json").write_text(json.dumps(photo, indent=2, sort_keys=True))
    return folder


def run_pass(spec: SnapshotSpec, archive_path: Path, out: Path) -> dict[str, Any]:
    """The real secondary-accession pass of the snapshot's paired archive into ``out``."""
    source = PassSource(
        release=spec.uniprot.release,
        published=spec.uniprot.published,
        cut_release=spec.release,
        cut_date=spec.goa_date,
        out=out,
    )
    return secondaries_pass(archive_path, source, source_url="https://example.org/sprot")


def record_in_photo(photo: Path, record: dict[str, Any]) -> None:
    """Copy a pass's outputs into the photo's manifest, as its manifest pass does."""
    manifest = json.loads((photo / "photo.json").read_text())
    manifest["outputs"].update(record["outputs"])
    (photo / "photo.json").write_text(json.dumps(manifest, indent=2, sort_keys=True))


RELEASE_2016 = ReleaseSpec(
    "2016_10",
    date(2016, 10, 5),
    P1_OLD + small_entry(Q2, 40, "Transport") + small_entry(O3, 7, "Repeat", host=True),
)
RELEASE_2017 = ReleaseSpec(
    "2017_10",
    date(2017, 10, 25),
    P1_OLD.replace("entry version 150", "entry version 160")
    + small_entry(Q2, 41, "Transport")
    + small_entry(O3, 7, "Repeat", host=True),
)
#: Published on the GOA date of snapshot 183: a same-day pairing. Q22222 has left
#: Swiss-Prot.
RELEASE_2018 = ReleaseSpec("2018_10", date(2018, 11, 7), P1_NEW + small_entry(O3, 8, "Repeat"))


def scenario() -> list[SnapshotSpec]:
    """Four snapshots over three paired releases (160 and 165 share 2016_10).

    A0A000A0A0, outside Swiss-Prot, is seen through its electronic rows at every snapshot;
    N77777 only at 172 (a HAMAP rule); R66666's rows name nothing a family reads, so it is
    masked. P11111's own electronic row names InterPro too, but P11111 is in Swiss-Prot: its
    facts are the flat file's. At 183 Q22222 is outside Swiss-Prot and seen through its row.
    """
    sp = [P1, Q2, O3]
    a0 = [
        (A0, "IEA", "InterPro:IPR000719|InterPro:IPR011009"),
        (A0, "IEA", "UniProtKB-KW:KW-0418"),
        (A0, "ISS", "UniProtKB:P11111"),
    ]
    p1 = [(P1, "IEA", "InterPro:IPR999999"), (P1, "IDA", "")]
    return [
        SnapshotSpec(
            160, date(2016, 11, 1), RELEASE_2016, [*p1, *a0], list(sp), "2016-10-31 12:00"
        ),
        SnapshotSpec(
            165,
            date(2017, 3, 1),
            RELEASE_2016,
            [*p1, *a0, (A0, "IEA", "EC:2.7.11.1"), (R6, "IEA", "Ensembl:ENSG1")],
            list(sp),
        ),
        SnapshotSpec(
            172,
            date(2017, 11, 22),
            RELEASE_2017,
            [*p1, *a0, (N7, "IEA", "HAMAP:MF_00001"), (Q2, "IDA", "")],
            list(sp),
        ),
        SnapshotSpec(
            183,
            date(2018, 11, 7),
            RELEASE_2018,
            [*p1, *a0, (Q2, "IEA", "UniRule:UR000000001,ARBA:ARBA00000001")],
            [P1, O3],
            "2018-11-06 14:31",
        ),
    ]


def write_list(
    root: Path, mark: int, specs: list[SnapshotSpec], *, separate_pass: tuple[int, ...] = ()
) -> Path:
    """Photos, their passes and the declared list.

    A snapshot in ``separate_pass`` gets no pass in its photo: the list names its archive
    and a pass folder of its own, for the store's job to run the pass in.
    """
    entries = []
    archives: dict[str, Path] = {}
    for spec in specs:
        name = f"sprot-{spec.uniprot.release}.tar.gz"
        # One archive per release, written once: two snapshots paired with it read one file.
        if spec.uniprot.release not in archives:
            archives[spec.uniprot.release] = archive(
                root / "archives", name, spec.uniprot.flat_file
            )
        path = archives[spec.uniprot.release]
        photo = write_photo(root / "photos", spec, path)
        entry: dict[str, Any] = {"release": spec.release, "role": spec.role, "photo": str(photo)}
        if spec.release in separate_pass:
            entry["flat_file_pass"] = str(root / "passes" / spec.uniprot.release)
            entry["uniprot_archive"] = str(path)
        else:
            record_in_photo(photo, run_pass(spec, path, photo))
        entries.append(entry)
    path = root / "protein_facts_list.json"
    path.write_text(json.dumps({"mark": mark, "snapshots": entries}, indent=2))
    return path


def build(
    root: Path,
    list_path: Path,
    mark: int | None = None,
    *,
    out: Path | None = None,
    rows_per_partition: int = 3,
) -> tuple[Path, dict[str, Any]]:
    """The store of a declared list at ``mark``, cut in partitions of a few rows."""
    args = argparse.Namespace(
        snapshots=list_path,
        out=out or root / "stores",
        work=root / "work",
        revision="0" * 40,
        code_dir=ROOT,
        job_id="",
    )
    request = replace(request_from_list(args, mark), rows_per_partition=rows_per_partition)
    return build_store(request)
