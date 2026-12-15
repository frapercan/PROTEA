"""Tiny synthetic photos, obo files and snapshot lists for the knowledge presence store's tests.

A photo here has the layout ``protea.core.cut_photo.build`` writes (``rows.parquet``,
``members.parquet``, ``sequences.parquet`` and ``photo.json`` with the sha256 of each),
so the store builder reads it as it reads a real one. Rows are given as tuples; each row's
channel is computed by the photo's own channel table, and the members are derived from the
rows as the members pass derives them.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field, replace
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.cut_photo.channels import channel_of
from protea.core.cut_photo.formats import CURATED_INFERENCE_CODES, TRUTH_CODES, reference_class
from protea.core.cut_photo.secondaries import _write_tables
from protea.core.knowledge_presence import build
from protea.core.knowledge_presence.snapshots import (
    SnapshotSource,
    read_list_header,
    resolve_all,
)

ROOT = Path(__file__).resolve().parents[2]

#: A small GO: two roots' worth of terms in three aspects, a binding chain, an alt_id, a
#: replaced_by and a double replaced_by.
TERMS: tuple[dict[str, Any], ...] = (
    {"id": "GO:0008150", "namespace": "biological_process"},
    {"id": "GO:0009987", "namespace": "biological_process", "is_a": ["GO:0008150"]},
    {
        "id": "GO:0006412",
        "namespace": "biological_process",
        "is_a": ["GO:0009987"],
        "alt_id": ["GO:0006413"],
    },
    {"id": "GO:0006414", "namespace": "biological_process", "is_a": ["GO:0006412"]},
    {"id": "GO:0006950", "namespace": "biological_process", "is_a": ["GO:0008150"]},
    {"id": "GO:0003674", "namespace": "molecular_function"},
    {"id": "GO:0005488", "namespace": "molecular_function", "is_a": ["GO:0003674"]},
    {"id": "GO:0005515", "namespace": "molecular_function", "is_a": ["GO:0005488"]},
    {"id": "GO:0003824", "namespace": "molecular_function", "is_a": ["GO:0003674"]},
    {"id": "GO:0016787", "namespace": "molecular_function", "is_a": ["GO:0003824"]},
    {"id": "GO:0005575", "namespace": "cellular_component"},
    {"id": "GO:0005622", "namespace": "cellular_component", "is_a": ["GO:0005575"]},
    {
        "id": "GO:0005634",
        "namespace": "cellular_component",
        "is_a": ["GO:0005622"],
        "part_of": ["GO:0005622"],
    },
    {
        "id": "GO:0000001",
        "namespace": "molecular_function",
        "obsolete": True,
        "replaced_by": "GO:0016787",
    },
    {
        "id": "GO:0000002",
        "namespace": "molecular_function",
        "obsolete": True,
        "replaced_by": "GO:0000003",
    },
    {
        "id": "GO:0000003",
        "namespace": "molecular_function",
        "obsolete": True,
        "replaced_by": "GO:0016787",
    },
    {
        "id": "GO:0000004",
        "namespace": "molecular_function",
        "obsolete": True,
        "replaced_by": "GO:0006414",
    },
)


def obo_text(
    data_version: str, terms: Iterable[dict[str, Any]] = TERMS, *, bare: bool = False
) -> str:
    """An obo file; ``bare`` writes the pre-2014 header form (no ``releases/``)."""
    version = data_version if bare else f"releases/{data_version}"
    lines = ["format-version: 1.2", f"data-version: {version}", ""]
    for term in terms:
        lines += [
            "[Term]",
            f"id: {term['id']}",
            f"name: term {term['id']}",
            f"namespace: {term['namespace']}",
        ]
        lines += [f"alt_id: {alt}" for alt in term.get("alt_id", ())]
        lines += [f"is_a: {parent} ! parent" for parent in term.get("is_a", ())]
        lines += [f"relationship: part_of {whole} ! whole" for whole in term.get("part_of", ())]
        if term.get("obsolete"):
            lines.append("is_obsolete: true")
        if term.get("replaced_by"):
            lines.append(f"replaced_by: {term['replaced_by']}")
        lines.append("")
    lines += ["[Typedef]", "id: part_of", "name: part of", ""]
    return "\n".join(lines)


def write_obo(path: Path, data_version: str, terms: Iterable[dict[str, Any]] = TERMS) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(obo_text(data_version, terms), encoding="utf-8")
    return path


#: (accession, GO id, qualifier, code, reference, with/from, assigner) or with a date
#: and a taxon appended.
Row = tuple[Any, ...]


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _rows_table(rows: Sequence[Row], swissprot: set[str]) -> pa.Table:
    columns: dict[str, list[Any]] = {
        name: []
        for name in (
            "accession",
            "go_id",
            "qualifier",
            "code",
            "reference",
            "with_from",
            "aspect",
            "taxon",
            "date",
            "assigned_by",
            "channel",
        )
    }
    for row in rows:
        accession, go_id, qualifier, code, reference, with_from, assigner = row[:7]
        when = row[7] if len(row) > 7 else "20160101"
        taxon = row[8] if len(row) > 8 else "taxon:9606"
        columns["accession"].append(accession)
        columns["go_id"].append(go_id)
        columns["qualifier"].append(qualifier)
        columns["code"].append(code)
        columns["reference"].append(reference)
        columns["with_from"].append(with_from)
        columns["aspect"].append("P")
        columns["taxon"].append(taxon)
        columns["date"].append(when)
        columns["assigned_by"].append(assigner)
        columns["channel"].append(
            channel_of(code, reference_class(reference, with_from), accession in swissprot)
        )
    return pa.table({name: pa.array(values, pa.string()) for name, values in columns.items()})


def _members_table(
    rows: Sequence[Row], swissprot: dict[str, str], neighbours: Iterable[str]
) -> pa.Table:
    truth = {row[0] for row in rows if row[3] in TRUTH_CODES}
    curated = {row[0] for row in rows if row[3] in CURATED_INFERENCE_CODES}
    neighbour = set(neighbours) - set(swissprot) - truth - curated
    accessions = sorted(set(swissprot) | truth | curated | neighbour)
    return pa.table(
        {
            "accession": accessions,
            "superset": [a in swissprot for a in accessions],
            "truth": [a in truth for a in accessions],
            "curated": [a in curated for a in accessions],
            "neighbour": [a in neighbour for a in accessions],
            "cluster": pa.array([None] * len(accessions), pa.string()),
            "md5": pa.array([swissprot.get(a) for a in accessions], pa.string()),
        }
    )


@dataclass
class PhotoSpec:
    """One synthetic snapshot."""

    release: int
    goa_date: date
    rows: list[Row]
    swissprot: dict[str, str] = field(default_factory=dict)
    neighbours: list[str] = field(default_factory=list)
    kind: str = "truth_only"
    uniprot_release: str = "2016_01"
    uniprot_published: date | None = None
    secondaries: list[tuple[str, str]] | None = None
    protein_existence: dict[str, int] | None = None
    go_release: date | None = None
    role: str = "photo"
    terms: tuple[dict[str, Any], ...] = TERMS


def flat_file_lines(
    swissprot: Iterable[str],
    secondaries: Sequence[tuple[str, str]],
    existence: dict[str, int],
) -> list[bytes]:
    """A tiny UniProt flat file: one entry per primary, its secondaries and its level."""
    by_primary: dict[str, list[str]] = {}
    for secondary, primary in secondaries:
        by_primary.setdefault(primary, []).append(secondary)
    lines: list[bytes] = []
    for primary in sorted(set(swissprot) | set(by_primary) | set(existence)):
        accessions = "; ".join([primary, *sorted(by_primary.get(primary, ()))])
        lines += [
            f"ID   {primary}_TEST Reviewed; 10 AA.\n".encode(),
            f"AC   {accessions};\n".encode(),
        ]
        if primary in existence:
            lines.append(f"PE   {existence[primary]}: Evidence at protein level;\n".encode())
        lines.append(b"//\n")
    return lines


def write_side_tables(
    folder: Path,
    swissprot: Iterable[str],
    secondaries: Sequence[tuple[str, str]],
    existence: dict[str, int],
) -> dict[str, Any]:
    """``secondaries.tsv`` and ``protein_existence.tsv`` as the series wrapper writes them."""
    return _write_tables(flat_file_lines(swissprot, secondaries, existence), folder)


def write_photo(root: Path, spec: PhotoSpec) -> Path:
    """The photo of ``spec`` under ``root/<release>/``, with its manifest."""
    folder = root / str(spec.release) / "photo"
    folder.mkdir(parents=True, exist_ok=True)
    swissprot = set(spec.swissprot)
    members = _members_table(spec.rows, spec.swissprot, spec.neighbours)
    # The rows pass keeps a member's rows only, as the photo's does.
    admitted = set(members.column("accession").to_pylist())
    kept = [row for row in spec.rows if row[0] in admitted]
    rows_table = _rows_table(kept, swissprot)
    pq.write_table(rows_table, folder / "rows.parquet")
    by_channel = Counter(rows_table.column("channel").to_pylist())
    pq.write_table(members, folder / "members.parquet")
    accessions = sorted(spec.swissprot)
    pq.write_table(
        pa.table(
            {
                "accession": accessions,
                "md5": [spec.swissprot[a] for a in accessions],
                "sequence": ["M"] * len(accessions),
            }
        ),
        folder / "sequences.parquet",
    )
    outputs = {
        name: _sha256(folder / name)
        for name in ("members.parquet", "rows.parquet", "sequences.parquet")
    }
    if spec.secondaries is not None or spec.protein_existence is not None:
        # Both tables, written by the series wrapper's own writer from a flat file.
        record = write_side_tables(
            folder, spec.swissprot, spec.secondaries or [], spec.protein_existence or {}
        )
        outputs.update(record["outputs"])
    published = spec.uniprot_published or spec.goa_date - timedelta(days=30)
    gaf_sha = hashlib.sha256(f"goa {spec.release} {sorted(spec.rows)}".encode()).hexdigest()
    photo = {
        "photo": "cut-photo",
        "kind": spec.kind,
        "cut_release": spec.release,
        "cut_date": spec.goa_date.isoformat(),
        "status": "complete",
        "outputs": outputs,
        # The rows pass's counts, as cut_photo.rows records them per channel.
        "counts": {
            "rows": {
                "member_rows": rows_table.num_rows,
                **{f"member_rows_{channel}": n for channel, n in sorted(by_channel.items())},
            }
        },
        "sources": {
            "goa": {
                "release": spec.release,
                "url": f"https://example.org/goa_uniprot_all.gaf.{spec.release}.gz",
                "sha256": gaf_sha,
            },
            "uniprot": {
                "release": spec.uniprot_release,
                "published": published.isoformat(),
                "archive_sha256": "a" * 64,
            },
        },
        "revision": "test",
    }
    (folder / "photo.json").write_text(
        json.dumps(photo, indent=2, sort_keys=True), encoding="utf-8"
    )
    return folder


def write_snapshot_list(
    root: Path, mark: int, specs: Sequence[PhotoSpec], obo_dir: Path | None = None
) -> Path:
    """Photos, one obo file per snapshot and the declared list naming them."""
    entries = []
    for spec in specs:
        folder = write_photo(root / "photos", spec)
        go_release = spec.go_release or spec.goa_date - timedelta(days=3)
        sides = spec.secondaries is not None or spec.protein_existence is not None
        obo = write_obo(
            (obo_dir or root / "obo") / f"{spec.release}.obo",
            go_release.isoformat(),
            spec.terms,
        )
        entries.append(
            {
                "release": spec.release,
                "role": spec.role,
                "photo": str(folder),
                "obo": str(obo),
                "secondaries": str(folder / "secondaries.tsv") if sides else None,
                "protein_existence": str(folder / "protein_existence.tsv") if sides else None,
            }
        )
    path = root / "snapshots.json"
    path.write_text(json.dumps({"mark": mark, "snapshots": entries}, indent=2), encoding="utf-8")
    return path


def build_from(
    root: Path,
    snapshot_list: Path,
    mark: int | None = None,
    *,
    out: Path | None = None,
    job_id: str = "",
) -> tuple[Path, dict[str, Any]]:
    """Build the store of a declared list, as the cluster job does, under ``out`` (or
    ``root/stores``): of the format the list asks for, from its companions for format 2."""
    declared = json.loads(snapshot_list.read_text(encoding="utf-8"))
    mark = int(declared["mark"]) if mark is None else mark
    sources = [
        SnapshotSource(
            release=int(e["release"]),
            role=e["role"],
            photo=Path(e["photo"]),
            obo=Path(e["obo"]),
            secondaries=Path(e["secondaries"]) if e.get("secondaries") else None,
            protein_existence=Path(e["protein_existence"]) if e.get("protein_existence") else None,
            companion=Path(e["companion"]) if e.get("companion") else None,
        )
        for e in declared["snapshots"]
        if int(e["release"]) <= mark
    ]
    header = read_list_header(snapshot_list)
    request = build.BuildRequest(
        mark=mark,
        snapshots=tuple(resolve_all(mark, sources)),
        out_root=(out or root / "stores") / str(mark),
        work=root / "work",
        revision="0" * 40,
        code_dir=ROOT,
        job_id=job_id,
        rows_per_partition=3,
        format=header.format,
        presence_list=header.presence_list,
    )
    return build.build_store(request)


P1, Q2, A0, O3, P4, P5, R6, N7 = (
    "P11111",
    "Q22222",
    "A0A000",
    "O33333",
    "P44444",
    "P55555",
    "R66666",
    "N77777",
)
#: The four snapshots of the scenario, at the dates of opening cut 194's lattice.
SCENARIO_DATES = {
    160: date(2016, 11, 1),
    172: date(2017, 11, 22),
    183: date(2018, 11, 7),
    194: date(2019, 11, 12),
}


def _md5(letter: str) -> str:
    return letter * 32


def scenario_specs() -> list[PhotoSpec]:
    """Four snapshots whose steps hold every event the store reads.

    160->172: P11111 loses its binding-only function (retraction); A0A000, outside
    Swiss-Prot, loses its only curated row and with it its membership (retraction with
    left_membership; its electronic rows are censored); P55555's sequence changes as it
    loses its row (sequence_changed); Q22222's assigner is renamed ASPGD -> AspGD
    (declared); N77777 is a neighbour of the full photo 172 only. Every assigner but the
    renamed one has rows at every snapshot, so no source stops while another starts.
    172->183: P11111 gains an IMP term (new_assertion) and P44444's term as P44444 is
    merged into it (merged_in; P44444's loss is protein_merged); O33333 leaves Swiss-Prot
    (protein_left); a NOT row takes Q22222's term away (negation); R66666 is first admitted
    with a binding-only function, which the binding rule takes from its target.
    183->194: Q22222's NOT row is gone (negation_lifted); P11111's term is written by its
    alt_id; R66666 gains a hydrolase while keeping its binding (an untouched input).
    """
    ida = "IDA"
    return [
        PhotoSpec(
            160,
            SCENARIO_DATES[160],
            [
                (P1, "GO:0006412", "", ida, "PMID:1", "", "UniProt"),
                (P1, "GO:0005515", "", "IPI", "PMID:2", "UniProtKB:Q22222", "IntAct"),
                (P1, "GO:0016787", "", "IEA", "GO_REF:0000002", "InterPro:IPR000001", "InterPro"),
                (P1, "GO:0005634", "", "IEA", "GO_REF:0000107", "Ensembl:ENSG2", "Ensembl"),
                (Q2, "GO:0005634", "", ida, "PMID:3", "", "ASPGD"),
                (A0, "GO:0003824", "", "ISS", "PMID:4", "", "UniProt"),
                (A0, "GO:0005634", "", "IEA", "GO_REF:0000107", "Ensembl:ENSG1", "Ensembl"),
                (O3, "GO:0003824", "", ida, "PMID:5", "", "UniProt"),
                (O3, "GO:0005515", "", "IPI", "PMID:12", "UniProtKB:P11111", "IntAct"),
                (P4, "GO:0005622", "", ida, "PMID:6", "", "UniProt"),
                (P5, "GO:0006412", "", ida, "PMID:7", "", "UniProt"),
            ],
            swissprot={P1: _md5("a"), Q2: _md5("b"), O3: _md5("c"), P4: _md5("d"), P5: _md5("e")},
            secondaries=[],
            protein_existence={P1: 1, Q2: 2, O3: 1, P4: 1, P5: 1},
        ),
        PhotoSpec(
            172,
            SCENARIO_DATES[172],
            [
                (P1, "GO:0006412", "", ida, "PMID:1", "", "UniProt"),
                (P1, "GO:0016787", "", "IEA", "GO_REF:0000002", "InterPro:IPR000001", "InterPro"),
                (P1, "GO:0005634", "", "IEA", "GO_REF:0000107", "Ensembl:ENSG2", "Ensembl"),
                (Q2, "GO:0005634", "", ida, "PMID:3", "", "AspGD"),
                (A0, "GO:0005634", "", "IEA", "GO_REF:0000107", "Ensembl:ENSG1", "Ensembl"),
                (O3, "GO:0003824", "", ida, "PMID:5", "", "UniProt"),
                (O3, "GO:0005515", "", "IPI", "PMID:12", "UniProtKB:P11111", "IntAct"),
                (P4, "GO:0005622", "", ida, "PMID:6", "", "UniProt"),
                (N7, "GO:0005634", "", "IEA", "GO_REF:0000107", "Ensembl:ENSG7", "Ensembl"),
            ],
            swissprot={P1: _md5("a"), Q2: _md5("b"), O3: _md5("c"), P4: _md5("d"), P5: _md5("f")},
            neighbours=[N7],
            kind="full",
            secondaries=[],
        ),
        PhotoSpec(
            183,
            SCENARIO_DATES[183],
            [
                (P1, "GO:0006412", "", ida, "PMID:1", "", "UniProt"),
                (P1, "GO:0006414", "", "IMP", "PMID:8", "", "UniProt"),
                (P1, "GO:0005622", "", ida, "PMID:6", "", "UniProt"),
                (P1, "GO:0016787", "", "IEA", "GO_REF:0000002", "InterPro:IPR000001", "InterPro"),
                (P1, "GO:0005634", "", "IEA", "GO_REF:0000107", "Ensembl:ENSG2", "Ensembl"),
                (Q2, "GO:0005634", "", ida, "PMID:3", "", "AspGD"),
                (Q2, "GO:0005634", "NOT", ida, "PMID:9", "", "AspGD"),
                (R6, "GO:0005515", "", "IPI", "PMID:10", "UniProtKB:P11111", "IntAct"),
            ],
            swissprot={P1: _md5("a"), Q2: _md5("b"), P5: _md5("f"), R6: _md5("g")},
            secondaries=[(P4, P1)],
        ),
        PhotoSpec(
            194,
            SCENARIO_DATES[194],
            [
                (P1, "GO:0006413", "", ida, "PMID:1", "", "UniProt"),
                (P1, "GO:0006414", "", "IMP", "PMID:8", "", "UniProt"),
                (P1, "GO:0005622", "", ida, "PMID:6", "", "UniProt"),
                (P1, "GO:0016787", "", "IEA", "GO_REF:0000002", "InterPro:IPR000001", "InterPro"),
                (P1, "GO:0005634", "", "IEA", "GO_REF:0000107", "Ensembl:ENSG2", "Ensembl"),
                (Q2, "GO:0005634", "", ida, "PMID:3", "", "AspGD"),
                (R6, "GO:0005515", "", "IPI", "PMID:10", "UniProtKB:P11111", "IntAct"),
                (R6, "GO:0016787", "", ida, "PMID:11", "", "UniProt"),
            ],
            swissprot={P1: _md5("a"), Q2: _md5("b"), P5: _md5("f"), R6: _md5("g")},
            secondaries=[(P4, P1)],
        ),
    ]


def scenario_store(root: Path, mark: int = 194, **changes: Any) -> tuple[Path, dict[str, Any]]:
    """The scenario's store at ``mark``; ``changes`` replace fields of every spec."""
    specs = [replace(spec, **changes) for spec in scenario_specs()]
    snapshot_list = write_snapshot_list(root, mark, specs)
    return build_from(root, snapshot_list)
