"""Photo companions for the synthetic photos of :mod:`tests.helpers.presence_photos`, and the
declared lists of stores of format 2 built from them.

Each companion is written by the real companion pass (:func:`protea.core.cut_photo.companion.
companion_pass`) over GAF lines made from the photo's own rows (and from rows the photo
drops: other databases, proteins outside the members), so the store reads a companion
exactly as it reads one built on the cluster, alignment check included (invariant 38).
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from protea.core.cut_photo.companion import GafRead, PresenceSet, companion_pass
from tests.helpers.presence_photos import (
    SCENARIO_DATES,
    PhotoSpec,
    build_from,
    scenario_specs,
    write_snapshot_list,
)


@dataclass
class CompanionExtras:
    """What a snapshot's GAF holds beyond its photo's rows."""

    #: (accession, GO id, code) -> (extension, isoform) of that row.
    extras: Mapping[tuple[str, str, str], tuple[str, str]] = field(default_factory=dict)
    #: accession -> symbol written on its rows.
    symbols: Mapping[str, str] = field(default_factory=dict)
    #: whole GAF lines appended (other databases, non-members).
    lines: Sequence[str] = ()
    #: accessions added to the any-row set, each with the release declared to have put it
    #: there: a release after the snapshot is a set file that is not the snapshot's, and the
    #: snapshot's own release is a set the store's members cannot account for.
    planted: Mapping[str, int] = field(default_factory=dict)


def gaf_line(*columns: str) -> str:
    return "\t".join(columns) + "\n"


def gaf_lines(spec: PhotoSpec, extra: CompanionExtras) -> list[str]:
    """The GAF a photo of ``spec`` was built from: its rows as 17-column lines."""
    lines = ["!gaf-version: 2.2\n"]
    for row in spec.rows:
        accession, go_id, qualifier, code, reference, with_from, assigner = row[:7]
        when = row[7] if len(row) > 7 else "20160101"
        taxon = row[8] if len(row) > 8 else "taxon:9606"
        extension, isoform = extra.extras.get((accession, go_id, code), ("", ""))
        lines.append(
            gaf_line(
                "UniProtKB",
                accession,
                extra.symbols.get(accession, f"SYM_{accession}"),
                qualifier,
                go_id,
                reference,
                code,
                with_from,
                "P",
                f"name of {accession}",
                f"syn of {accession}",
                "protein",
                taxon,
                when,
                assigner,
                extension,
                isoform,
            )
        )
    return [*lines, *extra.lines]


def other_object_line(
    database: str, object_id: str, go_id: str, code: str, when: str = "20160101"
) -> str:
    return gaf_line(
        database,
        object_id,
        object_id,
        "",
        go_id,
        "PMID:99",
        code,
        "",
        "C",
        "complex",
        "",
        "protein_complex",
        "taxon:9606",
        when,
        database,
        "",
        "",
    )


def _accessions(path: Path) -> set[str]:
    return set(pq.read_table(path, columns=["accession"]).column("accession").to_pylist())


def with_companions(
    snapshot_list: Path,
    specs: Sequence[PhotoSpec],
    extras: Mapping[int, CompanionExtras] | None = None,
    *,
    presence_list: str = "lattice",
) -> Path:
    """Write each snapshot's companion and turn ``snapshot_list`` into a format-2 list."""
    declared: dict[str, Any] = json.loads(snapshot_list.read_text(encoding="utf-8"))
    by_release = {spec.release: spec for spec in specs}
    earlier: dict[str, int] = {}
    for entry in declared["snapshots"]:
        release = int(entry["release"])
        photo = Path(entry["photo"])
        extra = (extras or {}).get(release, CompanionExtras())
        for accession in _accessions(photo / "members.parquet"):
            earlier.setdefault(accession, release)
        paired = _accessions(photo / "sequences.parquet")
        mine = dict(earlier)
        for accession in paired:
            mine.setdefault(accession, release)
        mine.update(extra.planted)
        chosen = PresenceSet(
            name=presence_list,
            declared=mine,
            paired=paired,
            sources={"list": f"{presence_list}.tsv"},
        )
        record = json.loads((photo / "photo.json").read_text(encoding="utf-8"))
        out = photo.parent / "companion"
        companion_pass(
            iter(gaf_lines(by_release[release], extra)),
            photo=photo,
            out=out,
            read=GafRead(release, record["sources"]["goa"]["sha256"], "test"),
            chosen=chosen,
        )
        entry["companion"] = str(out)
    declared["format"] = 2
    declared["presence_list"] = presence_list
    snapshot_list.write_text(json.dumps(declared, indent=2), encoding="utf-8")
    return snapshot_list


def scenario_extras(when: str = "20160101") -> dict[int, CompanionExtras]:
    """Extensions, isoforms, a renamed symbol and rows of other databases for the scenario,
    the lines the photo drops dated ``when``."""
    complex_line = other_object_line("ComplexPortal", "CPX-1", "GO:0005634", "IDA", when)
    rna_line = other_object_line("RNAcentral", "URS0001", "GO:0005634", "IEA", when)
    outside = gaf_line(
        "UniProtKB",
        "A0A999",
        "S",
        "",
        "GO:0003824",
        "GO_REF:0000002",
        "IEA",
        "InterPro:IPR000001",
        "F",
        "n",
        "s",
        "protein",
        "taxon:9606",
        when,
        "InterPro",
        "",
        "",
    )
    return {
        160: CompanionExtras(
            extras={
                ("P11111", "GO:0006412", "IDA"): ("part_of(CL:0000057),occurs_in(UBERON:1)", ""),
                ("Q22222", "GO:0005634", "IDA"): ("", "UniProtKB:Q22222-2"),
            },
            lines=[complex_line, outside],
        ),
        172: CompanionExtras(
            extras={
                ("P11111", "GO:0006412", "IDA"): ("occurs_in(UBERON:1)|part_of(CL:0000057)", "")
            },
            symbols={"P11111": "RENAMED"},
            lines=[complex_line, rna_line, outside],
        ),
        183: CompanionExtras(lines=[rna_line]),
        194: CompanionExtras(lines=[complex_line]),
    }


def scenario_list(
    root: Path,
    mark: int = 194,
    specs: Sequence[PhotoSpec] | None = None,
    extras: Mapping[int, CompanionExtras] | None = None,
) -> Path:
    """The scenario's format-2 list at ``mark``, its photos and companions under ``root``."""
    chosen = list(specs) if specs is not None else scenario_specs()
    snapshot_list = write_snapshot_list(root, mark, chosen)
    return with_companions(snapshot_list, chosen, scenario_extras() if extras is None else extras)


def scenario_store_two(root: Path, mark: int = 194, **kwargs: Any) -> tuple[Path, dict[str, Any]]:
    """The scenario's store of format 2 at ``mark``."""
    return build_from(root, scenario_list(root, mark, **kwargs))


def relation_specs() -> list[PhotoSpec]:
    """Three snapshots whose relations move while their keys stay.

    P11111's binding key is unqualified, then written ``enables`` (the GAF 2.2 seam); its
    catalytic key is ``contributes_to``, then unqualified, then ``contributes_to`` again;
    Q22222's nuclear key is ``colocalizes_with`` (with a negated twin), then held both as
    ``located_in`` and ``colocalizes_with`` by two rows, then ``is_active_in``; O33333's
    nuclear key arrives written ``located_in``. A row of two organisms gives an interacting
    taxon.
    """
    ida, swissprot = "IDA", {"P11111": "a" * 32, "Q22222": "b" * 32, "O33333": "c" * 32}
    two = "taxon:9606|taxon:10090"
    return [
        PhotoSpec(
            160,
            SCENARIO_DATES[160],
            [
                (
                    "P11111",
                    "GO:0005515",
                    "",
                    "IPI",
                    "PMID:1",
                    "UniProtKB:Q22222",
                    "IntAct",
                    "20160101",
                    two,
                ),
                ("P11111", "GO:0003824", "contributes_to", ida, "PMID:2", "", "UniProt"),
                ("Q22222", "GO:0005634", "colocalizes_with", ida, "PMID:3", "", "UniProt"),
                ("Q22222", "GO:0005634", "NOT|colocalizes_with", ida, "PMID:4", "", "UniProt"),
            ],
            swissprot=swissprot,
        ),
        PhotoSpec(
            172,
            SCENARIO_DATES[172],
            [
                (
                    "P11111",
                    "GO:0005515",
                    "enables",
                    "IPI",
                    "PMID:1",
                    "UniProtKB:Q22222",
                    "IntAct",
                    "20160101",
                    two,
                ),
                ("P11111", "GO:0003824", "", ida, "PMID:2", "", "UniProt"),
                ("Q22222", "GO:0005634", "located_in", ida, "PMID:3", "", "UniProt"),
                ("Q22222", "GO:0005634", "colocalizes_with", ida, "PMID:5", "", "UniProt"),
            ],
            swissprot=swissprot,
        ),
        PhotoSpec(
            183,
            SCENARIO_DATES[183],
            [
                ("P11111", "GO:0005515", "enables", "IPI", "PMID:1", "UniProtKB:Q22222", "IntAct"),
                ("P11111", "GO:0003824", "contributes_to", ida, "PMID:2", "", "UniProt"),
                ("Q22222", "GO:0005634", "is_active_in", ida, "PMID:3", "", "UniProt"),
                ("O33333", "GO:0005634", "located_in", ida, "PMID:6", "", "UniProt"),
            ],
            swissprot=swissprot,
        ),
    ]
