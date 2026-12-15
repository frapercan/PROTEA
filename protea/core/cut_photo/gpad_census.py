"""The GPAD and GPI census of a GOA release: counts only (ontology and annotation history,
decision B13 (a)).

GOA publishes, beside every GAF, a GPAD file (one annotation per row; GPAD 1.1 writes a
relation on every row, from release 119 at the latest) and a GPI file (the gene products and
their cross-references). Before the author decides whether the lattice, the photos and the
series read them, the version-2 pilot counts them for releases 125 and 142, beside the GAF of
the same release:

- **row alignment with the GAF**: the rows of each file, and an order-independent digest of
  the identity both formats share (database, object as GPAD writes it (the GAF's column 17
  isoform when it names one), GO id, reference, with/from, assigner, negation; never the
  evidence, which GPAD writes as an ECO id, nor the date), with the joint counts by
  (database, assigner, reference class, negation) of each file, and the same digest per
  joint key: where the files differ, which keys align row for row and which do not;
- **the relation vocabulary**: GPAD's relation and negation per row;
- **ECO ids against GAF codes**: GPAD's ECO ids by reference class beside the GAF's codes by
  reference class, and the ``go_evidence`` annotation property against the ECO id where the
  file writes one;
- **isoforms and annotation properties**: isoform objects, extensions, property keys;
- **GPI cross-references for the model-organism ids of phylogenetic members**: every
  with/from item of the GAF's IBA rows outside UniProtKB and PANTHER, and whether a GPI row
  or cross-reference names it.

Nothing is read into a store. The files are read with Python's gzip; pyarrow writes the
counts. ``gpad_census.parquet`` holds (table, key_1..key_4, rows); ``gpad_census.json`` the
totals, the digests (whole files and per joint key) and each input's sha256.
"""

from __future__ import annotations

import argparse
import gzip
import json
import sys
from collections import Counter
from collections.abc import Iterable, Iterator, Sequence
from pathlib import Path
from typing import Any

from protea.core.cut_photo.companion_records import file_sha256
from protea.core.cut_photo.companion_tables import (
    CENSUS_COLUMNS,
    IdentityDigest,
    ValueClasses,
    long_rows,
    string_table,
    write_table,
)
from protea.core.cut_photo.formats import reference_class

#: The with/from prefixes of an IBA row that are not model-organism ids.
NOT_MODEL_ORGANISM = frozenset({"UniProtKB", "PANTHER", ""})


def _lines(path: Path, header: dict[str, str]) -> Iterator[list[str]]:
    """The tab-split data lines of a gzipped file; ``!key: value`` headers into ``header``."""
    with gzip.open(path, "rt", encoding="utf-8", errors="replace", newline="\n") as handle:
        for line in handle:
            if line.startswith("!"):
                key, colon, value = line[1:].partition(":")
                if colon and key.strip() and " " not in key.strip():
                    header.setdefault(key.strip().lower(), value.strip())
                continue
            text = line.rstrip("\n")
            if text:
                yield text.split("\t")


class _Census:
    def __init__(self) -> None:
        self.tables: dict[str, Counter[tuple[str, ...]]] = {}
        self.totals: Counter[str] = Counter()
        self.headers: dict[str, dict[str, str]] = {"gaf": {}, "gpad": {}, "gpi": {}}
        self.digests = {"gaf": IdentityDigest(), "gpad": IdentityDigest()}
        #: Per file, one digest per joint key (database, assigner, reference class, negation).
        self.key_digests: dict[str, dict[tuple[str, ...], IdentityDigest]] = {"gaf": {}, "gpad": {}}
        self.classes = ValueClasses(reference_class)
        self.model_ids: set[str] = set()
        self.found_ids: set[str] = set()

    def count(self, table: str, *key: str) -> None:
        self.tables.setdefault(table, Counter())[key] += 1

    def digest(self, kind: str, key: tuple[str, ...], identity: tuple[str, ...]) -> None:
        self.digests[kind].add(identity)
        found = self.key_digests[kind].get(key)
        if found is None:
            found = self.key_digests[kind][key] = IdentityDigest()
        found.add(identity)

    def by_key(self) -> list[dict[str, Any]]:
        """Each joint key of either file, with both digests and whether they are equal."""
        absent = IdentityDigest().record()
        keys = sorted(set(self.key_digests["gaf"]) | set(self.key_digests["gpad"]))
        rows = []
        for key in keys:
            gaf, gpad = (self.key_digests[kind].get(key) for kind in ("gaf", "gpad"))
            records = {
                "gaf": gaf.record() if gaf else absent,
                "gpad": gpad.record() if gpad else absent,
            }
            rows.append(
                {
                    **dict(
                        zip(
                            ("database", "assigner", "reference_class", "negation"),
                            key,
                            strict=True,
                        )
                    ),
                    **records,
                    "equal": records["gaf"] == records["gpad"],
                }
            )
        return rows

    def gaf(self, rows: Iterable[list[str]]) -> None:
        for cols in rows:
            cols += [""] * (17 - len(cols))
            self.totals["gaf_rows"] += 1
            db, obj = cols[0], cols[1]
            if cols[16] and ":" in cols[16] and "|" not in cols[16]:
                db, obj = cols[16].split(":", 1)
            negated = "NOT" if "NOT" in cols[3].split("|") else ""
            ref = self.classes.reference(cols[5], cols[7])
            key = (cols[0], cols[14], ref, negated)
            self.digest("gaf", key, (db, obj, cols[4], cols[5], cols[7], cols[14], negated))
            self.count("gaf_by_database_assigner_reference_class_negation", *key)
            self.count("gaf_code_by_reference_class", cols[6], ref)
            if cols[6] == "IBA":
                for item in self.classes.with_from(cols[7])[1]:
                    if item.split(":", 1)[0] not in NOT_MODEL_ORGANISM:
                        self.model_ids.add(item)

    def gpad(self, rows: Iterable[list[str]]) -> None:
        for cols in rows:
            cols += [""] * (12 - len(cols))
            self.totals["gpad_rows"] += 1
            words = cols[2].split("|")
            negated = "NOT" if "NOT" in words else ""
            relation = "|".join(w for w in words if w != "NOT")
            ref = self.classes.reference(cols[4], cols[6])
            key = (cols[0], cols[9], ref, negated)
            self.digest(
                "gpad", key, (cols[0], cols[1], cols[3], cols[4], cols[6], cols[9], negated)
            )
            self.count("gpad_by_database_assigner_reference_class_negation", *key)
            self.count("gpad_relation_by_negation", relation, negated)
            self.count("gpad_eco_by_reference_class", cols[5], ref)
            self.count("gpad_object_kind", cols[0], "isoform" if "-" in cols[1] else "entry")
            self.count("gpad_extension", "with_extension" if cols[10] else "without_extension")
            properties = dict(p.partition("=")[::2] for p in cols[11].split("|") if p)
            for key in properties or {"": ""}:
                self.count("gpad_property_keys", key)
            self.count(
                "gpad_eco_by_go_evidence_property", cols[5], properties.get("go_evidence", "")
            )

    def gpi(self, rows: Iterable[list[str]]) -> None:
        for cols in rows:
            cols += [""] * (10 - len(cols))
            self.totals["gpi_rows"] += 1
            self.count("gpi_database_by_object_type", cols[0], cols[5])
            xrefs = [x for x in cols[8].split("|") if x]
            for prefix in sorted({x.split(":", 1)[0] for x in xrefs}) or [""]:
                self.count("gpi_cross_reference_prefixes", prefix)
            for name in (f"{cols[0]}:{cols[1]}", *xrefs):
                if name in self.model_ids:
                    self.found_ids.add(name)

    def model_organism_table(self) -> None:
        for item in self.model_ids:
            where = "named_in_gpi" if item in self.found_ids else "not_named_in_gpi"
            self.count("iba_model_organism_ids", item.split(":", 1)[0], where)


def gpad_census(
    gaf: Path, gpad: Path, gpi: Path, *, release: int, out: Path, revision: str
) -> dict[str, Any]:
    """Count the three files of ``release`` and write the census beside its photo."""
    census = _Census()
    census.gaf(_lines(gaf, census.headers["gaf"]))
    census.gpad(_lines(gpad, census.headers["gpad"]))
    census.gpi(_lines(gpi, census.headers["gpi"]))
    census.model_organism_table()
    out.mkdir(parents=True, exist_ok=True)
    table_path = out / "gpad_census.parquet"
    write_table(table_path, string_table(CENSUS_COLUMNS, long_rows(census.tables), "rows"))
    digests = {name: d.record() for name, d in census.digests.items()}
    by_key = census.by_key()
    record = {
        "manifest": "gpad-gpi-census",
        "release": release,
        "revision": revision,
        "versions": {
            "gpad": census.headers["gpad"].get("gpa-version", ""),
            "gpi": census.headers["gpi"].get("gpi-version", ""),
            "gaf": census.headers["gaf"].get("gaf-version", ""),
        },
        "totals": dict(census.totals),
        "alignment": {
            **digests,
            "equal": digests["gaf"] == digests["gpad"],
            "keys": len(by_key),
            "keys_equal": sum(row["equal"] for row in by_key),
            "by_key": by_key,
        },
        "inputs": {
            kind: {"name": path.name, "bytes": path.stat().st_size, "sha256": file_sha256(path)}
            for kind, path in (("gaf", gaf), ("gpad", gpad), ("gpi", gpi))
        },
        "files": {table_path.name: file_sha256(table_path)},
    }
    (out / "gpad_census.json").write_text(
        json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return record


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m protea.core.cut_photo.gpad_census")
    for name in ("--gaf", "--gpad", "--gpi", "--out"):
        parser.add_argument(name, required=True, type=Path)
    parser.add_argument("--release", required=True, type=int)
    parser.add_argument("--revision", default="")
    args = parser.parse_args(argv)
    record = gpad_census(
        args.gaf, args.gpad, args.gpi, release=args.release, out=args.out, revision=args.revision
    )
    print(
        json.dumps(
            {
                "release": record["release"],
                "totals": record["totals"],
                "alignment_equal": record["alignment"]["equal"],
            },
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
