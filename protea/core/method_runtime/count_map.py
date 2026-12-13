"""Rung 12a through the image: a count map read for a photo's members by their units (ADR-D70).

A bundle of a count map holds what ``run_count_map`` reads at the instance cut, for the
photo's members and not only for one window's targets, in five files:

- ``count-map.npz``: the map the native run fitted on the donors alone and registered as
  ``count_map`` weights, unchanged: per aspect its columns, K (units x terms), N per unit,
  the base rates and the strength m (:mod:`protea.core.count_map.run`);
- ``reading.json``: how the map is read (``units``, ``scope``, ``exclusion``, ``top``)
  and the native method code it reproduces (``native_code``);
- ``units.parquet``: every sequence the bundle holds (``md5``) with its units, sorted
  (``units``): the lexicon's themes of its segments, or the families of its cores in the
  scope, as the photo's lexicon bank or segment families give them; a sequence without a
  unit is listed with none. They are the sequences of the photo's truth and superset
  members (the two populations its segment families are built over) and of the targets of
  the window the bundle was built for;
- ``donors.parquet``: every donor (a truth member with a sequence) with its state at t0,
  one row per term that is a column of the map (``md5``, ``accession``, ``go_id``,
  ``aspect``), which is what a query's reading leaves out when the query is a donor;
- ``denials.parquet``: every protein's denied terms at t0 (its NOT terms and their
  descendants) that are columns of the map (``accession``, ``go_id``, ``aspect``).

THE APPLY is :func:`protea.core.count_map.reading.read` over the targets
:func:`protea.core.count_map.reading.target_view` builds, the two functions
``run_count_map`` calls, so the image and the native operation read a target the same
way. A query is read by its accession and its residues: its units are those of its
sequence (the md5 of its residues), its reading leaves out the donors of its own
accession, or of its own sequence, as the reading says, and its denied terms are its
accession's. A query with an empty sequence (a protein the photo gives no sequence) is
read from the prior alone, as the native operation reads such a target. A query whose
sequence the bundle does not hold receives no row: its units would need the lexicon's
cut of its residues or a search for its families, which this revision does not run.
Each query's rows depend on that query alone.

Reads the map with numpy and the tables with pyarrow, which the image installs, and the
reading with scipy, which it installs too.
"""

from __future__ import annotations

import hashlib
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import scipy.sparse as sp

from protea.core.count_map.reading import CountMap, read, state_matrix, target_view
from protea.core.file_stage import read_record, write_record
from protea.core.method_runtime.contract import BundleRefused

MAP_FILE = "count-map.npz"
READING_FILE = "reading.json"
UNITS_FILE = "units.parquet"
DONORS_FILE = "donors.parquet"
DENIALS_FILE = "denials.parquet"
#: The bundle's files, in the order a bundle lists them.
FILES: tuple[str, ...] = (MAP_FILE, READING_FILE, UNITS_FILE, DONORS_FILE, DENIALS_FILE)
#: The aspects a map may hold, in the order the native operation fits them.
ASPECTS: tuple[str, ...] = ("P", "F", "C")
#: What a query's reading leaves out: the donors sharing its sequence, or its accession.
EXCLUSIONS: tuple[str, ...] = ("sequence", "accession")
#: The units a map reads: the lexicon's themes, or the families of one scope.
UNITS: tuple[str, ...] = ("themes", "families")

#: One row: the target, the GO id, its aspect and the score.
Row = tuple[str, str, str, float]


@dataclass(frozen=True)
class Reading:
    """How a bundle's map is read, and the native method it reproduces (``reading.json``)."""

    native_code: str
    units: str
    scope: str | None
    exclusion: str
    top: int | None

    def __post_init__(self) -> None:
        if self.units not in UNITS or (self.units == "families") != (self.scope is not None):
            raise BundleRefused(
                f"a count map reads themes, or the families of one scope; not {self.units!r} "
                f"with the scope {self.scope!r}"
            )
        if self.exclusion not in EXCLUSIONS:
            raise BundleRefused(f"the exclusion {self.exclusion!r} is not one of {EXCLUSIONS}")
        if self.top is not None and (isinstance(self.top, bool) or self.top <= 0):
            raise BundleRefused(f"the depth {self.top!r} is neither a positive count nor null")

    def document(self) -> dict[str, Any]:
        """What ``reading.json`` holds."""
        return {
            "native_code": self.native_code,
            "units": self.units,
            "scope": self.scope,
            "exclusion": self.exclusion,
            "top": self.top,
        }


@dataclass(frozen=True)
class AspectMap:
    """One aspect of a map: its columns, in the order of K's, and the map."""

    terms: tuple[str, ...]
    cmap: CountMap


def write_count_map_inputs(
    folder: Path,
    reading: Reading,
    units: Mapping[str, Sequence[int]],
    donors: Iterable[tuple[str, str, str, str]],
    denials: Iterable[tuple[str, str, str]],
) -> dict[str, Path]:
    """The files of a bundle the native run's map is not: their paths by name.

    ``units`` maps each held md5 to its units; ``donors`` are (md5, accession, GO id,
    aspect) and ``denials`` (accession, GO id, aspect), each restricted to the map's
    columns by the caller. Every table is written sorted, so the same inputs write the
    same bytes.
    """
    folder.mkdir(parents=True, exist_ok=True)
    write_record(folder / READING_FILE, reading.document())
    held = sorted(units)
    pq.write_table(
        pa.table(
            {
                "md5": pa.array(held, pa.string()),
                "units": pa.array(
                    [sorted({int(u) for u in units[m]}) for m in held], pa.list_(pa.int64())
                ),
            }
        ),
        folder / UNITS_FILE,
        compression="zstd",
    )
    rows = sorted(set(donors), key=lambda r: (r[1], r[2], r[0], r[3]))
    pq.write_table(
        pa.table(
            {
                name: pa.array([r[i] for r in rows], pa.string())
                for i, name in enumerate(("md5", "accession", "go_id", "aspect"))
            }
        ),
        folder / DONORS_FILE,
        compression="zstd",
    )
    denied = sorted(set(denials))
    pq.write_table(
        pa.table(
            {
                name: pa.array([r[i] for r in denied], pa.string())
                for i, name in enumerate(("accession", "go_id", "aspect"))
            }
        ),
        folder / DENIALS_FILE,
        compression="zstd",
    )
    return {name: folder / name for name in (READING_FILE, UNITS_FILE, DONORS_FILE, DENIALS_FILE)}


def read_reading(bundle: Path, native_code: str) -> Reading:
    """The bundle's reading, refused unless it reproduces ``native_code``."""
    document = read_record(bundle / READING_FILE)
    reading = Reading(
        str(document.get("native_code")),
        str(document.get("units")),
        document.get("scope"),
        str(document.get("exclusion")),
        document.get("top"),
    )
    if reading.native_code != native_code:
        raise BundleRefused(
            f"the bundle reads the map of {reading.native_code}, and its method reproduces "
            f"{native_code}: a bundle applies the map of the native method its code reproduces"
        )
    return reading


def read_map(path: Path | IO[bytes]) -> dict[str, AspectMap]:
    """Each aspect the map holds, in :data:`ASPECTS` order, as the native fit left it.

    ``path`` is the map's file, or its bytes as a binary stream (the explainer reads
    them from the artifact store, :mod:`protea.core.explainers.count_map`).
    """
    found: dict[str, AspectMap] = {}
    with np.load(path, allow_pickle=False) as archive:
        names = set(archive.files)
        for aspect in ASPECTS:
            if f"{aspect}/terms" not in names:
                continue
            terms = tuple(str(t) for t in archive[f"{aspect}/terms"])
            indptr = archive[f"{aspect}/count_indptr"]
            counts = sp.csr_matrix(
                (
                    archive[f"{aspect}/count_data"],
                    archive[f"{aspect}/count_indices"],
                    indptr,
                ),
                shape=(len(indptr) - 1, len(terms)),
            )
            cmap = CountMap(
                counts,
                np.asarray(archive[f"{aspect}/carried"], dtype=np.float64),
                np.asarray(archive[f"{aspect}/base_rate"], dtype=np.float64),
                float(archive[f"{aspect}/strength"][0]),
            )
            found[aspect] = AspectMap(terms, cmap)
    return found


def _selected(path: Path, column: str, wanted: Iterable[str], columns: list[str]) -> pa.Table:
    """The rows of a table whose ``column`` is among ``wanted``."""
    table = pq.read_table(path, columns=columns)
    keep = pc.is_in(table.column(column), value_set=pa.array(sorted(set(wanted)), pa.string()))
    return table.filter(keep)


def read_units(bundle: Path, wanted: Iterable[str]) -> dict[str, np.ndarray]:
    """The units of each wanted sequence the bundle holds, by md5."""
    table = _selected(bundle / UNITS_FILE, "md5", wanted, ["md5", "units"])
    return {
        str(md5): np.asarray(units, dtype=np.int64)
        for md5, units in zip(
            table.column("md5").to_pylist(), table.column("units").to_pylist(), strict=True
        )
    }


class _Answered:
    """The queries a bundle answers: each one's accession, md5 (empty without residues) and units."""

    def __init__(self, bundle: Path, queries: Mapping[str, str]) -> None:
        md5_of = {
            accession: hashlib.md5(sequence.encode(), usedforsecurity=False).hexdigest()
            for accession, sequence in queries.items()
            if sequence
        }
        self.units = read_units(bundle, md5_of.values())
        #: A query is answered when it has no residues (the prior alone) or the bundle
        #: holds its sequence; the others receive no row.
        self.accessions = [a for a in queries if a not in md5_of or md5_of[a] in self.units]
        self.md5 = [md5_of.get(a, "") for a in self.accessions]


def _donors(bundle: Path, reading: Reading, queries: _Answered) -> pa.Table:
    """The donors a query's reading may leave out: those of its accession or of its sequence."""
    column, wanted = (
        ("accession", queries.accessions)
        if reading.exclusion == "accession"
        else ("md5", [m for m in queries.md5 if m])
    )
    return _selected(bundle / DONORS_FILE, column, wanted, ["md5", "accession", "go_id", "aspect"])


def _by_protein(table: pa.Table, key: str, aspect: str | None) -> dict[str, set[str]]:
    """Each protein's GO ids in the table, of one aspect or of any."""
    found: dict[str, set[str]] = defaultdict(set)
    columns = (table.column(name).to_pylist() for name in (key, "go_id", "aspect"))
    for protein, go_id, of in zip(*columns, strict=True):
        if aspect is None or of == aspect:
            found[str(protein)].add(str(go_id))
    return found


def _aspect_rows(
    aspect: str, amap: AspectMap, reading: Reading, queries: _Answered, tables: tuple[Any, Any]
) -> Iterator[Row]:
    """One aspect's rows for the answered queries: the native reading, through the same apply."""
    donors, denied = tables
    index = {go_id: i for i, go_id in enumerate(amap.terms)}
    held = _by_protein(donors, "accession", aspect)
    donor_accessions = sorted(held)
    md5_of_donor = {
        str(a): str(m)
        for a, m in zip(
            donors.column("accession").to_pylist(), donors.column("md5").to_pylist(), strict=True
        )
    }
    states = state_matrix(donor_accessions, held, index)
    by_sequence = reading.exclusion == "sequence"
    donor_key = [md5_of_donor[a] for a in donor_accessions] if by_sequence else donor_accessions
    target_key = queries.md5 if by_sequence else queries.accessions
    n_units = amap.cmap.counts.shape[0]
    units = {m: u[u < n_units] for m, u in queries.units.items()}
    view = target_view(
        (queries.md5, target_key),
        (donor_key, states),
        (units, n_units),
        (denied, index),
        queries.accessions,
    )
    rows = read(amap.cmap, view, reading.top)
    for i in range(len(rows)):
        yield (
            queries.accessions[int(rows.target[i])],
            amap.terms[int(rows.term[i])],
            aspect,
            float(rows.score[i]),
        )


def predict(bundle: Path, queries: Mapping[str, str], *, native_code: str) -> Iterator[Row]:
    """Rung 12a's predict path: the map read for each query the bundle answers.

    ``native_code`` is the native method the image-run method reproduces, which its
    declaration binds: the bundle's reading must name it.
    """
    reading = read_reading(bundle, native_code)
    maps = read_map(bundle / MAP_FILE)
    answered = _Answered(bundle, queries)
    if not answered.accessions:
        return
    donors = _donors(bundle, reading, answered)
    denials = _selected(
        bundle / DENIALS_FILE, "accession", answered.accessions, ["accession", "go_id", "aspect"]
    )
    denied = _by_protein(denials, "accession", None)
    for aspect, amap in maps.items():
        yield from _aspect_rows(aspect, amap, reading, answered, (donors, denied))


__all__ = [
    "ASPECTS",
    "DENIALS_FILE",
    "DONORS_FILE",
    "EXCLUSIONS",
    "FILES",
    "MAP_FILE",
    "READING_FILE",
    "UNITS",
    "UNITS_FILE",
    "AspectMap",
    "Reading",
    "Row",
    "predict",
    "read_map",
    "read_reading",
    "read_units",
    "write_count_map_inputs",
]
