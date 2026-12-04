"""Rung 7 through the image: one source of a regime calibration, mapped and restored (ADR-D70).

A regime calibration is fitted natively (``fit_regime_calibration``) and applied natively
(``apply_regime_calibration``), which writes one calibrated set per source of the fit: every
set is named by the fitted method (``regime-calibration-<content digest>``) and tells its
source by the label it names its input by. Through the image each source is a method of its
own (:func:`protea.core.method_runtime.methods.regime_calibration_source`), whose bundle holds
the fit and what the native apply reads of the window at its t0 for that source, written by
the platform (``export_bundle_inputs`` with the calibrated set and its fit). Five files:

- ``calibration.json``: the fit's document as its weights store it, unchanged: the recipe
  (the strata it keys by) and, per source, its maps (an isotonic step function per final
  stratum and the source's own), its channel and the stratum values its fitting windows
  held;
- ``source.json``: the native method the bundle reproduces (the fit's code) and the label
  of the source it applies, with, as a record, the window, the input set and the fit's
  weights;
- ``rows.parquet``: the source's rows on the window's declared targets as the native apply
  reads them, sorted by protein and term (``accession``, ``go_id``, ``aspect``,
  ``score``): the input set's scores restored under the window's ancestry, the rows of no
  aspect left out, each with the ``route`` and the identity ``band`` its evidence gives at
  t0 (``*`` for a key the fit does not declare);
- ``categories.parquet``: each target's t0 category in each aspect (``accession``,
  ``aspect``, ``category``), read from the window's t0 side alone;
- ``term-ancestors.parquet``: each term of the rows that the window's ontology holds, with
  its ancestors in it, itself included, as the evaluator's parser reads them: the
  restoration's graph, in the form rung 9's bundle holds it
  (:func:`protea.core.method_runtime.own_annotation_ranker.write_term_ancestors`).

THE APPLY is the native one. Each row is keyed by its calibration stratum
(:class:`~protea.core.calibration.calibration_stratum.StratumKey`: the target's t0 category
in the row's aspect, the aspect, the source's label, its channel, the route and the band,
each key the fit does not declare held at ``*``), mapped by the map of its stratum
(:func:`protea.core.calibration.regime.apply_maps`; a stratum the fit never saw by the
source's own map), restored under the window's ancestry
(:func:`protea.core.hierarchy_restoration.restore`, which ``apply_regime_calibration`` calls
through ``restore_with_counts``) and held to [0, 1], as the native writer holds it. A
stratum value no row of the fitting windows held is refused, as the native apply refuses it
(feature coverage parity). A query's rows depend on its own rows alone; a query the table
does not name receives no row.

Reads the bundle with pyarrow and the maps with numpy through
:mod:`protea.core.calibration.regime`, whose isotonic module imports scipy's isotonic
regression (scipy 1.12 or later); the image installs the three.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.calibration.calibration_stratum import UNDECLARED, StratumKey, declared
from protea.core.calibration.regime import StrataMaps, apply_maps, seen_values, unseen_values
from protea.core.domain.aspect import Aspect
from protea.core.file_stage import read_record, write_record
from protea.core.hierarchy_restoration import Ancestry, restore
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.own_annotation_ranker import (
    TERM_ANCESTORS_FILE,
    read_ancestry,
    write_term_ancestors,
)

#: The weights kind of the fit whose maps the bundle holds.
APPLIED_KIND = "regime_calibration"
#: The fit's document, as its weights store it.
CALIBRATION_FILE = "calibration.json"
#: The native method the bundle reproduces and the source it applies.
SOURCE_FILE = "source.json"
#: The source's rows on the window, as the native apply keys them.
ROWS_FILE = "rows.parquet"
#: Each target's t0 category in each aspect.
CATEGORIES_FILE = "categories.parquet"
#: Every file of the bundle, in the order a bundle lists them.
FILES: tuple[str, ...] = (
    CALIBRATION_FILE,
    SOURCE_FILE,
    ROWS_FILE,
    CATEGORIES_FILE,
    TERM_ANCESTORS_FILE,
)

#: An aspect's code to its three-letter code, as a stratum key spells it.
_THREE_LETTER_CODE: Mapping[str, str] = {a.code: a.three_letter_code for a in Aspect}

#: One row: the target, the GO id, its aspect and the score.
Row = tuple[str, str, str, float]


@dataclass(frozen=True)
class Source:
    """What a bundle applies (``source.json``): the fit's code and the source's label."""

    native_code: str
    label: str
    #: What the bundle was read from: the window, the input set and the fit's weights.
    record: Mapping[str, Any]

    def document(self) -> dict[str, Any]:
        """What ``source.json`` holds."""
        return {"native_code": self.native_code, "label": self.label, "record": dict(self.record)}


@dataclass(frozen=True)
class SourceRows:
    """A source's rows on a window as the native apply keys them, in aligned columns."""

    accessions: Sequence[str]
    terms: Sequence[str]
    aspects: Sequence[str]
    scores: Sequence[float]
    routes: Sequence[str]
    bands: Sequence[str]


def write_calibration_inputs(
    folder: Path,
    source: Source,
    rows: SourceRows,
    categories: Iterable[tuple[str, str, str]],
    ancestors: Iterable[tuple[str, Iterable[str]]],
) -> dict[str, Path]:
    """The files of a bundle that the fit's document is not: their paths by name.

    ``categories`` are (accession, aspect code, category code) and ``ancestors`` each
    term's ancestors in the window's ontology. Every table is written sorted, so the same
    inputs write the same bytes.
    """
    folder.mkdir(parents=True, exist_ok=True)
    write_record(folder / SOURCE_FILE, source.document())
    order = sorted(range(len(rows.accessions)), key=lambda i: (rows.accessions[i], rows.terms[i]))
    scores = np.asarray(rows.scores, dtype=np.float64)[np.asarray(order, dtype=np.int64)]
    texts = {
        "accession": rows.accessions,
        "go_id": rows.terms,
        "aspect": rows.aspects,
        "route": rows.routes,
        "band": rows.bands,
    }
    columns = {name: pa.array([str(v[i]) for i in order], pa.string()) for name, v in texts.items()}
    columns["score"] = pa.array(scores, pa.float64())
    names = ("accession", "go_id", "aspect", "score", "route", "band")
    pq.write_table(
        pa.table({name: columns[name] for name in names}), folder / ROWS_FILE, compression="zstd"
    )
    listed = sorted({(str(a), str(s), str(c)) for a, s, c in categories})
    pq.write_table(
        pa.table(
            {
                name: pa.array([row[i] for row in listed], pa.string())
                for i, name in enumerate(("accession", "aspect", "category"))
            }
        ),
        folder / CATEGORIES_FILE,
        compression="zstd",
    )
    write_term_ancestors(folder / TERM_ANCESTORS_FILE, ancestors)
    return {name: folder / name for name in FILES if name != CALIBRATION_FILE}


def read_source(bundle: Path, native_code: str, label: str) -> Source:
    """The bundle's source, refused unless it is the fit's code and label the method names."""
    document = read_record(bundle / SOURCE_FILE)
    found = Source(
        str(document.get("native_code")), str(document.get("label")), document.get("record") or {}
    )
    if (found.native_code, found.label) != (native_code, label):
        raise BundleRefused(
            f"the bundle applies source {found.label!r} of {found.native_code}, and its method "
            f"reproduces source {label!r} of {native_code}: a bundle applies the source of the "
            "fit its code names"
        )
    return found


@dataclass(frozen=True)
class SourceMaps:
    """One source of the fit as its apply reads it: its maps and what keys its rows."""

    label: str
    maps: StrataMaps
    #: The keys the fit declares (``recipe.strata``); every other is held at ``*``.
    strata: tuple[str, ...]
    #: The source's channel when the fit declares the channel and the source has one.
    channel: str
    #: The channel, route and band values the fitting windows' rows held.
    seen: Mapping[str, Sequence[str]]

    def keys(self, rows: pa.Table, categories: Mapping[tuple[str, str], str]) -> list[StratumKey]:
        """Each row's calibration stratum, as ``apply_regime_calibration`` keys it."""
        found: list[StratumKey] = []
        columns = (rows[name].to_pylist() for name in ("accession", "aspect", "route", "band"))
        for accession, aspect, route, band in zip(*columns, strict=True):
            category = categories.get((accession, aspect))
            if category is None or aspect not in _THREE_LETTER_CODE:
                raise BundleRefused(
                    f"the bundle holds no t0 category of {accession} in aspect {aspect!r}, so "
                    "its rows there have no stratum"
                )
            key = StratumKey(
                category, _THREE_LETTER_CODE[aspect], self.label, self.channel, route, band
            )
            found.append(declared(key, self.strata))
        return found


def read_maps(bundle: Path, label: str) -> SourceMaps:
    """Source ``label`` of the bundle's fit: its maps, the strata, its channel, what it saw."""
    document = read_record(bundle / CALIBRATION_FILE)
    sources = document.get("sources")
    if not isinstance(sources, Mapping) or label not in sources:
        named = sorted(sources) if isinstance(sources, Mapping) else []
        raise BundleRefused(f"the bundle's fit has no source {label!r}; its sources are {named}")
    entry = sources[label]
    strata = tuple(document["recipe"]["strata"])
    maps = StrataMaps.from_document(entry["maps"])
    channel = entry.get("channel")
    return SourceMaps(
        label=label,
        maps=maps,
        strata=strata,
        channel=str(channel) if "channel" in strata and channel else UNDECLARED,
        seen=entry.get("stratum_values") or seen_values(maps.plan.keys),
    )


def query_rows(bundle: Path, queries: Mapping[str, str]) -> pa.Table:
    """The rows of the queries the table names, in its order (by protein, then term)."""
    table = pq.read_table(bundle / ROWS_FILE)
    asked = pa.array(sorted(queries), pa.string())
    return table.filter(pc.is_in(table["accession"], value_set=asked))


def read_categories(bundle: Path, accessions: Iterable[str]) -> dict[tuple[str, str], str]:
    """The t0 category of each of ``accessions`` in each aspect, by (accession, aspect)."""
    table = pq.read_table(bundle / CATEGORIES_FILE)
    wanted = set(accessions)
    columns = (table[name].to_pylist() for name in ("accession", "aspect", "category"))
    return {(str(a), str(s)): str(c) for a, s, c in zip(*columns, strict=True) if str(a) in wanted}


def calibrated_rows(
    source: SourceMaps,
    rows: pa.Table,
    categories: Mapping[tuple[str, str], str],
    ancestry: Ancestry,
) -> pa.Table:
    """The rows mapped by their strata's maps and restored (``protein_accession``, ``go_id``,
    ``score``), refused when a row holds a stratum value its fitting windows never held."""
    keys = source.keys(rows, categories)
    unseen = unseen_values(source.seen, keys)
    if unseen:
        raise BundleRefused(
            f"source {source.label!r} holds stratum values no row of the fitting windows held "
            f"({unseen}); a value absent from the fitting windows has no map (feature coverage "
            "parity)"
        )
    scores = np.asarray(rows["score"].to_numpy(zero_copy_only=False), dtype=np.float64)
    calibrated, _ = apply_maps(source.maps, keys, scores)
    table = pa.table(
        {
            "protein_accession": rows["accession"],
            "go_id": rows["go_id"],
            "score": pa.array(calibrated, pa.float64()),
        }
    )
    return restore(table, ancestry)


def _aspects(rows: pa.Table, ancestry: Ancestry) -> dict[str, str]:
    """The aspect of every term the restoration may write: a row's term, or its ancestor's.

    A term is in one aspect, so rows that give a term two are refused.
    """
    found: dict[str, str] = {}
    for term, aspect in zip(rows["go_id"].to_pylist(), rows["aspect"].to_pylist(), strict=True):
        if found.setdefault(term, aspect) != aspect:
            raise BundleRefused(
                f"the bundle's rows give {term} two aspects, {found[term]!r} and {aspect!r}"
            )
    where = ancestry.index()
    for term, aspect in list(found.items()):
        if term in where:
            for j in ancestry.ancestors[where[term]]:
                found.setdefault(ancestry.terms[int(j)], aspect)
    return found


def predict(
    bundle: Path, queries: Mapping[str, str], *, native_code: str, label: str
) -> Iterator[Row]:
    """Rung 7's predict path: each query's rows of the source, calibrated and restored.

    ``native_code`` and ``label`` are the fit's code and the source's label the method's
    declaration binds: the bundle's ``source.json`` must name them.
    """
    read_source(bundle, native_code, label)
    source = read_maps(bundle, label)
    rows = query_rows(bundle, queries)
    if rows.num_rows == 0:
        return
    categories = read_categories(bundle, rows["accession"].to_pylist())
    ancestry = read_ancestry(bundle)
    restored = calibrated_rows(source, rows, categories, ancestry)
    aspect_of = _aspects(rows, ancestry)
    columns = (restored[name].to_pylist() for name in ("protein_accession", "go_id", "score"))
    for protein, go_id, score in zip(*columns, strict=True):
        yield str(protein), str(go_id), aspect_of[str(go_id)], min(max(float(score), 0.0), 1.0)


__all__ = [
    "APPLIED_KIND",
    "CALIBRATION_FILE",
    "CATEGORIES_FILE",
    "FILES",
    "ROWS_FILE",
    "SOURCE_FILE",
    "TERM_ANCESTORS_FILE",
    "Row",
    "Source",
    "SourceMaps",
    "SourceRows",
    "calibrated_rows",
    "predict",
    "query_rows",
    "read_categories",
    "read_maps",
    "read_source",
    "write_calibration_inputs",
]
