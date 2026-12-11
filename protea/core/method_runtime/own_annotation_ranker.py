"""Rung 9 through the image: the own-annotation ranker's full model over its bundle's candidates (ADR-D70).

The ranker is fitted natively (``fit_own_annotation_ranker``) and applied only here: its
bundle packages the fit's full model and the candidates of the targets of the window it
was built for, read at that window's t0 by the platform
(``export_bundle_inputs`` with the fit's weights). Four files:

- ``booster.txt``: the fit's full model, as LightGBM writes it;
- ``model-inputs.json``: which column feeds each of the booster's features and the
  categories of the categorical ones (the fit's
  :class:`~protea.core.own_annotation_ranker.apply.ModelInputs`), with, as a record,
  the fit's weights and the channels its table counts;
- ``candidates.parquet``: the feature table of the window's targets, one row per own
  term (:mod:`protea.core.own_annotation_ranker.features`);
- ``term-ancestors.parquet``: each candidate term's ancestors under the window's
  ontology, as the evaluator reads them, for the restoration.

THE CODE NAMES THE FIT. A fit of the ranker has a code as every fitted method has one:
its weights kind and the first twelve characters of its content digest
(``own-annotation-ranker-<12 hex>``). The method that applies the fit's model through the
image is that code plus ``-container`` (:data:`CODE`), and the runtime declares a method of
that form whatever the fit it names
(:func:`protea.core.method_runtime.methods.declaration`). Each stage that reads the ranker
fits it again, so two fits at one cut are two methods. A fit applied again to the same
window finds the method it already has while the export writes the same bytes; at a later
revision (another pyarrow, which writes its version into the parquet files, or other
feature code) it can be another bundle under the same code, refused as before.

THE APPLY is :func:`protea.core.own_annotation_ranker.apply.ranked_rows`, the function
the fit calls to write its out-of-fold scores: each query's candidates scored by the
booster, then restored within the query's candidates. A query the table does not name
has no own term the bundle knows of and receives no row, as in rung 1; a query's rows
depend on its own candidates alone.

Reads the bundle with pyarrow and LightGBM, which the image installs.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Iterator, Mapping
from pathlib import Path
from typing import Any

import lightgbm as lgb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.hierarchy_restoration import Ancestry
from protea.core.own_annotation_ranker.apply import ModelInputs, candidate_ancestry, ranked_rows

#: The image-run code of the method that applies a fit, a pattern since it names the fit:
#: the fit's code (its weights kind as a slug, then the first twelve characters of its
#: content digest, as every fitted method's code is spelled by
#: ``protea.core.operations._calibration_records.method_code``) plus ``-container``.
CODE = re.compile(r"own-annotation-ranker-[0-9a-f]{12}-container")
#: The weights kind of the fit whose model its bundle holds.
APPLIED_KIND = "own_annotation_ranker"
#: The fit's full model.
BOOSTER_FILE = "booster.txt"
#: How the booster reads the table: its features' columns and the categories.
MODEL_INPUTS_FILE = "model-inputs.json"
#: The feature table of the window's targets.
CANDIDATES_FILE = "candidates.parquet"
#: Each candidate term's ancestors, itself included.
TERM_ANCESTORS_FILE = "term-ancestors.parquet"
#: Every file of a ranker's bundle, in the order a bundle lists them.
FILES: tuple[str, ...] = (BOOSTER_FILE, MODEL_INPUTS_FILE, CANDIDATES_FILE, TERM_ANCESTORS_FILE)


def write_model_inputs(path: Path, inputs: ModelInputs, record: Mapping[str, Any]) -> None:
    """``model-inputs.json``: the inputs, and what the bundle records beside them."""
    body = {**inputs.document(), "record": dict(record)}
    path.write_text(json.dumps(body, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def read_model(bundle: Path) -> tuple[lgb.Booster, ModelInputs]:
    """The booster and its inputs, refused unless the inputs name the booster's features."""
    booster = lgb.Booster(model_file=str(bundle / BOOSTER_FILE))
    document = json.loads((bundle / MODEL_INPUTS_FILE).read_text(encoding="utf-8"))
    inputs = ModelInputs.from_document(document)
    inputs.refuse_unless_booster(booster)
    return booster, inputs


def write_term_ancestors(path: Path, rows: Iterable[tuple[str, Iterable[str]]]) -> None:
    """``term-ancestors.parquet``: one row per candidate term, its ancestors sorted, itself in them."""
    listed = sorted(
        (str(term), sorted({str(a) for a in above} | {str(term)})) for term, above in rows
    )
    table = pa.table(
        {
            "go_id": pa.array([t for t, _ in listed], pa.string()),
            "ancestors": pa.array([a for _, a in listed], pa.list_(pa.string())),
        }
    )
    pq.write_table(table, path, compression="zstd")


def read_ancestry(bundle: Path) -> Ancestry:
    """The restoration's ancestry, from the bundle's term ancestors."""
    table = pq.read_table(bundle / TERM_ANCESTORS_FILE)
    return candidate_ancestry(
        zip(table["go_id"].to_pylist(), table["ancestors"].to_pylist(), strict=True)
    )


def query_rows(bundle: Path, queries: Mapping[str, str]) -> pa.Table:
    """The candidates of the queries, in query order, each query's rows in the table's order."""
    table = pq.read_table(bundle / CANDIDATES_FILE)
    order = pa.array(list(queries), pa.string())
    position = pc.index_in(table["accession"], value_set=order)
    asked = table.append_column("query_position", position).append_column(
        "table_position", pa.array(range(table.num_rows), pa.int64())
    )
    asked = asked.filter(pc.is_valid(asked["query_position"]))
    asked = asked.sort_by([("query_position", "ascending"), ("table_position", "ascending")])
    return asked.drop_columns(["query_position", "table_position"])


def predict(bundle: Path, queries: Mapping[str, str]) -> Iterator[tuple[str, str, str, float]]:
    """Rung 9's predict path: each query's candidates, ranked by the bundle's model."""
    booster, inputs = read_model(bundle)
    return ranked_rows(booster, inputs, query_rows(bundle, queries), read_ancestry(bundle))


__all__ = [
    "APPLIED_KIND",
    "BOOSTER_FILE",
    "CODE",
    "CANDIDATES_FILE",
    "FILES",
    "MODEL_INPUTS_FILE",
    "TERM_ANCESTORS_FILE",
    "predict",
    "query_rows",
    "read_ancestry",
    "read_model",
    "write_model_inputs",
    "write_term_ancestors",
]
