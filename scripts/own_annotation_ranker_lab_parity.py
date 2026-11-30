#!/usr/bin/env python3
"""The laboratory parity of rung 9, the own-annotation ranker, without a fit: read only, nothing registered.

The ladder's design (section 3.12, "lab parity without a fit") holds the platform's
ranker to the laboratory's champion on the toy windows, in three steps:

1. **The reference.** The champion entered the store as an ingested prediction set
   (``--reference-set``); the job that ingested it recorded the sha256 of the file it
   read and the producer's record (the booster's sha256, the script's, the rounds, the
   windows). The laboratory run is the folder whose output file has that sha256
   (``--lab-run``), and its booster must have the recorded sha256.
2. **The feature tables.** The platform's feature builder, run with the laboratory's
   channel set (every own channel) on the candidates of the toy fitting window and of
   the toy selection window (``--fitting-window``, ``--fitting-set``,
   ``--selection-window``, ``--selection-set``: rung 1's literal sets), must equal the
   run's ``entrena.parquet`` and ``aplica.parquet`` restricted to those windows'
   targets, row by row and column by column (the laboratory's rows of a fitting window
   are the aspects a target gained in, its known terms out, as it fitted on them).
3. **The booster.** The run's saved booster, read by the platform's scoring function
   (:func:`protea.core.own_annotation_ranker.apply.ranked_scores`, with the
   laboratory's column names and organism codes) on the platform's table of the toy
   selection window, and restored under the window's ancestry, must equal the
   reference set restricted to that window's targets: every row, and every score as
   the laboratory wrote it (six decimals) and as the evaluator reads it (four).

**Two states of t0.** The platform states a protein's experimental knowledge at t0 as
the window's frame states its start (the t0 state: named under t0's ontology, its
``NOT`` terms and everything under them out); the laboratory closed the raw identifiers
of the experimental rows under the pivot's graph, an alternative identifier dropped and
no ``NOT`` statement read. Four columns read that state (the experimental frequency,
the co-annotation bound and the known-term counts, and the t0 category where the two
states disagree on a protein's aspects). So every comparison is made twice: with the
platform's tables as the builder writes them, and with the same builder fed the
laboratory's state (``laboratory_state_table``), which separates what the code computes
from what the state is. The booster is also read on the run's own table, which tests
the scoring and the restoration alone.

The organism: the champion's run read ``protein.taxonomy_id``, which the store leaves
empty, so its organism column is empty and its booster never splits on it; the
platform reads the photo's taxon. That column is compared with the later run that read
the photo (``--organism-run``), and the booster is fed the champion's own organism
codes (none), so the scores do not depend on it.

Usage, in a unit that loads the dev environment (the database URL is never printed)::

    python scripts/own_annotation_ranker_lab_parity.py \\
        --reference-set de5c9f0a-4e70-41f6-a934-e692f3da65a2 \\
        --lab-run ~/protea-dev/cargas/pk/ordena-lafa \\
        --organism-run ~/protea-dev/cargas/pk/ordena-lafa-taxon \\
        --fitting-window <toy 194->211> --fitting-set <rung 1 literal set on it> \\
        --selection-window <toy 211->227> --selection-set <rung 1 literal set on it> \\
        --out record.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import tempfile
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

#: The laboratory's columns, each with the platform column it is compared with. Two
#: are encoded: the cell (nk 0, lk 1, pk 2) and the aspect (P 0, F 1, C 2).
LAB_COLUMNS: dict[str, str] = {
    "celda": "t0_category",
    "aspecto": "aspect",
    **{
        f"cod_{code}": f"code_{code}"
        for code in ("IEA", "IBA", "ISS", "ISO", "ISA", "ISM", "IGC", "RCA", "NAS", "IKR", "IRD")
    },
    "cod_IBD": "code_IBD",
    "cod_otro": "code_other",
    "n_codigos": "distinct_codes",
    "directo": "stated_directly",
    "apoyos": "supporting_rows",
    "frec_exp": "experimental_frequency",
    "frec_directa": "direct_frequency",
    "n_ancestros": "ancestors",
    "n_candidatos_aspecto": "own_terms_in_aspect",
    "n_directos_aspecto": "direct_own_terms_in_aspect",
    "n_conocidas_aspecto": "known_terms_in_aspect",
    "n_conocidas_total": "known_terms",
    "coan_conocidas": "coannotation_bound",
}
#: The laboratory's booster features, in its order, with the platform column of each.
LAB_BOOSTER: tuple[tuple[str, str], ...] = (
    ("celda", "t0_category"),
    ("aspecto", "aspect"),
    ("taxon", "organism"),
    *((f, c) for f, c in LAB_COLUMNS.items() if f not in ("celda", "aspecto")),
)
#: The laboratory's codes of the two encoded columns.
LAB_CATEGORIES: dict[str, tuple[str, ...]] = {
    "t0_category": ("NK", "LK", "PK"),
    "aspect": ("P", "F", "C"),
}
#: The laboratory's files a parity reads, by their role.
LAB_FILES = {
    "fitting_table": "entrena.parquet",
    "selection_table": "aplica.parquet",
    "booster": "modelo/ordenadas-coan.txt",
    "organism_codes": "modelo/taxones.json",
    "predictions": "ordenadas-coan.tsv",
}


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def lab_as_platform(lab: pa.Table) -> dict[str, list[Any]]:
    """The laboratory's table in the platform's spelling: its rows keyed, its codes decoded."""
    cell = {0: "NK", 1: "LK", 2: "PK"}
    aspect = {0: "P", 1: "F", 2: "C"}
    out: dict[str, list[Any]] = {
        "accession": lab["protein"].to_pylist(),
        "go_id": lab["go_id"].to_pylist(),
    }
    for name, column in LAB_COLUMNS.items():
        values = lab[name].to_pylist()
        if name == "celda":
            values = [cell[int(v)] for v in values]
        elif name == "aspecto":
            values = [aspect[int(v)] for v in values]
        out[column] = values
    return out


def compare_columns(
    lab: Mapping[str, Sequence[Any]], platform: Mapping[str, Sequence[Any]], columns: Sequence[str]
) -> dict[str, Any]:
    """Rows of the two sides by (accession, GO id): which keys differ, and per column how many values.

    A number is equal when the two agree to within 1e-12 relative (the same arithmetic
    in another order); every other value must be equal.
    """
    keys_lab = {
        (a, t): i for i, (a, t) in enumerate(zip(lab["accession"], lab["go_id"], strict=True))
    }
    keys_platform = {
        (a, t): i
        for i, (a, t) in enumerate(zip(platform["accession"], platform["go_id"], strict=True))
    }
    common = sorted(set(keys_lab) & set(keys_platform))
    differ: dict[str, Any] = {}
    for column in columns:
        bad = [
            key
            for key in common
            if not _same(lab[column][keys_lab[key]], platform[column][keys_platform[key]])
        ]
        gaps = [
            abs(float(lab[column][keys_lab[k]]) - float(platform[column][keys_platform[k]]))
            for k in bad
            if _numbers(lab[column][keys_lab[k]], platform[column][keys_platform[k]])
        ]
        differ[column] = {
            "rows": len(bad),
            "first": [list(k) for k in bad[:5]],
            "largest_difference": max(gaps, default=None),
        }
    only_lab = sorted(set(keys_lab) - set(keys_platform))
    only_platform = sorted(set(keys_platform) - set(keys_lab))
    return {
        "rows_lab": len(keys_lab),
        "rows_platform": len(keys_platform),
        "rows_compared": len(common),
        "only_lab": {"rows": len(only_lab), "first": [list(k) for k in only_lab[:5]]},
        "only_platform": {
            "rows": len(only_platform),
            "first": [list(k) for k in only_platform[:5]],
        },
        "columns_that_differ": {c: v for c, v in differ.items() if v["rows"]},
        "equal": not only_lab and not only_platform and not any(v["rows"] for v in differ.values()),
    }


def _numbers(a: Any, b: Any) -> bool:
    return isinstance(a, int | float) and isinstance(b, int | float)


def _same(a: Any, b: Any) -> bool:
    if isinstance(a, float) or isinstance(b, float):
        if a is None or b is None:
            return a is None and b is None
        return bool(np.isclose(float(a), float(b), rtol=1e-12, atol=0.0))
    return a == b


def compare_scores(
    reference: Mapping[tuple[str, str], str], platform: Mapping[tuple[str, str], float]
) -> dict[str, Any]:
    """The platform's scores against the reference file's, row by row.

    The reference file holds six decimals, so a score is equal when it is the same
    written at six decimals. At the evaluator's four, a score is compared as the
    evaluator would read each side written at six decimals (``rendered_as_the_reference``)
    and at full precision (``at_full_precision``): a value the file rounded to an exact
    half at the fifth decimal reads differently at four, which says nothing of the code.
    """
    common = sorted(set(reference) & set(platform))
    six = [k for k in common if f"{platform[k]:.6f}" != reference[k]]
    rendered = [
        k for k in common if f"{float(f'{platform[k]:.6f}'):.4f}" != f"{float(reference[k]):.4f}"
    ]
    full = [k for k in common if f"{platform[k]:.4f}" != f"{float(reference[k]):.4f}"]
    largest = max((abs(platform[k] - float(reference[k])) for k in common), default=0.0)
    only_reference = sorted(set(reference) - set(platform))
    only_platform = sorted(set(platform) - set(reference))

    def listed(keys: list[tuple[str, str]]) -> dict[str, Any]:
        return {"rows": len(keys), "first": [list(k) for k in keys[:5]]}

    return {
        "rows_reference": len(reference),
        "rows_platform": len(platform),
        "rows_compared": len(common),
        "only_reference": listed(only_reference),
        "only_platform": listed(only_platform),
        "scores_differing_at_six_decimals": listed(six),
        "scores_differing_at_four_decimals": {
            "rendered_as_the_reference": listed(rendered),
            "at_full_precision": listed(full),
        },
        "largest_difference": largest,
        "equal": not only_reference and not only_platform and not six,
    }


def reference_record(session: Any, reference_set: uuid.UUID) -> dict[str, Any]:
    """What the store recorded about the reference: its ingestion and its readings."""
    from sqlalchemy import text

    ingested = session.execute(
        text(
            "SELECT e.job_id, j.payload, e.fields -> 'result' FROM job_event e JOIN job j "
            "ON j.id = e.job_id WHERE e.event = 'job.succeeded' AND j.operation = "
            "'ingest_method_predictions' AND e.fields -> 'result' ->> 'prediction_set_id' = :s"
        ),
        {"s": str(reference_set)},
    ).one()
    readings = session.execute(
        text(
            "SELECT r.id, r.evaluation_set_id, coalesce(r.results -> 'reading' ->> 'score_reading', "
            "j.payload ->> 'score_reading'), r.job_id, r.created_at FROM evaluation_result r "
            "LEFT JOIN job j ON j.id = r.job_id WHERE r.prediction_set_id = :s ORDER BY r.created_at"
        ),
        {"s": str(reference_set)},
    ).all()
    payload, result = ingested[1], ingested[2]
    return {
        "prediction_set_id": str(reference_set),
        "ingest_job_id": str(ingested[0]),
        "source_file": payload.get("predictions_path"),
        "source_sha256": result.get("sha256"),
        "rows": result.get("rows"),
        "proteins": result.get("proteins"),
        "producer": payload.get("method"),
        "readings": [
            {
                "evaluation_result_id": str(r[0]),
                "evaluation_set_id": str(r[1]),
                "score_reading": r[2],
                "job_id": str(r[3]),
                "created_at": r[4].isoformat(),
            }
            for r in readings
        ],
    }


def lab_files(run: Path, reference: Mapping[str, Any]) -> dict[str, Any]:
    """The run's files with their sha256, refused unless they are the reference's."""
    files = {role: run / name for role, name in LAB_FILES.items()}
    digests = {role: sha256_of(path) for role, path in files.items()}
    producer = reference.get("producer") or {}
    if digests["predictions"] != reference["source_sha256"]:
        raise SystemExit(
            f"{files['predictions']} is not the file the reference set was ingested from"
        )
    if digests["booster"] != producer.get("model_sha256"):
        raise SystemExit(f"{files['booster']} is not the booster the reference's producer recorded")
    return {
        "folder": str(run),
        "files": {r: {"path": str(p), "sha256": digests[r]} for r, p in files.items()},
    }


def lab_rows_of(table: pa.Table, targets: set[str]) -> pa.Table:
    return table.filter(pc.is_in(table["protein"], value_set=pa.array(sorted(targets))))


def fitted_rows(session: Any, window: Any, table: pa.Table) -> pa.Table:
    """The platform's rows a laboratory fit read: the aspects a target gained in, known terms out."""
    from protea.core._evaluation_graph import _load_pivot_term_universe
    from protea.core.evaluation import load_evaluation_data_for_set

    truth, _ = load_evaluation_data_for_set(session, window)
    _, aspect_of = _load_pivot_term_universe(session, window.pivot_snapshot_id)
    gained: dict[tuple[str, str], bool] = {}
    for bucket in (truth.nk, truth.lk, truth.pk):
        for protein, terms in bucket.items():
            for term in terms:
                if term in aspect_of:
                    gained[(protein, aspect_of[term])] = True
    known = {p: set(t) for p, t in truth.pk_known.items()}
    keep = [
        (a, asp) in gained and t not in known.get(a, set())
        for a, t, asp in zip(
            table["accession"].to_pylist(),
            table["go_id"].to_pylist(),
            table["aspect"].to_pylist(),
            strict=True,
        )
    ]
    return table.filter(pa.array(keep))


def laboratory_state_table(
    session: Any, window: Any, set_id: uuid.UUID, channels: Sequence[str]
) -> pa.Table:
    """The platform's builder fed the laboratory's state of t0 (the module docstring).

    The raw identifiers of every experimental row (the thirteen codes, ``NOT`` rows out),
    each closed under the pivot's graph and kept to the terms with an aspect, as the
    laboratory's ``closure_of`` closes them; the targets' known terms, categories,
    the experimental frequency and the co-annotation bound read from that closure.
    Everything else is read as the platform reads it.
    """
    from collections import defaultdict

    from sqlalchemy import text

    from protea.core._evaluation_graph import (
        _bfs_closure,
        _load_parents_by_go_id,
        _load_pivot_term_universe,
    )
    from protea.core.evidence_codes import EXPERIMENTAL
    from protea.core.own_annotation_ranker import facts
    from protea.core.own_annotation_ranker.coannotation import coannotation_bound
    from protea.core.own_annotation_ranker.features import (
        CutStatistics,
        TargetState,
        feature_table,
    )

    photo = facts.opening_photo(session, window)
    universe, aspect_of = _load_pivot_term_universe(session, window.pivot_snapshot_id)
    parents = _load_parents_by_go_id(session, window.pivot_snapshot_id)
    raw: dict[str, set[str]] = defaultdict(set)
    for accession, go_id in session.execute(
        text(
            "SELECT pga.protein_accession, gt.go_id FROM protein_go_annotation pga JOIN go_term gt "
            "ON gt.id = pga.go_term_id WHERE pga.annotation_set_id = :a AND pga.evidence_code = "
            "ANY(:exp) AND (pga.qualifier IS NULL OR pga.qualifier NOT LIKE '%NOT%')"
        ),
        {"a": window.old_annotation_set_id, "exp": sorted(EXPERIMENTAL)},
    ):
        raw[str(accession)].add(str(go_id))
    cache: dict[str, frozenset[str]] = {}

    def closed(terms: set[str]) -> frozenset[str]:
        out: set[str] = set()
        for term in terms:
            if term not in cache:
                cache[term] = frozenset(_bfs_closure({term}, parents) & universe)
            out |= cache[term]
        return frozenset(out)

    known = {p: closed(terms) for p, terms in raw.items()}
    terms = sorted(universe)
    bound = coannotation_bound(known.values(), terms)
    candidates = facts.candidate_terms(session, set_id)
    taxa = facts.organisms(session, photo, candidates)
    states: dict[str, TargetState] = {}
    for accession in candidates:
        mine = known.get(accession, frozenset())
        by_aspect: dict[str, frozenset[str]] = {}
        for aspect in ("P", "F", "C"):
            held = frozenset(t for t in mine if aspect_of.get(t) == aspect)
            if held:
                by_aspect[aspect] = held
        categories = {
            a: "PK" if a in by_aspect else ("LK" if mine else "NK") for a in ("P", "F", "C")
        }
        states[accession] = TargetState(by_aspect, categories, taxa.get(accession))
    cut = CutStatistics(
        parents=parents,
        aspect_of=dict(aspect_of),
        experimental_holders={t: int(n) for t, n in zip(terms, bound.holders, strict=True) if n},
        direct_holders=facts.direct_holders(session, photo, channels),
        coannotation=bound,
    )
    rows = facts.own_row_counts(session, photo, candidates, channels)
    return feature_table(candidates, rows, states, cut)


def lab_table_as_inputs(lab: pa.Table) -> pa.Table:
    """The run's own table with the key columns the scorer reads, its organism as the run read it."""
    return lab.rename_columns(
        [
            "accession" if c == "protein" else "aspect" if c == "aspect_txt" else c
            for c in lab.column_names
        ]
    ).append_column("taxon", pa.nulls(lab.num_rows, pa.float64()))


def window_tables(
    session: Any, window_id: uuid.UUID, set_id: uuid.UUID, fitting: bool
) -> dict[str, Any]:
    """One toy window's two tables (the platform's state, the laboratory's), and their record."""
    from protea.core.own_annotation_ranker.facts import own_graph_window, window_features
    from protea.core.own_annotation_ranker.features import OWN_CHANNEL_ORDER

    window = own_graph_window(session, str(window_id))
    built = window_features(session, str(window_id), str(set_id), OWN_CHANNEL_ORDER)
    lab_state = laboratory_state_table(session, window, set_id, OWN_CHANNEL_ORDER)
    tables = {"platform_state": built.table, "laboratory_state": lab_state}
    if fitting:
        tables = {k: fitted_rows(session, window, t) for k, t in tables.items()}
    return {"window": window, "tables": tables, "record": built.record}


def feature_parity(
    built: Mapping[str, Mapping[str, Any]], lab: Mapping[str, Any], organism_run: Path
) -> dict[str, Any]:
    """Step 2: each toy window's two tables against the run's, restricted to the window's targets."""
    columns = list(LAB_COLUMNS.values())
    out: dict[str, Any] = {}
    for role, name in (("fitting", "fitting_table"), ("selection", "selection_table")):
        tables = built[role]["tables"]
        targets = set(tables["platform_state"]["accession"].to_pylist())
        lab_side = lab_as_platform(lab_rows_of(pq.read_table(lab["files"][name]["path"]), targets))
        taxon = lab_rows_of(pq.read_table(organism_run / LAB_FILES[name]), targets)
        taxon_side = {
            "accession": taxon["protein"].to_pylist(),
            "go_id": taxon["go_id"].to_pylist(),
            "organism": [int(v) if v else None for v in taxon["taxon_txt"].to_pylist()],
        }
        out[role] = {
            "features": built[role]["record"],
            **{
                state: compare_columns(lab_side, table.to_pydict(), columns)
                for state, table in tables.items()
            },
            "organism": compare_columns(
                taxon_side, tables["platform_state"].to_pydict(), ["organism"]
            ),
        }
    return out


def reference_scores(path: str, targets: set[str]) -> dict[tuple[str, str], str]:
    """The reference file's rows of ``targets``, each score as the laboratory wrote it."""
    found: dict[tuple[str, str], str] = {}
    with open(path, encoding="ascii") as handle:
        next(handle)
        for line in handle:
            protein, go_id, _aspect, score = line.rstrip("\n").split("\t")
            if protein in targets:
                found[(protein, go_id)] = score
    return found


def booster_parity(
    session: Any, window: Any, lab: Mapping[str, Any], tables: Mapping[str, pa.Table]
) -> dict[str, Any]:
    """Step 3: the run's booster through the platform's scoring and restoration, on each table."""
    import lightgbm as lgb

    from protea.core.operating_point.hierarchy import ancestry_from_obo
    from protea.core.operations._calibration_frame import window_obo
    from protea.core.own_annotation_ranker.apply import ModelInputs, ranked_scores

    with tempfile.TemporaryDirectory(prefix="ranker-parity-") as scratch:
        ancestry = ancestry_from_obo(window_obo(session, window, Path(scratch)))
    codes = json.loads(Path(lab["files"]["organism_codes"]["path"]).read_text())
    ordered = tuple(int(t) for t, _ in sorted(codes.items(), key=lambda kv: kv[1]))
    booster = lgb.Booster(model_file=lab["files"]["booster"]["path"])
    platform_inputs = ModelInputs(LAB_BOOSTER, {**LAB_CATEGORIES, "organism": ordered})
    lab_inputs = ModelInputs(tuple((f, f) for f, _ in LAB_BOOSTER), {})
    targets = set(tables["platform_state"]["accession"].to_pylist())
    reference = reference_scores(lab["files"]["predictions"]["path"], targets)
    own = lab_table_as_inputs(
        lab_rows_of(pq.read_table(lab["files"]["selection_table"]["path"]), targets)
    )
    out: dict[str, Any] = {}
    for name, table, inputs in (
        ("platform_state", tables["platform_state"], platform_inputs),
        ("laboratory_state", tables["laboratory_state"], platform_inputs),
        ("laboratory_table", own, lab_inputs),
    ):
        scores = ranked_scores(booster, inputs, table, ancestry)
        keys = zip(table["accession"].to_pylist(), table["go_id"].to_pylist(), strict=True)
        out[name] = compare_scores(reference, dict(zip(keys, scores.tolist(), strict=True)))
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--reference-set", type=uuid.UUID, required=True)
    parser.add_argument("--lab-run", type=Path, required=True)
    parser.add_argument("--organism-run", type=Path, required=True)
    for name in ("--fitting-window", "--fitting-set", "--selection-window", "--selection-set"):
        parser.add_argument(name, type=uuid.UUID, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)

    from sqlalchemy import text

    from protea.core.code_revision import code_revision
    from protea.infrastructure.session import build_session_factory
    from protea.infrastructure.settings import load_settings

    factory = build_session_factory(load_settings(PROJECT_ROOT).db_url)
    with factory() as session:
        session.execute(text("SET TRANSACTION READ ONLY"))
        reference = reference_record(session, args.reference_set)
        lab = lab_files(args.lab_run.expanduser(), reference)
        built = {
            "fitting": window_tables(session, args.fitting_window, args.fitting_set, True),
            "selection": window_tables(session, args.selection_window, args.selection_set, False),
        }
        selection = built["selection"]
        record = {
            "code_revision": code_revision(),
            "reference": reference,
            "lab_run": lab,
            "feature_tables": feature_parity(built, lab, args.organism_run.expanduser()),
            "booster": booster_parity(session, selection["window"], lab, selection["tables"]),
        }
        session.rollback()
    tables = record["feature_tables"]
    record["parity"] = {
        state: {
            "feature_tables": all(tables[role][state]["equal"] for role in tables),
            "booster": record["booster"][state]["equal"],
        }
        for state in ("platform_state", "laboratory_state")
    }
    record["parity"]["laboratory_table"] = {
        "booster": record["booster"]["laboratory_table"]["equal"]
    }
    args.out.write_text(
        json.dumps(record, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8"
    )
    print(json.dumps(record["parity"], sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
