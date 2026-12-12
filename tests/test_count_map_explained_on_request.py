"""A count map's rows explained on request equal what its writer stored per row before.

``run_count_map`` writes compact scores and a reading-inputs file, and
:mod:`protea.core.explainers.count_map` recomputes any target's rows with their
witnesses. The writer stored one explanation per row before; :func:`_stored_payload`
is that payload, frozen here as the writer computed it, so every recomputed witness
is held equal to what a wide set holds. The cuts cover themes and families, both
exclusions, the ``top`` and grid-floor readings, twins, targets that are donors,
targets without units or without a sequence, NOT terms and ties between units.

The numpy tests need no database: one target read alone gives its rows of the whole
reading, bit for bit and in order, and the reading-inputs file gives that target
back. The Postgres tests run the operation, explain every target, and read a wide
set written before (its stored explanations, the evaluator's check, the parity
with the compact set, the reuse of each).
"""

from __future__ import annotations

import io
import threading
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pyarrow.parquet as pq
import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core import method_write
from protea.core._cut_state import CutState
from protea.core.count_map import reading
from protea.core.count_map.inputs import Who, aspect_problem, columns_of
from protea.core.count_map.run import AspectResult, fit_and_read
from protea.core.explainers import count_map as explainer
from protea.core.explainers import shared
from protea.core.method_parity import compare_sets
from protea.core.operations import _method_score_predictions as evaluator_rows
from protea.core.operations import run_count_map as op
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.storage import LocalFsArtifactStore
from tests.helpers.windows import make_window
from tests.test_run_count_map import as_legacy_wide_set, pg  # noqa: F401

ROOT = {"P": "GO:0008150", "F": "GO:0003674", "C": "GO:0005575"}
TERMS = {
    **{f"GO:00000{i:02d}": "P" for i in range(1, 13)},
    **{f"GO:00001{i:02d}": "F" for i in range(1, 7)},
    **{f"GO:00002{i:02d}": "C" for i in range(1, 4)},
    **{go_id: aspect for aspect, go_id in ROOT.items()},
}
#: (units, exclusion, top): themes and families, both exclusions, a depth and the grid floor.
CASES = [
    ("themes", "sequence", 5),
    ("themes", "accession", None),
    ("families", "sequence", None),
    ("families", "accession", 4),
]


def _stored_payload(cmap: reading.CountMap, rows: reading.Rows, i: int) -> dict[str, Any]:
    """The explanation ``run_count_map`` stored per row while it wrote wide rows, as it wrote it."""
    pi = float(cmap.base_rate[int(rows.term[i])])
    unit = int(rows.unit[i])
    why: dict[str, Any] = {"prior": True, "base_rate": pi}
    if unit >= 0:
        why = {
            "unit": unit,
            "k": float(rows.k[i]),
            "n": float(rows.n[i]),
            "strength": cmap.strength,
            "base_rate": pi,
        }
    return why


def _cut(seed: int) -> op.Gathered:
    """A cut with twins, donor targets, targets without units or sequence, NOT terms and ties."""
    rng = np.random.default_rng(seed)
    donors = [f"D{i:02d}" for i in range(40)]
    targets = [*donors[:8], *(f"T{i:02d}" for i in range(14))]
    md5_of = {d: f"d{i:02d}" for i, d in enumerate(donors)}
    md5_of |= {f"T{i:02d}": f"d{i:02d}" for i in range(4)}  # twins of D00-D03
    md5_of |= {f"T{i:02d}": f"t{i:02d}" for i in range(4, 13)}  # T13 has no sequence
    md5_of["D39"] = md5_of["D38"]  # two donors that share a sequence
    units = {m: np.unique(rng.integers(0, 6, rng.integers(1, 4))) for m in set(md5_of.values())}
    units.pop("t04")  # a target with a sequence and no units
    positives: dict[str, dict[str, set[str]]] = {}
    for d in donors:
        held: dict[str, set[str]] = {}
        for aspect in ("P", "F", "C"):
            pool = [t for t, a in TERMS.items() if a == aspect and t != ROOT[aspect]]
            chosen = {t for t in pool if rng.random() < 0.3}
            if chosen:
                held[aspect] = chosen | {ROOT[aspect]}
        positives[d] = held
    negatives = {"D01": {"GO:0000001"}, "T05": {"GO:0000002", "GO:0000003"}, "T07": {"GO:0000101"}}
    return op.Gathered(
        CutState(positives=positives, negatives=negatives, aspect=TERMS),
        donors,
        targets,
        md5_of,
        (units, 6),
        1,
    )


# --- numpy: one target alone is its rows of the whole reading -----------------------------


def _same_rows(a: reading.Rows, b: reading.Rows) -> bool:
    return all(
        np.array_equal(getattr(a, f), getattr(b, f), equal_nan=f in {"k", "n"})
        for f in ("term", "score", "unit", "k", "n")
    )


@pytest.mark.parametrize("seed", [3, 4, 5])
@pytest.mark.parametrize("exclusion", ["sequence", "accession"])
@pytest.mark.parametrize("top", [5, None])
def test_one_target_read_alone_is_its_rows_of_the_whole_reading(
    seed: int, exclusion: str, top: int | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(reading, "CHUNK_SUPPORT", 7)  # many chunks, cut at target boundaries
    data = _cut(seed)
    for aspect, columns in columns_of(TERMS).items():
        problem = aspect_problem(
            columns,
            data.state.positives,
            data.state.negatives,
            data.md5_of,
            data.units,
            Who(data.donors, data.targets, exclusion),
        )
        result = fit_and_read(columns, problem, top)
        assert result.targets is problem.target_view
        table = explainer.reading_inputs_table([(aspect, problem.target_view)], data.targets)
        back = pq.read_table(io.BytesIO(_parquet(table)))
        for i in range(len(data.targets)):
            whole = result.rows.take(np.flatnonzero(result.rows.target == i))
            alone = reading.read(result.cmap, reading.target_slice(problem.target_view, i), top)
            assert _same_rows(whole, alone), (aspect, i)
            row = {k: v[0] for k, v in back.slice(i, 1).to_pydict().items()}
            assert row["accession"] == data.targets[i]
            stored = reading.one_target(
                result.cmap.counts.shape,
                np.asarray(row["units"], dtype=np.int64),
                (
                    np.asarray(row["excluded_terms"], dtype=np.int64),
                    np.asarray(row["excluded_states"], dtype=np.float64),
                    row["excluded_count"],
                ),
                np.asarray(row["denied_terms"], dtype=np.int64),
            )
            assert _same_rows(whole, reading.read(result.cmap, stored, top)), (aspect, i)
            for k in range(len(whole)):
                assert reading.witness(result.cmap, whole, k) == _stored_payload(
                    result.cmap, whole, k
                )


def _parquet(table: Any) -> bytes:
    sink = io.BytesIO()
    pq.write_table(table, sink, compression="zstd")
    return sink.getvalue()


# --- Postgres: the operation, the explainer, a wide set written before ----------------------


def _world(
    pg: Session,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    seed: int,
    units: str,
) -> tuple[str, op.Gathered, LocalFsArtifactStore]:
    eset = pg.get(EvaluationSet, make_window(pg, snapshot_version=f"explained-{seed}"))
    for go_id, aspect in TERMS.items():
        pg.add(GOTerm(go_id=go_id, aspect=aspect, ontology_snapshot_id=eset.pivot_snapshot_id))
    lexicon = ModelWeights(
        kind="lexicon",
        name="lexico-test",
        format="pt",
        uri="memory://lexico",
        sha256="a" * 64,
        size_bytes=1,
        meta={},
    )
    pg.add(lexicon)
    pg.commit()
    photo = SimpleNamespace(
        id=uuid.uuid4(),
        cut_release=211,
        ontology_snapshot_id=eset.pivot_snapshot_id,
        annotation_set_id=eset.old_annotation_set_id,
        manifest_sha256="b" * 64,
    )
    bank = SimpleNamespace(id=uuid.uuid4(), manifest_sha256="c" * 64, short_name="lexicon-test")
    families = SimpleNamespace(
        id=uuid.uuid4(), manifest_sha256="e" * 64, short_name="segment-families-test"
    )
    sources = (
        op.Sources(eset, photo, bank, lexicon)
        if units == "themes"
        else op.Sources(eset, photo, bank, lexicon, families, "permissive")
    )
    monkeypatch.setattr(op, "resolve", lambda session, p: sources)
    data = _cut(seed)
    monkeypatch.setattr(op, "gather", lambda session, store, src: data)
    store = LocalFsArtifactStore(tmp_path / "store")
    monkeypatch.setattr(op, "get_artifact_store", lambda settings: store)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    monkeypatch.setattr(op, "TARGETS_PER_BLOCK", 3)  # many copy_scores blocks per set
    shared.clear_cache()
    return str(eset.id), data, store


def _payload(eset_id: str, units: str, exclusion: str, top: int | None) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "evaluation_set_id": eset_id,
        "lexicon_bank_id": str(uuid.uuid4()),
        "exclusion": exclusion,
        "top": top,
    }
    if units == "families":
        payload |= {"units": "families", "segment_families_id": str(uuid.uuid4())}
        payload["scope"] = "permissive"
    return payload


def _run(
    pg: Session,  # noqa: F811
    payload: dict[str, Any],
    revision: str,
    monkeypatch: pytest.MonkeyPatch,
) -> dict:
    monkeypatch.setattr(method_write, "code_revision", lambda: revision)
    result = op.RunCountMapOperation().execute(pg, payload, emit=lambda *e: None).result
    pg.commit()
    return result


def _expected(
    data: op.Gathered, payload: dict[str, Any]
) -> dict[str, list[tuple[str, str, float, dict]]]:
    """Per target, the rows and payloads the writer stored while it wrote wide rows, in its order."""
    results: list[AspectResult] = op.fit_all(
        data, op.RunCountMapPayload.model_validate(payload), lambda *e: None
    )
    out: dict[str, list[tuple[str, str, float, dict]]] = {t: [] for t in data.targets}
    for result in results:
        rows, cmap, terms = result.rows, result.cmap, result.columns.terms
        for i in range(len(rows)):
            out[data.targets[int(rows.target[i])]].append(
                (
                    terms[int(rows.term[i])],
                    result.columns.aspect,
                    float(rows.score[i]),
                    _stored_payload(cmap, rows, i),
                )
            )
    return out


def _as_tuples(found: explainer.ExplainedTarget) -> list[tuple[str, str, float, dict | None]]:
    return [(r.go_id, r.aspect, r.score, r.explanation) for r in found.rows]


@pytest.mark.integration
@pytest.mark.parametrize(("units", "exclusion", "top"), CASES)
def test_every_row_recomputed_equals_the_written_score_and_the_stored_witness(
    pg: Session,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    units: str,
    exclusion: str,
    top: int | None,
) -> None:
    eset_id, data, store = _world(pg, tmp_path, monkeypatch, 11, units)
    payload = _payload(eset_id, units, exclusion, top)
    compact = _run(pg, payload, "b" * 40, monkeypatch)
    expected = _expected(data, payload)
    pset = pg.get(PredictionSet, uuid.UUID(compact["prediction_set_id"]))
    evidence = pset.meta["evidence_artifact"]
    assert evidence["rows"] == len(data.targets) * len(pset.meta["aspects"])
    stored = pg.execute(
        text(
            "SELECT s.protein_accession, t.go_id, u.score FROM prediction_score s "
            "CROSS JOIN LATERAL unnest(s.go_term_ids, s.scores) AS u(go_term_id, score) "
            "JOIN go_term t ON t.id = u.go_term_id WHERE s.prediction_set_id = :p"
        ),
        {"p": pset.id},
    ).all()
    assert sorted(stored) == sorted(
        (target, go_id, score) for target, rows in expected.items() for go_id, _, score, _ in rows
    )
    pinned = next(p for p in pset.method.pins if p.role == "count-map")
    by = {"count_map": pinned.sha256, "reading_inputs": evidence["sha256"]}
    for target, rows in expected.items():
        found = explainer.explain_target(pg, pset.id, target, store=store)
        assert found.status == explainer.COMPUTED, (target, found.status)
        assert found.explained_by == {
            "explainer": "count_map",
            "inputs": by,
            "reading_code": explainer.READING_CODE_SHA256,
            "written_under": method_write.revisions_of(pset),
        }
        assert _as_tuples(found) == rows, target  # scores bit for bit, order and ties as written
    target, rows = next((t, r) for t, r in expected.items() if r)
    one = explainer.explain_target(pg, pset.id, target, rows[-1][0], store=store)
    assert _as_tuples(one) == [rows[-1]]
    missing = explainer.explain_target(pg, pset.id, "NOT-A-TARGET", store=store)
    assert missing.status.startswith(explainer.NOT_AVAILABLE) and missing.rows == ()


@pytest.mark.integration
def test_a_wide_set_written_before_still_reads_and_reuse_sees_both_forms(
    pg: Session,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    eset_id, data, store = _world(pg, tmp_path, monkeypatch, 12, "themes")
    payload = _payload(eset_id, "themes", "sequence", 5)
    expected = _expected(data, payload)
    # The wide set: written by earlier code, its rows and one explanation per row as it wrote them.
    earlier = _run(pg, payload, "a" * 40, monkeypatch)
    wide = pg.get(PredictionSet, uuid.UUID(earlier["prediction_set_id"]))
    as_legacy_wide_set(pg, wide.id)
    wide.meta = {k: v for k, v in wide.meta.items() if k != "evidence_artifact"}
    ids = op.term_ids(pg, wide.ontology_snapshot_id)
    method_write.copy_explanations(
        pg,
        wide,
        ((t, ids[g], why) for t, rows in expected.items() for g, _, _, why in rows),
    )
    pg.commit()
    # The running code writes a compact set: the method over the window again.
    compact = _run(pg, payload, "b" * 40, monkeypatch)
    assert compact["sets_not_reused"][0]["prediction_set_id"] == str(wide.id)
    # The scores are bit-identical across the two forms, as the parity reads them (its verdict
    # also asks the second set for an image's receipt, which a native set has not).
    report = compare_sets(pg, wide.id, compact["prediction_set_id"])
    assert report.lines["native"] == report.lines["image"] > 0
    assert report.sha256["native"] == report.sha256["image"], report.document()
    # The evaluator's check takes either form.
    evaluator_rows.refuse_unless_scored(pg, wide.id)
    evaluator_rows.refuse_unless_scored(pg, uuid.UUID(compact["prediction_set_id"]))
    # The wide set's stored explanations come back, the compact set's are computed: equal.
    for target, rows in expected.items():
        old = explainer.explain_target(pg, wide.id, target, store=store)
        new = explainer.explain_target(pg, compact["prediction_set_id"], target, store=store)
        assert old.status == explainer.STORED and new.status == explainer.COMPUTED
        assert (
            sorted(_as_tuples(old), key=str)
            == sorted(rows, key=str)
            == sorted(_as_tuples(new), key=str)
        )
    # A protein the wide set holds no row of answers as the compact form answers it.
    for set_id in (wide.id, compact["prediction_set_id"]):
        missing = explainer.explain_target(pg, set_id, "NOT-A-TARGET", store=store)
        assert (
            missing.status
            == f"{explainer.NOT_AVAILABLE}: NOT-A-TARGET is not a target the set read"
        )
        assert missing.rows == ()
    # A wide row without its stored explanation leaves the target's explanation not available.
    target = next(t for t, rows in expected.items() if rows)
    pg.execute(
        text(
            "DELETE FROM prediction_explanation WHERE prediction_set_id = :s AND accession = :a "
            "AND go_term_id = (SELECT min(go_term_id) FROM prediction_explanation "
            "WHERE prediction_set_id = :s AND accession = :a)"
        ),
        {"s": wide.id, "a": target},
    )
    gap = explainer.explain_target(pg, wide.id, target, store=store)
    assert gap.status.startswith(f"{explainer.NOT_AVAILABLE}: 1 of the target's ")
    assert len(gap.rows) == len(expected[target]) and all(r.explanation is None for r in gap.rows)
    # decide_reuse hands back the compact set to the code that wrote it, the wide one to its own.
    again = _run(pg, payload, "b" * 40, monkeypatch)
    assert again["skipped"] and again["prediction_set_id"] == compact["prediction_set_id"]
    before = _run(pg, payload, "a" * 40, monkeypatch)
    assert before["skipped"] and before["prediction_set_id"] == str(wide.id)


@pytest.mark.integration
def test_a_recomputed_score_that_differs_is_not_explained(
    pg: Session,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    eset_id, data, store = _world(pg, tmp_path, monkeypatch, 13, "themes")
    result = _run(pg, _payload(eset_id, "themes", "sequence", 5), "b" * 40, monkeypatch)
    target = data.targets[0]
    pg.execute(
        text(
            "UPDATE prediction_score SET scores[1] = scores[1] / 2 "
            "WHERE prediction_set_id = :p AND protein_accession = :a"
        ),
        {"p": result["prediction_set_id"], "a": target},
    )
    found = explainer.explain_target(pg, result["prediction_set_id"], target, store=store)
    assert (
        found.status
        == f"{explainer.NOT_AVAILABLE}: the recomputed scores differ from the stored ones"
    )
    assert found.rows and all(r.explanation is None for r in found.rows)


@pytest.mark.integration
def test_a_reading_code_other_than_the_writers_explains_nothing(
    pg: Session,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Equal scores cannot tell which of two tied units the writer read: the code must match."""
    eset_id, data, store = _world(pg, tmp_path, monkeypatch, 14, "themes")
    result = _run(pg, _payload(eset_id, "themes", "sequence", 5), "b" * 40, monkeypatch)
    written = explainer.READING_CODE_SHA256
    monkeypatch.setattr(explainer, "READING_CODE_SHA256", "f" * 64)
    found = explainer.explain_target(pg, result["prediction_set_id"], data.targets[0], store=store)
    assert found.status == (
        f"{explainer.NOT_AVAILABLE}: the set was read by reading code {written}, and the "
        f"running reading is {'f' * 64}"
    )
    assert found.rows and all(r.explanation is None for r in found.rows)
    assert found.explained_by["written_under"]["code_revision"] == "b" * 40


@pytest.mark.integration
@pytest.mark.parametrize("damage", ["deleted", "replaced"])
def test_a_reading_inputs_file_that_cannot_be_read_explains_nothing(
    pg: Session,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    damage: str,
) -> None:
    eset_id, data, store = _world(pg, tmp_path, monkeypatch, 15, "themes")
    result = _run(pg, _payload(eset_id, "themes", "sequence", 5), "b" * 40, monkeypatch)
    path = Path(result["evidence_artifact"]["uri"].removeprefix("file://"))
    first = explainer.explain_target(pg, result["prediction_set_id"], data.targets[0], store=store)
    assert first.status == explainer.COMPUTED  # the inputs are now in the cache
    if damage == "deleted":  # as after a backup to Zenodo under the storage policy
        path.unlink()  # the cache is kept: the store's existence check refuses the file
    else:
        path.write_bytes(b"not the file the set recorded")
        shared.clear_cache()  # a file replaced in place is refused when next read
    found = explainer.explain_target(pg, result["prediction_set_id"], data.targets[0], store=store)
    assert found.status.startswith(f"{explainer.NOT_AVAILABLE}: a stored input could not be read")
    assert found.rows and all(r.explanation is None for r in found.rows)


def test_the_cache_holds_its_byte_cap_under_threads(monkeypatch: pytest.MonkeyPatch) -> None:
    import pyarrow as pa

    shared.clear_cache()
    monkeypatch.setattr(shared, "CACHED_BYTES", 3 * 800)
    tables = {f"{i:064x}": pa.table({"x": np.arange(100, dtype=np.int64) + i}) for i in range(8)}
    errors: list[BaseException] = []

    def ask(seed: int) -> None:
        rng = np.random.default_rng(seed)
        try:
            for _ in range(300):
                key = list(tables)[int(rng.integers(len(tables)))]
                found = shared.cached(key, lambda k=key: (tables[k], tables[k].nbytes))
                assert found is tables[key]
        except BaseException as exc:  # noqa: BLE001  (any failure in a thread fails the test)
            errors.append(exc)

    threads = [threading.Thread(target=ask, args=(i,)) for i in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    assert sum(shared.cached_sizes()) <= shared.CACHED_BYTES
    assert 1 <= len(shared.cached_keys()) <= 3


def test_score_blocks_cut_at_targets_give_the_rows_of_one_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data = _cut(16)
    results = op.fit_all(
        data,
        op.RunCountMapPayload(
            evaluation_set_id=str(uuid.uuid4()), lexicon_bank_id=str(uuid.uuid4()), top=None
        ),
        lambda *e: None,
    )
    ids = {go_id: i for i, go_id in enumerate(sorted(TERMS))}
    whole = list(op.score_blocks(results, data.targets, ids))
    monkeypatch.setattr(op, "TARGETS_PER_BLOCK", 3)
    blocks = list(op.score_blocks(results, data.targets, ids))
    assert len(whole) == 1 and len(blocks) > 1
    assert sorted(r for b in blocks for r in b) == sorted(whole[0])
    for block in blocks:  # a target's rows of every aspect are in one block, as copy_scores needs
        assert len({a for a, _, _ in block}) <= 3
    owners = [{a for a, _, _ in b} for b in blocks]
    assert all(not (x & y) for i, x in enumerate(owners) for y in owners[i + 1 :])
