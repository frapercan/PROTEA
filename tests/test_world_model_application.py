"""The world model applied as a pure function over one folder of files (rung 12c).

On the small cut fitted by the cluster stage (small configurations, a few steps):

- the folder assembled from the cluster's bundle, the export's files, the term codes and the
  stored vectors scores the parity targets as the cluster's ``parity-scores.parquet`` within
  1e-5, every row at or above the floor the same;
- the image's own search finds the export's lists for the targets as new queries, so its rows
  are the window's;
- a changed export file, or term codes of another build, are refused before a score.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import pytest

from protea.core.world_model import application, apply, build, files
from tests.helpers.world_model_export import (
    BINDING_ONLY,
    DONORS,
    MEMBERS,
    TARGETS,
    TWIN,
    TWIN_OF,
    SmallExport,
)
from tests.test_world_model_cluster_stage import _args, small  # noqa: F401


def apply_folder(small: SmallExport, out: Path, folder: Path) -> Path:  # noqa: F811
    """The folder ``apply_world_model`` assembles: the bundle, the export, codes, vectors."""
    folder.mkdir(parents=True)
    for name in (apply.BUNDLE_DOCUMENT, *application.MODEL_FILES):
        shutil.copyfile(out / name, folder / name)
    for name in application.EXPORT_FILES:
        shutil.copyfile(small.folder / name, folder / name)
    shutil.copyfile(small.folder / files.MANIFEST, folder / application.EXPORT_MANIFEST_FILE)
    (codes,) = small.term_codes.iterdir()
    shutil.copyfile(codes, folder / application.TERM_CODES_FILE)
    application.write_vectors(folder / application.VECTORS_FILE, small.vectors)
    return folder


def _scores(table) -> dict[tuple[str, str], float]:
    rows = table.to_pylist()
    return {(r["accession"], r["go_id"]): r["score"] for r in rows}


@pytest.fixture()
def fitted(small: SmallExport, tmp_path: Path) -> Path:  # noqa: F811
    out = tmp_path / "out"
    build.run(_args(small, out))
    return apply_folder(small, out, tmp_path / "apply")


def test_the_folder_reproduces_the_cluster_on_the_parity_targets(
    small: SmallExport,  # noqa: F811
    fitted: Path,
    tmp_path: Path,
) -> None:
    rows = _scores(application.window_rows(fitted))
    parity = _scores(pq.read_table(tmp_path / "out" / build.PARITY_SCORES))
    chosen = {a for a, _ in parity}
    mine = {k: v for k, v in rows.items() if k[0] in chosen}
    assert mine.keys() == parity.keys() and parity
    assert max(abs(mine[k] - parity[k]) for k in parity) <= 1e-5


def test_the_image_search_finds_the_export_lists(small: SmallExport, fitted: Path) -> None:  # noqa: F811
    queries = {a: small.md5[a] for a in TARGETS}
    rows, lists = application.query_rows(fitted, queries, {})
    exported = pq.read_table(small.folder / files.NEIGHBOURS).to_pylist()
    expected = [r for r in exported if r["accession"] in queries]
    assert lists.to_pylist() == expected
    window = _scores(application.window_rows(fitted))
    found = _scores(rows)
    assert found.keys() == window.keys()
    assert max(abs(found[k] - window[k]) for k in window) <= 1e-6


def test_a_changed_file_is_refused(small: SmallExport, fitted: Path) -> None:  # noqa: F811
    (fitted / files.STATES).write_bytes((fitted / files.STATES).read_bytes() + b"\0")
    with pytest.raises(apply.WorldModelRefused, match="states.parquet"):
        application.window_rows(fitted)


def test_the_image_scores_the_targets_as_the_native_apply(small: SmallExport, fitted: Path) -> None:  # noqa: F811
    """``annotation-world-model-container``'s predict: each target by its sequence, searched by
    the image, scored as the window's rows; a sequence the bundle does not hold gets no row."""
    from protea.core.method_runtime import world_model
    from protea.core.method_runtime.supervised_head import write_embedding
    from tests.helpers.supervised_heads import CONFIG_ID, RECIPE

    width = len(next(iter(small.vectors.values())))
    document = {"embedding_config_id": CONFIG_ID, "recipe": RECIPE, "dimension": width}
    write_embedding(fitted / world_model.EMBEDDING_FILE, document | {"embedding_transform": None})
    sequences = {a: (TWIN_OF if a == TWIN else a) for a in TARGETS}
    rows = {(a, g): s for a, g, _, s in world_model.predict(fitted, sequences | {"NEW": "MKV"})}
    window = _scores(application.window_rows(fitted))
    assert rows.keys() == window.keys()
    assert max(abs(rows[k] - window[k]) for k in window) <= 1e-6
    assert [p for p, _ in world_model.INPUTS] == list(world_model.FILES)


def test_a_binding_only_target_scores_as_the_native_apply(small: SmallExport, fitted: Path) -> None:  # noqa: F811
    """The image reads a known query's ``binding_only_function`` from the bundle's row, as the
    native apply reads it from the targets table; without it, these targets score otherwise."""
    flagged = pq.read_table(fitted / files.TARGETS).to_pylist()
    assert {r["accession"] for r in flagged if r["binding_only_function"]} == set(BINDING_ONLY)
    queries = {a: small.md5[a] for a in BINDING_ONLY}
    rows, _ = application.query_rows(fitted, queries, {})
    window = {k: v for k, v in _scores(application.window_rows(fitted)).items() if k[0] in queries}
    found = _scores(rows)
    assert found.keys() == window.keys() and window
    assert max(abs(found[k] - window[k]) for k in window) <= 1e-6


def test_a_query_reusing_an_accession_with_another_sequence_is_a_new_query(
    small: SmallExport,  # noqa: F811
    fitted: Path,
) -> None:
    """A member's accession with another protein's sequence inherits none of the member's
    states, denials, dated rows or fold model: it scores as a new accession would."""
    member, other = MEMBERS[0], small.md5[DONORS[-1]]
    reused, reused_lists = application.query_rows(fitted, {member: other}, {})
    fresh, fresh_lists = application.query_rows(fitted, {"QNEW": other}, {})
    donors = [(r["aspect"], r["donor_accession"]) for r in reused_lists.to_pylist()]
    assert donors == [(r["aspect"], r["donor_accession"]) for r in fresh_lists.to_pylist()]
    assert set(reused.column("model").to_pylist()) == {"full"}
    assert set(reused.column("accession").to_pylist()) == {member}
    mine = {g: s for (_, g), s in _scores(reused).items()}
    theirs = {g: s for (_, g), s in _scores(fresh).items()}
    assert mine == theirs and mine


def test_a_live_vector_is_rounded_as_the_stored_ones(small: SmallExport, fitted: Path) -> None:  # noqa: F811
    """A vector the caller embedded scores as its half-precision rounding, as stored vectors do."""
    md5 = "0" * 32
    base = np.asarray(small.vectors[small.md5[MEMBERS[0]]], dtype=np.float32)
    live = base + np.float32(1e-3) * np.linspace(0, 1, len(base), dtype=np.float32)
    rounded = live.astype(np.float16).astype(np.float32)
    assert not np.array_equal(live, rounded)
    as_live = application.query_rows(fitted, {"QNEW": md5}, {md5: live})
    as_rounded = application.query_rows(fitted, {"QNEW": md5}, {md5: rounded})
    assert as_live[1].to_pylist() == as_rounded[1].to_pylist()
    assert as_live[0].to_pylist() == as_rounded[0].to_pylist()


def test_the_load_checks_the_parity_file_and_the_six_models(
    small: SmallExport,  # noqa: F811
    fitted: Path,
    tmp_path: Path,
) -> None:
    from protea.core.file_stage import file_sha256
    from protea.core.operations import load_world_model_weights as loading

    out = tmp_path / "out"
    path = out / apply.BUNDLE_DOCUMENT
    assert loading.verified_bundle(out, file_sha256(path))["status"] == "complete"
    parity = pq.read_table(out / build.PARITY_SCORES)
    pq.write_table(parity.slice(0, parity.num_rows - 1), out / build.PARITY_SCORES)
    with pytest.raises(loading.WorldModelLoadRefused, match="not the parity file"):
        loading.verified_bundle(out, file_sha256(path))
    document = json.loads(path.read_text())
    del document["models"]["fold-4"]
    path.write_text(json.dumps(document))
    with pytest.raises(loading.WorldModelLoadRefused, match="not the six models"):
        loading.verified_bundle(out, file_sha256(path))
