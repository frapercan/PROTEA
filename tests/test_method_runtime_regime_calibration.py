"""Rung 7 through the image: a regime calibration's source, mapped and restored by the verbs.

A bundle is built from synthetic files as the image's ``build`` verb builds one (a fit's
document with one source's maps, the source's rows on a window with their routes and
bands, each target's t0 category per aspect and the rows' terms' ancestors) and run
through ``verbs.predict`` in-process, as the image runs it, under the truth channel's
source of the regime calibration route step C2 fitted:

- the rows are the native apply's on the same rows: each keyed by its stratum as
  ``apply_regime_calibration`` keys it, mapped by
  :func:`protea.core.calibration.regime.apply_maps`, restored by
  :func:`protea.core.hierarchy_restoration.restore` under the whole ontology's ancestry
  (the bundle holds the rows' terms' ancestors alone) and held to [0, 1];
- a query the table does not name receives no row, a query's rows depend on its own rows
  alone, and two runs write the same bytes;
- a stratum value no row of the fitting windows held is refused, and so are rows that give
  a term two aspects and a bundle of another source, of another fit, or of a fit without
  the source;
- the five sources of that fit are declared, each picked by its label alone.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pytest

from protea.core.calibration.calibration_stratum import StratumKey, declared
from protea.core.calibration.isotonic import StepFunction
from protea.core.calibration.merging import MergePlan
from protea.core.calibration.regime import StrataMaps, apply_maps
from protea.core.hierarchy_restoration import restore
from protea.core.method_runtime import regime_calibration, verbs
from protea.core.method_runtime.bundle import (
    BundleInput,
    InputsManifest,
    build_bundle,
    write_inputs_manifest,
)
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.methods import (
    DECLARED,
    calibrated_declaration,
    declaration,
    image_declaration,
)
from protea.core.method_runtime.parity import canonical_sha256
from protea.core.own_annotation_ranker.apply import candidate_ancestry

#: The fit route step C2 wrote, and its truth channel's source.
NATIVE = "regime-calibration-60a95e96e3b7"
LABEL = "homology_vote_truth"
CODE = f"{NATIVE}-truth-container"
SNAPSHOT = "5c1a2b3c-0000-4000-8000-000000000211"
PHOTO = "cut_photo:4f2c6f0e-8a5b-4b0e-9a3e-2d6f1c0b7a11"
STRATA = ("cell", "source", "channel", "route", "identity_band")
THREE_LETTER = {"P": "BPO", "F": "MFO", "C": "CCO"}

#: The toy ontology: in biological process A above B and C, B above D, and Z, which no row
#: names; in molecular function E above F, and Y, which no row names.
PARENTS: dict[str, tuple[str, ...]] = {"B": ("A",), "C": ("A",), "D": ("B",), "F": ("E",)}
PARENTS["Z"] = ("A",)
ASPECT_OF = {"A": "P", "B": "P", "C": "P", "D": "P", "Z": "P", "E": "F", "F": "F", "Y": "F"}


def _ancestors(term: str) -> list[str]:
    """``term``'s ancestors, itself included."""
    found = {term}
    for parent in PARENTS.get(term, ()):
        found.update(_ancestors(parent))
    return sorted(found)


#: The window's ancestry, over every term of the ontology.
WINDOW_ANCESTRY = candidate_ancestry([(t, _ancestors(t)) for t in sorted(ASPECT_OF)])

TARGETS = [f"Q{i:02d}" for i in range(12)]
#: Each target's t0 category in each aspect.
CATEGORY = {
    **{(q, "P"): ("NK", "LK", "PK")[i % 3] for i, q in enumerate(TARGETS)},
    **{(q, "F"): "NK" for q in TARGETS},
    **{(q, "C"): "NK" for q in TARGETS},
}


def _rows() -> list[tuple[str, str, str, float, str, str]]:
    """The source's rows on the window: (accession, term, aspect, score, route, band)."""
    rows = []
    for i, q in enumerate(TARGETS):
        route, band = ("experimental", "60-90") if i % 4 else ("curated", ">90")
        rows.append((q, "D", "P", round(0.05 + 0.08 * i, 3), route, band))
        rows.append((q, "C", "P", round(0.9 - 0.07 * i, 3), "experimental", "60-90"))
        if i % 4 == 0:
            rows.append((q, "B", "P", 0.02, route, band))
        if i % 2 == 0:
            rows.append((q, "F", "F", round(0.3 + 0.05 * i, 3), "experimental", "60-90"))
    return rows


def _key(category: str, aspect: str, route: str, band: str) -> StratumKey:
    return StratumKey(category, aspect, LABEL, "truth", route, band)


#: The fit's maps of the source: no and limited knowledge in biological process by the
#: experimental route in the 60-90 band merged, the curated route above 90 apart, molecular
#: function apart; every other stratum (partial knowledge) through the source's own map.
MAPS = StrataMaps(
    plan=MergePlan(
        keys=(
            _key("NK", "BPO", "experimental", "60-90"),
            _key("LK", "BPO", "experimental", "60-90"),
            _key("NK", "BPO", "curated", ">90"),
            _key("NK", "MFO", "experimental", "60-90"),
        ),
        strata=((0, 1), (2,), (3,)),
        log=(),
    ),
    maps=(
        StepFunction(np.array([0.0, 0.3, 0.6]), np.array([0.05, 0.4, 0.8])),
        StepFunction(np.array([0.0, 0.5]), np.array([0.2, 0.7])),
        StepFunction(np.array([0.0]), np.array([0.33])),
    ),
    source_map=StepFunction(np.array([0.0, 0.45]), np.array([0.1, 0.6])),
)
SEEN = {"channel": ["truth"], "route": ["curated", "experimental"], "band": ["60-90", ">90"]}


def _document(label: str = LABEL) -> dict[str, Any]:
    """The fit's document, as its weights store it (what the apply reads of it)."""
    return {
        "kind": "regime_calibration",
        "recipe": {"strata": list(STRATA), "identity": "local"},
        "sources": {
            label: {
                "kind": "homology_vote",
                "channel": "truth",
                "maps": MAPS.document(),
                "stratum_values": SEEN,
            }
        },
        "fitting_windows": ["b11eb87a", "4e4c10af", "f770d954"],
    }


def _bundle(
    folder: Path,
    rows: list[tuple[str, str, str, float, str, str]] | None = None,
    source: tuple[str, str] = (NATIVE, LABEL),
    document: dict[str, Any] | None = None,
    code: str = CODE,
) -> Path:
    """Build a calibrated source's bundle from these files, as the image's build verb does."""
    listed_rows = _rows() if rows is None else rows
    files = folder / "inputs"
    files.mkdir(parents=True)
    body = json.dumps(document or _document(), sort_keys=True).encode()
    (files / regime_calibration.CALIBRATION_FILE).write_bytes(body)
    columns = list(zip(*listed_rows, strict=True))
    regime_calibration.write_calibration_inputs(
        files,
        regime_calibration.Source(*source, {"evaluation_set_id": "toy-window"}),
        regime_calibration.SourceRows(*columns[:3], np.asarray(columns[3]), *columns[4:]),
        [(q, a, c) for (q, a), c in CATEGORY.items()],
        [(t, _ancestors(t)) for t in sorted({r[1] for r in listed_rows})],
    )
    inputs = []
    for name in regime_calibration.FILES:
        blob = (files / name).read_bytes()
        inputs.append(BundleInput(name, hashlib.sha256(blob).hexdigest(), len(blob), (PHOTO,)))
    manifest = write_inputs_manifest(files, InputsManifest(code, 211, SNAPSHOT, tuple(inputs)))
    build_bundle(manifest, folder / "bundle", declaration(code))
    return folder / "bundle"


def _predict(bundle: Path, folder: Path, queries: list[str]) -> tuple[list[tuple], bytes]:
    folder.mkdir(parents=True, exist_ok=True)
    fasta = folder / "queries.fasta"
    fasta.write_text("".join(f">{a}\nMA\n" for a in queries))
    tsv = folder / "predictions.tsv"
    verbs.predict(bundle, fasta, tsv)
    lines = tsv.read_text().splitlines()[1:]
    return [
        (p, g, a, float(s)) for p, g, a, s in (line.split("\t") for line in lines)
    ], tsv.read_bytes()


def _native(queries: list[str]) -> list[tuple[str, str, str, float]]:
    """What ``apply_regime_calibration`` writes for these rows: keyed, mapped, restored under
    the window's ancestry and held to [0, 1], in the contract's spelling."""
    asked = [r for r in _rows() if r[0] in queries]
    keys = [
        declared(_key(CATEGORY[(p, a)], THREE_LETTER[a], route, band), STRATA)
        for p, _, a, _, route, band in asked
    ]
    calibrated, _ = apply_maps(MAPS, keys, np.array([r[3] for r in asked]))
    table = pa.table(
        {
            "protein_accession": pa.array([r[0] for r in asked], pa.string()),
            "go_id": pa.array([r[1] for r in asked], pa.string()),
            "score": pa.array(calibrated, pa.float64()),
        }
    )
    restored = restore(table, WINDOW_ANCESTRY)
    columns = (restored[k].to_pylist() for k in ("protein_accession", "go_id", "score"))
    return [
        (p, g, ASPECT_OF[g], float(f"{min(max(s, 0.0), 1.0):.9g}"))
        for p, g, s in zip(*columns, strict=True)
    ]


def test_the_five_sources_of_the_fitted_calibration_are_declared() -> None:
    sources = {code: d for code, d in DECLARED.items() if d.source_label is not None}
    words = ("truth", "curated", "phylogenetic", "orthology", "reviewed-field")
    assert sorted(sources) == sorted(f"{NATIVE}-{word}-container" for word in words)
    channels = ("truth", "curated", "phylogenetic", "orthology_electronic")
    labels = {f"homology_vote_{c}" for c in (*channels, "reviewed_field_electronic")}
    assert {d.source_label for d in sources.values()} == labels
    for declared_source in sources.values():
        assert declared_source.reproduces == NATIVE
        assert declared_source.applies_weights == regime_calibration.APPLIED_KIND
        assert [i.path for i in declared_source.inputs] == list(regime_calibration.FILES)
        assert (declared_source.family, declared_source.device) == ("embedding-reranker", "cpu")
        assert calibrated_declaration(NATIVE, str(declared_source.source_label)) is declared_source
    # A source is picked by its label, never by its native code alone.
    with pytest.raises(BundleRefused, match="declares no image-run method of source"):
        calibrated_declaration(NATIVE, "term-frequency")
    with pytest.raises(BundleRefused, match="declares no image-run method of source"):
        calibrated_declaration("regime-calibration-a6cde17a6be7", LABEL)
    with pytest.raises(BundleRefused, match="exported with the fit it applied"):
        image_declaration(NATIVE, None)


def test_predict_writes_the_native_applys_rows(tmp_path: Path) -> None:
    bundle = _bundle(tmp_path)
    rows, _ = _predict(bundle, tmp_path / "run", TARGETS)
    assert rows == _native(TARGETS)
    scores = {(p, g): s for p, g, _, s in rows}
    # The restoration raises each ancestor to its best descendant, and adds the roots.
    for q in TARGETS:
        assert scores[(q, "A")] == max(scores[(q, t)] for t in ("A", "B", "C", "D"))
        assert scores[(q, "B")] >= scores[(q, "D")]
    # Partial knowledge was never fitted: its rows take the source's own map.
    assert scores[("Q02", "C")] == 0.6 and scores[("Q02", "D")] == 0.1
    assert not {g for _, g in scores} & {"Z", "Y"}


def test_a_querys_rows_are_its_own_and_two_runs_are_the_same_bytes(tmp_path: Path) -> None:
    bundle = _bundle(tmp_path)
    rows, first = _predict(bundle, tmp_path / "all", TARGETS)
    _, again = _predict(bundle, tmp_path / "again", TARGETS)
    assert first == again
    for name, part in (("head", TARGETS[:5]), ("odd", TARGETS[1::2])):
        alone, _ = _predict(bundle, tmp_path / name, part)
        assert canonical_sha256(alone) == canonical_sha256(rows, set(part))
        assert alone == _native(part)
    none, _ = _predict(bundle, tmp_path / "unknown", ["QXX"])
    assert none == []


def test_the_inputs_are_written_the_same_whatever_the_rows_order(tmp_path: Path) -> None:
    first = _bundle(tmp_path / "first")
    second = _bundle(tmp_path / "second", rows=list(reversed(_rows())))
    for name in regime_calibration.FILES:
        assert (first / name).read_bytes() == (second / name).read_bytes(), name


def test_a_band_no_fitting_window_held_is_refused(tmp_path: Path) -> None:
    rows = [*_rows(), ("Q03", "E", "F", 0.5, "experimental", "<=30")]
    bundle = _bundle(tmp_path, rows=rows)
    with pytest.raises(BundleRefused, match="feature coverage parity") as refused:
        _predict(bundle, tmp_path / "run", ["Q03"])
    assert "<=30" in str(refused.value)
    # Another query's rows hold no such value, and are written.
    written, _ = _predict(bundle, tmp_path / "other", ["Q04"])
    assert written == _native(["Q04"])


def test_rows_that_give_a_term_two_aspects_are_refused(tmp_path: Path) -> None:
    # Q00's B is a biological process, as the ontology holds it; Q01's names it a function.
    bundle = _bundle(tmp_path, rows=[*_rows(), ("Q01", "B", "F", 0.4, "experimental", "60-90")])
    with pytest.raises(BundleRefused, match="give B two aspects, 'P' and 'F'"):
        _predict(bundle, tmp_path / "run", ["Q00", "Q01"])


def test_a_bundle_of_another_source_or_fit_is_refused(tmp_path: Path) -> None:
    curated = _bundle(tmp_path / "curated", source=(NATIVE, "homology_vote_curated"))
    with pytest.raises(BundleRefused, match="applies source 'homology_vote_curated'"):
        _predict(curated, tmp_path / "run-curated", TARGETS)
    other = _bundle(tmp_path / "other", source=("regime-calibration-a6cde17a6be7", LABEL))
    with pytest.raises(BundleRefused, match="a bundle applies the source of the fit"):
        _predict(other, tmp_path / "run-other", TARGETS)
    code = f"{NATIVE}-curated-container"
    missing = _bundle(tmp_path / "missing", source=(NATIVE, "homology_vote_curated"), code=code)
    with pytest.raises(BundleRefused, match="has no source 'homology_vote_curated'"):
        _predict(missing, tmp_path / "run-missing", TARGETS)


def test_describe_names_the_files_and_the_resources(tmp_path: Path) -> None:
    document = verbs.describe_document(CODE, _bundle(tmp_path))
    assert document["method"] == {
        "code": CODE,
        "family": "embedding-reranker",
        "runtime": "container",
        "explains": False,
    }
    assert [i["path"] for i in document["inputs"]] == list(regime_calibration.FILES)
    assert document["resources"] == {"device": "cpu", "memory_gb": 8}
    stored = json.loads((tmp_path / "bundle" / regime_calibration.SOURCE_FILE).read_text())
    assert stored == {
        "label": LABEL,
        "native_code": NATIVE,
        "record": {"evaluation_set_id": "toy-window"},
    }
