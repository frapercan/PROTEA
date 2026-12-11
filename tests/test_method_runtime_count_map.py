"""Rung 12a through the image: the bundle's reading of a count map equals the native reading.

A small cut is fitted and read the way ``run_count_map`` does (``aspect_problem``, then
``fit_and_read``) and written the way it writes its map (``map_bytes``); the bundle's
other files are written by the export's writer from the same states, units and denials.
The image's predict path must then give every target the native rows, whatever the
exclusion and the depth: a donor among the targets loses its own state, a twin of a donor
loses the donor's under the exclusion by sequence, a denied term is out, and a target
without a sequence is read from the prior alone. A query whose sequence the bundle does
not hold receives no row, and each query's rows are its own.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from pathlib import Path

import numpy as np
import pytest

from protea.core import term_frequency
from protea.core.contracts.short_name import SHORT_NAME_MAX
from protea.core.count_map import reading as count_map_reading
from protea.core.count_map.inputs import Who, aspect_problem, columns_of
from protea.core.count_map.run import fit_and_read, map_bytes
from protea.core.file_stage import file_sha256
from protea.core.method_runtime import count_map
from protea.core.method_runtime.bundle import (
    BundleInput,
    InputsManifest,
    build_bundle,
    compartment,
    write_inputs_manifest,
)
from protea.core.method_runtime.contract import BundleRefused, score_text
from protea.core.method_runtime.methods import DECLARED
from protea.core.method_runtime.verbs import predict as predict_verb

#: The declared image-run count map over themes, and the native code it reproduces.
THEMES_CODE = "count-map-themes-lexico-93k-own-graph-container"
NATIVE_CODE = DECLARED[THEMES_CODE].reproduces
#: Every image-run count map the runtime declares, with the native code it reproduces: the
#: themes and the permissive families under each lexicon the store keeps, each read by
#: accession at the grid floor on windows of the own-graph frame.
COUNT_MAP_CODES = {
    f"count-map-{units}-{lexicon}-own-graph-container": (
        f"count-map-{units}-{lexicon}-own-graph-accession-grid"
    )
    for lexicon in ("lexico-93k", "lexico-final")
    for units in ("themes", "families-permissive")
}

#: The pivot's terms and their aspects, the two roots among them (never columns).
ASPECT = {
    "GO:0008150": "P",
    "GO:0003674": "F",
    "GO:0000001": "P",
    "GO:0000002": "P",
    "GO:0000005": "P",
    "GO:0000003": "F",
    "GO:0000004": "F",
}
#: Every protein's closed state at t0, by aspect; T2 is a target and a donor.
POSITIVES = {
    "D1": {"P": {"GO:0000001", "GO:0000002", "GO:0008150"}, "F": {"GO:0000003", "GO:0003674"}},
    "D2": {"P": {"GO:0000001", "GO:0008150"}},
    "D3": {"P": {"GO:0000002", "GO:0008150"}, "F": {"GO:0000003", "GO:0000004", "GO:0003674"}},
    "D4": {"F": {"GO:0000004", "GO:0003674"}, "P": {"GO:0000005", "GO:0008150"}},
    "T2": {"P": {"GO:0000002", "GO:0008150"}},
}
#: T1 is denied GO:0000002 at t0.
NEGATIVES = {"T1": {"GO:0000002"}}
#: The residues of each protein: T1 is D4's twin, T3 has none at the cut.
RESIDUES = {
    "D1": "MAAAA",
    "D2": "MCCCC",
    "D3": "MDDDD",
    "D4": "MEEEE",
    "T1": "MEEEE",
    "T2": "MFFFF",
    "T3": "",
}
#: The lexicon's themes of each sequence.
THEMES = {"MAAAA": [0, 1], "MCCCC": [1], "MDDDD": [0, 2], "MEEEE": [2], "MFFFF": [1, 2]}
DONORS = ["D1", "D2", "D3", "D4", "T2"]
TARGETS = ["T1", "T2", "T3"]

Row = tuple[str, str, str, float]


def _md5(residues: str) -> str:
    return hashlib.md5(residues.encode()).hexdigest()


def _md5_of() -> dict[str, str]:
    return {a: _md5(r) for a, r in RESIDUES.items() if r}


def _units() -> dict[str, list[int]]:
    return {_md5(r): themes for r, themes in THEMES.items()}


def _native(exclusion: str, top: int | None) -> tuple[list[Row], bytes]:
    """The native reading of the targets and the map's bytes, as run_count_map computes them."""
    md5_of = _md5_of()
    units = ({m: np.asarray(u) for m, u in _units().items()}, 3)
    rows: list[Row] = []
    results = []
    for aspect, columns in columns_of(ASPECT).items():
        problem = aspect_problem(
            columns, POSITIVES, NEGATIVES, md5_of, units, Who(DONORS, TARGETS, exclusion)
        )
        if not columns.terms or not problem.donors:
            continue
        result = fit_and_read(columns, problem, top)
        results.append(result)
        found = result.rows
        for i in range(len(found)):
            target = TARGETS[int(found.target[i])]
            go_id = columns.terms[int(found.term[i])]
            rows.append((target, go_id, aspect, float(found.score[i])))
    return rows, map_bytes(results)


def _donor_rows() -> list[tuple[str, str, str, str]]:
    columns = {a: set(c.terms) for a, c in columns_of(ASPECT).items()}
    md5_of = _md5_of()
    return [
        (md5_of[d], d, go_id, aspect)
        for d in DONORS
        for aspect, terms in POSITIVES[d].items()
        for go_id in terms
        if go_id in columns[aspect]
    ]


def _denial_rows() -> list[tuple[str, str, str]]:
    return [(a, g, ASPECT[g]) for a, terms in NEGATIVES.items() for g in terms]


def _bundle_folder(folder: Path, exclusion: str, top: int | None, native: str = NATIVE_CODE):
    """The bundle's files for the cut, as the export writes them; the native rows."""
    rows, blob = _native(exclusion, top)
    folder.mkdir(parents=True, exist_ok=True)
    (folder / count_map.MAP_FILE).write_bytes(blob)
    reading = count_map.Reading(native, "themes", None, exclusion, top)
    count_map.write_count_map_inputs(folder, reading, _units(), _donor_rows(), _denial_rows())
    return rows


def _lines(rows: Iterable[Row]) -> list[str]:
    return sorted(f"{p}\t{g}\t{a}\t{score_text(s)}" for p, g, a, s in rows)


def _queries(accessions: Iterable[str]) -> dict[str, str]:
    return {a: RESIDUES[a] for a in accessions}


def test_the_floor_is_the_term_frequency_floor() -> None:
    assert count_map_reading.GRID_FLOOR == term_frequency.GRID_FLOOR


@pytest.mark.parametrize("exclusion", ["accession", "sequence"])
@pytest.mark.parametrize("top", [None, 2])
def test_the_image_reads_every_target_as_the_native_run(
    tmp_path: Path, exclusion: str, top: int | None
) -> None:
    native = _bundle_folder(tmp_path / "bundle", exclusion, top)
    image = count_map.predict(tmp_path / "bundle", _queries(TARGETS), native_code=NATIVE_CODE)
    assert native and _lines(image) == _lines(native)


def test_what_the_exclusion_and_the_denials_take_out(tmp_path: Path) -> None:
    """T2 is a donor and T1 shares D4's sequence: the two exclusions differ on them."""
    by_accession = _bundle_folder(tmp_path / "a", "accession", None)
    by_sequence = _bundle_folder(tmp_path / "s", "sequence", None)
    t1_accession = {(g, s) for p, g, _, s in by_accession if p == "T1"}
    t1_sequence = {(g, s) for p, g, _, s in by_sequence if p == "T1"}
    assert t1_accession != t1_sequence  # D4 stays a donor for T1 only by accession
    assert all(g != "GO:0000002" for p, g, _, _ in by_accession if p == "T1")  # denied


def test_a_target_without_a_sequence_is_read_from_the_prior(tmp_path: Path) -> None:
    native = _bundle_folder(tmp_path / "bundle", "accession", None)
    image = list(count_map.predict(tmp_path / "bundle", {"T3": ""}, native_code=NATIVE_CODE))
    assert image and _lines(image) == _lines(r for r in native if r[0] == "T3")


def test_a_sequence_the_bundle_does_not_hold_receives_no_row(tmp_path: Path) -> None:
    _bundle_folder(tmp_path / "bundle", "accession", None)
    queries = {"X1": "MKKKKKKK", "T2": RESIDUES["T2"]}
    image = list(count_map.predict(tmp_path / "bundle", queries, native_code=NATIVE_CODE))
    assert image and {r[0] for r in image} == {"T2"}


def test_a_query_reads_alike_alone_and_among_others(tmp_path: Path) -> None:
    native = _bundle_folder(tmp_path / "bundle", "sequence", 2)
    for target in TARGETS:
        alone = count_map.predict(tmp_path / "bundle", _queries([target]), native_code=NATIVE_CODE)
        assert _lines(alone) == _lines(r for r in native if r[0] == target)


def test_a_bundle_of_another_native_method_is_refused(tmp_path: Path) -> None:
    _bundle_folder(tmp_path / "bundle", "accession", None, native="count-map-themes-other")
    with pytest.raises(BundleRefused, match="reproduces"):
        list(count_map.predict(tmp_path / "bundle", _queries(TARGETS), native_code=NATIVE_CODE))


def test_a_reading_the_map_cannot_take_is_refused() -> None:
    with pytest.raises(BundleRefused):
        count_map.Reading(NATIVE_CODE, "families", None, "accession", None)
    with pytest.raises(BundleRefused):
        count_map.Reading(NATIVE_CODE, "themes", None, "twins", None)
    with pytest.raises(BundleRefused):
        count_map.Reading(NATIVE_CODE, "themes", None, "accession", 0)


def test_the_declared_method_runs_through_the_predict_verb(tmp_path: Path) -> None:
    """A bundle built by the image's build from the export's files, run by its predict verb."""
    native = _bundle_folder(tmp_path / "inputs", "accession", None)
    inputs = tuple(
        BundleInput(
            name,
            file_sha256(tmp_path / "inputs" / name),
            (tmp_path / "inputs" / name).stat().st_size,
        )
        for name in count_map.FILES
    )
    manifest = write_inputs_manifest(
        tmp_path / "inputs", InputsManifest(THEMES_CODE, 211, "snapshot", inputs)
    )
    build_bundle(manifest, tmp_path / "bundle", DECLARED[THEMES_CODE])
    fasta = tmp_path / "queries.fasta"
    fasta.write_text("".join(f">{a}\n{RESIDUES[a]}\n" for a in sorted(TARGETS)))
    record = predict_verb(tmp_path / "bundle", fasta, tmp_path / "out" / "predictions.tsv")
    body = (tmp_path / "out" / "predictions.tsv").read_text().splitlines()[1:]
    assert sorted(body) == _lines(native)
    assert record["queries"] == {"read": 3, "with_rows": 3}
    again = predict_verb(tmp_path / "bundle", fasta, tmp_path / "again" / "predictions.tsv")
    assert again["predictions"] == record["predictions"]


def test_every_count_map_code_fits_a_compartment_and_its_short_name() -> None:
    """Both lexicons' maps are declared, each reproducing its own lexicon's native code."""
    declared = {code: d.reproduces for code, d in DECLARED.items() if code.startswith("count-map-")}
    assert declared == COUNT_MAP_CODES
    digest = "0" * 64
    for code in declared:
        family = DECLARED[code].family
        assert compartment(family, code, digest) == f"methods/{family}/{code}/bundle/{digest}"
        assert len(f"{code}-211") <= SHORT_NAME_MAX
