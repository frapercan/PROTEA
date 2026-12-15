"""The world model's cluster stage (``python -m protea.core.world_model.build``) on a small cut.

With small configurations and bounds of a few steps, on the processor:

- part ``all`` writes the six models, ``world-model.json`` (status complete, the inner curves
  and choices, the pooled choice, the calibration, the twins) and the parity scores, and the
  parity targets' rows rescored from the bundle over every target match them within 1e-5;
- the inner fits split over parts, then ``outer``, give the same models, byte for byte;
- ``SAMPLE`` records a measurement with a projection;
- a folder that is not its manifest's (exit 3), an unknown part or an ``outer`` before the
  inner fits (exit 2) are refused, and a fit whose time ran out stops with exit 4;
- an export of the form ``presence`` is fitted in either arm of its past, each arm named in
  the calibration's key, the fits' identity and the document, and an OUT holding one arm is
  refused for the other; the form ``dates`` records no arm and no removals.
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
from functools import partial
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import pytest

from protea.core.world_model import apply, build, definitions, files
from protea.core.world_model.cut_inputs import SideVectors, read_cut, side_inputs, side_of
from protea.core.world_model.examples.batches import ExampleConfig
from tests.helpers.world_model_export import TARGETS, SmallExport, write_small_export

BOUNDS = {"terms": 2, "sets": 2, "masked": 3, "masked_continued": 3}


@pytest.fixture()
def small(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SmallExport:
    monkeypatch.setattr(
        build,
        "FusionConfig",
        partial(
            definitions.FusionConfig, d_z=16, d_head_hidden=32, d=16, n_blocks=1, n_heads=2, d_ff=32
        ),
    )
    monkeypatch.setattr(
        build,
        "WorldConfig",
        partial(
            definitions.WorldConfig,
            d=16,
            k=2,
            heads=2,
            set_layers=1,
            term_edges=64,
            readback_cap=64,
        ),
    )
    monkeypatch.setattr(
        build,
        "ExampleConfig",
        partial(ExampleConfig, batch=8, validation_examples=16, relabel_probe=64),
    )
    monkeypatch.setattr(build, "bounds_of", lambda members, donors: (dict(BOUNDS), 1.0))
    return write_small_export(tmp_path / "inputs")


def _args(small: SmallExport, out: Path, **changes: object) -> argparse.Namespace:
    values = {
        "export_dir": small.folder,
        "bank_dir": small.bank,
        "term_codes_dir": small.term_codes,
        "out": out,
        "revision": "0123456",
        "seed": 0,
        "mode": "train",
        "part": "all",
        "device": "cpu",
        "time_left": None,
        "masks": 256,
        "sample_steps": 2,
        "past": "as_exported",
    }
    return argparse.Namespace(**(values | changes))


def _digests(folder: Path) -> dict[str, str]:
    document = json.loads((folder / apply.BUNDLE_DOCUMENT).read_text())
    return {name: entry["sha256"] for name, entry in document["models"].items()}


def test_the_whole_stage_writes_the_bundle_and_the_parity_scores(
    small: SmallExport, tmp_path: Path
) -> None:
    out = tmp_path / "out"
    result = build.run(_args(small, out))
    document = json.loads((out / apply.BUNDLE_DOCUMENT).read_text())
    assert document["status"] == "complete" and result["record"].endswith("world-model.json")
    assert sorted(document["models"]) == ["fold-0", "fold-1", "fold-2", "fold-3", "fold-4", "full"]
    assert set(document["inner_criteria"]) == {"0", "1", "2", "3", "4"}
    assert set(document["pooled_choice"]) == set(BOUNDS)
    assert document["calibration"]["shares"] and document["twins"]["targets_with_a_twin"] >= 1
    parity = pq.read_table(out / build.PARITY_SCORES)
    assert set(parity.column("accession").to_pylist()) <= set(TARGETS)
    # The document is complete only beside the parity file it records.
    record = document[build.PARITY_RECORD]
    assert record["file"] == build.PARITY_SCORES and record["rows"] == parity.num_rows
    sha = hashlib.sha256((out / build.PARITY_SCORES).read_bytes()).hexdigest()
    assert record["sha256"] == sha
    # Members among the targets score by their fold models (the cross-fitting rule).
    assert record["models"] == sorted(set(parity.column("model").to_pylist()))
    assert "full" in record["models"] and set(record["models"]) <= set(document["models"])
    by_category = document["twins"]["targets_with_a_twin_by_category"]
    assert set(by_category) == set(files.ASPECT_CODES)
    counted = sum(sum(kinds.values()) for kinds in by_category.values())
    assert counted >= document["twins"]["targets_with_a_twin"]
    # The apply's way: every target scored at once, the parity targets' rows kept.
    cut = read_cut(small.folder, small.term_codes)
    bundle = apply.read_bundle(out, cut.frame, cut.go_ids)
    targets, donors = (
        side_of(cut, cut.tables[files.TARGETS]),
        side_of(cut, cut.tables[files.DONORS]),
    )
    vectors = SideVectors(
        np.stack([small.vectors[m] for m in targets.md5s]),
        np.stack([small.vectors[m] for m in donors.md5s]),
    )
    inputs = side_inputs(cut, targets, donors, vectors, {"fit": np.arange(0)})
    builder = apply.application_builder(inputs, bundle.example_configuration(), 211)
    every = apply.rows_table(apply.floor_rows(bundle, builder, targets.accessions))
    chosen = set(cut.manifest["parity_targets"]["accessions"])
    native = {
        (a, g): s
        for a, g, s in zip(
            every.column("accession").to_pylist(),
            every.column("go_id").to_pylist(),
            every.column("score").to_pylist(),
            strict=True,
        )
        if a in chosen
    }
    cluster = dict(
        zip(
            zip(
                parity.column("accession").to_pylist(),
                parity.column("go_id").to_pylist(),
                strict=True,
            ),
            parity.column("score").to_pylist(),
            strict=True,
        )
    )
    assert native.keys() == cluster.keys() and native
    assert max(abs(native[k] - cluster[k]) for k in native) <= 1e-5
    models = {
        a: m
        for a, m in zip(
            every.column("accession").to_pylist(), every.column("model").to_pylist(), strict=True
        )
    }
    assert models.get("A000", "fold-0") == "fold-0" and models.get("T001", "full") == "full"


def test_split_parts_give_the_models_of_the_whole(small: SmallExport, tmp_path: Path) -> None:
    whole, split = tmp_path / "whole", tmp_path / "split"
    build.run(_args(small, whole))
    with pytest.raises(build.InputsRefused, match="inner fit of fold 0 is not done"):
        build.run(_args(small, split, part="outer"))
    first = build.run(_args(small, split, part="inner:0-1"))
    assert first["record"].endswith("inner/inner-0-1.json")
    build.run(_args(small, split, part="inner:2-4"))
    build.run(_args(small, split, part="outer"))
    assert _digests(split) == _digests(whole)


def test_the_sample_records_a_projection(small: SmallExport, tmp_path: Path) -> None:
    result = build.run(_args(small, tmp_path / "pilot", mode="sample"))
    record = json.loads((tmp_path / "pilot" / build.SAMPLE_RECORD).read_text())
    assert record["status"] == "measurement" and record["projected_seconds"] > 0
    assert record["sample_targets"] == min(build.SAMPLE_TARGETS, len(TARGETS))
    assert (
        result["record_sha256"]
        == hashlib.sha256((tmp_path / "pilot" / build.SAMPLE_RECORD).read_bytes()).hexdigest()
    )


def _main(small: SmallExport, out: Path, *extra: str) -> int:
    argv = [
        "--export-dir", str(small.folder), "--bank-dir", str(small.bank),
        "--term-codes-dir", str(small.term_codes), "--out", str(out), "--revision", "0123456",
        "--seed", "0", "--mode", "train", "--device", "cpu", "--masks", "256", *extra,
    ]  # fmt: skip
    return build.main(argv)


def test_the_refusals_and_the_stop_for_time(
    small: SmallExport, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert _main(small, tmp_path / "a", "--part", "inner:7") == build.EXIT_REFUSED
    tampered = small.folder / files.TERMS
    original = tampered.read_bytes()
    tampered.write_bytes(original + b"\0")
    assert _main(small, tmp_path / "b") == build.EXIT_MANIFEST
    tampered.write_bytes(original)
    monkeypatch.setattr(build, "STEPS_PER_CALL", 1)
    assert _main(small, tmp_path / "c", "--time-left", "0:01") == build.EXIT_STOPPED
    assert _main(small, tmp_path / "c", "--part", "inner:0") == 0


def test_parts_and_slurm_times() -> None:
    assert build.parse_part("all", 5) == ((0, 1, 2, 3, 4), True)
    assert build.parse_part("inner:1-3", 5) == ((1, 2, 3), False)
    assert build.parse_part("outer", 5) == ((), True)
    assert build._time_left("1-02:03:04") == 93784
    assert build._time_left("05:00") == 300 and build._time_left("UNLIMITED") is None


def test_the_search_leaves_the_query_out_and_flags_twins(tmp_path: Path) -> None:
    small = write_small_export(tmp_path / "inputs")
    table = pq.read_table(small.folder / files.NEIGHBOURS).to_pylist()
    assert all(r["accession"] != r["donor_accession"] for r in table)
    twins = [r for r in table if r["twin"]]
    assert twins and {(r["accession"], r["donor_accession"]) for r in twins} <= {
        ("T000", "A005"),
        ("A005", "T000"),
    }
    assert all(r["cosine_distance"] < 1e-3 for r in twins)


def test_the_two_arms_of_a_presence_past_are_fitted_apart(
    small: SmallExport, tmp_path: Path
) -> None:
    # The small export rewritten in the form presence, its past holding one pair the cut's
    # state lost: the arm held_at_cut calibrates without it, the removal counted only in the
    # past as exported, and each arm is recorded in every identity the stage writes.
    from tests.test_world_model_presence_form_files import _presence_copy

    folder, _lost = _presence_copy(small, tmp_path)
    presence = dataclasses.replace(small, folder=folder)
    found = {}
    for past in ("as_exported", "held_at_cut"):
        out = tmp_path / past
        build.run(_args(presence, out, mode="sample", past=past))
        record = json.loads((out / build.SAMPLE_RECORD).read_text())
        assert record["inputs"]["form"] == "presence" and record["inputs"]["past"] == past
        kept = json.loads((out / build.CALIBRATION_RECORD).read_text())
        assert kept["key"]["past"] == past and kept["key"]["form"] == "presence"
        found[past] = record["calibration"]
    assert found["as_exported"]["removals"] == {"pairs": 1, "proteins": 1}
    assert found["held_at_cut"]["removals"] == {"pairs": 0, "proteins": 0}
    assert found["as_exported"]["rule"].endswith("(as_exported)")
    assert found["held_at_cut"]["rule"].endswith("(held_at_cut)")
    # An OUT that holds one arm's fits is refused for the other, never resumed.
    with pytest.raises(build.InputsRefused, match="OUT of its own"):
        build.run(_args(presence, tmp_path / "as_exported", mode="sample", past="held_at_cut"))


def test_the_dates_form_records_no_past_arm(small: SmallExport, tmp_path: Path) -> None:
    out = tmp_path / "dates"
    build.run(_args(small, out, mode="sample"))
    record = json.loads((out / build.SAMPLE_RECORD).read_text())
    assert "form" not in record["inputs"] and "past" not in record["inputs"]
    assert "removals" not in record["calibration"]
    assert record["calibration"]["rule"] == "calibrate_v1 over the rebuilt past's pseudo-gains"
