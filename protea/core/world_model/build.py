"""The cluster stage of the annotation world model: one cut's nested fit, its bundle, its parity scores.

``deploy/cluster/world_model.sh`` runs ``python -m protea.core.world_model.build`` on a card
(block design 3.4). It reads the cut's export folder (``export_world_model_training_set``,
every file checked against its manifest), the embedding bank the export names and the cut's
term codes, and fits as rung 12c's design says:

- **The calibration** of the masks from the cut's rebuilt past
  (:mod:`protea.core.world_model.mask_calibration`), once per cut, the same for every fit.
- **The bounds**: the laboratory's budgets (300, 600, 1,500 and 1,500 steps) scaled by the
  members' share of the cut's donors (the toy's sample of the level-1 set), each stage a
  one-cycle schedule over its bound; validated every :func:`validation_cadence` steps.
- **The inner fits** (part ``inner``): for each outer fold f, a fit on the folds other than
  f and g(f) = f + 1 (mod the count), validated on g(f); each stage's step is its argmin.
- **The outer fits** (part ``outer``): fold model f stops each stage at its inner fit's
  choice, trained on every fold but f; the full model at the argmin of the inner curves
  summed over the folds, trained on every member. Each stage continues from its own choice.
- **The bundle**: the six models and ``world-model.json`` (:func:`protea.core.world_model.
  apply.write_bundle`), which records the inputs' digests, the folds, the bounds, every
  inner curve and choice (``inner_criteria``), the pooled choice, the calibration, the twins,
  the seed, the device and the revision.
- **The parity scores**: the export's declared parity targets scored by the bundle as the
  apply scores them, every row at or above the grid's first threshold, in
  ``parity-scores.parquet`` (accession, GO id, aspect, score, model).

``SAMPLE`` is the pilot: one inner fit at :data:`SAMPLE_STEPS` steps per stage and the rows of
:data:`SAMPLE_TARGETS` targets, timed, with ``projected_seconds`` for the whole stage in
``sample.json`` (status ``measurement``). Batches are pure functions of the seed and the step,
and a fit resumes from its checkpoint: a job stopped for time (exit 4) is submitted again as
it was. Exits: 0 done, 2 refused, 3 the export's manifest refused, 4 stopped for time.
"""

from __future__ import annotations

import argparse
import dataclasses
import os
import resource
import sys
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import torch

from protea.core.calibration.nested import FoldLayout
from protea.core.file_stage import environment, file_sha256, read_record, write_record
from protea.core.heads.definitions import FULL_MODEL, fold_model
from protea.core.heads.files import HeadInputsRefused
from protea.core.heads.train import bank_vectors
from protea.core.row_alignment import lookup_by
from protea.core.world_model import apply, files, stages
from protea.core.world_model.cut_inputs import (
    PAST_ARMS,
    CutFiles,
    InputsRefused,
    ManifestRefused,
    Side,
    SideVectors,
    closed_pairs,
    earlier_pairs,
    read_cut,
    side_inputs,
    side_of,
    with_gain_pool,
)
from protea.core.world_model.definitions import FRONTS, FusionConfig, WorldConfig
from protea.core.world_model.examples.batches import ExampleBuilder, ExampleConfig, seed_for
from protea.core.world_model.mask_calibration import SIMULATED_MASKS, calibrate, named_past
from protea.core.world_model.train import FitConfig, FitPlan, NullSink, fit

PARITY_SCORES = "parity-scores.parquet"
#: The document's record of :data:`PARITY_SCORES`.
PARITY_RECORD = "parity_scores"
SAMPLE_RECORD = "sample.json"
CALIBRATION_RECORD = "calibration.json"
#: The pilot: steps per stage of its one inner fit, and the targets whose rows it times.
SAMPLE_STEPS = 200
SAMPLE_TARGETS = 10
#: Steps per call of a fit: the grain at which a job checks its time and can stop.
STEPS_PER_CALL = 100
#: The salt of each fit's initial weights.
WEIGHTS_SALT = 0x5EED
EXIT_REFUSED, EXIT_MANIFEST, EXIT_STOPPED = 2, 3, 4


class StoppedForTime(RuntimeError):
    """The job's time ran out between two calls of a fit; its checkpoints are kept."""


def by_accession(
    accessions: Sequence[str], values: Sequence[Any], *, context: str
) -> dict[str, Any]:
    """accession -> value, one per accession: a repeated accession raises (``lookup_by``)
    rather than keeping its last value, as ``dict(zip(...))`` would."""
    pairs = lookup_by(
        zip(accessions, values, strict=True), key=lambda pair: pair[0], context=context
    )
    return {accession: value for accession, value in pairs.values()}


def parse_part(part: str, count: int) -> tuple[tuple[int, ...], bool]:
    """(the inner fits a part runs, whether it runs the outer fits)."""
    every = tuple(range(count))
    if part == "all":
        return every, True
    if part == "outer":
        return (), True
    if part == "inner":
        return every, False
    if part.startswith("inner:"):
        low, _, high = part[len("inner:") :].partition("-")
        if low.isdigit() and (not high or high.isdigit()):
            folds = tuple(range(int(low), int(high or low) + 1))
            if folds and all(f in every for f in folds):
                return folds, False
    raise InputsRefused(f"PART is all, inner, inner:<f>, inner:<a>-<b> or outer, not {part!r}")


def part_label(part: str) -> str:
    return part.replace(":", "-")


def bounds_of(members: int, donors: int) -> tuple[dict[str, int], float]:
    """The laboratory's budgets scaled by the members' share of the donors, and the share.

    The laboratory's budgets were set for a fit on every experimental member of the cut, which
    the donors are; a fit on a sample of them makes the same passes over its members in that
    share of the steps (block design 3.4: the toy's 20,000 of 142,514 at 211)."""
    share = min(1.0, members / max(1, donors))
    budgets = {k: max(1, round(v * share)) for k, v in stages.LABORATORY_BUDGETS.items()}
    return budgets, share


def validation_cadence(bounds: Mapping[str, int]) -> int:
    """Validate six times over the shortest stage (every 50 steps at the laboratory's 300)."""
    return max(1, round(min(bounds.values()) / 6))


@dataclass
class Job:
    """One stage run: its inputs read and checked, its configurations and its folder."""

    args: argparse.Namespace
    cut: CutFiles
    members: Side
    targets: Side
    donors: Side
    vectors: dict[str, np.ndarray]
    fusion: FusionConfig
    world: WorldConfig
    examples: ExampleConfig
    folds: np.ndarray
    layout: FoldLayout
    device: torch.device
    deadline: float | None

    @property
    def cut_release(self) -> int:
        return int(self.cut.manifest["photo"]["cut_release"])

    @property
    def past_arm(self) -> dict[str, str]:
        """The form and the arm of the past a fit of the form ``presence`` is calibrated on,
        part of every identity the job writes (its calibration's key, its fits' checkpoints,
        its document); empty for the form ``dates``, whose identities are as they were."""
        if self.cut.form != files.PRESENCE_FORM:
            return {}
        return {"form": self.cut.form, "past": str(self.args.past)}

    def side_vectors(self, side: Side) -> SideVectors:
        return SideVectors(
            np.stack([self.vectors[m] for m in side.md5s]),
            np.stack([self.vectors[m] for m in self.donors.md5s]),
        )

    def inputs(self, partitions: Mapping[str, np.ndarray], gain_pool: np.ndarray) -> Any:
        found = side_inputs(
            self.cut,
            self.members,
            self.donors,
            self.side_vectors(self.members),
            partitions,
            self.device,
        )
        return with_gain_pool(found, gain_pool)


def _time_left(text: str | None) -> float | None:
    """Slurm's ``%L`` (``[days-]hours:minutes:seconds``) in seconds; None when unknown."""
    if not text or text.strip() in {"", "UNLIMITED", "NOT_SET", "INVALID"}:
        return None
    days, _, clock = text.strip().rpartition("-")
    parts = [int(x) for x in clock.split(":")]
    while len(parts) < 3:
        parts.insert(0, 0)
    return (int(days or 0) * 24 + parts[0]) * 3600 + parts[1] * 60 + parts[2]


def load(args: argparse.Namespace) -> Job:
    """The export, the bank's vectors and the term codes, checked, and the configurations."""
    cut = read_cut(args.export_dir, args.term_codes_dir)
    members = side_of(cut, cut.tables[files.MEMBERS])
    targets = side_of(cut, cut.tables[files.TARGETS])
    donors = side_of(cut, cut.tables[files.DONORS])
    md5s = sorted({*members.md5s, *targets.md5s, *donors.md5s})
    try:
        found = bank_vectors(args.bank_dir, cut.manifest, md5s)
    except HeadInputsRefused as refused:
        raise InputsRefused(str(refused)) from refused
    vectors = {md5: row for md5, row in zip(md5s, found, strict=True)}
    depth = int(cut.manifest["neighbours"]["depth"])
    fusion = FusionConfig(
        fronts=FRONTS,
        d_in=int(found.shape[1]),
        d_e=int(cut.frame.codes.shape[1]),
        neighbours_per_aspect=depth,
    )
    examples = ExampleConfig(fronts=FRONTS, neighbour_depth=depth, seed=int(args.seed))
    fold_of = by_accession(
        cut.tables[files.MEMBERS].column("accession").to_pylist(),
        cut.tables[files.MEMBERS].column("fold").to_pylist(),
        context="the export's member folds",
    )
    folds = np.asarray([int(fold_of[a]) for a in members.accessions], dtype=np.int64)
    device = torch.device(args.device)
    left = _time_left(args.time_left)
    deadline = None if left is None else time.monotonic() + left - max(300.0, 0.05 * left)
    return Job(
        args,
        cut,
        members,
        targets,
        donors,
        vectors,
        fusion,
        WorldConfig(),
        examples,
        folds,
        FoldLayout(int(cut.manifest["folds"]["count"])),
        device,
        deadline,
    )


def calibrated(job: Job) -> tuple[ExampleConfig, np.ndarray, dict[str, Any]]:
    """The cut's calibration, computed once and kept in OUT for the job's other parts."""
    path = job.args.out / CALIBRATION_RECORD
    key = {
        "export": job.cut.folder.name,
        "seed": int(job.args.seed),
        "masks": job.args.masks,
        **job.past_arm,
    }
    if path.is_file():
        kept = read_record(path)
        if kept.get("key") == key:
            config = apply.configuration(type(job.examples), kept["examples"])
            return config, np.asarray(kept["gain_pool"], dtype=np.int64), kept["record"]
        held = {k: kept.get("key", {}).get(k) for k in ("form", "past")}
        if held != {k: key.get(k) for k in ("form", "past")}:
            raise InputsRefused(
                f"{job.args.out} holds the fits of the past {held}, not {job.past_arm}: each "
                "arm of the past is fitted in an OUT of its own, never resumed from another"
            )
    every = {"fit": np.arange(len(job.members.accessions))}
    inputs = job.inputs(every, np.zeros(0, dtype=np.int64))
    pairs = (closed_pairs(job.members), earlier_pairs(job.cut, job.members, job.args.past))
    config, pool, record = calibrate(
        inputs, job.examples, job.cut.graph, pairs, job.cut_release, job.args.masks
    )
    if job.past_arm:
        record = named_past(record, job.past_arm["past"], pairs, job.cut.graph)
    write_record(
        path,
        {
            "key": key,
            "examples": dataclasses.asdict(config),
            "gain_pool": [int(x) for x in pool],
            "record": record,
        },
    )
    return config, pool, record


def _rows(job: Job, folds: Sequence[int]) -> np.ndarray:
    return np.flatnonzero(np.isin(job.folds, np.asarray(folds, dtype=np.int64)))


def run_fit(
    job: Job,
    name: str,
    plan_stages: Sequence[stages.Stage],
    partitions: Mapping[str, np.ndarray],
    calibration: tuple[ExampleConfig, np.ndarray],
    validated: bool,
) -> tuple[Any, dict[str, Any]]:
    """One fit, in calls of :data:`STEPS_PER_CALL` steps, resumed from its checkpoint."""
    config, pool = calibration
    inputs = job.inputs(partitions, pool)
    builder = ExampleBuilder(inputs, config, job.cut_release, "fit")
    validation = builder.validation("validation") if validated else None
    torch.manual_seed(seed_for(int(job.args.seed), job.cut_release, WEIGHTS_SALT, *name.encode()))
    model = apply.build_model(job.fusion, job.world, job.cut.frame)
    identity = {
        "export": job.cut.folder.name,
        "fit": name,
        "seed": int(job.args.seed),
        **job.past_arm,
    }
    plan = FitPlan(plan_stages, builder, validation, job.cut_release, identity)
    cadence = validation_cadence({s.name: s.steps for s in plan_stages})
    settings = FitConfig(
        batch=config.batch,
        validate_every=cadence,
        log_every=cadence,
        checkpoint_every=STEPS_PER_CALL,
        bf16=job.device.type == "cuda",
        seed=int(job.args.seed),
        max_steps=STEPS_PER_CALL,
    )
    out = job.args.out / "fits" / name
    while True:
        summary = fit(model, plan, settings, NullSink(), out)
        if summary["done"]:
            return model, summary
        if job.deadline is not None and time.monotonic() > job.deadline:
            raise StoppedForTime(f"the fit {name} stopped at step {summary['stage_step']}")


def inner_fits(job: Job, folds: Sequence[int], calibration: Any, bounds: Any) -> None:
    for f in folds:
        g = job.layout.inner(f)
        partitions = {
            "fit": _rows(job, job.layout.inner_training(f)),
            "validation": _rows(job, (g,)),
        }
        run_fit(job, f"inner-{f}", bounds, partitions, calibration, validated=True)


def inner_records(job: Job, bound_stages: Sequence[stages.Stage]) -> dict[str, Any]:
    """Every inner fit's curves and choices, refused unless each fit is done."""
    out: dict[str, Any] = {}
    for f in job.layout.all:
        path = job.args.out / "fits" / f"inner-{f}" / "world_fit.json"
        summary = read_record(path) if path.is_file() else {}
        if not summary.get("done"):
            raise InputsRefused(f"the inner fit of fold {f} is not done: run its part first")
        out[str(f)] = {
            "inner_fold": job.layout.inner(f),
            "chosen": stages.chosen_steps(summary["log"], bound_stages),
            "curves": {
                s.name: {str(k): v for k, v in stages.curves(summary["log"], s).items()}
                for s in bound_stages
            },
            "log": summary["log"],
        }
    return out


def twin_record(job: Job) -> dict[str, Any]:
    """Proteins with a twin (an equal sequence) among their listed donors, per side; the share
    of the members' closed terms their twins hold (what a twin could hand over); and the targets
    with a twin by their category at the cut (:func:`twin_categories`)."""
    table = job.cut.tables[files.NEIGHBOURS]
    twins = table.filter(table.column("twin"))
    by_member: dict[str, set[str]] = {}
    for a, d in zip(
        twins.column("accession").to_pylist(),
        twins.column("donor_accession").to_pylist(),
        strict=True,
    ):
        by_member.setdefault(a, set()).add(d)
    states: dict[str, set[str]] = {}
    for a, g in zip(
        job.cut.tables[files.STATES].column("accession").to_pylist(),
        job.cut.tables[files.STATES].column("go_id").to_pylist(),
        strict=True,
    ):
        states.setdefault(a, set()).add(g)
    held = total = 0
    for member in set(job.members.accessions) & by_member.keys():
        own = states.get(member, set())
        twin_terms = set().union(*(states.get(d, set()) for d in by_member[member]))
        held += len(own & twin_terms)
        total += len(own)
    return {
        "rule": job.examples.twin_tokens_in_training,
        "members": len(job.members.accessions),
        "members_with_a_twin": len(set(job.members.accessions) & by_member.keys()),
        "targets": len(job.targets.accessions),
        "targets_with_a_twin": len(set(job.targets.accessions) & by_member.keys()),
        "targets_with_a_twin_by_category": twin_categories(job, twins, states),
        "twin_state_overlap": held / total if total else None,
    }


def twin_categories(
    job: Job, twins: pa.Table, states: Mapping[str, set[str]]
) -> dict[str, dict[str, int]]:
    """Per aspect, the targets with a twin in that aspect's list by their category at the cut
    (block design 3.4): ``no`` state in any aspect, a state in another aspect only
    (``limited``), a state in this one (``partial``)."""
    index = {g: i for i, g in enumerate(job.cut.go_ids)}
    aspect = job.cut.frame.aspect
    targets = set(job.targets.accessions)
    out = {code: dict.fromkeys(("no", "limited", "partial"), 0) for code in files.ASPECT_CODES}
    for a, code in sorted(
        set(
            zip(
                twins.column("accession").to_pylist(),
                twins.column("aspect").to_pylist(),
                strict=True,
            )
        )
    ):
        if a not in targets:
            continue
        own = {int(aspect[index[g]]) for g in states.get(a, ()) if g in index} - {-1}
        kind = "partial" if files.ASPECT_CODES.index(code) in own else "limited" if own else "no"
        out[code][kind] += 1
    return out


def parity_scores(job: Job, folder: Path, accessions: Sequence[str]) -> pa.Table:
    """The bundle's rows of the parity targets, as the apply writes them."""
    bundle = apply.read_bundle(folder, job.cut.frame, job.cut.go_ids)
    side = job.targets.subset(accessions, job.cut)
    vectors = SideVectors(
        np.stack([job.vectors[m] for m in side.md5s]),
        np.stack([job.vectors[m] for m in job.donors.md5s]),
    )
    inputs = side_inputs(job.cut, side, job.donors, vectors, {"fit": np.arange(0)}, "cpu")
    builder = apply.application_builder(inputs, bundle.example_configuration(), job.cut_release)
    return apply.rows_table(apply.floor_rows(bundle, builder, side.accessions))


def _peaks(device: torch.device) -> dict[str, Any]:
    card = int(torch.cuda.max_memory_allocated(device)) if device.type == "cuda" else None
    return {
        "card_bytes": card,
        "process_kilobytes": int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss),
    }


def _inputs_record(job: Job) -> dict[str, Any]:
    manifest = job.cut.manifest
    return {
        "export_manifest_sha256": job.cut.folder.name,
        "cut_release": job.cut_release,
        "photo": manifest["photo"],
        "embedding": manifest["embedding"],
        "term_codes": manifest["term_codes"],
        "donors": manifest["donors"],
        "neighbours": manifest["neighbours"],
        "folds": manifest["folds"],
        "parity_targets": manifest["parity_targets"],
        **job.past_arm,
    }


def outer_fits(
    job: Job, calibration: Any, record: dict[str, Any], bound_stages: Sequence[stages.Stage]
) -> dict[str, Any]:
    """The fold models, the full model, the bundle and the parity scores."""
    inner = inner_records(job, bound_stages)
    pooled = stages.pooled_steps([inner[str(f)]["log"] for f in job.layout.all], bound_stages)
    models = {}
    for f in job.layout.all:
        chosen = stages.with_lengths(bound_stages, inner[str(f)]["chosen"])
        partitions = {"fit": _rows(job, job.layout.outer_training(f))}
        models[fold_model(f)], _ = run_fit(
            job, fold_model(f), chosen, partitions, calibration, validated=False
        )
    every = {"fit": np.arange(len(job.members.accessions))}
    models[FULL_MODEL], _ = run_fit(
        job,
        FULL_MODEL,
        stages.with_lengths(bound_stages, pooled),
        every,
        calibration,
        validated=False,
    )
    examples = calibration[0]
    document = record | {
        "status": "scoring the parity targets",
        "axis_sha256": apply.axis_digest(job.cut.go_ids),
        "roots": [int(r) for r in job.cut.graph.roots],
        "examples": dataclasses.asdict(examples),
        "inner_criteria": {
            f: {k: v for k, v in entry.items() if k != "log"} for f, entry in inner.items()
        },
        "pooled_choice": pooled,
        "twins": twin_record(job),
    }
    members = by_accession(
        job.members.accessions, [int(f) for f in job.folds], context="the members' folds"
    )
    for model in models.values():
        model.cpu().eval()
    apply.write_bundle(job.args.out, models, members, document)
    return scored_parity(job)


def scored_parity(job: Job) -> dict[str, Any]:
    """Score the parity targets with the bundle just written, write :data:`PARITY_SCORES`, and
    only then complete the document, with the file's record (:data:`PARITY_RECORD`): its name,
    sha256, rows and the models that scored them, which the load checks."""
    parity = job.cut.manifest["parity_targets"]["accessions"]
    table = parity_scores(job, job.args.out, parity)
    path = job.args.out / PARITY_SCORES
    pq.write_table(table, path, compression="zstd")
    record = {
        "file": path.name,
        "sha256": file_sha256(path),
        "rows": table.num_rows,
        "models": sorted(set(table.column("model").to_pylist())),
    }
    document = job.args.out / apply.BUNDLE_DOCUMENT
    write_record(document, read_record(document) | {"status": "complete", PARITY_RECORD: record})
    return {"parity_targets": len(parity), "parity_rows": table.num_rows}


def sample(job: Job, calibration: Any, record: dict[str, Any]) -> dict[str, Any]:
    """The pilot: one inner fit at :data:`SAMPLE_STEPS` per stage, then the rows of
    :data:`SAMPLE_TARGETS` targets by that model, timed and projected to the whole stage."""
    bounds = record["bounds"]["steps"]
    steps = int(job.args.sample_steps)
    timed = stages.default_stages(dict.fromkeys(bounds, steps))
    f = 0
    started = time.monotonic()
    partitions = {
        "fit": _rows(job, job.layout.inner_training(f)),
        "validation": _rows(job, (job.layout.inner(f),)),
    }
    model, summary = run_fit(job, "sample-inner-0", timed, partitions, calibration, True)
    fit_seconds = time.monotonic() - started
    per_step = fit_seconds / max(1, steps * len(timed))
    started = time.monotonic()
    chosen = job.cut.manifest["parity_targets"]["accessions"][:SAMPLE_TARGETS]
    side = job.targets.subset(chosen, job.cut)
    vectors = SideVectors(
        np.stack([job.vectors[m] for m in side.md5s]),
        np.stack([job.vectors[m] for m in job.donors.md5s]),
    )
    inputs = side_inputs(job.cut, side, job.donors, vectors, {"fit": np.arange(0)}, "cpu")
    builder = apply.application_builder(inputs, calibration[0], job.cut_release)
    roots = [int(r) for r in job.cut.graph.roots]
    alone = apply.WorldModelBundle(
        {"roots": roots}, {FULL_MODEL: model.cpu().eval()}, {}, job.cut.go_ids
    )
    rows = sum(1 for _ in apply.floor_rows(alone, builder, side.accessions))
    apply_seconds = time.monotonic() - started
    full_steps = sum(bounds.values())
    fits = job.layout.count * 2 + 1
    parity = len(job.cut.manifest["parity_targets"]["accessions"])
    projected = (
        record["seconds"]["calibration"]
        + per_step * full_steps * fits
        + apply_seconds / max(1, len(chosen)) * parity
    )
    return {
        "status": "measurement",
        "sample_steps_per_stage": steps,
        "seconds_per_step": per_step,
        "fit_seconds": fit_seconds,
        "inner_fit_validations": len(summary["log"]),
        "sample_targets": len(chosen),
        "sample_rows": rows,
        "apply_seconds": apply_seconds,
        "projection": {
            "rule": "calibration + seconds_per_step x the bounds' steps x (2 x folds + 1) fits "
            "+ the sample's apply seconds per target x the parity targets",
            "fits": fits,
            "steps_per_fit": full_steps,
        },
        "projected_seconds": round(projected, 1),
    }


def run(args: argparse.Namespace) -> dict[str, Any]:
    started, at = time.monotonic(), datetime.now(UTC).isoformat(timespec="seconds")
    args.out.mkdir(parents=True, exist_ok=True)
    job = load(args)
    inner, outer = parse_part(args.part, job.layout.count)
    began = time.monotonic()
    examples, pool, calibration_record = calibrated(job)
    calibration = (examples, pool)
    budgets, share = bounds_of(len(job.members.accessions), len(job.donors.accessions))
    bound_stages = stages.default_stages(budgets)
    record: dict[str, Any] = {
        "inputs": _inputs_record(job),
        "seed": int(args.seed),
        "device": str(job.device),
        "environment": environment(str(job.device), ("torch", "numpy", "pyarrow", "scipy")),
        "code_revision": args.revision,
        "started_at": at,
        "mode": args.mode,
        "part": args.part,
        "bounds": {
            "laboratory": dict(stages.LABORATORY_BUDGETS),
            "members_share_of_donors": share,
            "steps": budgets,
            "validate_every": validation_cadence(budgets),
            "selection_rule": stages.SELECTION_RULE,
        },
        "calibration": calibration_record,
        "seconds": {"calibration": round(time.monotonic() - began, 1)},
    }
    if args.mode == "sample":
        result = record | sample(job, calibration, record)
        path = args.out / SAMPLE_RECORD
    else:
        inner_fits(job, inner, calibration, bound_stages)
        if outer:
            result = record | outer_fits(job, calibration, record, bound_stages)
            path = args.out / apply.BUNDLE_DOCUMENT
        else:
            records = inner_records_of(job, inner, bound_stages)
            result = record | {"status": "complete", "inner_criteria": records}
            path = args.out / "inner" / f"{part_label(args.part)}.json"
    result["seconds"]["total"] = round(time.monotonic() - started, 1)
    result["peaks"] = _peaks(job.device)
    if path.name == apply.BUNDLE_DOCUMENT:
        document = read_record(path)
        document.update({k: result[k] for k in ("seconds", "peaks")})
        write_record(path, document)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        write_record(path, result)
    return result | {"record": str(path), "record_sha256": file_sha256(path)}


def inner_records_of(
    job: Job, folds: Sequence[int], bound_stages: Sequence[stages.Stage]
) -> dict[str, Any]:
    out = {}
    for f in folds:
        summary = read_record(job.args.out / "fits" / f"inner-{f}" / "world_fit.json")
        out[str(f)] = {
            "inner_fold": job.layout.inner(f),
            "chosen": stages.chosen_steps(summary["log"], bound_stages),
        }
    return out


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m protea.core.world_model.build",
        description="Fit a cut's annotation world model, nested in its folds, from its export.",
    )
    parser.add_argument("--export-dir", type=Path, required=True)
    parser.add_argument("--bank-dir", type=Path, required=True)
    parser.add_argument("--term-codes-dir", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--mode", choices=("train", "sample"), required=True)
    parser.add_argument("--part", default="all")
    parser.add_argument("--device", default="cuda" if torch.cuda.is_available() else "cpu")
    parser.add_argument("--time-left", default=None, help="Slurm's %%L for this job")
    parser.add_argument("--masks", type=int, default=SIMULATED_MASKS)
    parser.add_argument(
        "--past",
        choices=PAST_ARMS,
        default=PAST_ARMS[0],
        help="the past the masks are calibrated on: as exported, or held_at_cut (presence form)",
    )
    parser.add_argument("--sample-steps", type=int, default=SAMPLE_STEPS)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    os.environ.setdefault("CUBLAS_WORKSPACE_CONFIG", ":4096:8")
    torch.use_deterministic_algorithms(True, warn_only=True)
    try:
        result = run(args)
    except ManifestRefused as refused:
        print(f"REFUSED: {refused}", file=sys.stderr, flush=True)
        return EXIT_MANIFEST
    except InputsRefused as refused:
        print(f"REFUSED: {refused}", file=sys.stderr, flush=True)
        return EXIT_REFUSED
    except StoppedForTime as stopped:
        print(f"STOPPED: {stopped}; submit the job again to resume", file=sys.stderr, flush=True)
        return EXIT_STOPPED
    print(f"{result['status']} world model, part {args.part}, {result['record']}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
