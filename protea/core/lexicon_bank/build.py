"""The lexicon bank of a population, computed away from the server (ADR-D63).

It decodes a population as an embedding bank prepares one (``sequences.parquet``
and ``shards.json`` of ADR-D62: every sequence once, by md5, in length order, one
row group per shard): the photos' members, or a declared UniRef50 sample
(``protea.core.own_encoder.uniref50``), with one lexicon on one card, through the
platform's decoder (``protea.core.lexicon``):

``cut`` writes ``lexicon/<name>/cut/shard-NNNNN.parquet``: per sequence its md5,
the bits of its best path, its segments (start, end, theme) and every residue's
column on that path.

``mass`` writes ``lexicon/<name>/mass/shard-NNNNN.parquet``: per sequence its md5
and its theme mass, sparse (themes and their shares of the length).

A shard is written whole, then its record. A shard with a record is skipped, and
a pass stops before a shard it could not finish in the time it has, so a job of
the cluster's two hours resumes where the last one ended. The lexicon's file
must hash to the sha256 the job names before anything is read.

``pilot`` measures the cut before a population is cut whole: it cuts a slice of
about ``PILOT_SLICE_RESIDUES`` residues (every k-th sequence, so still in length
order) out of shards placed by mean length (``protea.core.lexicon_bank.plan``: the
first shard, the last and a grid even in log length, then the middles of the
stretches with the most projected seconds), writes nothing into the cut, and
records each slice's sequences and residues per second on the card and why it was
chosen. From them it projects every shard's time (the residue rate at the shard's
mean length, piecewise linear between the slices in log-log) and groups the shards
into ranges of at most the minutes a job is given: ``lexicon/<name>/pilot-<run>.json``,
and the ranges alone, one ``FIRST LAST MINUTES`` line each, in
``lexicon/<name>/ranges-<run>.txt``.

``replan`` corrects a plan while the cut runs, from the records alone: the shards
not written yet are projected again through the plan's slices and every written
shard's measured rate, and grouped into new ranges (``replan-<run>.json`` and its
``ranges-<run>.txt``); each range of the plan it replaces is compared with what its
written shards took. It reads no lexicon and writes nothing into the cut. A shard
whose job is still running has no record yet and is planned again.

``manifest`` writes ``lexicon/<name>/lexicon-bank.json``: the lexicon (sha256,
step, themes, columns), the population (the prepare record), the parity record
measured against the laboratory's code, every shard's sha256 and rows, the
segments the cut holds, and the runs' software and card. A photos' bank has both
passes; a population only the segment encoder reads (a UniRef50 sample) has its
cut alone, and its manifest says so. Its status is ``complete``, or ``refused``
when a shard is missing or changed, or the shards were cut under two cards or
software sets.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core import file_stage
from protea.core.file_stage import file_sha256, read_record, write_record
from protea.core.lexicon_bank import plan as cut_plan

PASSES = ("cut", "mass")
_SOFTWARE = ("torch", "triton", "numpy", "pyarrow")
#: The residues of each slice a pilot cuts: enough for several of the decoder's batches
#: (a batch holds at most ``Budget.residues`` padded residues) at every length.
PILOT_SLICE_RESIDUES = 2_000_000
#: Sequences a pilot decodes first and does not time, so that compiling the kernels
#: stays out of the rates.
PILOT_WARMUP = 64


class LexiconBankRefused(RuntimeError):
    """The inputs cannot make a lexicon bank; nothing is written past the refusal."""


def lexicon_dir(bank: Path, name: str) -> Path:
    return bank / "lexicon" / name


def _lists(rows: Sequence[Any], kind: pa.DataType) -> pa.Array:
    """A list column from Python or numpy rows, through one flat array and its offsets."""
    offsets = np.zeros(len(rows) + 1, dtype=np.int64)
    offsets[1:] = np.cumsum([len(r) for r in rows])
    flat = np.concatenate([np.asarray(r) for r in rows]) if rows else np.zeros(0)
    return pa.LargeListArray.from_arrays(pa.array(offsets), pa.array(flat, type=kind))


def cut_table(md5s: list[str], records: list[dict]) -> pa.Table:
    """The cut of a shard as columns: md5, best_bits, segment starts, ends and themes, columns."""
    segs = [r["segments"] for r in records]
    return pa.table(
        {
            "md5": pa.array(md5s, pa.string()),
            "best_bits": pa.array([r["best_bits"] for r in records], pa.float32()),
            "seg_start": _lists([[s[0] for s in g] for g in segs], pa.int32()),
            "seg_end": _lists([[s[1] for s in g] for g in segs], pa.int32()),
            "seg_theme": _lists([[s[2] for s in g] for g in segs], pa.int32()),
            "columns": _lists([r["columns"] for r in records], pa.int16()),
        }
    )


def mass_table(md5s: list[str], masses: list[tuple[np.ndarray, np.ndarray]]) -> pa.Table:
    """The theme mass of a shard as columns: md5, themes and their shares."""
    return pa.table(
        {
            "md5": pa.array(md5s, pa.string()),
            "themes": _lists([m[0] for m in masses], pa.int32()),
            "shares": _lists([m[1] for m in masses], pa.float16()),
        }
    )


def checked_lexicon(path: Path, expected_sha256: str) -> str:
    """The lexicon's sha256, refused unless it is the one the job names."""
    got = file_sha256(path)
    if got != expected_sha256:
        raise LexiconBankRefused(f"{path} hashes to {got}, not to {expected_sha256}")
    return got


def _shard_rows(bank: Path, shard: int) -> tuple[list[str], list[str]]:
    table = pq.ParquetFile(bank / "sequences.parquet").read_row_group(
        shard, columns=["md5", "sequence"]
    )
    return table.column("md5").to_pylist(), table.column("sequence").to_pylist()


def _decode_shard(bank: Path, shard: int, ctx: dict[str, Any]) -> pa.Table:
    from protea.core.lexicon.decode import cut, theme_mass

    md5s, sequences = _shard_rows(bank, shard)
    if ctx["pass"] == "cut":
        return cut_table(md5s, cut(ctx["lexicon"], sequences, ctx["device"], ctx["budget"]))
    return mass_table(md5s, theme_mass(ctx["lexicon"], sequences, ctx["device"], ctx["budget"]))


def write_shard(out: Path, shard: int, table: pa.Table, record: dict[str, Any]) -> dict[str, Any]:
    """The shard's parquet, written whole, then its record with the file's sha256."""
    path = out / f"shard-{shard:05d}.parquet"
    partial = path.with_suffix(".partial")
    pq.write_table(table, partial, compression="zstd")
    partial.rename(path)
    record = {**record, "shard": shard, "rows": table.num_rows, "sha256": file_sha256(path)}
    write_record(path.with_suffix(".json"), record)
    return record


def _todo(bank: Path, out: Path, run: dict[str, Any]) -> list[int]:
    shards = read_record(bank / "shards.json")["shards"]
    wanted = [s["shard"] for s in shards if run["first"] <= s["shard"] <= run["last"]]
    return [k for k in wanted if not (out / f"shard-{k:05d}.json").exists()]


def _context(run: dict[str, Any]) -> dict[str, Any]:
    from protea.core.lexicon.decode import CUT_BUDGET, MASS_BUDGET, Budget
    from protea.core.lexicon.model import load_lexicon

    base = CUT_BUDGET if run["pass"] == "cut" else MASS_BUDGET
    budget = Budget(**{**base.__dict__, **run.get("budget", {})})
    return {
        "pass": run["pass"],
        "lexicon": load_lexicon(Path(run["lexicon"]), run["device"]),
        "device": run["device"],
        "budget": budget,
    }


def decode_pass(bank: Path, name: str, run: dict[str, Any]) -> dict[str, Any]:
    """Decode shards ``run['first']`` to ``run['last']`` with one pass; skip done ones, stop before the time.

    ``run`` holds ``pass`` (cut or mass), ``lexicon`` and ``lexicon_sha256``, ``first``,
    ``last``, ``device``, ``stop_after`` (seconds, or None), ``run_id`` and an optional
    ``budget`` (fields of ``protea.core.lexicon.decode.Budget``).
    """
    started = time.monotonic()
    sha = checked_lexicon(Path(run["lexicon"]), run["lexicon_sha256"])
    out = lexicon_dir(bank, name) / run["pass"]
    out.mkdir(parents=True, exist_ok=True)
    todo = _todo(bank, out, run)
    ctx = _context(run) if todo else {}
    done: list[dict[str, Any]] = []
    slowest, stopped = 0.0, False
    for shard in todo:
        if (
            run.get("stop_after")
            and done
            and time.monotonic() - started + 1.25 * slowest > run["stop_after"]
        ):
            stopped = True
            break
        t0 = time.monotonic()
        table = _decode_shard(bank, shard, ctx)
        seconds = round(time.monotonic() - t0, 1)
        done.append(write_shard(out, shard, table, {"seconds": seconds, "run": run["run_id"]}))
        slowest = max(slowest, seconds)
        print(
            f"{time.strftime('%H:%M:%S')} shard {shard} rows {table.num_rows} {seconds} s",
            flush=True,
        )
    record = {
        "pass": run["pass"],
        "lexicon_sha256": sha,
        "run_id": run["run_id"],
        "range": [run["first"], run["last"]],
        "budget": ctx["budget"].__dict__ if ctx else None,
        "environment": file_stage.environment(run["device"], _SOFTWARE),
        "shards_done": [r["shard"] for r in done],
        "shards_left": [k for k in todo if k not in {r["shard"] for r in done}],
        "stopped_for_time": stopped,
        "seconds": round(time.monotonic() - started),
    }
    if ctx:
        (out / "runs").mkdir(exist_ok=True)
        write_record(out / "runs" / f"{run['run_id']}.json", record)
    return record


# Pilot ---------------------------------------------------------------------------


def _slice(sequences: list[str]) -> list[str]:
    """Every k-th sequence, k chosen so the slice holds about ``PILOT_SLICE_RESIDUES``."""
    residues = sum(len(s) for s in sequences)
    return sequences[:: max(1, math.ceil(residues / PILOT_SLICE_RESIDUES))]


def _measure(ctx: dict[str, Any], shard: int, sequences: list[str]) -> dict[str, Any]:
    """One slice cut and timed: its sequences, residues, segments and rates."""
    from protea.core.lexicon.decode import cut

    started = time.monotonic()
    out = cut(ctx["lexicon"], sequences, ctx["device"], ctx["budget"])
    seconds = max(time.monotonic() - started, 1e-9)
    residues = sum(len(s) for s in sequences)
    return {
        "shard": shard,
        "sequences": len(sequences),
        "residues": residues,
        "segments": sum(len(r["segments"]) for r in out),
        "mean_length": round(residues / max(len(sequences), 1), 1),
        "seconds": round(seconds, 2),
        "sequences_per_second": round(len(sequences) / seconds, 1),
        "residues_per_second": round(residues / seconds),
    }


def _write_ranges(root: Path, run_id: str, ranges: list[dict[str, Any]]) -> dict[str, Any]:
    """``ranges-<run>.txt``, one ``FIRST LAST MINUTES`` line per range, written whole, then moved."""
    path = root / f"ranges-{run_id}.txt"
    partial = path.with_suffix(".partial")
    partial.write_text(cut_plan.ranges_text(ranges), encoding="utf-8")
    partial.rename(path)
    return {"file": path.name, "sha256": file_sha256(path), "ranges": len(ranges)}


def _slice_fits(
    started: float, stop_after: float | None
) -> Callable[[Sequence[Mapping[str, Any]]], bool]:
    """Whether one more slice fits: the passes' rule, the slowest slice so far with its margin."""

    def may_start(measured: Sequence[Mapping[str, Any]]) -> bool:
        slowest = max((float(m["seconds"]) for m in measured), default=0.0)
        spent = time.monotonic() - started
        return not stop_after or spent + cut_plan.SLOWEST_MARGIN * slowest <= stop_after

    return may_start


def pilot_pass(bank: Path, name: str, run: dict[str, Any]) -> dict[str, Any]:
    """Cut slices of ``run['shards']`` shards placed by mean length, time them, project the cut.

    ``run`` holds what a cut pass's run holds but the range, plus ``shards`` (how many
    slices, at least two: the first and the last shard are always among them),
    ``job_minutes`` (the work one job is given) and an optional ``stop_after`` (seconds:
    no slice past the grid starts unless it fits). Nothing is written into the cut: the
    record is ``lexicon/<name>/pilot-<run>.json``, its ranges ``ranges-<run>.txt``.
    """
    started = time.monotonic()
    sha = checked_lexicon(Path(run["lexicon"]), run["lexicon_sha256"])
    shards = read_record(bank / "shards.json")["shards"]
    if not shards:
        raise LexiconBankRefused(f"{bank} holds no shard to measure")
    if int(run["shards"]) < 2:
        raise LexiconBankRefused(
            "a pilot measures the first and the last shard: two slices at least"
        )
    ctx = _context({**run, "pass": "cut"})
    first = int(shards[0]["shard"])
    _measure(ctx, first, _shard_rows(bank, first)[1][:PILOT_WARMUP])
    may_start = _slice_fits(started, run.get("stop_after"))
    measured = []
    slices = cut_plan.place_slices(
        shards,
        int(run["shards"]),
        lambda shard: _measure(ctx, shard, _slice(_shard_rows(bank, shard)[1])),
        may_start,
    )
    for measurement in slices:
        measured.append(measurement)
        print(f"{time.strftime('%H:%M:%S')} pilot {json.dumps(measurement)}", flush=True)
    wanted = min(int(run["shards"]), len(shards))
    projection = cut_plan.project(shards, measured, float(run["job_minutes"]))
    root = lexicon_dir(bank, name)
    root.mkdir(parents=True, exist_ok=True)
    prepare = read_record(bank / "prepare.json")
    record = {
        "pass": "pilot",
        "lexicon_sha256": sha,
        "run_id": run["run_id"],
        "population": {k: prepare[k] for k in ("sequences", "residues", "shards")},
        "slice_residues": PILOT_SLICE_RESIDUES,
        "budget": ctx["budget"].__dict__,
        "environment": file_stage.environment(run["device"], _SOFTWARE),
        "placement": {
            "slices": int(run["shards"]),
            "rules": dict(Counter(m["placement"]["rule"] for m in measured)),
        },
        "stopped_for_time": len(measured) < wanted and not may_start(measured),
        "measured": measured,
        "projection": projection,
        "ranges_file": _write_ranges(root, run["run_id"], projection["ranges"]),
        "seconds": round(time.monotonic() - started),
    }
    write_record(root / f"pilot-{run['run_id']}.json", record)
    return record


# Replan ----------------------------------------------------------------------------


def _written(out: Path, shards: list[dict[str, Any]]) -> dict[int, dict[str, Any]]:
    """The records of the shards a pass has written, by shard."""
    paths = {int(s["shard"]): out / f"shard-{int(s['shard']):05d}.json" for s in shards}
    return {shard: read_record(path) for shard, path in paths.items() if path.exists()}


def _plan_problems(
    plan: dict[str, Any], sha: str, population: dict[str, Any], shards: int
) -> list[str]:
    """Why a record cannot be the plan a replan of this cut replaces."""
    if plan.get("pass") not in ("pilot", "replan"):
        return [f"the plan is a {plan.get('pass')!r} record, not a pilot's or a replan's"]
    problems = []
    if plan.get("lexicon_sha256") != sha:
        problems.append("the plan was made with another lexicon")
    if plan.get("population") != population:
        problems.append("the plan is another population's")
    if len(plan["projection"]["shard_seconds"]) != shards:
        problems.append(
            f"the plan projects {len(plan['projection']['shard_seconds'])} shards, not {shards}"
        )
    return problems


def replan_pass(bank: Path, name: str, run: dict[str, Any]) -> dict[str, Any]:
    """Project and group again the shards the cut has not written, from the records alone.

    ``run`` holds ``plan`` (the path of the pilot or replan record it replaces, made with
    the lexicon ``lexicon_sha256`` over this population), ``job_minutes`` and ``run_id``.
    The record is ``lexicon/<name>/replan-<run>.json``, the new ranges ``ranges-<run>.txt``;
    it carries the plan's slices, so the next replan can replace it in turn.
    """
    started = time.monotonic()
    root = lexicon_dir(bank, name)
    plan_path = Path(run["plan"])
    plan = read_record(plan_path)
    shards = read_record(bank / "shards.json")["shards"]
    prepare = read_record(bank / "prepare.json")
    population = {k: prepare[k] for k in ("sequences", "residues", "shards")}
    problems = _plan_problems(plan, run["lexicon_sha256"], population, len(shards))
    if problems:
        raise LexiconBankRefused(f"{plan_path}: " + "; ".join(problems))
    planned = cut_plan.replan(
        shards, plan, _written(root / "cut", shards), float(run["job_minutes"])
    )
    root.mkdir(parents=True, exist_ok=True)
    record = {
        "pass": "replan",
        "lexicon_sha256": run["lexicon_sha256"],
        "run_id": run["run_id"],
        "plan": {
            "file": plan_path.name,
            "sha256": file_sha256(plan_path),
            "pass": plan["pass"],
            "run_id": plan["run_id"],
        },
        "population": population,
        "measured": plan["measured"],
        **planned,
        "ranges_file": _write_ranges(root, run["run_id"], planned["projection"]["ranges"]),
        "seconds": round(time.monotonic() - started),
    }
    write_record(root / f"replan-{run['run_id']}.json", record)
    return record


def _pass_problems(out: Path, shards: list[dict[str, Any]]) -> tuple[list[str], list[dict]]:
    """Every shard of one pass present, unchanged and complete; its records."""
    problems, records = [], []
    for shard in shards:
        stem = f"shard-{shard['shard']:05d}"
        if not (out / f"{stem}.json").exists() or not (out / f"{stem}.parquet").exists():
            problems.append(f"{out.name}/{stem} missing")
            continue
        record = read_record(out / f"{stem}.json")
        if file_sha256(out / f"{stem}.parquet") != record["sha256"]:
            problems.append(f"{out.name}/{stem} does not hash to its record")
        if record["rows"] != shard["rows"]:
            problems.append(
                f"{out.name}/{stem} holds {record['rows']} rows, the shard {shard['rows']}"
            )
        records.append(record)
    return problems, records


def _regime(out: Path, records: list[dict]) -> dict[str, list[str]]:
    runs = [read_record(out / "runs" / f"{r}.json") for r in sorted({x["run"] for x in records})]
    return {
        "card": sorted({r["environment"]["card"] for r in runs}),
        "software": sorted(
            {json.dumps(r["environment"]["software"], sort_keys=True) for r in runs}
        ),
        "lexicon_sha256": sorted({r["lexicon_sha256"] for r in runs}),
        "runs": [r["run_id"] for r in runs],
    }


def _first(values: list[str]) -> str | None:
    return values[0] if values else None


def _segments(out: Path, records: list[dict[str, Any]]) -> int:
    """The segments the cut shards of ``records`` hold, counted in the files themselves."""
    total = 0
    for record in records:
        path = out / f"shard-{int(record['shard']):05d}.parquet"
        lengths = pc.list_value_length(pq.read_table(path, columns=["seg_start"])["seg_start"])
        total += int(pc.sum(lengths).as_py() or 0)
    return total


def manifest_pass(
    bank: Path,
    name: str,
    lexicon: dict[str, Any],
    revision: str,
    passes: Sequence[str] = PASSES,
) -> dict[str, Any]:
    """Write ``lexicon-bank.json`` from the population, the parity record and the passes' shards.

    ``lexicon`` holds the ``sha256`` the jobs checked, and ``parity``, the path of the
    parity record measured against the laboratory's code. ``passes`` are the passes
    the bank holds: both for the photos' bank, which the platform loads; the
    cut alone for a population only the segment encoder reads. The cut's block counts
    its segments.
    """
    root = lexicon_dir(bank, name)
    prepare = read_record(bank / "prepare.json")
    shards = read_record(bank / "shards.json")["shards"]
    if "cut" not in passes or not set(passes) <= set(PASSES):
        raise LexiconBankRefused(f"a bank holds the cut and maybe the mass, not {list(passes)}")
    problems: list[str] = []
    blocks: dict[str, dict[str, Any]] = {}
    for name_ in passes:
        missing, records = _pass_problems(root / name_, shards)
        problems += missing
        regime = _regime(root / name_, records) if records and not missing else {}
        for key in ("card", "software", "lexicon_sha256"):
            if len(regime.get(key, [])) > 1:
                problems.append(f"{name_} was computed under {len(regime[key])} values of {key}")
        if regime and regime["lexicon_sha256"] != [lexicon["sha256"]]:
            problems.append(f"{name_} was computed with another lexicon")
        blocks[name_] = {
            "shards": [
                {"shard": r["shard"], "rows": r["rows"], "sha256": r["sha256"]} for r in records
            ],
            "runs": regime.get("runs", []),
            "card": _first(regime.get("card", [])),
            "software": _first(regime.get("software", [])),
        }
        if name_ == "cut" and not missing:
            blocks[name_]["segments"] = _segments(root / name_, records)
    parity = read_record(Path(lexicon["parity"])) if lexicon.get("parity") else None
    if parity is None:
        problems.append("no parity record against the laboratory's code")
    manifest = {
        "table": "lexicon_bank",
        "name": name,
        "lexicon_sha256": lexicon["sha256"],
        "photos": prepare["photos"],
        "sequences": prepare["sequences"],
        "residues": prepare["residues"],
        "sequences_parquet_sha256": prepare["sequences_parquet_sha256"],
        "passes": blocks,
        "parity": parity,
        "status": "refused" if problems else "complete",
        "refusals": problems,
        "revision": revision,
    }
    write_record(root / "lexicon-bank.json", manifest)
    return manifest


# Command line --------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.lexicon_bank.build")
    sub = parser.add_subparsers(dest="pass_name", required=True)
    for name in PASSES:
        p = sub.add_parser(name)
        p.add_argument("--bank", type=Path, required=True)
        p.add_argument("--name", required=True)
        p.add_argument("--lexicon", type=Path, required=True)
        p.add_argument("--lexicon-sha256", required=True)
        p.add_argument("--first", type=int, required=True)
        p.add_argument("--last", type=int, required=True)
        p.add_argument("--device", default="cuda")
        p.add_argument("--run-id", required=True)
        p.add_argument("--stop-after", type=int, default=None)
        p.add_argument("--chunk-gb", type=float, default=None)
    p_pilot = sub.add_parser("pilot")
    p_pilot.add_argument("--bank", type=Path, required=True)
    p_pilot.add_argument("--name", required=True)
    p_pilot.add_argument("--lexicon", type=Path, required=True)
    p_pilot.add_argument("--lexicon-sha256", required=True)
    p_pilot.add_argument("--shards", type=int, required=True)
    p_pilot.add_argument("--job-minutes", type=float, required=True)
    p_pilot.add_argument("--device", default="cuda")
    p_pilot.add_argument("--run-id", required=True)
    p_pilot.add_argument("--stop-after", type=int, default=None)
    p_replan = sub.add_parser("replan")
    p_replan.add_argument("--bank", type=Path, required=True)
    p_replan.add_argument("--name", required=True)
    p_replan.add_argument("--lexicon-sha256", required=True)
    p_replan.add_argument("--plan", type=Path, required=True)
    p_replan.add_argument("--job-minutes", type=float, required=True)
    p_replan.add_argument("--run-id", required=True)
    p_man = sub.add_parser("manifest")
    p_man.add_argument("--bank", type=Path, required=True)
    p_man.add_argument("--name", required=True)
    p_man.add_argument("--lexicon-sha256", required=True)
    p_man.add_argument("--parity", type=Path, default=None)
    p_man.add_argument("--passes", nargs="+", default=list(PASSES))
    p_man.add_argument("--revision", required=True)
    return parser


def _plan_main(args: argparse.Namespace) -> int:
    """The pilot or the replan; either prints the hours it projects and its ranges' file."""
    if args.pass_name == "pilot":
        pilot = {
            "lexicon": str(args.lexicon),
            "lexicon_sha256": args.lexicon_sha256,
            "shards": args.shards,
            "job_minutes": args.job_minutes,
            "device": args.device,
            "run_id": args.run_id,
            "stop_after": args.stop_after,
        }
        record = pilot_pass(args.bank, args.name, pilot)
        if record["stopped_for_time"]:
            print(f"stopped for time after {len(record['measured'])} slices")
        print(f"projected cut: {record['projection']['hours']} hours in", end=" ")
    else:
        run = {
            "plan": str(args.plan),
            "lexicon_sha256": args.lexicon_sha256,
            "job_minutes": args.job_minutes,
            "run_id": args.run_id,
        }
        record = replan_pass(args.bank, args.name, run)
        ratio = record["plan_actual_over_projected"]
        if ratio is None:
            print("no shard the plan projects is written yet")
        else:
            print(f"the plan's shards written took {ratio} times their projection")
        print(
            f"left: {len(record['shards_left'])} of {len(record['projection']['shard_seconds'])}"
            f" shards, {record['projection']['hours']} hours projected in",
            end=" ",
        )
    ranges = record["ranges_file"]
    folder = lexicon_dir(args.bank, args.name)
    print(
        f"{ranges['ranges']} jobs of at most {args.job_minutes} minutes: {folder / ranges['file']}"
    )
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.pass_name == "manifest":
            lexicon = {"sha256": args.lexicon_sha256, "parity": args.parity}
            manifest = manifest_pass(args.bank, args.name, lexicon, args.revision, args.passes)
            return 0 if manifest["status"] == "complete" else 3
        if args.pass_name in ("pilot", "replan"):
            return _plan_main(args)
        run = {
            "pass": args.pass_name,
            "lexicon": str(args.lexicon),
            "lexicon_sha256": args.lexicon_sha256,
            "first": args.first,
            "last": args.last,
            "device": args.device,
            "run_id": args.run_id,
            "stop_after": args.stop_after,
            "budget": {"chunk_gb": args.chunk_gb} if args.chunk_gb else {},
        }
        record = decode_pass(args.bank, args.name, run)
        return 4 if record["shards_left"] else 0
    except LexiconBankRefused as refused:
        print(f"REFUSED: {refused}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
