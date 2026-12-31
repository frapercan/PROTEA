"""Build an observation store on a cluster: every instance of a presence store, attributed.

The observation attribution job of the addendum's 8.3 (``deploy/cluster/observation_model.sh``)
runs this module with the builder code alone. From a knowledge presence store (of format 2
for the side reads; a store of format 1 is read too, its electronic and phylogenetic events
then ``unresolved``), the ontology history store of the same mark and
the cut axis of every instance (the obo file the presence store read for that cut's
snapshot, checked against the sha256 its manifest records), it observes each instance
(:func:`.reading.observe`): the attribution on the cut axis, the own-axis graph-only gains
counted by the ontology event that caused them (:mod:`.graph_only`), the instrument
history, the step states and the seam checks. Every axis is checked before the first
instance is read. Each instance's rows are written as soon as it is observed
(:class:`.files.StoreWriter`), and the store goes to ``OUT/<mark>/<manifest sha256>/``.

The processes are sized from a probe of the heaviest slices (``--processes sized``, the
default) or fixed; how each pass was sized, its probe's peak and this process's own peak
are written to standard error as they are known and recorded in the summary, so a request
for a larger store is sized from a measured run (the addendum's 8.3).

Every line of that running account is one JSON document stamped with the time it was
printed: what the run is of and the builder closure its manifest will record before the
first instance is read, then each pass's sizing and progress, then what each instance found
as soon as it is observed. That closure is read again as each instance is observed, so a
code directory that moved under the run is refused at the end of the instance it moved in
and not at the end of the run. Four instances take about eleven and a half hours and the
first of them about a hundred minutes, so a prediction for that instance is checked against
the log at minute 100 instead of against the summary at hour eleven and a half, and a build
that fails keeps the row groups of the instances it did observe
(:meth:`.files.StoreWriter.abandon`).

Exit 0 with a complete store, 2 when an input does not hold (a cut that is not a snapshot of
the presence store, an axis file that is not the one the store read, an ontology history
store of another mark, a builder closure that moved while the build ran). The summary is one
JSON document on standard output.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from protea.core.knowledge_presence._process_budget import own_peak_bytes
from protea.core.knowledge_presence.manifest import builder_files
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.knowledge_presence.sized_work import Report, Sizing
from protea.core.knowledge_presence.store import Store, open_store
from protea.core.observation_model.attribute import SLICE_SIZE, Request
from protea.core.observation_model.declared import declared_record
from protea.core.observation_model.files import (
    BUILDER_ENTRY_POINT,
    BUILDER_JOB,
    StoreWriter,
    file_sha256,
)
from protea.core.observation_model.ontology_steps import OntologySteps
from protea.core.observation_model.reading import NOT_READ, Observation, observe, vocabulary


class ObservationRefused(ValueError):
    """An input of the build that does not hold."""


def parse_axes(values: Sequence[str]) -> dict[int, Path]:
    """``CUT=OBO`` pairs, one per instance."""
    found = {}
    for value in values:
        cut, _, path = value.partition("=")
        if not cut.isdigit() or not path:
            raise ObservationRefused(f"--axis {value!r} is not CUT=OBO")
        found[int(cut)] = Path(path)
    return found


def checked_axis(store: Store, cut: int, path: Path) -> tuple[Any, str]:
    """The cut's axis, read from the obo file the presence store read for that snapshot."""
    sources = {int(s["release"]): s for s in store.manifest["sources"]}
    if cut not in sources:
        raise ObservationRefused(f"cut {cut} is not a snapshot of the presence store")
    sha = file_sha256(path)
    if sha != sources[cut]["obo_sha256"]:
        raise ObservationRefused(f"{path} is not the obo file the presence store read for {cut}")
    return read_end_ontology(path), sha


def processes(value: str) -> int | None:
    """``sized`` (None: sized from a probe) or a positive number of processes."""
    if value == "sized":
        return None
    if not value.isdigit() or int(value) < 1:
        raise argparse.ArgumentTypeError(f"{value!r} is not 'sized' or a positive count")
    return int(value)


class Progress:
    """What the passes of one instance tell: each sizing, the progress every tenth, the time.

    The instance's own wall time is read from a clock that only moves forward, so it is a
    measured duration and not the difference of two wall-clock stamps, which a clock
    correction or a change of daylight saving would move under an eleven-hour run.
    """

    def __init__(self, cut: int) -> None:
        self.cut = cut
        self.started = time.monotonic()
        self.sizings: list[dict[str, Any]] = []

    def seconds(self) -> float:
        """How long this instance has been read, measured, in seconds."""
        return round(time.monotonic() - self.started, 1)

    def sized(self, sizing: Sizing) -> None:
        self.sizings.append(asdict(sizing))
        _tell({"instance": self.cut, "sized": asdict(sizing)})

    def piece(self, done: int, total: int, largest: int | None) -> None:
        if done == total or done % max(1, total // 10) == 0:
            _tell({"instance": self.cut, "done": done, "of": total, "largest_peak": largest})

    def report(self) -> Report:
        return Report(on_sized=self.sized, on_slice=self.piece)


def _tell(document: dict[str, Any]) -> None:
    """One line of the build's running account, stamped with the time it was printed.

    The stamp is read from the clock here, never carried in and never computed from another
    reading, and the document cannot overwrite it. It is in UTC with its offset written out,
    which is the form the rest of the package stamps its own runs with: a run of eleven and a
    half hours crosses midnight and can cross a change of daylight saving, and a local stamp
    would then repeat an hour and stop sorting, while this one sorts lexicographically. Its
    key sorts before every other key these documents carry, so each line begins with its time.
    """
    at = datetime.now(UTC).isoformat(timespec="milliseconds")
    print(json.dumps({**document, "at": at}, sort_keys=True), file=sys.stderr, flush=True)


def store_inputs(
    store: Store, ontology: OntologySteps, checked: Mapping[int, tuple[Any, str]]
) -> dict[str, Any]:
    """What the build reads, each by its sha256; the manifest's ``inputs``.

    Every field of it is known before a byte of data is read, so the opening line of the log
    and the manifest written eleven and a half hours later are the same object.
    """
    return {
        "knowledge_presence_manifest_sha256": store.folder.name,
        "ontology_history_manifest_sha256": ontology.manifest_sha256,
        "axis_obo_sha256": {str(cut): sha for cut, (_axis, sha) in sorted(checked.items())},
    }


def code_at_the_start(code_dir: Path) -> dict[str, Any]:
    """The three code fields of the manifest, read BEFORE the first instance (invariant 28).

    The manifest must name the closure the build ran with. Read at the end instead, it names
    the state of the code directory eleven and a half hours later, and this build runs against
    a checkout that moves on every merge, so a store would claim a closure it was not built
    by. Read here, it is told at minute 0, compared again as each instance is observed
    (:func:`closure_that_moved`, called from the loop so a move is refused about a hundred
    minutes in rather than eleven and a half hours in) and recorded as it was. The declared
    tables and the vocabulary are literals of files inside that closure, so all three fields
    are statements about the running code. The three readings cost under a second together
    and read no data.
    """
    return {
        "declared": declared_record(),
        "vocabulary": vocabulary(),
        "builder_files": builder_files(code_dir, entry_point=BUILDER_ENTRY_POINT, job=BUILDER_JOB),
    }


def closure_that_moved(code_dir: Path, at_start: Mapping[str, Any]) -> list[str]:
    """Each builder file that is not what it was when the build started; empty when none is.

    What decides is the comparison of the two readings of the code directory, and nothing
    else, so a build is refused whenever the closure it would record is not the one it started
    from. The whole reading is compared and not only the recorded names, and the three ways
    two readings can differ are every way two mappings can: a file whose bytes changed, a file
    that ENTERED the closure (an import added) and a file that LEFT it (an import dropped, or
    the file removed). The last two are as much another builder as the first, by the same
    argument, and a walk of the recorded names against the directory
    (:func:`~protea.core.knowledge_presence.manifest.builder_files_disagreements`, which the
    platform's loader of declared stores reads a deployed revision with) can see neither.
    The words are this comparison's own for the same reason: both readings are of the SAME
    directory at two times, so a deployed revision that differs from a store's builder is not
    what happened and would send the operator looking for a second revision to compare
    against. The sha256 each file was read with at the start is in the opening line of the
    log, so its name is enough to find what moved.
    """
    now = builder_files(code_dir, entry_point=BUILDER_ENTRY_POINT, job=BUILDER_JOB)
    started: Mapping[str, str] = at_start["builder_files"]
    moved = [
        f"{name}: its bytes are not the bytes read at the start"
        for name in sorted(set(now) & set(started))
        if now[name] != started[name]
    ]
    moved += [
        f"{name}: it entered the builder's closure" for name in sorted(set(now) - set(started))
    ]
    moved += [f"{name}: it left the builder's closure" for name in sorted(set(started) - set(now))]
    return moved


def refuse_a_closure_that_moved(code_dir: Path, at_start: Mapping[str, Any]) -> None:
    """Refuse the build when a builder file is not what it was when the build started.

    Called as EACH instance is observed and never once at the end. Read once after the last
    instance, the one error this account adds a detector for would be the one error reported
    only at hour eleven and a half, in the change whose whole purpose is reporting errors at
    minute 100. The trigger is routine and not remote: the code directory of every measured
    run is the development deploy checkout, which moves on every merge and moved six times on
    one day, and one measured build started 67 seconds after a move. A reading of the closure
    is about 0.1 s and this loop runs four times, so the detector costs under half a second of
    an eleven-and-a-half-hour run, and a move at minute 30 costs the instance in flight instead
    of the whole run: the rows of the instances observed before it are kept and their path told
    (:func:`keep_what_was_written`).

    Refused and not warned. If the code moved then one instance was observed by one builder and
    the next by another, and no manifest can say that a store's rows are of two revisions, so
    there is nothing honest to write. The last instance's check is the one the old end-of-run
    check was: nothing but the record's assembly runs between it and the manifest.
    """
    moved = closure_that_moved(code_dir, at_start)
    if moved:
        raise ObservationRefused(
            "a file of the builder's code directory changed while the build ran "
            "(invariant 28): " + "; ".join(moved)
        )


def keep_what_was_written(writer: StoreWriter, instances: Mapping[str, Any]) -> None:
    """The rows of every instance observed, kept under a name that says so, and where they are.

    This is the build's failure path, and it runs with the failure in flight, so nothing in it
    may raise: an exception from here would REPLACE the one that caused it, which is how a
    refusal (exit 2, with its reason on standard output) becomes a failure of an unknown kind
    (exit 1, with a traceback) to the job that reads them. Both ways it can happen are
    reachable. The rename raises when the staging folder is already gone, which an interrupt
    between :meth:`.files.StoreWriter.finish`'s rename and its return leaves behind; the close
    raises when the disk filled in hour ten, which is the failure that brought the build here
    in the first place.

    The order is the operator's. The folder is renamed first, because a rename allocates
    nothing and marks the rows even on a full disk; its path is told next, by the writer, from
    between the rename and the close; and the footers are written last, because an operator who
    knows where the rows are can finish the job by hand, while footers they cannot find are
    worth nothing. A step that raises is told as ``trouble`` on a line that carries the path
    again, so a reader of the log finds the path under ``kept`` whichever step failed, and
    knows that files whose footers were never written cannot be read at all. Telling that line
    is itself allowed to fail and be dropped, because the failure it would report is a full
    disk as often as not, and a disk with no room for a footer has none for a line of log
    either: what the operator must not lose to it is the exception on its way out.
    """
    kept: dict[str, Any] = {"instances_kept": sorted(instances, key=int)}
    try:
        writer.abandon(say_where=lambda folder: _tell({**kept, "kept": str(folder)}))
    except BaseException as trouble:
        with suppress(BaseException):
            _tell(
                {
                    **kept,
                    "kept": str(writer.staging),
                    "trouble": f"{type(trouble).__name__}: {trouble}",
                }
            )


def pairs_by_population_and_class(rows: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, int]]:
    """One instance's attributed pairs, per population and primary class.

    This is the grain at which a prediction of what a rule change moves is written and checked
    (``herramientas/predice-reclasificacion.py``): a rule that only reclassifies moves known
    pairs from one primary class to another, per instance and population, over both frames
    together, and the two populations are never summed. The review list the manifest carries
    is of the training population alone and of two classes alone, so it cannot check a
    prediction about the population every reading is read on, nor about where the pairs went.
    Pairs and not proteins: a protein is counted once per cell, so adding cells up would count
    one protein many times over, while pairs add.
    """
    found: dict[str, Counter[str]] = defaultdict(Counter)
    for row in rows:
        found[row["population"]][row["primary_class"]] += row["pairs"]
    return {population: dict(counts) for population, counts in sorted(found.items())}


def instance_summary(observation: Observation, progress: Progress) -> dict[str, Any]:
    """What one finished instance is reported as, in the log and in the summary alike.

    One document and two destinations: the line written the moment an instance is observed is
    the very block the final summary carries, so what an operator reads at minute 100 cannot
    drift from what the build reports at hour eleven and a half. Beside the review numbers it
    holds the pairs per population and primary class, which a prediction for the first
    instance is written at, the instance's own measured duration, and the protein-steps of its
    cut-axis pass, each comparable across instances and across runs as what it is. They are not
    a rate and dividing one by the other is not a cost per protein-step: ``seconds`` spans the
    cut-axis pass, the own-axis pass and the write, while ``cut_axis_protein_steps`` counts the
    cut-axis pass alone, which is the only frame whose blocks are counted (``tally.blocks`` is
    accumulated in :mod:`.attribute` and :mod:`.graph_only` never touches it). The own-axis
    pass is measured at about nine tenths of the cut-axis pass, so the quotient is about 1.9
    times the true cost per protein-step and a wall clock projected from it is as wrong.
    """
    review = observation.record["review"]
    return {
        "seconds": progress.seconds(),
        "cut_axis_protein_steps": sum(step["at_risk"] for step in observation.record["steps"]),
        "unattributed_pairs": review["unattributed_pairs"],
        "unresolved_pairs": review["unresolved_pairs"],
        "unabsorbed_seams": observation.record["seams"]["unabsorbed"],
        "pairs_by_population_and_class": pairs_by_population_and_class(
            observation.tables["attribution_counts.parquet"]
        ),
        "sizings": progress.sizings,
        "own_peak_bytes": own_peak_bytes(),
    }


def opening(
    args: argparse.Namespace,
    inputs: Mapping[str, Any],
    at_start: Mapping[str, Any],
    writer: StoreWriter,
) -> dict[str, Any]:
    """What this run is of, told before the first instance is read.

    Everything here is known before a byte of data is read, so the first seconds of the log
    say what the run will claim after eleven and a half hours: which instances, which stores,
    which revision, how many processes, where its files are being staged and how many files
    its closure holds. ``running_builder`` is the file THIS process imported, which
    ``code_dir`` is hashed from but need not hold: a run whose import path resolved elsewhere
    would record a closure it did not run with, which has happened here before. It is reported
    and not refused, because a test legitimately hashes a tree it did not import from.
    """
    return {
        "instances": sorted(int(cut) for cut in inputs["axis_obo_sha256"]),
        "inputs": inputs,
        "revision": args.revision,
        "job_id": args.job_id,
        "code_dir": str(args.code_dir),
        "running_builder": str(Path(__file__).resolve()),
        "builder_files": len(at_start["builder_files"]),
        "processes": args.processes or "sized",
        "slice_size": args.slice_size,
        "staging": str(writer.staging),
        "unfinished_before": writer.unfinished_before,
    }


def _arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--store", type=Path, required=True)
    parser.add_argument("--ontology-history", type=Path, required=True)
    parser.add_argument("--axis", action="append", default=[], required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--code-dir", type=Path, required=True)
    parser.add_argument("--job-id", default="")
    parser.add_argument("--processes", type=processes, default=None)
    parser.add_argument("--slice-size", type=int, default=SLICE_SIZE)
    return parser.parse_args(argv)


def build(args: argparse.Namespace) -> dict[str, Any]:
    """Every instance observed and the store written; the summary."""
    store = open_store(args.store)
    ontology = OntologySteps(args.ontology_history)
    if int(ontology.store.mark) != store.mark:
        raise ObservationRefused(
            f"the ontology history store is of mark {ontology.store.mark}, the presence "
            f"store of mark {store.mark}"
        )
    checked = {cut: checked_axis(store, cut, path) for cut, path in parse_axes(args.axis).items()}
    inputs = store_inputs(store, ontology, checked)
    at_start = code_at_the_start(args.code_dir)
    writer = StoreWriter(args.out, store.mark)
    _tell({"start": opening(args, inputs, at_start, writer)})
    _tell({"code_at_the_start": at_start})
    instances: dict[str, dict[str, Any]] = {}
    summary: dict[str, dict[str, Any]] = {}
    try:
        for cut, (axis, _sha) in sorted(checked.items()):
            progress = Progress(cut)
            request = Request(store, axis, cut, ontology, args.processes, args.slice_size)
            observation = observe(request, report=progress.report())
            writer.add(observation.tables)
            instances[str(cut)] = observation.record
            summary[str(cut)] = instance_summary(observation, progress)
            _tell({"instance": cut, "observed": summary[str(cut)]})
            del observation
            refuse_a_closure_that_moved(args.code_dir, at_start)
        record = {
            "knowledge_presence": store.folder.name,
            "ontology_history": ontology.manifest_sha256,
            "inputs": inputs,
            **at_start,
            "not_read": NOT_READ,
            "instances": instances,
            "revision": args.revision,
            "job_id": args.job_id,
        }
        folder = writer.finish(record)
    except BaseException:
        keep_what_was_written(writer, instances)
        raise
    return {
        "status": "complete",
        "store": str(folder),
        "manifest_sha256": folder.name,
        "instances": summary,
    }


def main(argv: Sequence[str] | None = None) -> int:
    try:
        summary = build(_arguments(argv))
    except ObservationRefused as refused:
        print(json.dumps({"status": "refused", "reason": str(refused)}))
        return 2
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())


__all__ = [
    "ObservationRefused",
    "Progress",
    "build",
    "checked_axis",
    "closure_that_moved",
    "code_at_the_start",
    "instance_summary",
    "keep_what_was_written",
    "main",
    "opening",
    "pairs_by_population_and_class",
    "parse_axes",
    "processes",
    "refuse_a_closure_that_moved",
    "store_inputs",
]
