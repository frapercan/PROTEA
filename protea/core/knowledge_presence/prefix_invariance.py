"""Invariant 6: what a store holds above a cut is not read at the cut.

An instance at cut ``c`` reads the store through a view, and :mod:`.view` takes that view by
clearing every presence bit after ``c``. Invariant 6 is the stronger claim: the bits above the
cut may hold **any** value, not only zero, and the reading at ``c`` must not change. Clearing is
the weak form of it, and the form the build job already answers as part of invariant 7, so a
store can pass invariant 7 at every mark and still leave this unread.

This pass answers it by mutation. For a mark it writes a copy of each content file whose bits
above the cut carry a declared pattern, takes the view of that copy at the cut with
:func:`protea.core.knowledge_presence.view.view_file`, and contrasts the sha256 with the file of
a store **built** at that mark. A pattern passes when the mutated store's view hashes exactly as
the build's file: the bits above the cut then provably did not reach the reading.

**Why the copy is written instead of mutating and viewing in one pass.** Composing the mutation
with the view in memory would halve the reading and writing, and it would mean re-implementing
how a view is taken. A divergence in that copy would read as ``differs`` and the pass would be
reporting its own defect as the store's. ``view_file`` takes a path, so a mutated file on disk
is viewed by exactly the code that views the store, unchanged. In a pass whose whole purpose is
not to re-implement what it checks, that is worth the extra pass over the bytes.

**The patterns** (:data:`PATTERNS`) are declared and deterministic, never drawn: a draw would
have to carry its seed in the record for the reading to be repeatable, and three stated patterns
cover more than one draw does. ``ones`` sets every bit above the cut, the maximal perturbation,
where every later snapshot claims every key. ``alternating`` sets the ``0xAAAA...`` pattern, so a
defect that depends on a bit pattern rather than on a bit count is reached. ``complement`` sets
each word's own bits inverted, so a defect that depends on the correlation between a row's low
and high words is reached. ``cleared``, which is what the view itself does, is not among them:
invariant 7 already reads it.

**What is mutated, and what is not.** The thirteen content files that carry presence words are
mutated, and the word columns are discovered from each file's own schema (a ``uint64`` column
pair whose names end in ``_low`` and ``_high``), never from a list kept here, which could drift
from the builder's. ``gaf_presence.parquet`` carries two such pairs and both are mutated.
``members.parquet`` has no words and carries a run instead, so its mutation is its own: every run
that starts at or before the cut is extended to the store's last ordinal, which
:func:`protea.core.knowledge_presence.view._members_view` must clip back. The remaining six files
are keyed by a snapshot or an ordinal, so what sits above the cut in them is whole rows, which
the view drops; that dropping is what invariant 7 already contrasts against a build with no such
rows at all, and inventing rows above a cut would test row insertion and not the reading of a
prefix.

**Outside the builder's import closure, on purpose.**
:func:`protea.core.knowledge_presence.manifest.builder_files` records the sha256 of every file in
the builder's closure, and a store and the build of its view must carry the same revision and the
same builder files for any of this to mean anything. This module imports ``view`` and ``store``
and nothing in the closure imports it, so adding it leaves every store's builder untouched; a
test asserts it. The pass refuses outright a builder that is not the store's.

**The record** is written beside the store, like the build job's own, and is **merged** rather
than replaced: a run that reads one mark updates that mark and leaves the others as they were.
A pass that reads less than an earlier one must not be able to shorten its record.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.knowledge_presence.build import build_store, request_from_list
from protea.core.knowledge_presence.keys import KeyRefused
from protea.core.knowledge_presence.manifest import (
    StoreUnverified,
    builder_files,
    content_files_of,
)
from protea.core.knowledge_presence.ontology_files import OboRefused
from protea.core.knowledge_presence.snapshots import StoreRefused
from protea.core.knowledge_presence.spill import ROW_GROUP_ROWS, RowGroups
from protea.core.knowledge_presence.store import Store, open_store
from protea.core.knowledge_presence.view import mask_words, view_file

#: Every bit of a presence word.
WHOLE_WORD: Final[int] = (1 << 64) - 1
#: The alternating pattern, as a word.
ALTERNATING: Final[int] = 0xAAAAAAAAAAAAAAAA
#: The patterns the bits above a cut are set to. ``complement`` is the row's own word inverted
#: and so has no constant; the others are the constant each word above the cut is filled with.
PATTERNS: Final[tuple[str, ...]] = ("ones", "alternating", "complement")
#: The record this pass writes beside the store, as the build job writes its own.
RECORD_SUFFIX: str = ".prefix-invariance.json"
#: The file whose runs stand in for its presence words, and the column its mutation raises.
RUN_FILE: Final[str] = "members.parquet"


def word_columns(schema: pa.Schema) -> list[tuple[str, str]]:
    """The presence word pairs of ``schema``, read from the schema and not from a list here."""
    names = {field.name for field in schema if field.type == pa.uint64()}
    pairs = []
    for name in sorted(names):
        if not name.endswith("_low"):
            continue
        high = f"{name[: -len('_low')]}_high"
        if high in names:
            pairs.append((name, high))
    return pairs


def _filled(column: pa.Array, above: int, pattern: str) -> pa.Array:
    """``column``'s bits in ``above`` set to ``pattern``, the rest of each word untouched.

    Every constant is a word of its own type. Against a Python integer pyarrow reads the pair as
    signed and casts the column, which refuses any word whose top bit is set, that is any row
    present at ordinal 63 or 127 (the same trap ``view._masked`` documents).
    """
    keep = pa.scalar(WHOLE_WORD ^ above, pa.uint64())
    kept = pc.bit_wise_and(column, keep)
    if pattern == "complement":
        raised = pc.bit_wise_and(pc.bit_wise_not(column), pa.scalar(above, pa.uint64()))
    else:
        constant = WHOLE_WORD if pattern == "ones" else ALTERNATING
        raised = pa.scalar(constant & above, pa.uint64())
    return pc.bit_wise_or(kept, raised)


def mutate_words(table: pa.Table, ordinal: int, pattern: str) -> pa.Table:
    """``table`` with every presence bit above ``ordinal`` set to ``pattern``."""
    low_mask, high_mask = mask_words(ordinal)
    above = {"_low": WHOLE_WORD ^ low_mask, "_high": WHOLE_WORD ^ high_mask}
    for low, high in word_columns(table.schema):
        for name, suffix in ((low, "_low"), (high, "_high")):
            index = table.schema.get_field_index(name)
            filled = _filled(table.column(name), above[suffix], pattern)
            table = table.set_column(index, name, filled)
    return table


def mutate_runs(table: pa.Table, ordinal: int, last_ordinal: int) -> pa.Table:
    """Every member run that reaches ``ordinal`` extended to ``last_ordinal``.

    A run has no bits above the cut; what it has is an end beyond it, and the view must clip that
    end back. Two runs are left exactly as they are, and both for the same reason, that what
    would be moved is not above the cut:

    * a run starting after the cut, which the view drops whatever its end, so moving it would
      test which rows a view keeps and not what it reads;
    * a run **ending before** the cut, whose end is itself state at or below the cut: raising it
      would add membership at the ordinals between that end and the cut, which the view is right
      to keep, and the reading would differ because the mutation was the illegal one.
    """
    index = table.schema.get_field_index("last")
    field = table.schema.field(index).type
    cut = pa.scalar(ordinal, field)
    reaches = pc.and_(
        pc.less_equal(table.column("first"), cut), pc.greater_equal(table.column("last"), cut)
    )
    extended = pc.if_else(reaches, pa.scalar(last_ordinal, field), table.column("last"))
    return table.set_column(index, "last", extended.cast(field))


def mutated_copy(source: Path, target: Path, ordinal: int, pattern: str, last: int) -> Path:
    """A copy of ``source`` whose state above ``ordinal`` carries ``pattern``; its path."""
    reader = pq.ParquetFile(source)
    schema = reader.schema_arrow
    writer = RowGroups(target, schema, ROW_GROUP_ROWS)
    for batch in reader.iter_batches(batch_size=ROW_GROUP_ROWS):
        table = pa.Table.from_batches([batch])
        if source.name == RUN_FILE:
            table = mutate_runs(table, ordinal, last)
        else:
            table = mutate_words(table, ordinal, pattern)
        writer.write(table)
    writer.close()
    return target


def files_to_mutate(store: Store) -> list[str]:
    """The content files this pass mutates: those with presence words, and the run file."""
    names = []
    for name in content_files_of(store.format):
        path = store.folder / name
        if name == RUN_FILE or word_columns(pq.ParquetFile(path).schema_arrow):
            names.append(name)
    return names


def compare_mutation(store: Store, build: Store, work: Path, pattern: str) -> dict[str, Any]:
    """One pattern at ``build``'s mark: every mutated file's view against the build's file."""
    mark = build.mark
    ordinal = store.ordinal(mark)
    last = len(store.snapshots) - 1
    folder = work / f"mutation-{mark}-{pattern}"
    folder.mkdir(parents=True, exist_ok=True)
    files: dict[str, dict[str, str]] = {}
    try:
        for name in files_to_mutate(store):
            copy = mutated_copy(store.folder / name, folder / name, ordinal, pattern, last)
            viewed = folder / f"view-{name}"
            files[name] = {
                "view": view_file(copy, ordinal, viewed),
                "build": build.manifest["files"][name],
            }
            copy.unlink(missing_ok=True)
            viewed.unlink(missing_ok=True)
    finally:
        _remove(folder)
    equal = all(entry["view"] == entry["build"] for entry in files.values())
    return {
        "mark": mark,
        "pattern": pattern,
        "ordinal": ordinal,
        "files": files,
        "files_compared": len(files),
        "disagreeing": sorted(n for n, e in files.items() if e["view"] != e["build"]),
        "status": "equal" if equal else "differs",
    }


def _remove(folder: Path) -> None:
    """``folder`` and what is left in it, without failing on what is already gone."""
    if not folder.exists():
        return
    for path in sorted(folder.iterdir()):
        path.unlink(missing_ok=True)
    folder.rmdir()


def marks_the_store_lacks(store: Store, marks: Sequence[int]) -> list[int]:
    """The marks that are not snapshots of ``store``: a view is read at a snapshot it holds."""
    held = {snapshot.release for snapshot in store.snapshots}
    return [mark for mark in marks if mark not in held]


def builder_disagreements(store: Store, revision: str, code_dir: Path) -> list[str]:
    """Why the builder given is not the one that built ``store``, if it is not."""
    said = []
    if store.manifest["revision"] != revision:
        said.append(f"the store was built at revision {store.manifest['revision']}, not {revision}")
    files, recorded = builder_files(code_dir), store.manifest["builder_files"]
    if files != recorded:
        named = sorted(set(files) ^ set(recorded)) or sorted(
            name for name, sha in files.items() if recorded.get(name) != sha
        )
        said.append(f"the builder files under {code_dir} are not the store's: {named[:5]}")
    return said


def built_already(root: Path, store: Store, mark: int) -> Path | None:
    """A build of ``store``'s own inputs at ``mark`` already on disk, if there is one."""
    if not root.is_dir():
        return None
    for folder in sorted(root.iterdir()):
        if folder.name.startswith("."):
            continue
        manifest = folder / "manifest.json"
        if not manifest.is_file():
            continue
        candidate = json.loads(manifest.read_text(encoding="utf-8"))
        sources = [s for s in store.manifest["sources"] if int(s["release"]) <= mark]
        if (
            candidate.get("status") == "complete"
            and int(candidate.get("mark", -1)) == mark
            and int(candidate.get("format", 1)) == store.format
            and candidate.get("revision") == store.manifest["revision"]
            and candidate.get("builder_files") == store.manifest["builder_files"]
            and candidate.get("sources") == sources
        ):
            return folder
    return None


def merged_record(target: Path, marks: dict[str, Any], store: Store, job: str | None) -> dict:
    """The record on disk with ``marks`` written over its own: a narrow run never shortens it."""
    held: dict[str, Any] = {}
    if target.is_file():
        earlier = json.loads(target.read_text(encoding="utf-8"))
        held = dict(earlier.get("marks", {}))
    held.update(marks)
    statuses = {entry["status"] for entry in held.values()}
    return {
        "store": store.folder.name,
        "format": store.format,
        "revision": store.manifest["revision"],
        "job_id": job,
        "patterns": list(PATTERNS),
        "marks": held,
        "status": "equal" if statuses == {"equal"} else "differs",
    }


def compare_marks(
    store: Store, args: argparse.Namespace, marks: Sequence[int], patterns: Sequence[str]
) -> dict[str, Any]:
    """Every mark and pattern read, the builds on disk reused; the record, merged and written."""
    views_out = Path(args.views_out or Path(args.out) / "instance-views")
    read: dict[str, Any] = {}
    for mark in sorted(marks):
        request = request_from_list(args.snapshots, args, mark=mark)
        request = replace(
            request, out_root=views_out / str(mark), work=Path(args.work) / f"view-{mark}"
        )
        found = built_already(request.out_root, store, mark)
        reused = found is not None
        if found is None:
            found, _ = build_store(request)
        print(f"mark {mark}: {'reused' if reused else 'built'} {found.name}", file=sys.stderr)
        build = open_store(found, allow_refused=True)
        by_pattern = {}
        for pattern in patterns:
            compared = compare_mutation(store, build, Path(args.work), pattern)
            print(f"mark {mark}, {pattern}: {compared['status']}", file=sys.stderr)
            by_pattern[pattern] = compared
        statuses = {entry["status"] for entry in by_pattern.values()}
        read[str(mark)] = {
            "build": build.folder.name,
            "reused": reused,
            "job_id": args.job_id,
            "revision": store.manifest["revision"],
            "patterns": by_pattern,
            "status": "equal" if statuses == {"equal"} else "differs",
        }
    target = store.folder.parent / f"{store.folder.name}{RECORD_SUFFIX}"
    record = merged_record(target, read, store, args.job_id)
    target.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return record


def refused(reason: str) -> int:
    """A refusal is an answer: the reason on stdout, as the build job writes it, and exit 2."""
    print(json.dumps({"status": "refused", "reason": reason}))
    return 2


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m protea.core.knowledge_presence.prefix_invariance"
    )
    parser.add_argument("--store", required=True, type=Path, help="the store whose bits are set")
    parser.add_argument(
        "--snapshots", required=True, type=Path, help="the list the store was built from"
    )
    parser.add_argument("--out", required=True, help="the knowledge-presence root")
    parser.add_argument("--work", required=True, help="a working folder, emptied as it goes")
    parser.add_argument("--revision", required=True, help="the revision the STORE was built at")
    parser.add_argument("--code-dir", default=".", help="the code the builder files are read from")
    parser.add_argument("--job-id", default=None, help="the job this reading was made by")
    parser.add_argument("--view-marks", required=True, help="the marks to read, comma separated")
    parser.add_argument("--views-out", default=None, help="where the builds at those marks are")
    parser.add_argument(
        "--patterns",
        default=",".join(PATTERNS),
        help=f"the patterns the bits above a cut carry, comma separated, of {PATTERNS}",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    marks = [int(mark) for mark in args.view_marks.split(",")]
    patterns = [name.strip() for name in args.patterns.split(",") if name.strip()]
    unknown = [name for name in patterns if name not in PATTERNS]
    if unknown or not patterns:
        return refused(f"the patterns {unknown or patterns} are not among {list(PATTERNS)}")
    try:
        store = open_store(Path(args.store))
    except StoreUnverified as cannot:
        return refused(str(cannot))
    said = builder_disagreements(store, args.revision, Path(args.code_dir))
    lacked = marks_the_store_lacks(store, marks)
    if lacked:
        said.append(f"the store has no snapshot at {lacked}, so it has no view there")
    if said:
        return refused("; ".join(said))
    try:
        record = compare_marks(store, args, marks, patterns)
    except (StoreRefused, KeyRefused, OboRefused, StoreUnverified) as cannot:
        return refused(str(cannot))
    print(
        json.dumps(
            {
                "prefix_invariance": record["status"],
                "store": record["store"],
                "marks": sorted(int(mark) for mark in record["marks"]),
                "patterns": patterns,
            },
            sort_keys=True,
        )
    )
    return 0 if record["status"] == "equal" else 4


if __name__ == "__main__":
    sys.exit(main())
