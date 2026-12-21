"""What a pass over a store that is already built has to check before it reads anything.

Two passes read a store after it was built and contrast what they read with a build at a mark:
``instance_views`` for invariant 7, the view of a store at a cut agreeing with a store built at
that cut, and ``prefix_invariance`` for invariant 6, what the store holds above the cut not
reaching the reading at all. They differ in what they do to the bytes and agree completely on
what has to hold first, and both of them held their own copy of these guards until this module.

Two copies of "is this build the store's?" can drift, and if they did the two invariants would
disagree for a reason that is not the store's, which is the one answer this line cannot afford
to misread. So the guards live here once, and each pass imports them.

**This module is outside the builder's import closure, and stays outside by construction.**
``manifest.builder_files`` walks that closure from the build entry point and records the sha256
of every file in it, and ``view.comparable_manifest`` has a store and the build of its view carry
the same ``revision`` and the same ``builder_files``. Anything the closure reaches changes the
builder of every store built afterwards and leaves the stores built before it unable to agree
with any new build of their own views. The only modules that import this one are the two passes,
and nothing in the closure imports either of them, so a file added here cannot reach the builder.
``tests/test_cluster_builder_files.py`` asserts that, from both entry points.

Standard library only: a guard that refuses a builder must not need the builder to load.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from protea.core.knowledge_presence.manifest import builder_files
from protea.core.knowledge_presence.store import Store


def sources_up_to(manifest: Mapping[str, Any], mark: int) -> list[dict[str, Any]]:
    """The sources of the snapshots up to ``mark``: the inputs a build at that mark reads."""
    return [source for source in manifest["sources"] if int(source["release"]) <= mark]


def is_the_same_build(candidate: Mapping[str, Any], store: Store, mark: int) -> bool:
    """Whether ``candidate``'s manifest is a complete build of ``store``'s inputs at ``mark``.

    The inputs are the sources, each naming its files by sha256, so two builds that agree on
    them read the same bytes. The builder is the revision and the builder files, which
    ``view.comparable_manifest`` compares anyway: a build that disagrees on either would be
    reported as differing from the store's view whatever its files said.
    """
    return (
        candidate.get("status") == "complete"
        and int(candidate.get("mark", -1)) == mark
        and int(candidate.get("format", 1)) == store.format
        and candidate.get("revision") == store.manifest["revision"]
        and candidate.get("builder_files") == store.manifest["builder_files"]
        and candidate.get("sources") == sources_up_to(store.manifest, mark)
    )


def built_already(root: Path, store: Store, mark: int) -> Path | None:
    """A build of ``store``'s inputs at ``mark`` already under ``root``, if one is there.

    A folder whose name begins with a dot is a build that was cut short, never a store.
    """
    if not root.is_dir():
        return None
    folders = sorted(path for path in root.iterdir() if path.is_dir() and path.name[:1] != ".")
    for folder in folders:
        manifest = folder / "manifest.json"
        if not manifest.is_file():
            continue
        if is_the_same_build(json.loads(manifest.read_text(encoding="utf-8")), store, mark):
            return folder
    return None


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


def refused(reason: str) -> int:
    """A refusal said on standard output and in the exit code, never as a traceback.

    A pass that is sent to a compute node reports in its log, and a traceback there says a
    defect of the pass where a refusal says a condition the run did not meet.
    """
    print(json.dumps({"status": "refused", "reason": reason}))
    return 2
