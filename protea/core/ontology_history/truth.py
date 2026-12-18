"""The truth view of every paired release and its checks (addendum 2.7, invariant 30).

**The truth view is the platform's own projection, unchanged:**
:func:`protea.core.knowledge_presence.ontology_files.end_ontology` (live terms with their
aspect, ``is_a`` and ``part_of`` pairs between two live terms of one aspect, ``alt_id`` and
``replaced_by``, one step each; ``consider`` never followed). Only the truth view is
derived; the regulates family is never read for truth.

**Its source per release:** the published ``go-basic.obo`` where the folder holds one, the
full ``go.obo`` otherwise (the folders before 2013-04-01, decision B4). The function is the
same for both files.

**Validation, per release:**

1. go-basic and go.obo with one data-version (compared by the date each states, so the
   bare and the ``releases/`` forms of one date agree): the canonical sha256 of the two
   views is equal (``equal``), or the folder holds two builds that the release stamped
   alike and the difference is counted and the folder named in the manifest
   (``two_builds_one_data_version``, decision B15). GO's release of 2017-03-31 is the one
   such folder in the published history: a term created at 14:45:01Z on the release's own
   day is in its go.obo and not in its go-basic.obo, so the two files straddle that minute
   and the earlier build, go-basic, is the truth view, which is also the file the photo of
   that release was scored against;
2. two data-versions in one folder (2013-04-01 holds builds of 2013-03-31 and 2013-03-28):
   both views kept, their differences counted, the go-basic view is the truth view
   (``not_comparable``);
3. before go-basic: structural checks, no cycle, every live term reaches its aspect's root,
   every ``replaced_by`` target live (``structural``); a cycle or a live term that reaches
   no root refuses the build, a ``replaced_by`` target not live is counted;
4. at every release, continuity: the differences between consecutive truth views (terms
   and pairs added and removed) are counted like any step's events.

The canonical sha256 of a view (:func:`view_sha256`) is also what the platform's loaded
ontologies are checked against: the store's view of a loaded release equals the
database's (``tests/test_the_store_truth_view_equals_the_loaded_ontology_pg.py``).

Standard library only.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from protea.core._end_ontology import EndOntology
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.ontology_history.dating import own_date

#: The verdict of a folder whose two files are two builds the release stamped alike
#: (decision B15). A release in this state refuses unless releases_with_two_builds.tsv
#: declares it, which is what the refusal before B15 protected.
TWO_BUILDS: Final[str] = "two_builds_one_data_version"
#: The root of each aspect.
ROOTS: Final[dict[str, str]] = {"P": "GO:0008150", "F": "GO:0003674", "C": "GO:0005575"}


class TruthViewRefused(ValueError):
    """A release whose truth view fails its check."""


def view_sha256(view: EndOntology) -> str:
    """The canonical sha256 of a truth view: its four parts, sorted, as JSON."""
    record = {
        "live": sorted(view.live.items()),
        "parents": sorted((child, sorted(found)) for child, found in view.parents.items()),
        "alt_ids": sorted(view.alt_ids.items()),
        "replaced_by": sorted(view.replaced_by.items()),
    }
    return hashlib.sha256(json.dumps(record, separators=(",", ":")).encode("utf-8")).hexdigest()


def pairs(view: EndOntology) -> set[tuple[str, str]]:
    return {(child, parent) for child, found in view.parents.items() for parent in found}


def _has_cycle(view: EndOntology) -> bool:
    state: dict[str, int] = {}
    for start in view.live:
        if state.get(start):
            continue
        stack = [(start, iter(sorted(view.parents.get(start, ()))))]
        state[start] = 1
        while stack:
            node, parents = stack[-1]
            parent = next(parents, None)
            if parent is None:
                state[node] = 2
                stack.pop()
            elif state.get(parent) == 1:
                return True
            elif not state.get(parent):
                state[parent] = 1
                stack.append((parent, iter(sorted(view.parents.get(parent, ())))))
    return False


def _reaching_roots(view: EndOntology) -> set[str]:
    """Every live term with a path of pairs up to its aspect's root."""
    children: dict[str, set[str]] = {}
    for child, parent in pairs(view):
        children.setdefault(parent, set()).add(child)
    reached = {root for root in ROOTS.values() if root in view.live}
    todo = list(reached)
    while todo:
        node = todo.pop()
        for child in children.get(node, ()):
            if child not in reached:
                reached.add(child)
                todo.append(child)
    return reached


def structure(view: EndOntology) -> dict[str, int]:
    """The structural checks of a view, as counts."""
    return {
        "cycles": int(_has_cycle(view)),
        "live_not_reaching_root": len(set(view.live) - _reaching_roots(view)),
        "replaced_by_not_live": sum(1 for t in view.replaced_by.values() if t not in view.live),
    }


def _difference(old: EndOntology, new: EndOntology) -> dict[str, int]:
    old_pairs, new_pairs = pairs(old), pairs(new)
    return {
        "live_added": len(set(new.live) - set(old.live)),
        "live_removed": len(set(old.live) - set(new.live)),
        "pairs_added": len(new_pairs - old_pairs),
        "pairs_removed": len(old_pairs - new_pairs),
    }


def one_data_version(go_obo: str, go_basic: str) -> bool:
    """Whether two data-versions as written name one build: by their dates where both parse."""
    dates = own_date([go_obo]), own_date([go_basic])
    if dates[0] is not None and dates[1] is not None:
        return dates[0] == dates[1]
    return go_obo == go_basic


@dataclass(frozen=True)
class TruthCheck:
    """One release's truth view and its check."""

    view: EndOntology
    record: dict[str, Any]


def check_release(
    go_obo: Path, go_basic: Path | None, data_versions: tuple[str, str]
) -> TruthCheck:
    """The truth view of one release and its check record; a failed check refuses."""
    full = read_end_ontology(go_obo)
    full_sha = view_sha256(full)
    record: dict[str, Any] = {
        "go_obo_view_sha256": full_sha,
        "go_basic_view_sha256": "",
        "go_obo_data_version": data_versions[0],
        "go_basic_data_version": data_versions[1],
    }
    if go_basic is None:
        found = structure(full)
        if found["cycles"] or found["live_not_reaching_root"]:
            raise TruthViewRefused(f"{go_obo}: the go.obo view fails its structure {found}")
        view = full
        record.update({"source": "go.obo", "verdict": "structural", **found})
    else:
        basic = read_end_ontology(go_basic)
        basic_sha = view_sha256(basic)
        record["go_basic_view_sha256"] = basic_sha
        if full_sha == basic_sha:
            verdict = "equal"
        elif one_data_version(*data_versions):
            verdict = TWO_BUILDS
        else:
            verdict = "not_comparable"
        view = basic
        record.update({"source": "go-basic", "verdict": verdict, **structure(basic)})
        record.update({f"go_obo_to_go_basic_{k}": v for k, v in _difference(full, basic).items()})
    record.update({"view_sha256": view_sha256(view), "live_terms": len(view.live)})
    record["pairs"] = len(pairs(view))
    return TruthCheck(view, record)


def continuity(previous: EndOntology | None, current: EndOntology) -> dict[str, int]:
    """The differences between a release's truth view and the previous release's."""
    if previous is None:
        return {"live_added": 0, "live_removed": 0, "pairs_added": 0, "pairs_removed": 0}
    return _difference(previous, current)


__all__ = [
    "ROOTS",
    "TruthCheck",
    "TruthViewRefused",
    "check_release",
    "continuity",
    "one_data_version",
    "pairs",
    "structure",
    "view_sha256",
]
