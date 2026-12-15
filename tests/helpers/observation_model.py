"""The observation model's scenario: a presence store, its paired ontology history, one instance.

The knowledge presence scenario's store of format 2 (:mod:`tests.helpers.presence_companions`)
holds four snapshots, 160, 172, 183 and 194, each read with the scenario's obo file. Its
ontology history store pairs every snapshot with a GO folder of its own, dated at the GO
release the snapshot reads, whose go.obo holds the scenario's terms; from the folder of 183
on, ``GO:0006412`` is also ``is_a GO:0006950``, so P11111, which holds ``GO:0006412`` at 172
and 183, gains ``GO:0006950`` on the own axis of that step by the ontology alone.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
from typing import Any, Final

from protea.core._end_ontology import EndOntology
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.knowledge_presence.store import Store, open_store
from protea.core.observation_model.attribute import Request
from protea.core.observation_model.ontology_steps import OntologySteps
from protea.core.observation_model.reading import Observation, observe
from protea.core.ontology_history.layout import SINGLE_PATHS, local_path
from tests.helpers import ontology_history
from tests.helpers.presence_companions import scenario_store_two
from tests.helpers.presence_photos import TERMS, obo_text, scenario_specs

#: The term whose new parent makes the own-axis gain, and that parent.
CHILD: Final[str] = "GO:0006412"
PARENT: Final[str] = "GO:0006950"
#: The snapshot from whose GO folder on the edge is held.
EDGE_FROM: Final[int] = 194


def go_dates() -> dict[int, date]:
    """Each snapshot's GO release, as the presence scenario dates it."""
    return {
        spec.release: spec.go_release or spec.goa_date - timedelta(days=3)
        for spec in scenario_specs()
    }


def presence_store(root: Path, mark: int = 194) -> Store:
    folder, _manifest = scenario_store_two(root, mark)
    return open_store(folder)


def cut_axis(root: Path, cut: int) -> EndOntology:
    """The obo file the presence store read for the snapshot ``cut``."""
    return read_end_ontology(root / "obo" / f"{cut}.obo")


def _terms(release: int) -> list[dict[str, Any]]:
    terms = [dict(t) for t in TERMS]
    if release >= EDGE_FROM:
        for term in terms:
            if term["id"] == CHILD:
                term["is_a"] = [*term.get("is_a", ()), PARENT]
    return terms


def ontology_store(root: Path, mark: int = 194) -> OntologySteps:
    """The ontology history store of the scenario's snapshots up to ``mark``."""
    archive = root / "archive"
    rows = []
    for spec in scenario_specs():
        if spec.release > mark:
            continue
        go_release = go_dates()[spec.release]
        path = archive / local_path(go_release, "go_obo", SINGLE_PATHS["go_obo"])
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(obo_text(go_release.isoformat(), _terms(spec.release)), encoding="utf-8")
        rows.append((spec.release, spec.goa_date.isoformat(), go_release.isoformat()))
    ontology_history.write_release_list(root / "list.tsv", rows)
    code, folder = ontology_history.scenario_store(root, mark)
    assert code == 0 and folder is not None, code
    return OntologySteps(folder)


def observed(
    store: Store, axis: EndOntology, cut: int, ontology: OntologySteps | None = None
) -> Observation:
    return observe(Request(store, axis, cut, ontology))


__all__ = [
    "CHILD",
    "EDGE_FROM",
    "PARENT",
    "cut_axis",
    "go_dates",
    "observed",
    "ontology_store",
    "presence_store",
]
