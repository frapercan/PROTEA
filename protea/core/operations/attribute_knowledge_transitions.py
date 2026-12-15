"""Attribute a knowledge presence store's transitions to the world or to the instrument.

The observation model of the ontology and annotation history addendum, section 6, under
decision B10 (a): deterministic attribution, nothing fitted beyond the pre-cut naming of
the campaign blocks. Every atomic step of a declared store up to ``cut_release`` is read on
the axis of that cut's photo, as ``measure_knowledge_transitions`` reads it, and every event
of every step (gain, loss, upgrade or downgrade, recoded, censored) gets one primary class,
its flags and the bitmask of every rule that matches
(:mod:`protea.core.observation_model.rules`). The reading writes, for the instance of the
cut:

- ``attribution_counts.parquet``: per population, step and stratum, the primary class,
  flags and matching-rule bitmasks, with proteins and pairs;
- ``instrument_events.parquet``: the declared instrument rows (reporting only) and the rows
  measured from the instance's own steps (the census's first releases, the named blocks,
  the ontology and mapping bulk events);
- ``step_instrument_state.parquet``: per atomic step, the instrument state measured at or
  before its later snapshot;
- ``seam_checks.parquet``: every declared seam checked (invariant 47);
- ``graph_only_cause_counts.parquet``: each own-axis step's graph-only gains counted by
  the ontology event that caused them, ``unexplained`` when none (invariant 33), read when
  the ontology history store is given (the cut axis holds no graph-only gain);
- the record: the review list of ``unattributed`` and ``unresolved`` pairs (invariant 45),
  the rule-order effect, the seam report, the named blocks, the published lag per source
  and the inputs not read,

under ``knowledge-presence-readings/<store>/observation/<record sha256>/``. The scored
truth is not touched (invariant 48). A job on ``protea.training``. The cluster's
observation attribution job (``deploy/cluster/observation_model.sh``) writes the same files
for every instance of a store, the own axis aside.

**The ontology history store.** Rule 7 (annotation-rule changes of the ontology), the
archive gaps and the published lag read the ontology history store of the store's mark,
given by ``ontology_history_uri`` (a ``file://`` folder, or an ``s3://`` prefix ending in
``ontology-history/<mark>/<manifest sha256>``, fetched once and verified against its
manifest), and the own-axis graph-only gains read each end's truth view from it. Without
it, every event carries the flag ``ontology_history_unread``, rule 7 is not tried, the own
axis is not read, and the record says so. No platform row declares an ontology history
store yet, so the reading takes its folder from the payload.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``knowledge_presence_set_id``
     - The declared store (``load_knowledge_presence``).
   * - ``cut_release``
     - Optional: the instance's cut, a photo of the store whose ontology is the axis; the
       store's mark when absent.
   * - ``ontology_history_uri``
     - Optional: the ontology history store of the store's mark.

.. rubric:: Result fields

``set_id``, ``cut_release``, ``steps``, ``counts_rows``, ``unattributed_pairs``,
``unresolved_pairs``, ``unabsorbed_seams``, ``ontology_history_read`` and what the reading
wrote (:func:`protea.core.operations._presence_readings.written_reading`).
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any, Final
from urllib.parse import urlparse

from pydantic import PositiveInt, field_validator
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.knowledge_presence.counts import ever_at_risk, processes_from_env
from protea.core.knowledge_presence.store import Store
from protea.core.method_write import artifact_store
from protea.core.observation_model.attribute import SLICE_SIZE, Request
from protea.core.observation_model.declared import declared_record
from protea.core.observation_model.files import CONTENT_FILES, table_of
from protea.core.observation_model.graph_only import OwnAxis
from protea.core.observation_model.instruments import Instance
from protea.core.observation_model.ontology_steps import OntologySteps
from protea.core.observation_model.reading import NOT_READ, observe, vocabulary
from protea.core.observation_model.tally import AttributionTally
from protea.core.ontology_history.manifest import MANIFEST as ONTOLOGY_MANIFEST
from protea.core.ontology_history.manifest import STORE as ONTOLOGY_PREFIX
from protea.core.ontology_history.manifest import STORE_FILES as ONTOLOGY_FILES
from protea.core.operations._knowledge_presence_local_copy import fetch_into, store_cache_root
from protea.core.operations._presence_readings import cut_axis, store_record, written_reading
from protea.core.operations.load_knowledge_presence import (
    KnowledgePresenceRefused,
    local_folder,
    opened_store,
)
from protea.core.utils import contract_payload

READING: Final[str] = "observation"


class AttributeKnowledgeTransitionsPayload(ProteaPayload, frozen=True):
    """The store, the instance's cut when it is not the mark, the ontology history store."""

    knowledge_presence_set_id: str
    cut_release: PositiveInt | None = None
    ontology_history_uri: str | None = None

    @field_validator("knowledge_presence_set_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str:
        return str(uuid.UUID(str(v)))

    @field_validator("ontology_history_uri")
    @classmethod
    def must_be_a_store_folder(cls, v: str | None) -> str | None:
        if v is None:
            return None
        if urlparse(v).scheme not in ("file", "s3"):
            raise ValueError("ontology_history_uri is a file:// folder or an s3:// prefix")
        return v.rstrip("/")


def ontology_history_folder(uri: str, mark: int) -> Path:
    """The local folder of the ontology history store at ``uri``, of the store's ``mark``.

    A ``file://`` folder is read where it is; an ``s3://`` prefix must end in
    ``ontology-history/<mark>/<manifest sha256>`` and is fetched once into the presence
    store cache, verified against its manifest before it takes its name.
    """
    if urlparse(uri).scheme == "file":
        return local_folder(uri)
    head, _, sha256 = uri.rpartition("/")
    if not head.endswith(f"/{ONTOLOGY_PREFIX}/{mark}") or len(sha256) != 64:
        raise KnowledgePresenceRefused(
            f"the ontology history store is at {uri}, not at {ONTOLOGY_PREFIX}/{mark}/<sha256>"
        )
    folder = store_cache_root() / ONTOLOGY_PREFIX / str(mark) / sha256
    return fetch_into(
        folder,
        uri,
        (*ONTOLOGY_FILES, ONTOLOGY_MANIFEST),
        artifact_store(),
        lambda staged: OntologySteps(staged, sha256),
    )


def own_axis_reader(
    store: Store, ontology: OntologySteps, slice_size: int = SLICE_SIZE
) -> tuple[OwnAxis, Callable[[Instance, AttributionTally], None]]:
    """The own-axis read of an instance: every step's graph-only gains, by slice."""
    axis = OwnAxis(store, ontology)

    def run(instance: Instance, tally: AttributionTally) -> None:
        candidates = ever_at_risk(store, instance.last)
        pieces = [candidates[s : s + slice_size] for s in range(0, len(candidates), slice_size)]
        axis.instance(instance, pieces, tally)

    return axis, run


def _ontology(uri: str | None, mark: int) -> OntologySteps | None:
    if uri is None:
        return None
    steps = OntologySteps(ontology_history_folder(uri, mark))
    if int(steps.store.mark) != mark:
        raise KnowledgePresenceRefused(
            f"the ontology history store is of mark {steps.store.mark}, the store of {mark}"
        )
    return steps


class AttributeKnowledgeTransitionsOperation:
    """Attribute every event of a store's atomic steps to the world or to the instrument."""

    name = "attribute_knowledge_transitions"
    description = (
        "Attribute every event of every atomic step of a declared knowledge presence store, "
        "up to an instance's cut, to the world or to the instrument by the deterministic rule "
        "table of the observation model, with the bitmask of every matching rule; write the "
        "attribution counts, the instrument history measured per instance, each step's "
        "instrument state and every declared seam's check; nothing is fitted and the scored "
        "truth is untouched."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        cut = payload.get("cut_release")
        return f"transition attribution up to cut {cut}" if cut else "transition attribution"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = AttributeKnowledgeTransitionsPayload.model_validate(contract_payload(payload))
        row, store = opened_store(session, p.knowledge_presence_set_id)
        cut = int(p.cut_release) if p.cut_release is not None else store.mark
        if cut > store.mark:
            raise KnowledgePresenceRefused(
                f"the store {row.short_name} is marked at {store.mark}, before the cut {cut}"
            )
        axis = cut_axis(session, row, cut)
        ontology = _ontology(p.ontology_history_uri, store.mark)
        request = Request(store, axis, cut, ontology, processes=processes_from_env() or 1)
        own = own_axis_reader(store, ontology) if ontology is not None else None
        observation = observe(request, own[1] if own is not None else None)
        if own is not None:
            observation.record["own_axis_views_not_served"] = sorted(own[0].not_served)
        record = {
            "reading": READING,
            "store": store_record(row, store),
            "cut_release": cut,
            "ontology_history": (
                {"uri": p.ontology_history_uri, "manifest_sha256": ontology.manifest_sha256}
                if ontology is not None
                else None
            ),
            "declared": declared_record(),
            "vocabulary": vocabulary(),
            "not_read": NOT_READ,
            "instance": observation.record,
        }
        tables = {name: table_of(name, observation.tables[name]) for name in CONTENT_FILES}
        written = written_reading(row, READING, tables, record)
        review, seams = observation.record["review"], observation.record["seams"]
        result = {
            "set_id": str(row.id),
            "cut_release": cut,
            "steps": observation.record["steps"],
            "counts_rows": len(observation.tables["attribution_counts.parquet"]),
            "unattributed_pairs": review["unattributed_pairs"],
            "unresolved_pairs": review["unresolved_pairs"],
            "unabsorbed_seams": seams["unabsorbed"],
            "ontology_history_read": ontology is not None,
            **written,
        }
        emit("attribute_knowledge_transitions.done", None, result, "info")
        return OperationResult(result=result)


__all__ = [
    "READING",
    "AttributeKnowledgeTransitionsOperation",
    "AttributeKnowledgeTransitionsPayload",
    "ontology_history_folder",
    "own_axis_reader",
]
