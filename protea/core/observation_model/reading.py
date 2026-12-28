"""One instance observed: the attribution, the instrument history, the seams, the record.

:func:`observe` runs the attribution pass of one instance (:mod:`.attribute`), then names
its blocks from the pass's own block counts on the instance's steps (decision 11), and
from those, the census and the ontology history store writes the instance's rows of every
content file (:mod:`.files`) and its part of the manifest: the review list of
``unattributed`` and ``unresolved`` pairs (invariant 45), the rule-order effect, the seam
report (invariant 47), the named blocks, the published lag per source and the inputs not
read. With an ontology history store, the own-axis graph-only gains are counted too
(:mod:`.graph_only`), in the cluster build as on the platform. The cluster build
(:mod:`.build`) observes every instance of a store; the platform's
``attribute_knowledge_transitions`` observes one.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Final

from protea.core.knowledge_presence.sized_work import Report
from protea.core.observation_model.attribute import Request, attribute_instance
from protea.core.observation_model.graph_only import OwnAxisRequest, own_axis
from protea.core.observation_model.instruments import (
    StateSources,
    census_history,
    instrument_rows,
    mapping_bulk,
    step_states,
)
from protea.core.observation_model.rules import FLAGS, PRIMARY_CLASSES, RULES
from protea.core.observation_model.seams import SeamSources, seam_checks, seam_report
from protea.core.observation_model.tally import (
    cause_rows,
    counts_rows,
    instance_blocks,
    joint_rows,
    lag_record,
    order_effect,
    review_list,
)

#: The inputs the rules would read that this landing does not, each with what stands in for
#: it: departures from the addendum named in its 6.5 and 8.2, awaiting the author's word.
NOT_READ: Final[dict[str, str]] = {
    "ontology_lag": (
        "the GAF header's declared GO release is recorded by each companion (gaf_header in "
        "companion.json) but not carried into the presence store's snapshot record; the "
        "flag ontology_lag is never set and the seam declared_go_release_lag is not dated"
    ),
    "lineage": (
        "no lineage is read: the protein facts store holds each Swiss-Prot entry's lineage "
        "as names (OC), while GO's taxon constraints name NCBI taxa, and no landed store maps "
        "one to the other; a taxon constraint added on a term matches rule 7 with the flag "
        "lineage_unknown"
    ),
    "member_cross_references": (
        "phylogenetic member ids other than UniProtKB accessions the store holds are not "
        "resolved: no landed store parses the paired Swiss-Prot releases' model-organism "
        "cross-references (DR MGI, RGD, SGD, TAIR, FlyBase and the like), and the GPI files "
        "wait for the GPAD pilot (B13); such keys carry members_unresolved, so "
        "world:propagated is undercounted where most members are model-organism ids"
    ),
    "annotation_rule_history": "GO's annotation quality-control rule history (I42) is not read",
}


@dataclass
class Observation:
    """One instance's rows of every content file and its part of the manifest."""

    cut: int
    tables: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    record: dict[str, Any] = field(default_factory=dict)


def rules_record() -> list[dict[str, Any]]:
    """The rule table as the manifest records it: order, name, the classes it can give."""
    return [{"order": r.order, "name": r.name, "classes": list(r.classes)} for r in RULES]


def vocabulary() -> dict[str, Any]:
    """The bit orders of the two masks and the classes, recorded once per store."""
    return {"primary_classes": list(PRIMARY_CLASSES), "flags": list(FLAGS), "rules": rules_record()}


def observe(request: Request, *, own: bool = True, report: Report | None = None) -> Observation:
    """One instance: the attribution pass, then everything read from it.

    With an ontology history store and ``own``, the own-axis graph-only gains of the
    instance are added to the tally before anything is read from it (:mod:`.graph_only`),
    in the request's processes. ``report`` is told how each pass's processes were sized,
    then each piece.
    """
    instance, tally = attribute_instance(request, report)
    store, ontology = request.store, request.ontology
    own_read = own and ontology is not None
    if own_read and ontology is not None:
        own_axis(
            OwnAxisRequest(store, ontology, instance, tally, request.processes, request.slice_size),
            report,
        )
    named = instance_blocks(tally)
    census = census_history(store, instance.last)
    counts = counts_rows(tally, instance.cut, named)
    checks = seam_checks(SeamSources(store, instance, census, ontology, named), counts)
    bulk = mapping_bulk(ontology, instance)
    states = step_states(store, instance, StateSources(census, named, ontology, bulk))
    record = {
        "cut": instance.cut,
        "steps": [
            {"earlier": earlier, "later": later, "at_risk": n}
            for (earlier, later), n in sorted(tally.blocks.at_risk.items())
        ],
        "review": review_list(counts),
        "rule_order_effect": order_effect(counts),
        "seams": seam_report(checks),
        "named_blocks": named,
        "mapping_lag": lag_record(tally),
        "census_read": census.held,
        "ontology_history_read": ontology is not None,
        "own_axis_read": own_read,
        "own_axis_views_not_served": sorted(tally.views_not_served),
    }
    tables = {
        "instrument_events.parquet": instrument_rows(instance, census, named, ontology),
        "step_instrument_state.parquet": states,
        "seam_checks.parquet": checks,
        "attribution_counts.parquet": counts,
        "attribution_joint_counts.parquet": joint_rows(tally, instance.cut),
        "graph_only_cause_counts.parquet": cause_rows(tally, instance.cut),
    }
    return Observation(instance.cut, tables, record)


__all__ = ["NOT_READ", "Observation", "observe", "rules_record", "vocabulary"]
