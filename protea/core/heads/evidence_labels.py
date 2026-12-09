"""The labels of a supervised head by evidence group: every annotation of a member at the cut.

The label rule ``own_graph_cut_state_by_evidence_group``
(:data:`EVIDENCE_LABEL_RULE`) reads the same end as ``own_graph_cut_state``
(:mod:`protea.core.heads.labels`), the cut's own annotation set and ontology, but it keeps
every annotation: the evidence code is one more signal, never a filter. A row's evidence
group is its evidence channel (:mod:`protea.core.cut_photo.channels`, stored per row as
``protein_go_annotation.evidence_channel``), and each group is closed on its own:

- **per group**, a member's rows of that channel without ``NOT``, named under the cut's
  ontology, each ``NOT`` term of the member and everything under it taken out, the rest
  closed upwards through ``is_a`` and ``part_of`` inside each aspect
  (:func:`protea.core.own_graph_frame.end_state`). The ``NOT`` rows are every channel's,
  and they deny in every group: a ``NOT`` says the protein lacks the term, whoever wrote
  it, so no group's label gives a protein a term the end denies;
- **the mask is per group**: a member is labelled in an aspect of a group when it holds
  a term there in that group, negative for every other term of that aspect in that group,
  and masked there otherwise. A member silent in a group says nothing about that group,
  so its silence is never read as a negative;
- **the groups** (:data:`EVIDENCE_GROUPS`) are every channel that can name a term:
  ``truth`` (the thirteen experimental codes), ``curated``, ``phylogenetic``,
  ``orthology_electronic``, ``reviewed_field_electronic`` and ``signature_electronic``.
  ``no_data`` rows name a root only, which carries no label, so they are counted in the
  record and enter no group.

The ``truth`` group's labels are ``own_graph_cut_state``'s whenever a member's ``NOT`` rows
are experimental, a test holds it, so a head fitted on this rule carries the experimental
head as one of its blocks; a ``NOT`` of another channel denies there too, which that rule
does not read.

What a training set of this rule holds (:func:`cut_labels_by_group`, no database): the
triples (member, GO id, group) of every group's state, the roots included (they carry each
group's mask); the vocabulary of :func:`protea.core.heads.labels.cut_vocabulary`, each term
with how many members hold it in each group; and the record, per group: the members
labelled in each aspect, the pairs, the terms held, and the renamings, drops and negations
its build counted.

:func:`photo_labels_by_group` reads one photo's rows of every channel and its ontology from
the database, for the members named only, and runs :func:`cut_labels_by_group` on them.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from sqlalchemy import text

from protea.core import own_graph_frame
from protea.core._own_graph_frame_data import load_end_ontology
from protea.core.cut_photo.channels import CHANNELS
from protea.core.heads.definitions import ASPECTS, ROOT_OF, ROOTS
from protea.core.heads.labels import END, LabelsRefused, cut_vocabulary

if TYPE_CHECKING:  # pragma: no cover - typing only
    from sqlalchemy.orm import Session

    from protea.core._end_ontology import EndOntology
    from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto

#: The label rule of this module, as a payload names it.
EVIDENCE_LABEL_RULE: Final[str] = "own_graph_cut_state_by_evidence_group"

#: The channel whose rows name a root only, counted and entered in no group.
NO_DATA: Final[str] = "no_data"

#: Every evidence group, in the order the channels are declared: every channel that can
#: name a term.
EVIDENCE_GROUPS: Final[tuple[str, ...]] = tuple(c for c in CHANNELS if c != NO_DATA)

#: The rule in words: what a training set of this rule records.
EVIDENCE_LABEL_RULE_TEXT: Final[str] = (
    "per protein, evidence group and aspect, the protein's terms of that group's evidence "
    "channel in the cut's own annotation set (every annotation; the evidence channel is a "
    "signal, never a filter), named under the cut's own ontology, each NOT term of any channel "
    "and everything under it taken out, closed upwards through is_a and part_of inside the "
    "aspect (protea.core.own_graph_frame.end_state at the cut, one group at a time); a protein "
    "is labelled in an aspect of a group when it holds a term there in that group, negative "
    "for every term of the vocabulary in that aspect and group it does not hold, and masked "
    "there otherwise; no_data rows name a root only and enter no group"
)


@dataclass(frozen=True)
class GroupedHeadLabels:
    """The members' labels at the cut by evidence group, as a training set holds them.

    ``triples`` are the (accession, GO id, group) of every group's state, roots included,
    sorted; ``terms`` the vocabulary, (GO id, aspect, members holding it in each group in
    the order of :data:`EVIDENCE_GROUPS`), sorted: every live term of the cut's ontology but
    the roots, so many hold a count of none.
    """

    triples: tuple[tuple[str, str, str], ...]
    terms: tuple[tuple[str, str, tuple[int, ...]], ...]
    record: dict[str, Any]


def cut_labels_by_group(
    ontology: EndOntology,
    positives: Mapping[str, Mapping[str, Iterable[str]]],
    negations: Mapping[str, Iterable[str]],
    members: Iterable[str],
) -> GroupedHeadLabels:
    """The labels of ``members`` by evidence group from one end's rows (the module docstring).

    ``positives`` maps each evidence group to its rows without ``NOT`` by protein, and
    ``negations`` holds every channel's ``NOT`` rows by protein, as
    :func:`load_end_rows_by_group` reads them; rows of proteins that are not members are
    ignored. Refused when ``positives`` names a group that is not one of
    :data:`EVIDENCE_GROUPS`, when no member holds a term in any group, or when the ontology
    does not close a member's term to its aspect's root.
    """
    strange = sorted(set(positives) - set(EVIDENCE_GROUPS))
    if strange:
        raise LabelsRefused(
            f"the rows name the groups {strange}, which are no evidence group: the groups are "
            f"{list(EVIDENCE_GROUPS)}"
        )
    chosen = sorted(set(members))
    keep = set(chosen)
    denials = {protein: rows for protein, rows in negations.items() if protein in keep}
    triples: list[tuple[str, str, str]] = []
    holders: dict[str, Counter[str]] = {}
    groups: dict[str, dict[str, Any]] = {}
    denied_members: set[str] = set()
    for group in EVIDENCE_GROUPS:
        rows = positives.get(group, {})
        found, holders[group], groups[group], denied = _group_labels(
            ontology,
            group,
            {protein: held for protein, held in rows.items() if protein in keep},
            denials,
            chosen,
        )
        triples.extend(found)
        denied_members |= denied
    if not triples:
        raise LabelsRefused("no member holds a term of any evidence group at the cut")
    terms = _vocabulary_held_by_group(ontology, holders, groups)
    labelled_anywhere = {accession for accession, _, _ in triples}
    record = {
        "label_rule": EVIDENCE_LABEL_RULE,
        "evidence_groups": list(EVIDENCE_GROUPS),
        "members": len(chosen),
        "labelled_in_no_group": len(keep - labelled_anywhere),
        "triples": len(triples),
        "members_denied_a_term": len(denied_members),
        "groups": groups,
    }
    return GroupedHeadLabels(tuple(sorted(triples)), terms, record)


def _group_labels(
    ontology: EndOntology,
    group: str,
    positives: Mapping[str, Iterable[str]],
    denials: Mapping[str, Iterable[str]],
    chosen: list[str],
) -> tuple[list[tuple[str, str, str]], Counter[str], dict[str, Any], set[str]]:
    """One group's state of the members: its triples, how many members hold each term, its
    record, and the members a ``NOT`` denied a term. Refused when the ontology does not close
    a member's term to its aspect's root."""
    counts: Counter[str] = Counter()
    state, denied = own_graph_frame.end_state(ontology, positives, denials, counts, END)
    triples: list[tuple[str, str, str]] = []
    held_by: Counter[str] = Counter()
    labelled: Counter[str] = Counter()
    for accession in chosen:
        for aspect, held in state.get(accession, {}).items():
            if not held:
                continue
            if ROOT_OF[aspect] not in held:
                raise LabelsRefused(
                    f"the cut's ontology does not close {accession}'s {aspect} terms of the "
                    f"group {group} to {ROOT_OF[aspect]}: the roots could not carry the mask"
                )
            labelled[aspect] += 1
            triples.extend((accession, go_id, group) for go_id in held)
            held_by.update(go_id for go_id in held if go_id not in ROOTS)
    record = {
        "labelled": {aspect: labelled[aspect] for aspect in ASPECTS},
        "pairs": len(triples),
        "build": dict(sorted(counts.items())),
    }
    return triples, held_by, record, set(denied)


def _vocabulary_held_by_group(
    ontology: EndOntology, holders: dict[str, Counter[str]], groups: dict[str, dict[str, Any]]
) -> tuple[tuple[str, str, tuple[int, ...]], ...]:
    """The vocabulary, each term with how many members hold it in each group; each group's
    record gains its terms held per aspect. Refused when a member holds a term outside it."""
    vocabulary = cut_vocabulary(ontology)
    known = {go_id for go_id, _ in vocabulary}
    for group, held_by in holders.items():
        outside = sorted(set(held_by) - known)
        if outside:
            raise LabelsRefused(
                f"members hold {len(outside)} terms of the group {group} the vocabulary lacks "
                f"(first {outside[:3]}): a state is closed inside the cut's live terms"
            )
        held = Counter(aspect for go_id, aspect in vocabulary if held_by[go_id])
        groups[group]["terms_held"] = {aspect: held[aspect] for aspect in ASPECTS}
    return tuple(
        (go_id, aspect, tuple(holders[group][go_id] for group in EVIDENCE_GROUPS))
        for go_id, aspect in vocabulary
    )


def load_end_rows_by_group(
    session: Session, annotation_set_id: Any, accessions: Iterable[str]
) -> tuple[dict[str, dict[str, set[str]]], dict[str, set[str]], int]:
    """One end's rows of the named proteins: those without ``NOT`` by evidence group and
    protein, every channel's ``NOT`` rows by protein, and how many ``no_data`` rows were
    left out of every group.

    Refused when a row without ``NOT`` carries no evidence channel: a photo's rows are
    classified when it is built, so an unclassified row means a set no photo stands on.
    """
    bound = {"set_id": annotation_set_id, "accessions": sorted(set(accessions))}
    positives: dict[str, dict[str, set[str]]] = {g: defaultdict(set) for g in EVIDENCE_GROUPS}
    negations: dict[str, set[str]] = defaultdict(set)
    no_data = 0
    unclassified = 0
    for protein, go_id, channel, negated in session.execute(
        text(
            """
            SELECT pga.protein_accession, gt.go_id, pga.evidence_channel,
                   coalesce(pga.qualifier LIKE '%NOT%', false)
            FROM protein_go_annotation pga
            JOIN go_term gt ON gt.id = pga.go_term_id
            WHERE pga.annotation_set_id = :set_id
              AND pga.protein_accession = ANY(:accessions)
            """
        ),
        bound,
    ):
        if negated:
            negations[protein].add(go_id)
        elif channel == NO_DATA:
            no_data += 1
        elif channel is None:
            unclassified += 1
        else:
            positives[channel][protein].add(go_id)
    if unclassified:
        raise LabelsRefused(
            f"{unclassified} rows of annotation set {annotation_set_id} carry no evidence "
            "channel: the set's photo classifies every row it stands on"
        )
    return positives, negations, no_data


def photo_labels_by_group(
    session: Session, photo: CutPhoto, members: Iterable[str]
) -> GroupedHeadLabels:
    """The labels of ``members`` by evidence group at the photo's cut: its own annotation set
    and ontology."""
    chosen = sorted(set(members))
    ontology = load_end_ontology(session, photo.ontology_snapshot_id)
    positives, negations, no_data = load_end_rows_by_group(session, photo.annotation_set_id, chosen)
    labels = cut_labels_by_group(ontology, positives, negations, chosen)
    labels.record["no_data_rows"] = no_data
    labels.record["annotation_set_id"] = str(photo.annotation_set_id)
    labels.record["ontology_snapshot_id"] = str(photo.ontology_snapshot_id)
    return labels


__all__ = [
    "EVIDENCE_GROUPS",
    "EVIDENCE_LABEL_RULE",
    "EVIDENCE_LABEL_RULE_TEXT",
    "GroupedHeadLabels",
    "cut_labels_by_group",
    "load_end_rows_by_group",
    "photo_labels_by_group",
]
