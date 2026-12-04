"""The labels of a supervised head: each training member's closed experimental state at the cut.

The label rule ``own_graph_cut_state`` (:data:`~protea.core.heads.definitions.LABEL_RULE`)
reads one end only, the cut's: the photo's annotation set and the photo's ontology
snapshot, so no annotation and no term written after the cut enters a label. Per member,
its experimental rows without ``NOT``, named under the cut's ontology, each experimental
``NOT`` term and everything under it taken out, the rest closed upwards through ``is_a``
and ``part_of`` inside each aspect: the own-graph frame's state of one end
(:func:`protea.core.own_graph_frame.end_state`), the function the frame's windows and the
count maps' state at the cut already read.

What a training set holds of it (:func:`cut_labels`, no database):

- **the pairs**: every (member, term) of that state, the roots included: a member holds
  the root of an aspect exactly when it holds a term there, so the roots carry the mask
  (labelled in the aspect, or silent and masked there);
- **the vocabulary** (the rule :data:`~protea.core.heads.definitions.VOCABULARY_RULE`,
  :func:`cut_vocabulary`): every live term of the same ontology but the three roots, with
  its aspect and how many members hold it (none, for many of them), with no frequency cut.
  It is read from the ontology alone, never from a label, so whatever a fold holds, every
  fit of a head scores the same terms;
- **the record**: the members, those labelled in each aspect, those labelled in none,
  the pairs, the vocabulary's terms per aspect and those a member holds, and the
  renamings, drops and negations the state's build counted.

:func:`photo_labels` reads the two inputs of one photo from the database, for the members
named only, and runs :func:`cut_labels` on them.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from protea.core import own_graph_frame
from protea.core._end_ontology import EndOntology
from protea.core._own_graph_frame_data import load_end_ontology, load_end_rows
from protea.core.heads.definitions import ASPECTS, LABEL_RULE, ROOT_OF, ROOTS

if TYPE_CHECKING:  # pragma: no cover - typing only
    from sqlalchemy.orm import Session

    from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto

#: The end the state's build counts its renamings under.
END = "cut"


class LabelsRefused(ValueError):
    """Labels the rule cannot give, with the reason."""


@dataclass(frozen=True)
class HeadLabels:
    """The members' labels at the cut, as a training set holds them.

    ``pairs`` are the (accession, GO id) pairs of the members' states, roots included,
    sorted; ``terms`` the vocabulary, (GO id, aspect, members holding it), sorted: every
    live term of the cut's ontology but the roots, so many hold a count of none.
    """

    pairs: tuple[tuple[str, str], ...]
    terms: tuple[tuple[str, str, int], ...]
    record: dict[str, Any]


def cut_vocabulary(ontology: EndOntology) -> tuple[tuple[str, str], ...]:
    """The vocabulary of :data:`~protea.core.heads.definitions.VOCABULARY_RULE`: every live
    term of ``ontology`` but the three roots, (GO id, aspect), sorted.

    It reads the ontology and nothing else. Refused when a live term's aspect is none of
    the three the heads read, since a training set's vocabulary holds those only.
    """
    strange = sorted({str(aspect) for aspect in ontology.live.values()} - set(ASPECTS))
    if strange:
        raise LabelsRefused(
            f"the cut's ontology gives live terms the aspects {strange}, which no head reads: "
            f"the vocabulary holds terms of {ASPECTS} only"
        )
    return tuple(
        sorted((go_id, aspect) for go_id, aspect in ontology.live.items() if go_id not in ROOTS)
    )


def cut_labels(
    ontology: EndOntology,
    positives: Mapping[str, Iterable[str]],
    negations: Mapping[str, Iterable[str]],
    members: Iterable[str],
) -> HeadLabels:
    """The labels of ``members`` from one end's rows and ontology (the module docstring).

    ``positives`` and ``negations`` are the end's experimental rows without and with
    ``NOT``, by protein, as :func:`protea.core._own_graph_frame_data.load_end_rows` reads
    them; rows of proteins that are not members are ignored. The vocabulary is
    :func:`cut_vocabulary` of ``ontology``, each term with the members that hold it. Refused
    when no member is labelled, or when the ontology does not close a member's term to its
    aspect's root.
    """
    chosen = sorted(set(members))
    keep = set(chosen)
    counts: Counter[str] = Counter()
    state, denied = own_graph_frame.end_state(
        ontology,
        {protein: rows for protein, rows in positives.items() if protein in keep},
        {protein: rows for protein, rows in negations.items() if protein in keep},
        counts,
        END,
    )
    pairs: list[tuple[str, str]] = []
    holders: Counter[str] = Counter()
    labelled: Counter[str] = Counter()
    for accession in chosen:
        for aspect, held in state.get(accession, {}).items():
            if not held:
                continue
            if ROOT_OF[aspect] not in held:
                raise LabelsRefused(
                    f"the cut's ontology does not close {accession}'s {aspect} terms to "
                    f"{ROOT_OF[aspect]}: the roots could not carry the mask"
                )
            labelled[aspect] += 1
            for go_id in held:
                pairs.append((accession, go_id))
                if go_id not in ROOTS:
                    holders[go_id] += 1
    if not pairs:
        raise LabelsRefused("no member holds an experimental term at the cut")
    terms, per_aspect = _vocabulary_held(ontology, holders)
    silent = sum(1 for accession in chosen if not any(state.get(accession, {}).values()))
    record = {
        "label_rule": LABEL_RULE,
        "members": len(chosen),
        "labelled": {aspect: labelled[aspect] for aspect in ASPECTS},
        "labelled_in_no_aspect": silent,
        "pairs": len(pairs),
        **per_aspect,
        "members_denied_a_term": len(denied),
        "build": dict(sorted(counts.items())),
    }
    return HeadLabels(tuple(sorted(pairs)), terms, record)


def _vocabulary_held(
    ontology: EndOntology, holders: Counter[str]
) -> tuple[tuple[tuple[str, str, int], ...], dict[str, dict[str, int]]]:
    """The vocabulary, each term with how many members hold it, and the record's counts of
    its terms per aspect, all of them (``terms``) and those a member holds
    (``terms_held``). Refused when a member holds a term outside it."""
    vocabulary = cut_vocabulary(ontology)
    outside = sorted(set(holders) - {go_id for go_id, _ in vocabulary})
    if outside:
        raise LabelsRefused(
            f"members hold {len(outside)} terms the vocabulary lacks (first {outside[:3]}): a "
            "state is closed inside the cut's live terms"
        )
    every = Counter(aspect for _, aspect in vocabulary)
    held = Counter(aspect for go_id, aspect in vocabulary if holders[go_id])
    counts = {
        "terms": {aspect: every[aspect] for aspect in ASPECTS},
        "terms_held": {aspect: held[aspect] for aspect in ASPECTS},
    }
    return tuple((go_id, aspect, holders[go_id]) for go_id, aspect in vocabulary), counts


def photo_labels(session: Session, photo: CutPhoto, members: Iterable[str]) -> HeadLabels:
    """The labels of ``members`` at the photo's cut: its own annotation set and ontology."""
    chosen = sorted(set(members))
    ontology = load_end_ontology(session, photo.ontology_snapshot_id)
    positives, negations = load_end_rows(
        session, photo.annotation_set_id, experimental_not_only=True, accessions=chosen
    )
    labels = cut_labels(ontology, positives, negations, chosen)
    labels.record["annotation_set_id"] = str(photo.annotation_set_id)
    labels.record["ontology_snapshot_id"] = str(photo.ontology_snapshot_id)
    return labels


__all__ = ["END", "HeadLabels", "LabelsRefused", "cut_labels", "cut_vocabulary", "photo_labels"]
