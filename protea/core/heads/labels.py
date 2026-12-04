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
- **the vocabulary**: every term a member holds but the three roots, with its aspect and
  how many members hold it, with no frequency cut;
- **the record**: the members, those labelled in each aspect, those labelled in none,
  the pairs, the terms per aspect, and the renamings, drops and negations the state's
  build counted.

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
    sorted; ``terms`` the vocabulary, (GO id, aspect, members holding it), sorted.
    """

    pairs: tuple[tuple[str, str], ...]
    terms: tuple[tuple[str, str, int], ...]
    record: dict[str, Any]


def cut_labels(
    ontology: EndOntology,
    positives: Mapping[str, Iterable[str]],
    negations: Mapping[str, Iterable[str]],
    members: Iterable[str],
) -> HeadLabels:
    """The labels of ``members`` from one end's rows and ontology (the module docstring).

    ``positives`` and ``negations`` are the end's experimental rows without and with
    ``NOT``, by protein, as :func:`protea.core._own_graph_frame_data.load_end_rows` reads
    them; rows of proteins that are not members are ignored. Refused when no member is
    labelled, or when the ontology does not close a member's term to its aspect's root.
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
    terms = tuple(sorted((go_id, ontology.live[go_id], n) for go_id, n in holders.items()))
    per_aspect = Counter(aspect for _, aspect, _ in terms)
    silent = sum(1 for accession in chosen if not any(state.get(accession, {}).values()))
    record = {
        "label_rule": LABEL_RULE,
        "members": len(chosen),
        "labelled": {aspect: labelled[aspect] for aspect in ASPECTS},
        "labelled_in_no_aspect": silent,
        "pairs": len(pairs),
        "terms": {aspect: per_aspect[aspect] for aspect in ASPECTS},
        "members_denied_a_term": len(denied),
        "build": dict(sorted(counts.items())),
    }
    return HeadLabels(tuple(sorted(pairs)), terms, record)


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


__all__ = ["END", "HeadLabels", "LabelsRefused", "cut_labels", "photo_labels"]
