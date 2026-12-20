"""The relation-class changes of a step's keys: counted and attributed, never a gain or a loss.

A key's relation class (``unqualified``, ``contributes_to`` or ``colocalizes_with``, the
store's ``relations.parquet``) is what a statement says about its term, not part of its
key (decision B7 (c)): a change of it is never a gain or a loss of the key, never a target
and never a filter (invariant 40). The observation model still counts each change, as an
event of its own, ``relation_class_changed``, so the seams that rewrite relations (GAF 2.0
to 2.1, GAF 2.2, the relation written, I20, I23 and I24) are seen where they fall and
attributed there (rule 5 of 6.2, ``instrument:format``); elsewhere the change is listed for
review with every other event the rules do not explain.

A key's classes at a snapshot are the classes of the pairs ``relations.parquet`` holds at
that bit, and ``unqualified`` (the snapshot's default written relation) unless the key's
``default_absent`` row holds the bit (:func:`protea.core.knowledge_presence.side_read.
relations_at` decodes the same rows). A change is read between the step's two snapshots
only, for a key present at both, so nothing later is read (invariant 46).

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from typing import Any, Final

from protea.core.knowledge_presence.events import EVENT_FIELDS, SliceView, ends
from protea.core.knowledge_presence.side_values import RELATION_CLASSES
from protea.core.knowledge_presence.store import Store, present, rows_of_accessions
from protea.core.observation_model.inputs import bit, row_key, stored_key, words

#: The event a relation-class change is counted as (:data:`.rules.EVENTS`).
RELATION_EVENT: Final[str] = "relation_class_changed"

#: One key's relation rows: (class index, ``default_absent``, presence).
RelationRows = list[tuple[int, bool, int]]


def relation_rows(store: Store, accessions: Sequence[str]) -> dict[tuple[Any, ...], RelationRows]:
    """The relation rows of a slice's keys, by the stored key; none for a store of format 1."""
    if store.format < 2:
        return {}
    found: dict[tuple[Any, ...], RelationRows] = defaultdict(list)
    for row in rows_of_accessions(store.folder / "relations.parquet", accessions):
        found[row_key(row)].append(
            (int(row["relation_class"]), bool(row["default_absent"]), words(row))
        )
    return dict(found)


def classes_at(rows: RelationRows, ordinal: int) -> frozenset[str]:
    """A key's relation classes at ``ordinal`` (the key present there)."""
    found: set[str] = set()
    default = True
    for relation_class, default_absent, presence in rows:
        if not bit(presence, ordinal):
            continue
        if default_absent:
            default = False
        else:
            found.add(RELATION_CLASSES[relation_class])
    if default:
        found.add(RELATION_CLASSES[0])
    return frozenset(found)


def change_name(before: frozenset[str], after: frozenset[str]) -> str:
    """A change as ``<classes at s> -> <classes at s'>``, each sorted and joined by ``|``."""
    return f"{'|'.join(sorted(before))}->{'|'.join(sorted(after))}"


def relation_events(
    view: SliceView,
    rows: Mapping[tuple[Any, ...], RelationRows],
    accessions: Sequence[str],
    pair: tuple[int, int],
    merged: Mapping[str, Sequence[str]],
) -> list[dict[str, Any]]:
    """One event per key of ``accessions`` present at both ends whose classes changed."""
    earlier, later = pair
    snapshots = view.store.snapshots
    found: list[dict[str, Any]] = []
    for accession in accessions:
        at = None
        for key in view.piece.keys_of(accession):
            if not (present(key, earlier) and present(key, later)):
                continue
            held = rows.get(stored_key(key), [])
            before, after = classes_at(held, earlier), classes_at(held, later)
            if before == after:
                continue
            at = at or ends(view, accession, pair, merged.get(accession, ()))
            term = view.namer(key.go_id) or key.go_id
            found.append(
                {
                    **dict.fromkeys(EVENT_FIELDS),
                    "accession": accession,
                    "earlier": snapshots[earlier].release,
                    "later": snapshots[later].release,
                    "known_at": snapshots[later].release,
                    "merges_known_t1": at.merges_known_t1,
                    "group": view.group_of(key, later),
                    "aspect": view.namer.aspect(term) if view.namer(key.go_id) else None,
                    "term": term,
                    "event": RELATION_EVENT,
                    "relation_change": change_name(before, after),
                    "action_code": key.code,
                    "action_assigner": key.assigner,
                    "at_risk": at.member_t0,
                    "swissprot_same_sequence": at.swissprot_same_sequence,
                }
            )
    return found


__all__ = ["RELATION_EVENT", "change_name", "classes_at", "relation_events", "relation_rows"]
