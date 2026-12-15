"""The reader: pure functions over accession slices (section 9.1).

Every function reads only the keys and runs of the accessions it is given and refuses a
snapshot after the store's mark; ``lattice``, ``history`` and ``action_vocabulary`` also
refuse any snapshot after the cut they are asked about, and ``transition`` refuses a pair
that ends after the instance's cut when one is named (invariant 19). A read at a snapshot
asks only about that snapshot's bits (and, for a transition, the snapshots up to its later
end), so flipping every later bit leaves it byte-identical (invariant 6).

The axis is the ontology every snapshot is named under, passed by the caller: an opening
cut's for the cut-axis frame, or the snapshot's own. On the platform it is loaded from the
store (``protea.core._own_graph_frame_data.load_end_ontology``); on the cluster from the
snapshot's obo file (:func:`.ontology_files.read_end_ontology`).

``open_store``
    the store, verified (:mod:`.store`);
``snapshots``
    the ordered snapshots with their dates, kinds and pairing gaps;
``lattice``
    a snapshot's three lookback snapshots and its eligibility under the declared bands;
``observed``
    the observation mask per accession and code;
``members``
    what a snapshot's photo says of each accession: flags, sequence md5, taxon;
``state``
    closed terms (and denials) per accession, evidence group and aspect, with
    ``held_at_cut`` as a flag when a cut is named (invariant 14);
``transition``
    the events of :mod:`.events` between two snapshots;
``history``
    per named key, its presence at the cut's lattice snapshots and the cut, under one
    member rule (invariant 25);
``counts``
    the counts table per atomic step, both populations;
``action_vocabulary``
    the actions of the annotation-origin gains of the cut's own pre-cut steps.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import asdict
from typing import Any, Final

from protea.core._end_ontology import EndOntology
from protea.core.knowledge_presence import lattice as lattices
from protea.core.knowledge_presence.events import SliceView, Transition
from protea.core.knowledge_presence.events import transition as step_events
from protea.core.knowledge_presence.naming import Namer
from protea.core.knowledge_presence.observation import TRUTH_ONLY, code_observed, is_member
from protea.core.knowledge_presence.states import Graph
from protea.core.knowledge_presence.store import (
    Slice,
    Store,
    open_store,
    present,
    read_slice,
    secondaries_at,
    secondaries_of,
    secondary_runs,
)

#: The frames a state is read in: every evidence group on an axis, or the experimental one.
FRAMES: Final[tuple[str, ...]] = ("cut_axis", "window")
#: The populations a counts table is split by (section 5.6).
POPULATIONS: Final[tuple[str, ...]] = ("at_risk", "swissprot_same_sequence")
#: The strata of a counts row, in order (section 5.7). The action's group, code and
#: assigner and the history depth are None on every event but a gain (the action only on a
#: ``new_assertion``); ``merges_known_t1`` keeps apart the steps whose later snapshot has
#: no secondary accessions. The identity and length bands are the consumer's to join, on
#: ``accession``, from the ladder's own band tables.
COUNT_STRATA: Final[tuple[str, ...]] = (
    "earlier",
    "later",
    "horizon_days",
    "horizon_steps",
    "horizon_band",
    "merges_known_t1",
    "group",
    "aspect",
    "event",
    "origin",
    "cause",
    "kind",
    "history_depth",
    "left_membership",
    "action_group",
    "action_code",
    "action_assigner",
    "category_t0",
    "binding_only_function_t0",
)


def _refuse_after(release: int, cut: int | None, what: str) -> None:
    if cut is not None and release > cut:
        raise ValueError(f"{what} {release} is after the cut {cut} it is asked about")


def snapshots(store: Store) -> list[dict[str, Any]]:
    """The ordered snapshots: dates, kinds, GO and UniProt pairings and their gaps."""
    return [asdict(snapshot) for snapshot in store.snapshots]


def lattice(store: Store, t0: int, cut: int | None = None) -> lattices.Lattice:
    """``t0``'s three lookback snapshots among the store's, and its eligibility."""
    store.ordinal(t0)
    _refuse_after(t0, cut, "snapshot")
    return lattices.lattice_of(t0, store.releases())


def observed(
    store: Store,
    snapshot: int,
    accessions: Iterable[str],
    codes: Iterable[str],
    member_rule: str = TRUTH_ONLY,
) -> list[dict[str, Any]]:
    """Per accession and code, whether a row of that code would be seen at ``snapshot``."""
    ordinal = store.ordinal(snapshot)
    piece = read_slice(store, accessions)
    rows = []
    for accession in piece.accessions:
        member = _member_at(piece, accession, ordinal, member_rule)
        for code in sorted(set(codes)):
            rows.append(
                {"accession": accession, "code": code, "observed": code_observed(code, member)}
            )
    return rows


def members(store: Store, snapshot: int, accessions: Iterable[str]) -> list[dict[str, Any]]:
    """Per accession, what the photo of ``snapshot`` says of it: its admission flags,
    Swiss-Prot status, sequence md5, taxon, protein existence and the primaries it is a
    secondary of. An accession that is not a member there has no flags set."""
    ordinal = store.ordinal(snapshot)
    piece = read_slice(store, accessions)
    rows = []
    for accession in piece.accessions:
        run = piece.run_at(accession, ordinal)
        rows.append(
            {
                "accession": accession,
                "flags": run.flags() if run else None,
                "in_swissprot": bool(run and run.in_swissprot),
                "sequence_md5": run.sequence_md5 if run else None,
                "taxon_id": run.taxon_id if run else None,
                "protein_existence": run.protein_existence if run else None,
                "secondary_of": list(run.secondary_of) if run else [],
            }
        )
    return rows


def _view(
    store: Store,
    accessions: Iterable[str],
    axis: EndOntology,
    member_rule: str,
    later: int | None = None,
) -> tuple[SliceView, dict[str, list[str]]]:
    """A slice view of ``accessions`` and, when ``later`` is given, their secondaries there."""
    wanted = sorted(set(accessions))
    merged = secondaries_of(store, wanted, later) if later is not None else {}
    extra = {secondary for found in merged.values() for secondary in found}
    piece = read_slice(store, [*wanted, *extra])
    return SliceView(store, piece, Graph(axis), member_rule), merged


def state(
    store: Store,
    snapshot: int,
    accessions: Iterable[str],
    axis: EndOntology,
    frame: str = "cut_axis",
    cut: int | None = None,
) -> list[dict[str, Any]]:
    """Closed terms and denials per accession, group and aspect at ``snapshot``.

    ``window`` reads the experimental group only. ``held_at_cut`` says, when ``cut`` is
    given, whether the cut still holds the pair; it is a flag, never a filter.
    """
    if frame not in FRAMES:
        raise ValueError(f"frame {frame!r} is not one of {FRAMES}")
    ordinal = store.ordinal(snapshot)
    at_cut = store.ordinal(cut) if cut is not None else None
    if at_cut is not None and at_cut < ordinal:
        raise ValueError(f"cut {cut} is before the snapshot {snapshot}")
    view, _ = _view(store, accessions, axis, TRUTH_ONLY)
    rows = []
    for accession in sorted(view.piece.accessions):
        for group, held in sorted(view.states(ordinal).get(accession, {}).items()):
            if frame == "window" and group != "truth":
                continue
            for term, kind in [
                *((t, "closed") for t in held.closed),
                *((t, "denied") for t in held.denied),
            ]:
                row: dict[str, Any] = {
                    "accession": accession,
                    "group": group,
                    "aspect": view.namer.aspect(term),
                    "term": term,
                    "kind": kind,
                }
                if at_cut is not None:
                    row["held_at_cut"] = term in view.state(accession, group, at_cut).closed
                rows.append(row)
    return sorted(rows, key=lambda row: (row["accession"], row["group"], row["kind"], row["term"]))


def transition(
    store: Store,
    earlier: int,
    later: int,
    accessions: Iterable[str],
    axis: EndOntology,
    cut: int | None = None,
) -> Transition:
    """The events of ``accessions`` between two snapshots; a pair after ``cut`` is refused."""
    if cut is not None and later > cut:
        raise ValueError(f"the pair {earlier}->{later} ends after the instance's cut {cut}")
    pair = (store.ordinal(earlier), store.ordinal(later))
    wanted = sorted(set(accessions))
    view, merged = _view(store, wanted, axis, TRUTH_ONLY, later=pair[1])
    return step_events(view, wanted, pair, merged)


def _member_at(piece: Slice, accession: str, ordinal: int, member_rule: str) -> bool:
    run = piece.run_at(accession, ordinal)
    return is_member(run.flags() if run else None, member_rule)


def history(
    store: Store,
    cut: int,
    accessions: Iterable[str],
    axis: EndOntology,
    member_rule: str = TRUTH_ONLY,
) -> dict[str, Any]:
    """Per named key, presence at the cut's three lattice snapshots and the cut.

    Named on ``axis`` before anything is merged: two raw ids that name one term are one
    named key, its presence the OR of theirs (invariant 11). Each point reads ``member_rule``
    (the truth-only rule by default, invariant 25): a key of a member-observed code at a
    point where the protein is no member is unobserved there, never absent. A cut whose
    lattice is not in its bands reads masked history: no rows, ``eligible`` false.
    """
    found = lattice(store, cut, cut)
    points = [store.ordinal(point.release) for point in found.points] + [store.ordinal(cut)]
    piece = read_slice(store, accessions)
    namer = Namer(axis)
    merged: dict[tuple[Any, ...], list[bool]] = {}
    observed_at: dict[tuple[Any, ...], list[bool]] = {}
    for accession in piece.accessions if found.eligible else ():
        members = [_member_at(piece, accession, ordinal, member_rule) for ordinal in points]
        for key in piece.keys_of(accession):
            term = namer(key.go_id)
            if term is None:
                continue
            seen = [code_observed(key.code, member) for member in members]
            bits = [present(key, o) and s for o, s in zip(points, seen, strict=True)]
            named = (accession, term, key.code, key.negated, key.assigner, key.electronic_kind)
            held = merged.setdefault(named, [False] * len(points))
            merged[named] = [a or b for a, b in zip(held, bits, strict=True)]
            observed_at[named] = seen
    rows = [
        {
            "accession": k[0],
            "term": k[1],
            "code": k[2],
            "negated": k[3],
            "assigner": k[4],
            "electronic_kind": k[5],
            "present": bits,
            "observed": observed_at[k],
        }
        for k, bits in sorted(merged.items())
        if any(bits)
    ]
    releases = [store.snapshots[o].release for o in points]
    return {"cut": cut, "points": releases, "eligible": found.eligible, "rows": rows}


def _population(event: dict[str, Any], population: str) -> bool:
    return bool(event[population])


def count_rows(result: Transition) -> list[dict[str, Any]]:
    """A transition's events counted per population and stratum: proteins and pairs."""
    pairs: Counter[tuple[Any, ...]] = Counter()
    proteins: dict[tuple[Any, ...], set[str]] = defaultdict(set)
    for event in result.events:
        for population in POPULATIONS:
            if not _population(event, population):
                continue
            key = (population, *(event[name] for name in COUNT_STRATA))
            pairs[key] += 1
            proteins[key].add(event["accession"])
    return [
        {
            "population": key[0],
            **{name: value for name, value in zip(COUNT_STRATA, key[1:], strict=True)},
            "proteins": len(proteins[key]),
            "pairs": n,
        }
        for key, n in sorted(pairs.items(), key=lambda item: tuple(str(v) for v in item[0]))
    ]


def atomic_steps(
    store: Store, accessions: Sequence[str], axis: EndOntology, cut: int | None = None
) -> Iterator[Transition]:
    """The transitions of every atomic step (consecutive snapshots) up to ``cut``.

    The slice is read once, with every secondary any of ``accessions`` ever has, and one
    view serves every step: each snapshot's states are computed once, the history a gain
    reads is folded as the steps advance, and a snapshot's states are dropped once no step
    needs them.
    """
    last = store.ordinal(cut) if cut is not None else len(store.snapshots) - 1
    wanted = sorted(set(accessions))
    runs = secondary_runs(store, wanted)
    extra = {secondary for held in runs.values() for secondary, _, _ in held}
    view = SliceView(store, read_slice(store, [*wanted, *extra]), Graph(axis), TRUTH_ONLY)
    for ordinal in range(last):
        yield step_events(view, wanted, (ordinal, ordinal + 1), secondaries_at(runs, ordinal + 1))
        view.forget_before(ordinal + 1)


def counts(
    store: Store, accessions: Sequence[str], axis: EndOntology, cut: int | None = None
) -> dict[str, list[dict[str, Any]]]:
    """The counts table per atomic step (consecutive snapshots) up to ``cut``, with the
    (assigner, code) blocks' keys at t0 and gone at t1 beside it.

    A gain's action (group, code, assigner) is a stratum, so the gains of a block are read
    from the rows as its losses are read from ``blocks``. The identity and length bands of
    section 5.7 are joined by the consumer on ``accession`` from the ladder's band tables.
    """
    rows: list[dict[str, Any]] = []
    blocks: list[dict[str, Any]] = []
    for result in atomic_steps(store, accessions, axis, cut):
        rows.extend(count_rows(result))
        for block, held in sorted(result.blocks_at_t0.items()):
            blocks.append(
                {
                    "earlier": result.earlier,
                    "later": result.later,
                    "assigner": block[0],
                    "code": block[1],
                    "keys_at_t0": held,
                    "keys_gone": result.blocks_gone[block],
                }
            )
    return {"rows": rows, "blocks": blocks}


def action_vocabulary(
    store: Store, cut: int, accessions: Sequence[str], axis: EndOntology
) -> list[dict[str, Any]]:
    """Per aspect, (evidence group, code, assigner, electronic kind) with the count of its
    annotation-origin gains in the cut's own pre-cut atomic steps."""
    found: Counter[tuple[Any, ...]] = Counter()
    for result in atomic_steps(store, accessions, axis, cut):
        for event in result.events:
            if event["event"] == "gain" and event["origin"] == "new_assertion":
                found[
                    (
                        event["aspect"],
                        event["action_group"],
                        event["action_code"],
                        event["action_assigner"],
                        event["action_electronic_kind"],
                    )
                ] += 1
    names = ("aspect", "group", "code", "assigner", "electronic_kind")
    return [
        {**{name: value for name, value in zip(names, key, strict=True)}, "gains": n}
        for key, n in sorted(found.items())
    ]


__all__ = [
    "COUNT_STRATA",
    "FRAMES",
    "POPULATIONS",
    "action_vocabulary",
    "atomic_steps",
    "count_rows",
    "counts",
    "history",
    "lattice",
    "members",
    "observed",
    "open_store",
    "snapshots",
    "state",
    "transition",
]
