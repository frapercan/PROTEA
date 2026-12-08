"""Place each target of a window on the sequence axes, as it stood when the window opened.

Two axes of :mod:`protea.core.strata` describe a target's sequence rather than a method:
its length, and its identity to the closest protein whose function had been measured
when the window opened. Read from a method's own neighbours, the identity axis was a
property of that method's retrieval: a method that retrieves nothing had no identity
to report, and two methods on one window placed the same protein in different bands.
Read here, once per window, it is a property of the window, and every method is
stratified on the same placement (the closure's question 4, answered on 2026-11-20).

**The rule, ``closest_truth_member``.** A target's closest truth member is the closest
OTHER protein of the photo of the window's opening cut that carries a truth row there,
a measurement on it (ADR-D59's ``truth`` set, the thirteen LAFA codes):

1. An identical sequence under another accession, when there is one: identity 100,
   by the membership table and with no alignment, as ADR-D61 decision 3 says ("two
   accessions with the same sequence are identical through the membership table").
   The target itself never counts, so a target with truth rows of its own (a
   limited- or partial-knowledge target) is not its own closest member.
2. Otherwise the best hit of the cut's homology table among the truth members'
   sequences: the highest bit score, then the highest identity, then the lowest
   e-value, then the lowest sequence md5, so the choice does not depend on the order
   the file was written in. The bit score ranks first because it grows with the
   length of the alignment as well as with its identity: the highest ``fident``
   alone would let a short local alignment at 100 % place a protein among the
   near-identical ones.
3. Otherwise nothing: :attr:`~protea.core.strata.HomologyBand.NONE`, a population
   and not a missing value.

The homology table applies MMseqs2's defaults and no threshold of ours (ADR-D61
decision 4), and neither does this rule.

**Identity and coverage are rounded to the precision MMseqs2 printed.** ``fident``
and ``qcov`` come with three decimals and the table stores them as float32, where
0.300 reads 0.30000001: times 100 that is above 30 and would cross the edge of the
twilight band, and a coverage printed 0.800 would cross into the full-length band.
Each percentage is rounded to one decimal, which is the printed value exactly.

**Coverage is read from the same closest member.** The share of the target the
alignment with that member covers (MMseqs2's ``qcov``, the target being the query)
places the coverage axis (:class:`~protea.core.strata.CoverageBand`); a twin covers
the target whole, and a target with no closest member has no coverage.

**One fact of the window's end is kept beside it.** The gain origin axis
(:class:`~protea.core.strata.GainOrigin`) reads, per target, the aspects in which it
is a partial-knowledge target whose every gain the ontology alone made. That is read
from the window's truth at t1, not from the opening cut, so it is kept in its own
column and read by its own reader, :func:`kept_graph_only_aspects`, never by
:func:`placement_of_window`: the placement is what a method may read of a target,
and this is not.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any, NamedTuple

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

RULE = "closest_truth_member"

#: The hit columns the rule reads, in the homology table's spelling (ADR-D61 decision 5).
HIT_COLUMNS = ("query_md5", "target_md5", "fident", "alnlen", "qcov", "tcov", "evalue", "bits")


class Hit(NamedTuple):
    """One alignment of the homology table: a query sequence against a member's."""

    target_md5: str
    fident: float
    alnlen: int
    qcov: float
    tcov: float
    evalue: float
    bits: float

    def rank(self) -> tuple[float, float, float, str]:
        """Smaller is closer: bit score, identity, e-value, then the md5 for a stable choice."""
        return (-self.bits, -self.fident, self.evalue, self.target_md5)


class Placement(NamedTuple):
    """Where one target sits: its sequence at the window's start, and its closest truth member."""

    accession: str
    sequence_md5: str
    residues: int
    closest_by: str | None
    closest_identity: float | None
    closest_md5: str | None
    bits: float | None
    evalue: float | None
    alnlen: int | None
    qcov: float | None
    tcov: float | None


def identity_percent(fident: float) -> float:
    """MMseqs2's ``fident`` as a percentage at the precision it was printed with."""
    return round(float(fident) * 100.0, 1)


def coverage_percent(qcov: float) -> float:
    """MMseqs2's ``qcov`` as a percentage at the precision it was printed with."""
    return round(float(qcov) * 100.0, 1)


def best_truth_hits(
    hits_path: Path, queries: Iterable[str], truth: Iterable[str]
) -> dict[str, Hit]:
    """Each query sequence's best hit among the truth members' sequences, by :meth:`Hit.rank`.

    Read row group by row group, keeping only the hits from a query asked about to a
    truth sequence: a cut's table holds about ninety million hits, and a window keeps
    under a million of them.
    """
    wanted = pa.array(sorted(set(queries)), pa.large_string())
    bank = pa.array(sorted(set(truth)), pa.large_string())
    best: dict[str, Hit] = {}
    handle = pq.ParquetFile(hits_path)
    for group in range(handle.metadata.num_row_groups):
        table = handle.read_row_group(group, columns=list(HIT_COLUMNS))
        keep = pc.and_(
            pc.is_in(table["query_md5"], value_set=wanted),
            pc.is_in(table["target_md5"], value_set=bank),
        )
        for row in table.filter(keep).to_pylist():
            hit = Hit(
                target_md5=row["target_md5"],
                fident=float(row["fident"]),
                alnlen=int(row["alnlen"]),
                qcov=float(row["qcov"]),
                tcov=float(row["tcov"]),
                evalue=float(row["evalue"]),
                bits=float(row["bits"]),
            )
            current = best.get(row["query_md5"])
            if current is None or hit.rank() < current.rank():
                best[row["query_md5"]] = hit
    return best


def place(
    targets: Mapping[str, str],
    residues: Mapping[str, int],
    truth_accessions: Mapping[str, frozenset[str]],
    best: Mapping[str, Hit],
) -> list[Placement]:
    """Place every target by :data:`RULE`, in accession order.

    ``targets`` maps a target's accession to its sequence md5 at the window's start,
    ``residues`` an md5 to its length, ``truth_accessions`` an md5 to the accessions of
    the photo's truth members with that sequence, and ``best`` a query md5 to its best
    hit among them (:func:`best_truth_hits`).
    """
    placed: list[Placement] = []
    for accession in sorted(targets):
        md5 = targets[accession]
        head = (accession, md5, int(residues[md5]))
        if truth_accessions.get(md5, frozenset()) - {accession}:
            placed.append(Placement(*head, "twin", 100.0, md5, None, None, None, None, None))
            continue
        hit = best.get(md5)
        if hit is None:
            placed.append(Placement(*head, None, None, None, None, None, None, None, None))
            continue
        placed.append(
            Placement(
                *head,
                "hit",
                identity_percent(hit.fident),
                hit.target_md5,
                hit.bits,
                hit.evalue,
                hit.alnlen,
                hit.qcov,
                hit.tcov,
            )
        )
    return placed


class TargetPlacement(NamedTuple):
    """What a reader of the strata takes from a target's placement."""

    residues: int
    #: A percentage, or ``None`` when no truth member is close enough to be hit.
    identity: float | None
    #: The share of the target the alignment with the same member covers, as a
    #: percentage: 100 for a twin, ``None`` when there is no member.
    coverage: float | None


class WindowNotPlacedError(LookupError):
    """A window whose targets have not been placed yet."""


class DamagedPlacementError(WindowNotPlacedError):
    """A placement holding a row its writer never writes: the window is not placed for a reader.

    A subclass so every reader that answers an unplaced window (a 409, a refused reading)
    answers this one the same way, rather than failing with an error nobody catches.
    """


#: The placement of one window, by target accession. One indexed join: the
#: declaration by its unique window, its rows by their primary key.
_PLACEMENT_OF_WINDOW = """
SELECT t.accession, t.residues, t.closest_identity, t.closest_by, t.qcov
FROM window_placement p
JOIN window_placement_target t ON t.placement_id = p.id
WHERE p.evaluation_set_id = CAST(:window AS uuid)
"""


def placement_of_window(session: Any, evaluation_set_id: str) -> dict[str, TargetPlacement]:
    """The window's placement by target accession, refusing a window with none.

    Every reader of the length, homology and coverage axes comes through here, so
    two readers of one window cannot place a protein in two bands.
    """
    from sqlalchemy import text

    rows = session.execute(text(_PLACEMENT_OF_WINDOW), {"window": str(evaluation_set_id)})
    placement = {
        str(accession): TargetPlacement(
            int(residues),
            None if identity is None else float(identity),
            _coverage_of(str(accession), closest_by, qcov),
        )
        for accession, residues, identity, closest_by, qcov in rows
    }
    if not placement:
        raise WindowNotPlacedError(
            f"window {evaluation_set_id} has no placement, so its targets have no length, "
            "homology or coverage band. Run place_window_targets on it: the bands are read "
            "once per window and are the same for every method evaluated on it."
        )
    return placement


class GraphOnlyAspectsNotKeptError(WindowNotPlacedError):
    """A placement that keeps no graph-only aspects: its window cannot be read on the gain origin.

    A subclass of the unplaced window's error, so every reader that answers an
    unplaced window (a 409, a refused reading) answers this one the same way.
    """


#: Each target's graph-only aspects in one window: the same indexed join as the placement's.
_GRAPH_ONLY_ASPECTS_OF_WINDOW = """
SELECT t.accession, t.graph_only_aspects
FROM window_placement p
JOIN window_placement_target t ON t.placement_id = p.id
WHERE p.evaluation_set_id = CAST(:window AS uuid)
"""


def kept_graph_only_aspects(session: Any, evaluation_set_id: str) -> dict[str, frozenset[str]]:
    """Each target's graph-only aspects as its window keeps them, refusing a window that keeps none.

    The aspects, as codes (``P``, ``F``, ``C``), in which the target is a
    partial-knowledge target whose every gain the ontology alone made; empty for
    every other target. Kept beside the placement by ``place_window_targets``
    (:func:`protea.core.own_graph_frame.graph_only_aspects`), so every reader of the
    gain origin axis (:class:`protea.core.strata.GainOrigin`) comes through here and
    two readers of one window cannot place a target in two bands.

    It is a fact of the window's truth, read at t1: the evaluation's strata read it,
    and nothing a method reads may.
    """
    from sqlalchemy import text

    rows = session.execute(text(_GRAPH_ONLY_ASPECTS_OF_WINDOW), {"window": str(evaluation_set_id)})
    kept: dict[str, frozenset[str]] = {}
    unkept = 0
    for accession, aspects in rows:
        if aspects is None:
            unkept += 1
        else:
            kept[str(accession)] = frozenset(str(aspects))
    if not kept and not unkept:
        raise WindowNotPlacedError(
            f"window {evaluation_set_id} has no placement, so its targets have no gain origin "
            "band. Run place_window_targets on it."
        )
    if unkept:
        raise GraphOnlyAspectsNotKeptError(
            f"window {evaluation_set_id} keeps no graph-only aspects for {unkept} of its "
            f"{unkept + len(kept)} targets, so they have no gain origin band: "
            f"{_why_not_kept(session, evaluation_set_id)}."
        )
    return kept


def _why_not_kept(session: Any, evaluation_set_id: str) -> str:
    """Why a placement keeps no graph-only aspects, by its window's truth profile."""
    from sqlalchemy import text

    from protea.core.own_graph_frame import PROFILE

    profile = session.execute(
        text("SELECT truth_profile FROM evaluation_set WHERE id = CAST(:window AS uuid)"),
        {"window": str(evaluation_set_id)},
    ).scalar_one_or_none()
    if profile is None or profile == PROFILE:
        return (
            "its placement was written before the window kept them; run place_window_targets "
            "on it again, which writes them and nothing else"
        )
    return (
        f"its truth is built by the {profile!r} profile, and the graph-only gains are the "
        "own-graph frame's rule"
    )


def _coverage_of(accession: str, closest_by: str | None, qcov: float | None) -> float | None:
    """The coverage a placement row records, by how its closest member was found.

    A twin is the target's own sequence under another accession, so it covers the
    target whole; a target with no member has no coverage. A hit always carries its
    ``qcov`` (:func:`place` writes it with the hit), so a hit without one is a damaged
    row and is refused rather than read as having no member.
    """
    if closest_by is None:
        return None
    if closest_by == "twin":
        return 100.0
    if qcov is None:
        raise DamagedPlacementError(
            f"target {accession} is placed by a hit with no coverage recorded; a hit "
            "carries the alignment's coverage of the target, so this row is damaged"
        )
    return coverage_percent(qcov)


def needs_a_hit(
    targets: Mapping[str, str], truth_accessions: Mapping[str, frozenset[str]]
) -> set[str]:
    """The target sequences no twin places, which are the only ones the hits are read for."""
    return {
        md5
        for accession, md5 in targets.items()
        if not truth_accessions.get(md5, frozenset()) - {accession}
    }


__all__ = [
    "HIT_COLUMNS",
    "RULE",
    "Hit",
    "Placement",
    "TargetPlacement",
    "DamagedPlacementError",
    "GraphOnlyAspectsNotKeptError",
    "WindowNotPlacedError",
    "best_truth_hits",
    "coverage_percent",
    "identity_percent",
    "kept_graph_only_aspects",
    "needs_a_hit",
    "place",
    "placement_of_window",
]
