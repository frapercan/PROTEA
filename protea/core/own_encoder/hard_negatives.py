"""Hard negatives for the homologous pairs: sequences cut like a side of a pair, homologues of neither side.

Rung 12b's near-identical misses come from the segments, not from training: in the encoder's own
space a protein's vector follows its theme sequence, and the residues inside the segments barely
move it, so another protein cut into the same themes sits closer than a near-identical relative
cut a little differently. The homologous pairs' InfoNCE (``protea.core.own_encoder.summary``)
only ever met easy negatives, the step's other pairs, almost all of other cuts. A hard negative
of an anchor (a side of a homologous pair) is another sequence of the same population with
exactly the anchor's theme sequence that is a homologue neither of the anchor nor of the other
side of any of the anchor's eligible pairs: no declared search joins it to any of them, and its
global identity to each (``protea.core.feature_engineering.compute_nw``) is below 0.3. It is
mined beforehand by ``protea.core.own_encoder.hard_negative_mining``. Only the residues inside
the segments can tell it from the anchor.

A training with a variant that has ``hard_negatives`` reads the file mined for its pairs
(``protea.core.own_encoder.homologous_pairs.read_pair_set``): the negatives are found where the
pairs' sides are and held-out sequences are dropped. The file is refused (:func:`declared`)
unless it is the parquet its record describes, mined by that rule for the training's own pairs
file and anchor bands, over a declared member list with a further search's hits, on the cut of
the training's lexicon. A step's pairs of the anchors' bands then draw their negatives
(:class:`NegativeSet`): those of either side, each checked against both.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq

from protea.core.file_stage import file_sha256, read_record
from protea.core.own_encoder.corpus import CorpusRefused
from protea.core.own_encoder.homologous_pairs import FoundSequences, _md5s
from protea.core.own_encoder.variants import IDENTITY_BAND_EDGES

__all__ = [
    "CHECKED_AGAINST",
    "COLUMNS",
    "NegativeSet",
    "anchor_bands",
    "declared",
    "identity",
    "negative_set",
    "read_negatives",
]

#: The columns of a mined file.
COLUMNS = ("md5_anchor", "md5_negative", "identity", "rank")

#: The sequences a negative of an anchor is checked against, as a mining record's rule states
#: them; a file mined by another rule is refused.
CHECKED_AGAINST = "the anchor and the other side of each of its eligible pairs"


def anchor_bands(
    least_pair_identity: float, edges: Sequence[float] = IDENTITY_BAND_EDGES
) -> list[int]:
    """The identity bands whose lower edge is ``least_pair_identity`` or above (band 0 starts at 0)."""
    lower = [0.0, *edges]
    return [band for band, edge in enumerate(lower) if edge >= least_pair_identity]


# Read ---------------------------------------------------------------------------------


def declared(
    path: Path | None, pairs_sha256: str | None, lexicon_sha256: str, least_pair_identity: float
) -> dict[str, Any]:
    """The hard negatives a training declares: the file, its sha256 and its record (none: nothing).

    Refused without the record beside the file, and when the file is not the parquet its record
    describes (another sha256). Refused too when the record names another pairs file than the
    training's (``pairs_sha256``), another rule than :data:`CHECKED_AGAINST`, other anchor bands
    than the variant's (``least_pair_identity``), no declared member list or no further
    search's hits, or another lexicon than the one that cut the training's corpus
    (``lexicon_sha256``).
    """
    if path is None:
        return {}
    beside = path.with_suffix(".json")
    if not path.is_file() or not beside.is_file():
        raise CorpusRefused(f"{path} and its record {beside.name} are both needed")
    record = read_record(beside)
    sha256 = file_sha256(path)
    if record.get("sha256") != sha256:
        raise CorpusRefused(f"{path.name} is not the file its record {beside.name} describes")
    if record.get("pairs", {}).get("sha256") != pairs_sha256:
        raise CorpusRefused(f"{path.name} was mined for another pairs file than this training's")
    if record.get("rule", {}).get("checked_against") != CHECKED_AGAINST:
        raise CorpusRefused(f"{path.name} was mined by another rule than {CHECKED_AGAINST!r}")
    if record.get("anchor_bands") != anchor_bands(least_pair_identity):
        raise CorpusRefused(f"{path.name} was mined for other bands than this variant's")
    population = record.get("population", {})
    if not population.get("members") or not record.get("homologs"):
        raise CorpusRefused(
            f"{path.name} was mined without a declared member list or a further search's hits"
        )
    if population.get("lexicon", {}).get("lexicon_sha256") != lexicon_sha256:
        raise CorpusRefused(f"{path.name} was mined on another lexicon's cut than this training's")
    return {"hard_negatives": {"file": path.name, "sha256": sha256, "record": record}}


def identity(population: dict[str, Any]) -> dict[str, Any]:
    """The hard negatives' part of a run's identity: their sha256, when the run reads them."""
    negatives = population.get("hard_negatives")
    return {} if negatives is None else {"hard_negatives_sha256": negatives["sha256"]}


def read_negatives(path: Path) -> tuple[np.ndarray, np.ndarray]:
    """A mined file's anchors and negatives as 32-byte md5s, row by row."""
    table = pq.read_table(path, columns=["md5_anchor", "md5_negative"])
    return _md5s(table.column("md5_anchor")), _md5s(table.column("md5_negative"))


@dataclass(frozen=True)
class NegativeSet:
    """Every usable pair's hard negatives: those of its two sides, when its band draws any.

    ``offsets`` and ``rows`` hold each name's usable negatives (a name is a sequence of the pair
    set; a row is a corpus and a protein, as ``PairSet.first`` holds a side's); ``first`` and
    ``second`` are each usable pair's sides as names, and ``eligible`` says whether its band
    draws hard negatives. A side's negatives were mined against both sides of each of its
    eligible pairs, so either side's are negatives of the pair.
    """

    offsets: np.ndarray
    rows: np.ndarray
    first: np.ndarray
    second: np.ndarray
    eligible: np.ndarray

    def draw(
        self, rng: np.random.Generator, chosen: np.ndarray, per_pair: int
    ) -> tuple[np.ndarray, np.ndarray]:
        """Up to ``per_pair`` negatives of each chosen pair that draws any: their rows and owners.

        Uniform without replacement over the union of the pair's two sides' negatives (a
        sequence mined for both sides is in it once); the owner is the pair's place among the
        chosen. Pairs are taken in their chosen order.
        """
        rows, owners = [], []
        for slot, pair in enumerate(chosen.tolist()):
            if not self.eligible[pair]:
                continue
            a, b = int(self.first[pair]), int(self.second[pair])
            own = np.concatenate(
                [
                    self.rows[self.offsets[a] : self.offsets[a + 1]],
                    self.rows[self.offsets[b] : self.offsets[b + 1]],
                ]
            )
            if not len(own):
                continue
            own = np.unique(own, axis=0)
            picked = own[rng.choice(len(own), size=min(per_pair, len(own)), replace=False)]
            rows.append(picked)
            owners.append(np.full(len(picked), slot, dtype=np.int64))
        if not rows:
            return np.zeros((0, 2), dtype=np.int64), np.zeros(0, dtype=np.int64)
        return np.concatenate(rows), np.concatenate(owners)


def negative_set(
    mined: np.ndarray,
    found: FoundSequences,
    pairs: tuple[np.ndarray, np.ndarray, np.ndarray],
    least_pair_identity: float,
) -> tuple[NegativeSet, dict[str, Any]]:
    """The pair set's negatives, from a mined file's rows as names, and their counts.

    ``mined`` holds each row's anchor and negative as names of ``found`` (the pair reader's
    sequences: where each is and whether it is usable); a row is usable when both its
    sequences are. ``pairs`` are the usable pairs' two sides as names and their bands.
    """
    anchors, negatives = mined
    first, second, band = pairs
    names = len(found.where)
    usable = found.usable[anchors] & found.usable[negatives]
    order = np.argsort(anchors[usable], kind="stable")
    offsets = np.zeros(names + 1, dtype=np.int64)
    np.cumsum(np.bincount(anchors[usable][order], minlength=names), out=offsets[1:])
    eligible = np.isin(band, anchor_bands(least_pair_identity))
    held = np.diff(offsets)
    named = np.unique(negatives)
    counts = {
        "rows": int(len(anchors)),
        "usable": int(usable.sum()),
        "anchors_with_a_usable_negative": int((held > 0).sum()),
        "eligible_pairs": int(eligible.sum()),
        "eligible_pairs_with_a_negative": int((eligible & (held[first] + held[second] > 0)).sum()),
        "negatives_from_pair_bank": int((found.where[named, 0] == 1).sum()),
        "negatives_not_found": int((found.where[named, 0] < 0).sum()),
    }
    rows = found.where[negatives[usable][order]]
    return NegativeSet(offsets, rows, first, second, eligible), counts
