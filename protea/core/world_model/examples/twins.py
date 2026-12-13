"""Twins among a training example's neighbours, and the neighbours' tokens from the export's lists.

A twin is a neighbour with the member's own sequence (an equal sequence md5, flagged in the
export's neighbour lists). In a training example a twin could copy the terms the mask hides,
so the rule ``twin_tokens_in_training`` (the block design's decision 9) says what a twin's
token carries:

- ``hidden_terms_removed`` (recommended): the twin's state without the terms the example
  hides;
- ``excluded``: no twin in a training example, the next neighbours filling the slots. The
  laboratory's sampler (its rule 4 at ``e2ea695``, policy ``refined``) kept twins out of its
  training examples too, but its twin was also any neighbour at cosine >= tau, the
  near-identical rule, which the port leaves out: a twin here is an equal sequence md5;
- ``kept``: the twin's whole state.

At application every twin keeps its whole state, flagged. :func:`twin_record` gives what the
weights record holds per cut: the share of training examples with a twin among their
neighbours and the twin-copy rate, the share of hidden terms present in a twin's state before
the removal.

The neighbours arrive from the export (``neighbours.parquet``): per member row and aspect, the
donors ranked by the platform's search with their cosine and twin flag
(:class:`NeighbourLists`). A neighbour's token (the trunk's ``neighbours`` front) carries its
closed state in the slot's aspect pooled by information, its sequence vector, its similarity
u = -ln(1 - cos + 1e-4), its rank among the kept neighbours and its twin flag. torch only.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import torch

from protea.core.world_model.examples.state_tables import StateTable, gather_rows
from protea.core.world_model.losses import information_pool

#: The rules of a twin's token in training, the recommended one first.
TWIN_POLICIES: tuple[str, ...] = ("hidden_terms_removed", "excluded", "kept")
#: The floor of 1 - cos in the similarity feature.
SIMILARITY_FLOOR = 1e-4


@dataclass(frozen=True)
class NeighbourLists:
    """Ranked donors per (member row, aspect): CSR over ``row * 3 + aspect``.

    ``donor``: the donor's row in the donors' state table; ``cosine``: the cosine similarity;
    ``twin``: an equal sequence md5. Within a list the donors are in the search's rank order.
    """

    indptr: torch.Tensor
    donor: torch.Tensor
    cosine: torch.Tensor
    twin: torch.Tensor

    @classmethod
    def of(cls, arrays: dict[str, np.ndarray], device: torch.device | str) -> NeighbourLists:
        def t(name: str, dtype: torch.dtype) -> torch.Tensor:
            return torch.as_tensor(np.ascontiguousarray(arrays[name])).to(
                device=device, dtype=dtype
            )

        return cls(
            t("indptr", torch.int64),
            t("donor", torch.int64),
            t("cosine", torch.float32),
            t("twin", torch.bool),
        )


@dataclass(frozen=True)
class DonorSide:
    """The donors' states and vectors, and the term codes their states are pooled with."""

    table: StateTable
    vectors: torch.Tensor  # (donors, d_in)
    codes: torch.Tensor  # (n, d_e)
    information: torch.Tensor  # (n,)
    term_aspect: torch.Tensor  # (n,)


@dataclass
class NeighbourSlots:
    """The (B, 3 * depth) neighbour slots of a batch, before the tokens' features."""

    donor: torch.Tensor  # -1 where empty
    cosine: torch.Tensor
    twin: torch.Tensor
    rank: torch.Tensor


def neighbour_slots(
    lists: NeighbourLists,
    rows: torch.Tensor,
    depth: int,
    drop_twins: bool,
) -> NeighbourSlots:
    """The first ``depth`` kept donors of each example's list per aspect (twins dropped when asked)."""
    device = lists.donor.device
    b = int(rows.numel())
    out = NeighbourSlots(
        donor=torch.full((b, 3 * depth), -1, dtype=torch.int64, device=device),
        cosine=torch.zeros(b, 3 * depth, dtype=torch.float32, device=device),
        twin=torch.zeros(b, 3 * depth, dtype=torch.bool, device=device),
        rank=torch.zeros(b, 3 * depth, dtype=torch.int64, device=device),
    )
    for a in range(3):
        position, flat = gather_rows(lists.indptr, rows.long() * 3 + a)
        keep = ~lists.twin[flat] if drop_twins else torch.ones_like(position, dtype=torch.bool)
        position, flat = position[keep], flat[keep]
        start = torch.searchsorted(position, position)
        rank = torch.arange(len(position), device=device) - start
        take = rank < depth
        e, f, r = position[take], flat[take], rank[take]
        slot = a * depth + r
        out.donor[e, slot] = lists.donor[f]
        out.cosine[e, slot] = lists.cosine[f]
        out.twin[e, slot] = lists.twin[f]
        out.rank[e, slot] = r
    return out


def neighbour_summaries(
    donors: DonorSide,
    slots: NeighbourSlots,
    depth: int,
    hidden: tuple[torch.Tensor, torch.Tensor] | None,
) -> tuple[torch.Tensor, torch.Tensor]:
    """(B, S, d_e) pooled donor states in each slot's aspect and their validity.

    ``hidden``: the (example, term) pairs a twin's state loses (the rule
    ``hidden_terms_removed`` in training), None to keep every twin whole.
    """
    e_i, s_i = (slots.donor >= 0).nonzero(as_tuple=True)
    aspect = s_i // depth
    position, flat = gather_rows(donors.table.closed_crow, slots.donor[e_i, s_i])
    term = donors.table.closed_col[flat]
    keep = donors.term_aspect[term] == aspect[position]
    if hidden is not None and len(hidden[0]):
        n = int(donors.codes.shape[0])
        hidden_keys = torch.unique(hidden[0].long() * n + hidden[1].long())
        twin = slots.twin[e_i, s_i][position]
        keys = e_i[position] * n + term
        keep &= ~(twin & torch.isin(keys, hidden_keys))
    pooled, valid = information_pool(
        donors.codes, donors.information, position[keep], term[keep], len(e_i)
    )
    b, width = slots.donor.shape
    summaries = torch.zeros(
        b, width, donors.codes.shape[1], dtype=pooled.dtype, device=pooled.device
    )
    ok = torch.zeros(b, width, dtype=torch.bool, device=pooled.device)
    summaries[e_i, s_i] = pooled
    ok[e_i, s_i] = valid
    return summaries, ok


def twin_record(
    slots: NeighbourSlots,
    donors: DonorSide,
    hidden: tuple[torch.Tensor, torch.Tensor],
) -> dict[str, int]:
    """Examples with a twin among their neighbours, and hidden terms a twin holds (of all hidden)."""
    with_twin = int(((slots.donor >= 0) & slots.twin).any(1).sum())
    e_i, s_i = ((slots.donor >= 0) & slots.twin).nonzero(as_tuple=True)
    position, flat = gather_rows(donors.table.closed_crow, slots.donor[e_i, s_i])
    term = donors.table.closed_col[flat]
    n = int(donors.codes.shape[0])
    held = torch.unique(e_i[position] * n + term)
    hidden_keys = torch.unique(hidden[0].long() * n + hidden[1].long())
    copied = int(torch.isin(hidden_keys, held).sum())
    return {
        "examples": int(slots.donor.shape[0]),
        "examples_with_a_twin": with_twin,
        "hidden_terms": int(hidden_keys.numel()),
        "hidden_terms_a_twin_holds": copied,
    }


__all__ = [
    "SIMILARITY_FLOOR",
    "TWIN_POLICIES",
    "DonorSide",
    "NeighbourLists",
    "NeighbourSlots",
    "neighbour_slots",
    "neighbour_summaries",
    "twin_record",
]
