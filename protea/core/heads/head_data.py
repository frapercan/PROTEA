"""A head's training set on the device, as every fit reads it (:class:`HeadData`).

The positives are kept as compressed rows and read dense one batch at a time, so the
members and the columns can grow past what one dense matrix holds on a device.
"""

from __future__ import annotations

from dataclasses import dataclass, replace

import numpy as np
import torch

from protea.core.heads import definitions as d
from protea.core.heads.files import TrainingSet


class HeadFitRefused(ValueError):
    """A fit that cannot be made from these rows, with the reason."""


@dataclass(frozen=True)
class HeadData:
    """A training set on the device: the vectors, the positives and the labelled aspects.

    The positives are kept sparse, as each member's held columns in compressed rows
    (``positive_starts``, one more than the members, and ``positive_columns``), and a batch
    reads them dense (:meth:`positives_of`): a dense matrix of every member by every column
    does not fit a device once the members or the columns grow. ``labelled`` is one row per
    member and one column per mask column (``mask_names``: the aspects, or each evidence
    group's aspects in a grouped set); ``term_aspect`` each term's mask column, a column of
    ``labelled``.
    """

    vectors: torch.Tensor
    positive_starts: torch.Tensor
    positive_columns: torch.Tensor
    term_count: int
    labelled: torch.Tensor
    term_aspect: torch.Tensor
    folds: np.ndarray
    device: torch.device
    mask_names: tuple[str, ...] = d.ASPECTS

    @classmethod
    def of(cls, training: TrainingSet, vectors: np.ndarray, device: str | torch.device) -> HeadData:
        """The training set and the members' vectors (in member order) on ``device``."""
        where = torch.device(device)
        if vectors.shape[0] != training.members:
            raise HeadFitRefused(f"{vectors.shape[0]} vectors for {training.members} members")
        starts, columns = compressed_rows(
            training.positive_rows, training.positive_columns, training.members
        )
        term_aspect = torch.from_numpy(np.asarray(training.mask_of_columns(), dtype=np.int64)).to(
            where
        )
        return cls(
            vectors=torch.from_numpy(np.asarray(vectors, dtype=np.float32)).to(where),
            positive_starts=torch.from_numpy(starts).to(where),
            positive_columns=torch.from_numpy(columns).to(where),
            term_count=len(training.terms),
            labelled=torch.from_numpy(training.labelled).to(where),
            term_aspect=term_aspect,
            folds=np.asarray(training.folds, dtype=np.int64),
            device=where,
            mask_names=tuple(training.mask_names),
        )

    @property
    def dimension(self) -> int:
        return int(self.vectors.shape[1])

    @property
    def terms(self) -> int:
        return self.term_count

    def mask(self, rows: torch.Tensor) -> torch.Tensor:
        """Which (member, term) pairs of ``rows`` are labelled: the member's aspect is."""
        return self.labelled[rows][:, self.term_aspect]

    def positives_of(self, rows: torch.Tensor) -> torch.Tensor:
        """The positives of ``rows`` as a dense boolean matrix, one row per member of ``rows``
        in its order and one column per term."""
        starts = self.positive_starts[rows]
        lengths = self.positive_starts[rows + 1] - starts
        dense = torch.zeros((rows.numel(), self.term_count), dtype=torch.bool, device=self.device)
        total = int(lengths.sum().item()) if rows.numel() else 0
        if total:
            owner = torch.repeat_interleave(torch.arange(rows.numel(), device=self.device), lengths)
            first = torch.repeat_interleave(torch.cumsum(lengths, 0) - lengths, lengths)
            offset = torch.arange(total, device=self.device) - first
            dense[owner, self.positive_columns[starts[owner] + offset]] = True
        return dense

    def dense_positives(self) -> torch.Tensor:
        """Every member's positives, dense: for a small training set (a test's)."""
        return self.positives_of(torch.arange(self.folds.size, device=self.device))

    def with_positives(self, dense: torch.Tensor) -> HeadData:
        """These data with the positives of ``dense`` (every member by every term)."""
        rows, columns = (part.cpu().numpy() for part in torch.nonzero(dense, as_tuple=True))
        starts, ordered = compressed_rows(rows, columns, self.folds.size)
        return replace(
            self,
            positive_starts=torch.from_numpy(starts).to(self.device),
            positive_columns=torch.from_numpy(ordered).to(self.device),
        )


def compressed_rows(
    rows: np.ndarray, columns: np.ndarray, members: int
) -> tuple[np.ndarray, np.ndarray]:
    """The (row, column) pairs as compressed rows: each row's start (``members`` + 1 of them)
    and the columns, ordered by row and then column."""
    rows = np.asarray(rows, dtype=np.int64)
    columns = np.asarray(columns, dtype=np.int64)
    order = np.lexsort((columns, rows))
    counts = np.bincount(rows, minlength=members) if rows.size else np.zeros(members, np.int64)
    starts = np.zeros(members + 1, dtype=np.int64)
    np.cumsum(counts, out=starts[1:])
    return starts, columns[order]


__all__ = ["HeadData", "HeadFitRefused", "compressed_rows"]
