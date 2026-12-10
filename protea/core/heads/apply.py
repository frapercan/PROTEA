"""The apply of a supervised head: each target scored by the model the cross-fitting rule names.

A head's weights hold six models and the members it was trained on, each with its fold
(:class:`protea.core.heads.files.HeadArrays`). The cross-fitting rule
(:meth:`Head.model_of`): a target that is a member is scored by the fold model that
excluded its fold, so no member is scored by a model that saw its labels; every other
target by the full model. A member's twins under other accessions share its group and its
fold, so the fold model that scores a member never read a twin's labels either.

A target's rows are the terms whose score renders at or above the evaluator grid's first
threshold (:data:`protea.core.count_map.reading.GRID_FLOOR`, compared through
:data:`~protea.core.count_map.reading.FLOOR_CUT`), every term of the vocabulary that
reaches it, with no top-N cap; each target's rows come in the vocabulary's order and
depend on that target alone.

Two callers read this one apply: the platform's ``apply_supervised_head``, which writes a
window's targets as a prediction set, and the method runtime image's predict path
(:mod:`protea.core.method_runtime.supervised_head`). Both score in float64 on the
processor through :func:`protea.core.heads.networks.scores`, the forward the cluster stage
used for its check, so :func:`reproduce_check` holds the three together within
:data:`~protea.core.heads.definitions.PARITY_TOLERANCE`. torch and numpy.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
from torch import nn

from protea.core.count_map.reading import FLOOR_CUT
from protea.core.heads import definitions as d
from protea.core.heads.files import CheckScores, HeadArrays, HeadInputsRefused
from protea.core.heads.networks import from_arrays, scores


@dataclass(frozen=True)
class Head:
    """A head's six models rebuilt for scoring, and the folds of the members it was fitted on."""

    arrays: HeadArrays
    modules: dict[str, nn.Module]
    fold_of: dict[str, int]

    @classmethod
    def of(cls, arrays: HeadArrays) -> Head:
        """The modules of every model, on the processor in float64, in evaluation mode."""
        modules = {
            name: from_arrays(arrays.kind, parameters) for name, parameters in arrays.models.items()
        }
        folds = {str(a): int(f) for a, f in zip(arrays.members, arrays.member_folds, strict=True)}
        return cls(arrays, modules, folds)

    @property
    def kind(self) -> str:
        return self.arrays.kind

    @property
    def terms(self) -> tuple[str, ...]:
        return self.arrays.terms

    @property
    def dimension(self) -> int:
        return int(self.arrays.document["dimension"])

    def model_of(self, accession: str) -> str:
        """The cross-fitting rule: a member's fold model, the full model for anyone else."""
        fold = self.fold_of.get(accession)
        return d.FULL_MODEL if fold is None else d.fold_model(fold)

    def members_per_model(self) -> dict[str, dict[str, int]]:
        """Per model, the members it was trained on and the members it leaves out."""
        return members_per_model(self.arrays)


#: Each head's output layer, whose rows are its columns: a block keeps its rows alone.
OUTPUT_LAYER: dict[str, tuple[str, str]] = {
    "per_term_logistic": ("linear.weight", "linear.bias"),
    "multilayer_perceptron": ("output.weight", "output.bias"),
}


def block_columns(arrays: HeadArrays, group: str) -> np.ndarray:
    """The columns of one evidence group's block of a grouped head, refused when the head is
    not grouped or holds no such block."""
    if not arrays.groups:
        raise HeadInputsRefused("the head is not grouped by evidence: it has no blocks")
    columns = np.flatnonzero(np.asarray(arrays.groups) == group)
    if not columns.size:
        raise HeadInputsRefused(
            f"the head holds no block of the group {group!r}; its groups are "
            f"{sorted(set(arrays.groups))}"
        )
    return columns


def block_of(arrays: HeadArrays, group: str) -> HeadArrays:
    """One evidence group's block of a grouped head, as a head of its own: its columns, and
    each model's output layer cut to their rows. A logit reads its row of the output layer
    alone, so the block scores what the whole head scores in those columns (the same
    arithmetic; the last bits may differ with the kernel the linear algebra library picks for
    fewer rows), at a fraction of the memory."""
    columns = block_columns(arrays, group)
    weight, bias = OUTPUT_LAYER[arrays.kind]
    models = {
        name: {
            key: (values[columns] if key in (weight, bias) else values)
            for key, values in parameters.items()
        }
        for name, parameters in arrays.models.items()
    }
    return HeadArrays(
        document={**arrays.document, "evidence_group": group},
        terms=tuple(arrays.terms[int(j)] for j in columns),
        aspects=tuple(arrays.aspects[int(j)] for j in columns),
        members=arrays.members,
        member_folds=arrays.member_folds,
        models=models,
        groups=tuple(arrays.groups[int(j)] for j in columns),
    )


def check_block(check: CheckScores, columns: np.ndarray) -> CheckScores:
    """The check's scores of one block's columns."""
    return CheckScores(
        accessions=check.accessions,
        md5s=check.md5s,
        folds=check.folds,
        vectors=check.vectors,
        fold_scores=check.fold_scores[:, columns],
        full_scores=check.full_scores[:, columns],
    )


def members_per_model(arrays: HeadArrays) -> dict[str, dict[str, int]]:
    """Per model of a head, the members it was trained on and the members it leaves out."""
    held = Counter(int(f) for f in arrays.member_folds)
    total = len(arrays.members)
    found = {
        d.fold_model(f): {"trained_on": total - held[f], "left_out": held[f]}
        for f in range(arrays.count)
    }
    found[d.FULL_MODEL] = {"trained_on": total, "left_out": 0}
    return found


def scored(
    head: Head, accessions: Sequence[str], vectors: np.ndarray
) -> Iterator[tuple[str, str, np.ndarray]]:
    """(accession, model, scores) per target in their order, each by the rule's model.

    Targets are scored :data:`~protea.core.heads.definitions.EVALUATION_ROWS` at a time,
    each block grouped by model, so the memory held is one block of scores.
    """
    matrix = np.asarray(vectors)
    if matrix.shape[0] != len(accessions):
        raise HeadInputsRefused(f"{matrix.shape[0]} vectors for {len(accessions)} targets")
    if len(accessions) and matrix.shape[1] != head.dimension:
        raise HeadInputsRefused(
            f"the head reads vectors of {head.dimension} values, not {matrix.shape[1]}"
        )
    for start in range(0, len(accessions), d.EVALUATION_ROWS):
        block = list(accessions[start : start + d.EVALUATION_ROWS])
        names = [head.model_of(a) for a in block]
        out = np.empty((len(block), len(head.terms)), dtype=np.float64)
        for name in sorted(set(names)):
            rows = [i for i, n in enumerate(names) if n == name]
            out[rows] = scores(head.modules[name], matrix[start + np.asarray(rows)])
        for i, accession in enumerate(block):
            yield accession, names[i], out[i]


def floor_rows(
    head: Head, accessions: Sequence[str], vectors: np.ndarray
) -> Iterator[tuple[str, str, str, float, str]]:
    """(accession, GO id, aspect, score, model) for every term at or above the grid floor."""
    terms, aspects = head.terms, head.arrays.aspects
    for accession, model, row in scored(head, accessions, vectors):
        for j in np.flatnonzero(row >= FLOOR_CUT):
            yield accession, terms[int(j)], aspects[int(j)], float(row[int(j)]), model


def reproduce_check(
    head: Head, check: CheckScores, vectors: np.ndarray | None = None
) -> dict[str, Any]:
    """How far the apply's scores of the check's members are from the cluster's.

    ``vectors`` are the members' vectors as the caller reads them (the platform's bank);
    without them, the vectors the cluster read. Refused when a member of the check is not a
    member of the head under the same fold, or when the vocabulary differs.
    """
    if check.fold_scores.shape[1:] != (len(head.terms),):
        raise HeadInputsRefused("the check scores another vocabulary than the head's")
    for accession, fold in zip(check.accessions, check.folds.tolist(), strict=True):
        if head.fold_of.get(accession) != int(fold):
            raise HeadInputsRefused(f"the check's {accession} is not a member of fold {fold}")
    if not check.accessions:
        raise HeadInputsRefused("the check holds no member")
    read = check.vectors if vectors is None else np.asarray(vectors)
    by_fold = np.stack([row for _, _, row in scored(head, check.accessions, read)])
    full = scores(head.modules[d.FULL_MODEL], read)
    fold_gap = float(np.max(np.abs(by_fold - check.fold_scores))) if by_fold.size else 0.0
    full_gap = float(np.max(np.abs(full - check.full_scores))) if full.size else 0.0
    return {
        "members": len(check.accessions),
        "largest_difference_fold_models": fold_gap,
        "largest_difference_full_model": full_gap,
        "parity_tolerance": d.PARITY_TOLERANCE,
        "within": max(fold_gap, full_gap) <= d.PARITY_TOLERANCE,
    }


__all__ = [
    "OUTPUT_LAYER",
    "Head",
    "block_columns",
    "block_of",
    "check_block",
    "floor_rows",
    "members_per_model",
    "reproduce_check",
    "scored",
]
