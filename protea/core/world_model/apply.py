"""The apply of a world model: each target scored by the model the cross-fitting rule names.

A cut's world model is a bundle of files (:data:`BUNDLE_DOCUMENT` and one weights file per
model): the fold models, each trained without the members of one fold, the full model,
trained on every member, and the members it was trained on with their folds. The models are
named as a supervised head's are (``fold-<f>`` and ``full``,
:func:`protea.core.heads.definitions.fold_model`). The
cross-fitting rule (:meth:`WorldModelBundle.model_of`): a target that is a member is scored
by the fold model that left its fold out, so no member is scored by a model that read its
GO terms; every other target by the full model.

A target is read whole, as the laboratory's application examples are: every front it has at
the cut, nothing hidden, no dropout (the example builder's
:meth:`~protea.core.world_model.examples.batches.ExampleBuilder.application_batches`). The
model's slots of each aspect are scored against every live term of that aspect but its root,
in ascending GO id order, the decoder's probability sigmoid(logit): :func:`scored`. As the
laboratory's ``p3_world_predictions`` does (``eval/p3.py`` at sf-jepa ``e2ea695``), the
target's known terms (its closed experimental state at the cut, the t0 rules applied) and its
denied terms (its ``NOT`` terms and everything under them) are masked first: they score
``-inf``, so no rule below emits them. :func:`floor_rows` then keeps the other terms at or
above the evaluator grid's first threshold, with no top-N cap (the laboratory's function kept
the top 100 per protein and aspect). A target's rows depend on that target alone up to
float32 rounding (1.2e-7 on the toy): the forward runs a block of targets at once, and the
block's composition moves the last bits of a score.

Everything here reads files and arrays: the platform's ``apply_world_model`` and a method
image call the same functions. torch and numpy.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import torch

from protea.core.count_map.reading import FLOOR_CUT
from protea.core.heads.definitions import FULL_MODEL, fold_model
from protea.core.world_model.codecs import N_ASPECTS, TermFrame
from protea.core.world_model.definitions import FusionConfig, WorldConfig
from protea.core.world_model.examples.batches import ExampleBuilder, ExampleConfig, ExampleInputs
from protea.core.world_model.examples.state_tables import StateTable
from protea.core.world_model.fusion import FusionModel
from protea.core.world_model.network import WorldModel

#: The bundle's document: the configurations, the members and their folds, the models.
BUNDLE_DOCUMENT = "world-model.json"
#: Targets scored at a time; each block is grouped by model.
SCORING_ROWS = 512
#: The aspects in the order of the slots.
ASPECTS: tuple[str, ...] = ("P", "F", "C")


class WorldModelRefused(ValueError):
    """A bundle or an input the apply will not score, with the reason."""


def axis_digest(go_ids: Sequence[str]) -> str:
    """The sha256 of the term axis, one GO id per line in its order."""
    return hashlib.sha256("".join(f"{g}\n" for g in go_ids).encode()).hexdigest()


def _tuples(value: Any) -> Any:
    """A record's lists back to the tuples a configuration holds."""
    if isinstance(value, list):
        return tuple(_tuples(v) for v in value)
    return value


def configuration(cls: type, record: Mapping[str, Any]) -> Any:
    """A configuration dataclass from its record; a key it does not hold is refused."""
    names = {f.name for f in dataclasses.fields(cls)}
    unknown = sorted(set(record) - names)
    if unknown:
        raise WorldModelRefused(f"the bundle's {cls.__name__} holds unknown keys {unknown}")
    return cls(**{k: _tuples(v) for k, v in record.items()})


def build_model(fusion: FusionConfig, world: WorldConfig, frame: TermFrame) -> WorldModel:
    """A world model of the configurations over the frame, its weights not yet loaded."""
    codes = torch.as_tensor(np.asarray(frame.codes, dtype=np.float32))
    information = torch.as_tensor(np.asarray(frame.information, dtype=np.float32))
    return WorldModel(FusionModel(fusion, codes, information), frame, world)


@dataclass(frozen=True)
class WorldModelBundle:
    """A cut's models rebuilt for scoring, and the folds of the members they were fitted on."""

    document: dict[str, Any]
    models: dict[str, WorldModel]
    fold_of: dict[str, int]
    go_ids: tuple[str, ...]

    def model_of(self, accession: str) -> str:
        """The cross-fitting rule: a member's fold model, the full model for anyone else."""
        fold = self.fold_of.get(accession)
        return FULL_MODEL if fold is None else fold_model(fold)

    def term_aspects(self) -> np.ndarray:
        """The aspect of every term of the axis (0 P, 1 F, 2 C)."""
        return next(iter(self.models.values())).terms.aspect.cpu().numpy().astype(np.int64)

    def candidates(self) -> list[np.ndarray]:
        """Per aspect, the live terms but the root, ascending (the axis is in GO id order)."""
        aspect = self.term_aspects()
        live = np.ones(len(aspect), dtype=bool)
        roots = np.asarray(self.document["roots"], dtype=np.int64)
        live[roots[roots >= 0]] = False
        return [np.flatnonzero(live & (aspect == a)).astype(np.int64) for a in range(N_ASPECTS)]

    def example_configuration(self) -> ExampleConfig:
        """The training's example configuration, for the targets' builder (no relabel probe:
        an application example hides nothing)."""
        config = configuration(ExampleConfig, self.document["examples"])
        return dataclasses.replace(config, compensate_relabel=False)


def write_bundle(
    folder: Path,
    models: Mapping[str, WorldModel],
    members: Mapping[str, int],
    record: Mapping[str, Any],
) -> dict[str, Any]:
    """Write the models and the document; returns the document.

    ``record`` holds ``axis_sha256`` (:func:`axis_digest`), ``roots`` (the three roots' term
    indices) and ``examples`` (the training's example configuration as a record); every
    model shares one pair of configurations.
    """
    missing = sorted({"axis_sha256", "roots", "examples"} - set(record))
    if missing:
        raise WorldModelRefused(f"the bundle's record lacks {missing}")
    folder.mkdir(parents=True, exist_ok=True)
    first = next(iter(models.values()))
    files: dict[str, dict[str, str]] = {}
    for name, model in sorted(models.items()):
        path = folder / f"{name}.pt"
        torch.save(model.state_dict(), path)
        files[name] = {"file": path.name, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    document = {
        "fusion": dataclasses.asdict(first.fusion.cfg),
        "world": dataclasses.asdict(first.cfg),
        "members": sorted([a, int(f)] for a, f in members.items()),
        "models": files,
        **record,
    }
    (folder / BUNDLE_DOCUMENT).write_text(json.dumps(document, indent=1, sort_keys=True) + "\n")
    return document


def read_bundle(folder: Path, frame: TermFrame, go_ids: Sequence[str]) -> WorldModelBundle:
    """The bundle's models over ``frame``, refused unless its axis and files are the ones named."""
    document = json.loads((folder / BUNDLE_DOCUMENT).read_text())
    if document["axis_sha256"] != axis_digest(go_ids):
        raise WorldModelRefused("the frame's term axis is not the one the models were fitted on")
    fusion = configuration(FusionConfig, document["fusion"])
    world = configuration(WorldConfig, document["world"])
    fold_of = {str(a): int(f) for a, f in document["members"]}
    needed = {FULL_MODEL} | {fold_model(f) for f in fold_of.values()}
    missing = sorted(needed - set(document["models"]))
    if missing:
        raise WorldModelRefused(f"the bundle lacks the models {missing}")
    models = {}
    for name, entry in sorted(document["models"].items()):
        path = folder / entry["file"]
        if hashlib.sha256(path.read_bytes()).hexdigest() != entry["sha256"]:
            raise WorldModelRefused(f"{entry['file']} is not the file the bundle names")
        model = build_model(fusion, world, frame)
        model.load_state_dict(torch.load(path, map_location="cpu", weights_only=True))
        models[name] = model.eval()
    return WorldModelBundle(document, models, fold_of, tuple(go_ids))


def excluded(
    table: StateTable,
    rows: np.ndarray,
    candidates: Sequence[np.ndarray],
    aspect: np.ndarray,
) -> list[np.ndarray]:
    """Per aspect, (rows, candidates) bool: the pairs the apply never emits.

    A row's known terms (its closed state at the cut) and its denied terms (everything under
    its ``NOT`` terms), the laboratory's ``excluded`` over its ``known`` and ``denied``.
    """
    column = np.full(len(aspect), -1, dtype=np.int64)
    for cols in candidates:
        column[np.asarray(cols, dtype=np.int64)] = np.arange(len(cols))
    out = [np.zeros((len(rows), len(cols)), dtype=bool) for cols in candidates]
    index = torch.as_tensor(np.asarray(rows, dtype=np.int64), device=table.closed_crow.device)
    for name in ("closed", "negated"):
        position, term = (x.cpu().numpy() for x in table.pairs(name, index))
        j = column[term]
        for a in range(len(candidates)):
            on = (j >= 0) & (aspect[term] == a)
            out[a][position[on], j[on]] = True
    return out


@torch.no_grad()
def _scores(model: WorldModel, batch: Any, candidates: list[np.ndarray]) -> list[np.ndarray]:
    """Per aspect, the (rows, candidates) probabilities of one batch under one model."""
    slots = model(batch).slots.float()
    queries = model.query_vectors()
    out = []
    for a, cols in enumerate(candidates):
        q = queries[torch.as_tensor(cols, dtype=torch.long)]
        out.append(torch.sigmoid(model.sets.block(slots[:, a], q)).double().numpy())
    return out


def scored(
    bundle: WorldModelBundle,
    builder: ExampleBuilder,
    accessions: Sequence[str],
    size: int = SCORING_ROWS,
) -> Iterator[tuple[str, str, list[np.ndarray]]]:
    """(accession, model, per-aspect probabilities over :meth:`candidates`) per target.

    ``accessions`` name the rows of the builder's state table in order. Targets are scored
    ``size`` at a time, each block grouped by model. A target's known and denied terms
    (:func:`excluded`) score ``-inf``.
    """
    candidates = bundle.candidates()
    aspect = bundle.term_aspects()
    m = builder.inputs.table.m
    if len(accessions) != m:
        raise WorldModelRefused(f"{len(accessions)} targets for {m} state rows")
    unknown = sorted({bundle.model_of(a) for a in accessions} - set(bundle.models))
    if unknown:
        raise WorldModelRefused(f"the bundle lacks the models {unknown}")
    for start in range(0, len(accessions), size):
        block = list(accessions[start : start + size])
        names = [bundle.model_of(a) for a in block]
        out = [np.empty((len(block), len(cols)), dtype=np.float64) for cols in candidates]
        for name in sorted(set(names)):
            rows = np.asarray([i for i, n in enumerate(names) if n == name], dtype=np.int64)
            (batch,) = builder.application_batches(start + rows, size=len(rows))
            for a, matrix in enumerate(_scores(bundle.models[name], batch, candidates)):
                out[a][rows] = matrix
        masks = excluded(builder.inputs.table, start + np.arange(len(block)), candidates, aspect)
        for a in range(N_ASPECTS):
            out[a][masks[a]] = -np.inf
        for i, accession in enumerate(block):
            yield accession, names[i], [out[a][i] for a in range(N_ASPECTS)]


def application_builder(inputs: ExampleInputs, config: ExampleConfig, cut: int) -> ExampleBuilder:
    """The builder of a side's application examples, every row in its order.

    An application example draws nothing (no kind, no mask, no dropout), so the builder is
    made with no kind shares and no relabel probe: a set of targets need not hold a member
    of every kind, as a training partition must.
    """
    quiet = dataclasses.replace(
        config, shares=(0.0, 0.0, 0.0), compensate_relabel=False, gain_mix=0.0
    )
    every = {"fit": np.arange(inputs.table.m, dtype=np.int64)}
    return ExampleBuilder(dataclasses.replace(inputs, partitions=every), quiet, cut, "fit")


#: The columns of the rows a bundle writes (the parity scores and the apply's rows).
ROW_COLUMNS: tuple[str, ...] = ("accession", "go_id", "aspect", "score", "model")


def rows_table(rows: Iterable[tuple[str, str, str, float, str]]) -> pa.Table:
    """:func:`floor_rows` as a table of :data:`ROW_COLUMNS`."""
    found = list(rows)
    return pa.table(
        {
            "accession": pa.array([r[0] for r in found], pa.string()),
            "go_id": pa.array([r[1] for r in found], pa.string()),
            "aspect": pa.array([r[2] for r in found], pa.string()),
            "score": pa.array([r[3] for r in found], pa.float64()),
            "model": pa.array([r[4] for r in found], pa.string()),
        }
    )


def floor_rows(
    bundle: WorldModelBundle,
    builder: ExampleBuilder,
    accessions: Sequence[str],
) -> Iterator[tuple[str, str, str, float, str]]:
    """(accession, GO id, aspect, score, model) for every candidate at or above the floor,
    the target's known and denied terms out."""
    candidates = bundle.candidates()
    for accession, model, per_aspect in scored(bundle, builder, accessions):
        for a, row in enumerate(per_aspect):
            for j in np.flatnonzero(row >= FLOOR_CUT):
                term = int(candidates[a][int(j)])
                yield accession, bundle.go_ids[term], ASPECTS[a], float(row[int(j)]), model


__all__ = [
    "BUNDLE_DOCUMENT",
    "ROW_COLUMNS",
    "SCORING_ROWS",
    "WorldModelBundle",
    "WorldModelRefused",
    "application_builder",
    "axis_digest",
    "build_model",
    "configuration",
    "excluded",
    "floor_rows",
    "read_bundle",
    "rows_table",
    "scored",
    "write_bundle",
]
