"""A cut's world-model inputs: its export folder, its term codes, and the example inputs of a side.

The cluster stage fits the world model from the folder ``export_world_model_training_set``
wrote (``world-model-training/<cut>/<manifest sha256>/``), the cut's term codes and the
embedding bank; the apply and the method image score from the same files. This module reads
them, each checked before it is used:

- :func:`verified_manifest`: the folder is named by its manifest's sha256 and every file
  hashes as the manifest records, else :class:`ManifestRefused` (the stage's exit 3);
- :func:`term_codes_matrix`: each term-codes file the manifest names, by its sha256, on the
  cut's axis (one source, or several side by side);
- :func:`read_cut`: the axis, the graph, the frame with its codes, the members', targets' and
  donors' states, the members' rebuilt past and the neighbour lists;
- :func:`side_inputs`: the example inputs of one side (the members to train on, the targets to
  score), their neighbours drawn from the donors' states and vectors.

A folder of either form is read (:data:`protea.core.world_model.files.FORMS`): its manifest
names the form, and each form's files are checked. The form ``presence`` reads its direct
rows from ``direct_rows.parquet``, and its past in one of two declared arms
(:func:`earlier_pairs`): as exported, the real past not intersected with the cut's state, or
restricted to the pairs the cut's state also holds (``held_at_cut``).

numpy, pyarrow and torch.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import torch

from protea.core.file_stage import file_sha256, read_record
from protea.core.term_codes.codes import (
    joined_term_code_matrix,
    read_term_codes,
    term_code_matrix,
)
from protea.core.world_model import files
from protea.core.world_model.codecs import TermFrame, term_frame
from protea.core.world_model.examples.batches import ExampleInputs
from protea.core.world_model.examples.graph import GraphArrays, GraphTensors
from protea.core.world_model.examples.state_tables import StateArrays, StateTable
from protea.core.world_model.examples.twins import DonorSide, NeighbourLists


class InputsRefused(ValueError):
    """An input the world model will not read, with the reason (the stage's exit 2)."""


class ManifestRefused(InputsRefused):
    """An export folder that is not the one its manifest names (the stage's exit 3)."""


def verified_manifest(folder: Path, expected_sha256: str | None = None) -> dict[str, Any]:
    """The export's manifest, refused unless the folder holds every file it records, each
    hashing as recorded, and the manifest hashes to ``expected_sha256`` (the folder's name
    when None)."""
    path = folder / files.MANIFEST
    expected = folder.name if expected_sha256 is None else expected_sha256
    if not path.is_file() or file_sha256(path) != expected:
        raise ManifestRefused(f"{path} is not the manifest hashing to {expected}")
    manifest = read_record(path)
    if manifest.get("status") != "complete":
        raise ManifestRefused(f"{path} records the status {manifest.get('status')!r}")
    try:
        form = files.form_of(manifest)
    except files.TrainingSetRefused as exc:
        raise ManifestRefused(f"{path}: {exc}") from exc
    named = manifest.get("files") or {}
    missing = sorted(set(files.files_of(form)) - {files.MANIFEST} - set(named))
    if missing:
        raise ManifestRefused(f"{path} names no digest for {missing}")
    for name, digest in sorted(named.items()):
        if not (folder / name).is_file() or file_sha256(folder / name) != digest:
            raise ManifestRefused(f"{folder / name} does not hash to what the manifest records")
    return manifest


def term_codes_matrix(directory: Path, manifest: Mapping[str, Any], go_ids: Sequence[str]) -> Any:
    """The cut's term codes on its axis, each file checked against the manifest's sha256."""
    named = manifest.get("term_codes") or []
    if not named:
        raise InputsRefused("the export names no term codes")
    loaded = []
    for record in named:
        path = directory / record["file"]
        if not path.is_file() or file_sha256(path) != record["sha256"]:
            raise InputsRefused(f"{path} is not the term-codes file the export names")
        loaded.append(read_term_codes(path))
    if len(loaded) == 1:
        return term_code_matrix(loaded[0], go_ids)
    return joined_term_code_matrix(loaded, go_ids)


@dataclass(frozen=True)
class Side:
    """The proteins of one side (members, targets or donors), in accession order."""

    accessions: tuple[str, ...]
    md5s: tuple[str, ...]
    arrays: StateArrays
    table: pa.Table

    def subset(self, keep: Sequence[str], cut: CutFiles) -> Side:
        """The side restricted to ``keep`` (in accession order)."""
        wanted = pa.array(sorted(set(keep)), pa.string())
        table = self.table.filter(pc.is_in(self.table.column("accession"), value_set=wanted))
        return side_of(cut, table)


@dataclass(frozen=True)
class CutFiles:
    """An export folder, read: the manifest, the axis, the graph, the frame and the tables."""

    folder: Path
    manifest: dict[str, Any]
    go_ids: tuple[str, ...]
    graph: GraphArrays
    frame: TermFrame
    tables: dict[str, pa.Table]

    @property
    def form(self) -> str:
        return files.form_of(self.manifest)

    def state_inputs(self, table: pa.Table) -> files.StateInputs:
        return files.StateInputs(
            members=table,
            states=self.tables[files.STATES],
            denials=self.tables[files.DENIALS],
            dated_rows=self.tables[files.rows_file(self.form)],
            go_ids=self.go_ids,
            graph=self.graph,
            information=self.frame.information,
        )


def side_of(cut: CutFiles, table: pa.Table) -> Side:
    """A side's proteins and state arrays from its table (members, targets or donors)."""
    accessions, arrays = files.states(cut.state_inputs(table))
    md5s = tuple(str(m) for m in table.column("sequence_md5").to_pylist())
    return Side(accessions, md5s, arrays, table)


_TABLES = (
    files.MEMBERS,
    files.TARGETS,
    files.DONORS,
    files.STATES,
    files.DENIALS,
    files.EARLIER_STATES,
    files.TERMS,
    files.NEIGHBOURS,
)


def read_cut(
    folder: Path, term_codes_dir: Path | None, expected_sha256: str | None = None
) -> CutFiles:
    """An export folder, checked, with the frame's codes from ``term_codes_dir`` (a frame
    without codes when None: the readers that need no codes)."""
    manifest = verified_manifest(folder, expected_sha256)
    names = (*_TABLES, files.rows_file(files.form_of(manifest)))
    tables = {name: pq.read_table(folder / name) for name in names}
    go_ids, graph, frame = files.ontology(tables[files.TERMS])
    if term_codes_dir is not None:
        frame = term_frame(term_codes_matrix(term_codes_dir, manifest, go_ids), go_ids, frame)
    return CutFiles(folder, manifest, go_ids, graph, frame, tables)


#: The two declared arms of the past a cut is calibrated on: as the export wrote it, or kept
#: to the pairs the cut's state also holds (the form ``presence`` only).
PAST_ARMS: tuple[str, ...] = ("as_exported", "held_at_cut")


def earlier_pairs(
    cut: CutFiles, members: Side, arm: str = PAST_ARMS[0]
) -> tuple[np.ndarray, np.ndarray]:
    """The members' closed pairs in the past, by member row, in one of :data:`PAST_ARMS`.

    The form ``dates`` holds its rebuilt past inside the cut's state already, so only the
    form ``presence`` reads the arm ``held_at_cut``.
    """
    if arm not in PAST_ARMS:
        raise InputsRefused(f"the past's arm {arm!r} is not one of {PAST_ARMS}")
    if arm == "held_at_cut" and cut.form != files.PRESENCE_FORM:
        raise InputsRefused(f"the arm held_at_cut reads the presence form, not {cut.form!r}")
    return files.earlier_pairs_of(
        cut.tables[files.EARLIER_STATES],
        members.accessions,
        cut.go_ids,
        held_at_cut_only=arm == "held_at_cut",
    )


def closed_pairs(side: Side) -> tuple[np.ndarray, np.ndarray]:
    """A side's closed pairs at the cut, by row."""
    indptr = side.arrays.closed_indptr
    rows = np.repeat(np.arange(len(indptr) - 1, dtype=np.int64), np.diff(indptr))
    return rows, np.asarray(side.arrays.closed_indices, dtype=np.int64)


def neighbour_arrays(cut: CutFiles, side: Side, donors: Side) -> dict[str, np.ndarray]:
    """The side's lists over the donors' rows (``NeighbourLists.of``'s arrays)."""
    table = cut.tables[files.NEIGHBOURS]
    asked = pa.array(list(side.accessions), pa.string())
    table = table.filter(pc.is_in(table.column("accession"), value_set=asked))
    return files.neighbour_lists(table, side.accessions, donors.accessions)


def float_rows(vectors: np.ndarray) -> torch.Tensor:
    return torch.as_tensor(np.ascontiguousarray(np.asarray(vectors, dtype=np.float32)))


@dataclass(frozen=True)
class SideVectors:
    """The sequence vectors of a side's rows and of the donors' rows, in their orders."""

    side: np.ndarray
    donors: np.ndarray


def side_inputs(
    cut: CutFiles,
    side: Side,
    donors: Side,
    vectors: SideVectors,
    partitions: Mapping[str, np.ndarray],
    device: torch.device | str = "cpu",
) -> ExampleInputs:
    """The example inputs of one side, every front included."""
    graph = GraphTensors.of(cut.graph, device)
    information = torch.as_tensor(np.asarray(cut.frame.information, dtype=np.float32))
    donor_side = DonorSide(
        table=StateTable.of(donors.arrays, cut.graph, device),
        vectors=float_rows(vectors.donors).to(device),
        codes=torch.as_tensor(np.asarray(cut.frame.codes, dtype=np.float32)).to(device),
        information=information.to(device),
        term_aspect=torch.as_tensor(cut.graph.aspect.astype(np.int64)).to(device),
    )
    lists = NeighbourLists.of(neighbour_arrays(cut, side, donors), device)
    return ExampleInputs(
        graph=graph,
        table=StateTable.of(side.arrays, cut.graph, device),
        vectors=float_rows(vectors.side).to(device),
        information=information.to(device),
        partitions={k: np.asarray(v, dtype=np.int64) for k, v in partitions.items()},
        gain_pool=np.zeros(0, dtype=np.int64),
        neighbours=lists,
        donors=donor_side,
    )


def with_gain_pool(inputs: ExampleInputs, pool: np.ndarray) -> ExampleInputs:
    return dataclasses.replace(inputs, gain_pool=np.asarray(pool, dtype=np.int64))


__all__ = [
    "PAST_ARMS",
    "CutFiles",
    "InputsRefused",
    "ManifestRefused",
    "Side",
    "SideVectors",
    "closed_pairs",
    "earlier_pairs",
    "neighbour_arrays",
    "read_cut",
    "side_inputs",
    "side_of",
    "term_codes_matrix",
    "verified_manifest",
    "with_gain_pool",
]
