"""Export a window's evidence tokens: the records behind the trees' columns, as tokens (rung 11b).

The copy-refine-generate reader (ADR-D69 decision 1) reads every column the trees over the
sources read (rung 11a) and, besides, the records behind them, as tokens
(:mod:`protea.core.evidence_tokens`). This operation writes them for one window, on the
trees' own rows:

- ``mode: "fit"``, on a fitting window: ``rows`` names the trees' export
  (``export_reranker_dataset_from_sources``) by its job and its manifest's sha256. The export
  is rebuilt as it ran (its stack, its windows, its instance) and the window's candidates are
  its rows, checked against the export's file of the window. Labels are written only for
  the expanded rows of ``candidate_expansion``: the main rows' labels are the export's.
- ``mode: "apply"``, on the read window: ``rows`` is the label-to-set map of the stack's
  calibrated sets on the window, assembled as ``apply_reranker_over_sources`` assembles them,
  and ``sources`` names the trees' export whose stack declares them. The window's truth is
  never read.

Every file holds a class: ``same_as_trees`` (the candidates, each sub-source's scores on
them, and the neighbour, homology and own tokens) or ``extra:<name>`` for each of
``extras``. Evidence codes are a signal, never a filter: the tokens keep every evidence
channel, and ``behind_the_score`` marks the rows each sub-source's score was computed from.

The test of the same information (design 1.3) runs inside the export: every column of the
trees' export but the information accretion (the scores' columns and those derived from
records) is recomputed from the tokens and the scores with the trees' own functions and
compared, row by row, with the trees' own (the export's file of a fitting window; the trees'
function on the same rows of the read window). The comparison is recorded in the manifest
(``same_information``), every differing column with its count and first rows.

The files live under ``evidence-tokens/<window>/<mode>/<manifest sha256>/``. Run on
``protea.training``, one at a time.
"""

from __future__ import annotations

import re
import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any, Literal

import pandas as pd
import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from sqlalchemy.orm import Session

from protea.core.code_revision import code_revision
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.evidence_tokens import (
    CANDIDATES,
    COVERAGE,
    DONOR_DETAIL,
    EXPANDED_ROWS,
    EXTRAS,
    FILE_CLASSES,
    HOMOLOGY_TOKENS,
    KNOWN_TERMS,
    MANIFEST,
    NEIGHBOUR_TOKENS,
    OTHER_NEIGHBOUR_DONORS,
    OWN_SUMMARY,
    OWN_TOKENS,
    PAIR_ALIGNMENTS,
    PREFIX,
    RETRIEVAL_DEPTH_DONORS,
    SUB_SOURCE_SCORES,
    WORLD_SOURCE,
    files_of,
)
from protea.core.evidence_tokens.alignments import PAIR_ALIGNMENT_SCHEMA
from protea.core.evidence_tokens.coverage import Tally
from protea.core.evidence_tokens.donor_detail import DONOR_DETAIL_SCHEMA
from protea.core.evidence_tokens.expansion import EXPANDED_FIT_SCHEMA, EXPANDED_SCHEMA
from protea.core.evidence_tokens.links import Closure
from protea.core.evidence_tokens.own_summary import OWN_SUMMARY_SCHEMA
from protea.core.evidence_tokens.recompute import (
    COMPARED_COLUMNS,
    WinnerColumns,
    differences,
)
from protea.core.evidence_tokens.tokens import (
    CANDIDATE_SCHEMA,
    HOMOLOGY_SCHEMA,
    KNOWN_TERMS_SCHEMA,
    NEIGHBOUR_SCHEMA,
    OWN_SCHEMA,
    SCORE_SCHEMA,
    WORLD_SOURCE_SCHEMA,
)
from protea.core.file_stage import file_sha256, write_record
from protea.core.input_coverage import FieldRule
from protea.core.operations import _calibration_records as records
from protea.core.operations._evidence_token_extras import (
    certify_world_source,
    own_channels,
    write_donor_detail,
    write_expansion,
    write_known_terms,
    write_own_summary,
    write_pair_alignments,
    write_world_source,
)
from protea.core.operations._evidence_token_reads import TARGETS_PER_BATCH
from protea.core.operations._evidence_token_sources import (
    NeighbourReading,
    homology_sub_source,
    neighbour_sub_source,
    other_neighbour_sub_source,
    own_batch,
)
from protea.core.operations._evidence_token_window import (
    TokenWindow,
    TreesExport,
    apply_token_window,
    fit_token_window,
    trees_export,
)
from protea.core.operations._evidence_token_writing import (
    Files,
    WindowState,
    candidate_scores,
    protein_slices,
    token_strata,
    write_candidates,
    write_scores,
)
from protea.core.operations._method_node import scratch_root
from protea.core.reranker_sources.features import DONOR_SOURCES
from protea.core.utils import contract_payload

_SHA256 = re.compile(r"^[0-9a-f]{64}$")

#: Every file an export may write, with its schema (a fitting window's expanded rows read
#: :data:`EXPANDED_FIT_SCHEMA`).
SCHEMAS: dict[str, pa.Schema] = {
    CANDIDATES: CANDIDATE_SCHEMA,
    SUB_SOURCE_SCORES: SCORE_SCHEMA,
    NEIGHBOUR_TOKENS: NEIGHBOUR_SCHEMA,
    HOMOLOGY_TOKENS: HOMOLOGY_SCHEMA,
    OWN_TOKENS: OWN_SCHEMA,
    RETRIEVAL_DEPTH_DONORS: NEIGHBOUR_SCHEMA,
    OTHER_NEIGHBOUR_DONORS: NEIGHBOUR_SCHEMA,
    KNOWN_TERMS: KNOWN_TERMS_SCHEMA,
    OWN_SUMMARY: OWN_SUMMARY_SCHEMA,
    DONOR_DETAIL: DONOR_DETAIL_SCHEMA,
    PAIR_ALIGNMENTS: PAIR_ALIGNMENT_SCHEMA,
    WORLD_SOURCE: WORLD_SOURCE_SCHEMA,
    EXPANDED_ROWS: EXPANDED_SCHEMA,
}


class _Strict(BaseModel):
    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")


class TreesExportReference(_Strict):
    """The trees' export a token export follows: its job and its manifest's sha256."""

    job_id: str
    manifest_sha256: str

    @field_validator("job_id")
    @classmethod
    def _a_job(cls, value: str) -> str:
        return _uuid(value, "the trees' export job")

    @field_validator("manifest_sha256")
    @classmethod
    def _a_sha(cls, value: str) -> str:
        if not _SHA256.match(value):
            raise ValueError(f"{value!r} is not a sha256 (64 lowercase hexadecimal digits)")
        return value


class StoredFile(_Strict):
    """A file in the store, named by its uri and its sha256."""

    uri: Annotated[str, Field(min_length=1)]
    sha256: str

    @field_validator("sha256")
    @classmethod
    def _a_sha(cls, value: str) -> str:
        if not _SHA256.match(value):
            raise ValueError(f"{value!r} is not a sha256 (64 lowercase hexadecimal digits)")
        return value


def _uuid(value: str, what: str) -> str:
    try:
        return str(uuid.UUID(str(value)))
    except ValueError as exc:
        raise ValueError(f"{what} {value!r} is not a uuid") from exc


class ExportEvidenceTokensPayload(ProteaPayload, frozen=True):
    """One window's export: its mode, its rows, the trees' stack and the extras it writes.

    ``rows`` is, in mode ``fit``, the trees' export (``job_id`` and ``manifest_sha256``)
    and, in mode ``apply``, the label-to-set map of the stack's calibrated sets on the
    window, ``sources`` then naming the trees' export whose stack declares them.
    ``world_source_set_id`` is the world model's set on the window, named exactly when the
    extra ``world_source`` is and certified on the window before anything is read;
    ``pair_alignments_file`` the cluster stage's pair alignments, read in place of
    computing them.
    """

    evaluation_set_id: str
    mode: Literal["fit", "apply"]
    rows: Annotated[dict[str, str], Field(min_length=1)]
    sources: TreesExportReference | None = None
    extras: list[str] = Field(default_factory=list)
    world_source_set_id: str | None = None
    pair_alignments_file: StoredFile | None = None

    @field_validator("evaluation_set_id")
    @classmethod
    def _a_window(cls, value: str) -> str:
        return _uuid(value, "the window")

    @field_validator("extras")
    @classmethod
    def _declared_extras(cls, value: list[str]) -> list[str]:
        unknown = sorted(set(value) - set(EXTRAS))
        if unknown:
            raise ValueError(f"unknown extras {unknown}; the extras are {list(EXTRAS)}")
        if len(set(value)) != len(value):
            raise ValueError(f"an extra is listed twice: {value}")
        return [name for name in EXTRAS if name in value]

    @model_validator(mode="after")
    def _consistent(self) -> ExportEvidenceTokensPayload:
        if self.mode == "fit":
            TreesExportReference.model_validate(self.rows)
            if self.sources is not None:
                raise ValueError("mode fit reads the stack from the export its rows name")
        else:
            for label, set_id in self.rows.items():
                _uuid(set_id, f"input {label!r}")
            if self.sources is None:
                raise ValueError("mode apply names the trees' export its stack is in (sources)")
        if "candidate_expansion" in self.extras and "known_state" not in self.extras:
            raise ValueError("candidate_expansion reads the known state: add known_state")
        if ("world_source" in self.extras) != (self.world_source_set_id is not None):
            raise ValueError("world_source_set_id is named exactly when world_source is an extra")
        if self.world_source_set_id is not None:
            _uuid(self.world_source_set_id, "the world source set")
        if self.pair_alignments_file is not None and "pair_alignments" not in self.extras:
            raise ValueError("pair_alignments_file is read only with the extra pair_alignments")
        return self

    def trees(self) -> TreesExportReference:
        """The trees' export the tokens follow."""
        if self.mode == "fit":
            return TreesExportReference.model_validate(self.rows)
        assert self.sources is not None
        return self.sources


@dataclass(frozen=True)
class Written:
    """What one window's writing leaves for the manifest."""

    files: dict[str, int]
    counts: dict[str, int]
    same_information: dict[str, Any]
    coverage: dict[str, Any]


def _state(session: Session, window: TokenWindow, root: Path) -> WindowState:
    ancestry = window.side.ancestry
    closure = Closure.of(ancestry, [*ancestry.terms, *ancestry.primaries])
    scores, raw = candidate_scores(session, window)
    winners = WinnerColumns.of(window.export.stack, scores)
    return WindowState(session, window, Files(root), closure, scores, raw, winners)


def _sub_sources(state: WindowState, p: ExportEvidenceTokensPayload) -> NeighbourReading:
    """Every homology vote's and nearest neighbour's tokens, one sub-source at a time.

    A nearest neighbour whose source is one of the trees' donor sources gives the neighbour
    tokens; any other gives the extra ``other_neighbour_donors``, when listed, and nothing
    of ``same_as_trees``.
    """
    reading = NeighbourReading(
        depth="retrieval_depth_donors" in p.extras,
        detail="donor_detail" in p.extras,
        pairs="pair_alignments" in p.extras,
    )
    others = "other_neighbour_donors" in p.extras
    kinds = state.window.export.kinds()
    for column, sub in enumerate(state.window.export.stack):
        if kinds[sub.label] == "homology_vote":
            homology_sub_source(state, column, sub)
        elif kinds[sub.label] == "nearest_neighbour" and sub.source in DONOR_SOURCES:
            neighbour_sub_source(state, column, sub, reading)
        elif kinds[sub.label] == "nearest_neighbour" and others:
            other_neighbour_sub_source(state, sub, reading)
    return reading


def _own(state: WindowState, p: ExportEvidenceTokensPayload, candidates: pd.DataFrame) -> None:
    """The own tokens, and the own summary when it is an extra, batch by batch."""
    admitted = own_channels(state)
    summary = "own_nonexperimental_summary" in p.extras
    for batch, rows in protein_slices(state.scores.accessions, TARGETS_PER_BATCH):
        own = own_batch(state, batch, rows, admitted)
        if summary:
            write_own_summary(state, candidates, rows, own)


def _extras(
    state: WindowState,
    p: ExportEvidenceTokensPayload,
    candidates: pd.DataFrame,
    reading: NeighbourReading,
) -> None:
    if "known_state" in p.extras:
        leaves = write_known_terms(state)
        if "candidate_expansion" in p.extras:
            write_expansion(state, leaves, candidates)
    if "donor_detail" in p.extras:
        write_donor_detail(state, reading)
    if "pair_alignments" in p.extras:
        stored = None if p.pair_alignments_file is None else p.pair_alignments_file.model_dump()
        write_pair_alignments(state, reading, stored)
    if p.world_source_set_id is not None:
        write_world_source(state, p.world_source_set_id, candidates)


def same_information(state: WindowState) -> dict[str, Any]:
    """The trees' columns recomputed from the tokens and the scores, against the trees' own."""
    window = state.window
    recomputed = state.winners.recomputed(window.export.stack, state.scores)
    keys = [f"{a}|{g}" for a, g in zip(window.accessions, window.go_ids, strict=True)]
    found = differences(recomputed, window.reference, keys)
    return {
        "columns": list(COMPARED_COLUMNS),
        "rows": len(keys),
        "differences": found,
        "donor_rows_without_a_record": int(state.winners.unread().sum()),
        "reproduced": not found,
    }


def _coverage(state: WindowState, candidates: pd.DataFrame) -> dict[str, Any]:
    """The parity tables: the candidates (which token kinds reach each), then each kind's."""
    fields = {f"reached_by_{kind}": FieldRule() for kind in sorted(state.reached)}
    table = Tally("evidence_token_candidates", "candidate", fields)
    counted = pd.DataFrame({name: state.reached[name[11:]] for name in fields})
    counted["stratum"] = token_strata(state, candidates).to_numpy()
    table.add(counted)
    window = state.window_id
    tables = {"candidates": table.document(window)}
    tables.update({kind: tally.document(window) for kind, tally in sorted(state.tallies.items())})
    return tables


def write_window(
    session: Session, window: TokenWindow, p: ExportEvidenceTokensPayload, root: Path
) -> Written:
    """Every file of one window's export into ``root``, and what the manifest records of it."""
    state = _state(session, window, root)
    candidates = write_candidates(state)
    write_scores(state)
    reading = _sub_sources(state, p)
    _own(state, p, candidates)
    _extras(state, p, candidates, reading)
    schemas = {name: SCHEMAS[name] for name in files_of(tuple(p.extras))}
    if window.fit is not None and "candidate_expansion" in p.extras:
        schemas[EXPANDED_ROWS] = EXPANDED_FIT_SCHEMA
    state.files.close(schemas)
    return Written(
        files=dict(state.files.rows),
        counts=dict(sorted(state.counts.items())),
        same_information=same_information(state),
        coverage=_coverage(state, candidates),
    )


def manifest_of(
    p: ExportEvidenceTokensPayload, window: TokenWindow, written: Written, root: Path
) -> dict[str, Any]:
    """The export's record: its mode, rows, stack, inputs, files and the test's result."""
    export: TreesExport = window.export
    photo = window.side.photo
    return {
        "export": "evidence_tokens",
        "mode": p.mode,
        "window": str(window.side.window.id),
        "rows": p.rows,
        "trees_export": {
            "job_id": export.job_id,
            "manifest_sha256": p.trees().manifest_sha256,
            "prefix": export.prefix,
        },
        "stack": export.manifest["stack"],
        "raw_sets": {label: raw.set_id for label, raw in sorted(window.raw_inputs.items())},
        "photo": {
            "id": str(photo.id),
            "annotation_set_id": str(photo.annotation_set_id),
            "channel_table_sha256": photo.channel_table_sha256,
        },
        "ontology": {
            "pivot_snapshot_id": str(window.side.window.pivot_snapshot_id),
            "obo_sha256": file_sha256(Path(window.side.obo_path)),
        },
        "extras": list(p.extras),
        "world_source_set_id": p.world_source_set_id,
        "pair_alignments_file": None
        if p.pair_alignments_file is None
        else p.pair_alignments_file.model_dump(),
        "files": {
            name: {
                "class": FILE_CLASSES[name],
                "rows": rows,
                "sha256": file_sha256(root / name),
            }
            for name, rows in sorted(written.files.items())
        },
        "counts": written.counts,
        "same_information": written.same_information,
        "code_revision": code_revision(),
    }


class ExportEvidenceTokensOperation:
    """Export one window's evidence tokens on the trees' rows, with the test of the same information."""

    name = "export_evidence_tokens"
    description = (
        "Export the evidence tokens of one window (rung 11b): the records behind the trees over "
        "the sources' columns (neighbour, homology and own tokens, every evidence channel kept), "
        "on the trees' rows, with the declared extras; the trees' columns are recomputed from "
        "the tokens and the scores and compared with the trees' own. Mode fit follows the "
        "trees' export on a fitting window; mode apply reads the stack's calibrated sets on "
        "the read window and never its truth."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        extras = payload.get("extras") or []
        return (
            f"{payload.get('mode', '?')} tokens on window {payload.get('evaluation_set_id', '?')}"
            + (f" with {', '.join(extras)}" if extras else "")
        )

    def execute(self, session: Any, payload: dict[str, Any], *, emit: EmitFn) -> OperationResult:
        p = ExportEvidenceTokensPayload.model_validate(contract_payload(payload))
        reference = p.trees()
        export = trees_export(session, reference.job_id, reference.manifest_sha256)
        if p.world_source_set_id is not None:
            certify_world_source(session, p.world_source_set_id, p.evaluation_set_id)
        store = records.calibration_store()
        with tempfile.TemporaryDirectory(prefix="protea-tokens-", dir=scratch_root()) as tmp:
            work, root = Path(tmp) / "window", Path(tmp) / "files"
            root.mkdir()
            if p.mode == "fit":
                window = fit_token_window(session, export, p.evaluation_set_id, work, emit)
            else:
                window = apply_token_window(session, export, p.evaluation_set_id, p.rows, work)
            written = write_window(session, window, p, root)
            write_record(root / COVERAGE, written.coverage)
            manifest = manifest_of(p, window, written, root)
            manifest["coverage_sha256"] = file_sha256(root / COVERAGE)
            write_record(root / MANIFEST, manifest)
            sha = file_sha256(root / MANIFEST)
            prefix = f"{PREFIX}/{window.side.window.id}/{p.mode}/{sha}"
            files = {
                name: {
                    "uri": str(store.put(f"{prefix}/{name}", root / name)),
                    "sha256": file_sha256(root / name),
                }
                for name in (*written.files, COVERAGE, MANIFEST)
            }
        result = {
            "manifest_sha256": sha,
            "prefix": prefix,
            "files": files,
            "candidates": written.files[CANDIDATES],
            "same_information": written.same_information["reproduced"],
            "differing_columns": sorted(written.same_information["differences"]),
        }
        emit("export_evidence_tokens.done", None, result, "info")
        return OperationResult(result=result)


__all__ = [
    "SCHEMAS",
    "ExportEvidenceTokensOperation",
    "ExportEvidenceTokensPayload",
    "StoredFile",
    "TreesExportReference",
    "manifest_of",
    "same_information",
    "write_window",
]
