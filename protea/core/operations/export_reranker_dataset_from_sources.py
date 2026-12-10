"""Export the rows the trees over the sources are fitted on: a stack's candidates on the fitting windows.

The stack is declared as a calibrated maximum's (rung 8): each sub-source by its label,
kind and channel, read through the out-of-fold artifact of the calibration adopted for
it, on the fitting windows that artifact was fitted on and under the same fold
assignment. Each sub-source feeds one of the contract's sources (``feature_sources``
names it where its kind feeds several). On every fitting window, the candidates are the
union of the sub-sources' rows inside the window's benchmark pairs, and their columns
are the contract's source families (protea-contracts 2.0.0), computed from what each
sub-source stored (:mod:`protea.core.operations._reranker_source_rows`) by
:func:`protea.core.reranker_sources.features.source_features`.

One parquet file per window holds its candidates, ordered by protein, aspect and term:
the keys (``window``, ``accession``, ``aspect``, ``go_id``), the evaluator cell, the
fitting flag, the label (whether the term is among the pair's gains), the protein's fold,
the group (a number per window, protein and aspect, running over the windows) and the 57
source columns as floats, each categorical column holding its value's code
(:data:`protea.core.reranker_sources.encoding.CATEGORY_VALUES`). The manifest
``reranker-dataset.json`` names the stack, the windows and their information-accretion
sets, the fold assignment, the families and their feature-schema sha, the codes, and
each file's sha256 and rows. The files go to the store under
``reranker-over-sources/<instance release>/<manifest sha256>/``; the same inputs write the
same bytes, and nothing is fitted.

Exports a stack's candidates on the fitting windows with the contract's source columns,
for the trees over the sources (rung 11a): one parquet file per window and a manifest. A
job on ``protea.training``.

Payload fields: ``name``, ``fitting_windows``, ``sub_sources`` (as
``fit_calibrated_maximum`` declares them), ``feature_sources`` (a label to the source it
feeds, where its kind feeds several), ``folds``, ``information_accretion_set_ids``.
"""

from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Annotated, Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from protea_contracts import compute_feature_schema_sha
from pydantic import Field

from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.file_stage import file_sha256, write_record
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_fit import FitCodes
from protea.core.operations._calibration_frame import (
    fit_instance,
    fit_window,
    fitting_windows,
    information_accretion_sets,
)
from protea.core.operations._calibration_payload import (
    FitCalibratedMaximumPayload,
    SourceDeclaration,
    _FitPayload,
)
from protea.core.operations._method_node import scratch_root
from protea.core.operations._reranker_source_rows import (
    WindowCandidates,
    information_accretion_of,
    raw_origin,
    stack_sub_sources,
    window_candidates,
)
from protea.core.operations.fit_calibrated_maximum import MaximumContext, sub_sources
from protea.core.operations.fit_regime_calibration import LowerLevel
from protea.core.reranker_sources.columns import SOURCE_FEATURE_COLUMNS, SOURCE_FEATURE_FAMILIES
from protea.core.reranker_sources.encoding import as_floats, category_record
from protea.core.utils import contract_payload

#: Where an export's files live in the store.
PREFIX = "reranker-over-sources"
#: The export's manifest.
MANIFEST = "reranker-dataset.json"
#: The columns of a file before the source columns.
KEY_COLUMNS: tuple[str, ...] = (
    "window",
    "accession",
    "aspect",
    "go_id",
    "cell",
    "fitting",
    "label",
    "fold",
    "group",
)
#: Rows per row group: what the trainer's sequence reads at once.
ROW_GROUP = 65_536


class ExportRerankerDatasetPayload(_FitPayload, frozen=True):
    """A stack's sub-sources, as rung 8 declares them, and the source each one feeds."""

    sub_sources: Annotated[list[SourceDeclaration], Field(min_length=1)]
    feature_sources: dict[str, str] = Field(default_factory=dict)

    def stack(self) -> FitCalibratedMaximumPayload:
        """The stack read as a calibrated maximum reads it (its rows, its sub-sources)."""
        return FitCalibratedMaximumPayload.model_validate(
            self.model_dump(exclude={"feature_sources"}, exclude_none=True)
        )


def dataset_key_for(release: int, manifest_sha256: str, name: str) -> str:
    """Where one file of an export lives in the store: the one spelling."""
    return f"{PREFIX}/{release}/{manifest_sha256}/{name}"


def window_table(found: WindowCandidates, first_group: int) -> tuple[pa.Table, int]:
    """One window's file: its keys, cells, flags, labels, folds and groups, and its columns."""
    size = found.labels.size
    pair = (
        np.r_[
            True,
            (found.accessions[1:] != found.accessions[:-1])
            | (found.aspects[1:] != found.aspects[:-1]),
        ]
        if size
        else np.zeros(0, bool)
    )
    groups = first_group + np.cumsum(pair) - 1
    floats = as_floats(found.features)
    table = pa.table(
        {
            "window": pa.array([found.window] * size, pa.string()),
            "accession": pa.array(found.accessions.tolist(), pa.string()),
            "aspect": pa.array(found.aspects.tolist(), pa.string()),
            "go_id": pa.array(found.terms.tolist(), pa.string()),
            "cell": pa.array([str(c) for c in found.cells], pa.string()),
            "fitting": pa.array(found.fitting, pa.bool_()),
            "label": pa.array(found.labels, pa.int8()),
            "fold": pa.array(found.folds, pa.int8()),
            "group": pa.array(groups.astype(np.int64), pa.int64()),
            **{c: pa.array(floats[c], pa.float64()) for c in SOURCE_FEATURE_COLUMNS},
        }
    )
    return table, int(pair.sum())


def manifest_of(
    p: ExportRerankerDatasetPayload,
    ctx: MaximumContext,
    files: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """The manifest: what the export holds and where each part of it came from."""
    stack = stack_sub_sources(p.sub_sources, p.feature_sources)
    declared = {s.label: s for s in p.sub_sources}
    instance = ctx.instance
    return {
        "status": "complete",
        "name": p.name,
        "families": list(SOURCE_FEATURE_FAMILIES),
        "feature_schema_sha": compute_feature_schema_sha(list(SOURCE_FEATURE_FAMILIES)),
        "key_columns": list(KEY_COLUMNS),
        "feature_columns": list(SOURCE_FEATURE_COLUMNS),
        "category_values": category_record(),
        "stack": [
            {
                "label": s.label,
                "kind": declared[s.label].kind,
                "channel": s.channel,
                "source": s.source,
                "out_of_fold_weights_id": str(declared[s.label].fit_inputs.out_of_fold_weights_id),
                "label_in_weights": declared[s.label].fit_inputs.label_in_weights,
                "raw_scores": raw_origin(ctx, s.label),
            }
            for s in stack
        ],
        "fitting_windows": sorted(p.fitting_windows),
        "information_accretion_sets": ctx.information_accretion_sets,
        "instance": {
            "release": instance.cut.release,
            "ontology_snapshot_id": str(instance.cut.ontology_snapshot_id),
        },
        "fold_assignment": instance.folds.record(),
        "read_weights": [
            {"id": str(sub.registered.weights.id), "sha256": sub.registered.weights.sha256}
            for sub in ctx.subs.values()
        ],
        "files": files,
    }


class ExportRerankerDatasetFromSourcesOperation:
    """Export a stack's candidates on the fitting windows with the contract's source columns."""

    name = "export_reranker_dataset_from_sources"
    description = (
        "Export the rows the trees over the sources are fitted on (rung 11a): a stack's "
        "candidates on the fitting windows, with the contract's source families computed from "
        "what each sub-source stored, their labels, folds and groups; one parquet file per "
        "window and a manifest, written to the store."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        return (
            f"{payload.get('name', '?')}: {len(payload.get('sub_sources') or [])} sub-source(s) "
            f"on {len(payload.get('fitting_windows') or [])} window(s)"
        )

    def execute(self, session: Any, payload: dict[str, Any], *, emit: EmitFn) -> OperationResult:
        p = ExportRerankerDatasetPayload.model_validate(contract_payload(payload))
        stack_payload = p.stack()
        stack = stack_sub_sources(p.sub_sources, p.feature_sources)
        windows = fitting_windows(session, p.fitting_windows)
        accretion = information_accretion_sets(session, windows, p.information_accretion_set_ids)
        store = records.calibration_store()
        instance = fit_instance(session, windows, p.folds.seed, p.folds.count, store)
        subs = sub_sources(session, store, stack_payload, instance)
        with tempfile.TemporaryDirectory(prefix="protea-reranker-", dir=scratch_root()) as tmp:
            root = Path(tmp)
            fits = [
                fit_window(session, w, root / str(w.id), accretion[str(w.id)]["id"], emit)
                for w in windows
            ]
            ctx = MaximumContext(stack_payload, fits, instance, subs, store, accretion, FitCodes())
            files: dict[str, dict[str, Any]] = {}
            groups = 0
            lowers: dict[str, LowerLevel] = {}
            for fit in fits:
                found = window_candidates(
                    session, ctx, fit, stack, information_accretion_of(fit), lowers
                )
                table, count = window_table(found, groups)
                name = f"window-{fit.window.id}.parquet"
                pq.write_table(table, root / name, row_group_size=ROW_GROUP)
                files[name] = {
                    "window": str(fit.window.id),
                    "rows": table.num_rows,
                    "groups": count,
                    "first_group": groups,
                    "fitting_rows": int(found.fitting.sum()),
                    "positives": int(found.labels[found.fitting].sum()),
                    "sha256": file_sha256(root / name),
                }
                groups += count
                emit("export_reranker_dataset_from_sources.window", None, files[name], "info")
            manifest = manifest_of(p, ctx, files)
            write_record(root / MANIFEST, manifest)
            sha = file_sha256(root / MANIFEST)
            release = int(instance.cut.release)
            uris = {
                name: {
                    "uri": str(store.put(dataset_key_for(release, sha, name), root / name)),
                    "sha256": file_sha256(root / name),
                }
                for name in (*files, MANIFEST)
            }
        result = {
            "manifest_sha256": sha,
            "prefix": f"{PREFIX}/{release}/{sha}",
            "files": uris,
            "rows": sum(f["rows"] for f in files.values()),
            "fitting_rows": sum(f["fitting_rows"] for f in files.values()),
            "feature_schema_sha": manifest["feature_schema_sha"],
            "fold_assignment_digest": instance.folds.digest,
        }
        emit("export_reranker_dataset_from_sources.done", None, result, "info")
        return OperationResult(result=result)


__all__ = [
    "KEY_COLUMNS",
    "MANIFEST",
    "PREFIX",
    "ExportRerankerDatasetFromSourcesOperation",
    "ExportRerankerDatasetPayload",
    "dataset_key_for",
    "manifest_of",
    "window_table",
]
