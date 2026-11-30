"""The operating point of a reading: a cell's declared threshold, and the grid it is read on.

Every rung of the literature ladder is read at a threshold declared before the
read, per evaluator cell (knowledge category by aspect), on the scale its
reading lives on. The package holds the pieces every reading shares:

- :mod:`protea.core.operating_point.grid`: the evaluator's per-protein grid,
  reached by one path from a stored set or from in-memory scores; the metrics
  read off it at a threshold; the threshold pooled over fitting windows;
- :mod:`protea.core.operating_point.hierarchy`: hierarchy restoration, with
  the evaluator's own ancestors;
- :mod:`protea.core.operating_point.window_fields`: which fields one arm's sets
  may differ in across windows;
- :mod:`protea.core.operating_point.choice`: the pick among a choice's candidates
  on the fitting windows.

This module holds the declared threshold's document. A weights artifact of a
kind in :data:`DECLARING_WEIGHT_KINDS` is a JSON document carrying, besides
whatever its kind records, the grid step it was declared on (``th_step``) and
one block per cell under ``declared_thresholds``: the threshold (``tau``) and
whether it is the grid's first or last element (``at_grid_edge``). A reading
(``read_operating_point``), a comparison (``compare_paired_panels`` with
declared threshold ids) and the coverage guarantee read it on a window through
:func:`load_declared_threshold_for`, which checks the bytes against the registered
sha256 before anything is parsed and refuses weights that are not the set's own or
were fitted on labels the window has not reached
(:mod:`protea.core.operating_point.declared_for`).

**A fit of several sources declares per source.** A regime calibration fitted over
several sub-sources writes one calibrated set per sub-source, and each is read at
its own thresholds: such a document carries, under ``sources``, one entry per input
label with its own ``declared_thresholds`` block (a fit of one source carries its
block at the top level too, for the weights' list). A set applied from it names its
input by that label (its ``input_sets``, :func:`applied_label`), and a reader reads
the label's block; a set without that label is refused.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from protea.core.operations._paired_panels_artifact import NAMESPACE_TO_THREE_LETTER_CODE, SETTINGS

if TYPE_CHECKING:  # pragma: no cover - typing only
    from sqlalchemy.orm import Session

#: The version of the declared-threshold block this package reads and writes.
THRESHOLD_DOCUMENT_VERSION = "1"

#: The weights kinds whose artifact declares per-cell thresholds. Each kind that
#: fits a reading joins this tuple in the pull request that adds it: a transport
#: diagnostic's threshold, a reading's or a regime calibration's, the calibrated
#: maximum's, and the own-annotation ranker's.
DECLARING_WEIGHT_KINDS: tuple[str, ...] = (
    "operating_threshold",
    "regime_calibration",
    "calibrated_maximum",
    "own_annotation_ranker",
)

#: The nine cells, ``<setting>:<CAFA aspect>``, over the evaluator's settings
#: (:data:`~protea.core.operations._paired_panels_artifact.SETTINGS`), in the report
#: order of the paired comparison, whose nine panels they are
#: (:data:`~protea.core.operations._paired_panels_payload.ALL_PANELS` is this tuple).
CELLS: tuple[str, ...] = tuple(
    f"{setting}:{aspect}" for setting in SETTINGS for aspect in ("MFO", "BPO", "CCO")
)


class DeclaredThresholdUnreadable(ValueError):
    """A weights row that declares no usable per-cell threshold, named with the reason."""


def cell_key(setting: str, namespace: str) -> str:
    """``"NK:BPO"`` from a setting and cafaeval's long namespace (or a CAFA code).

    The one namespace-to-code lookup a cell is keyed by: the paired comparison's
    :data:`~protea.core.operations._paired_panels_artifact.NAMESPACE_TO_THREE_LETTER_CODE`.
    """
    aspect = NAMESPACE_TO_THREE_LETTER_CODE.get(namespace, namespace)
    key = f"{setting}:{aspect}"
    if key not in CELLS:
        raise ValueError(f"{key!r} is not one of the nine cells {list(CELLS)}")
    return key


@dataclass(frozen=True)
class DeclaredThreshold:
    """One weights row's per-cell thresholds, as its artifact declares them."""

    weights_id: str
    kind: str
    th_step: float
    taus: Mapping[str, float]
    at_grid_edge: Mapping[str, bool]

    def tau(self, cell: str) -> float:
        """The threshold declared for ``cell``, or a refusal naming the cells it covers."""
        if cell not in self.taus:
            raise DeclaredThresholdUnreadable(
                f"weights {self.weights_id} ({self.kind}) declares no threshold for cell {cell}; "
                f"it declares {sorted(self.taus)}"
            )
        return float(self.taus[cell])


def declared_block(
    th_step: float, taus: Mapping[str, float], edges: Mapping[str, bool]
) -> dict[str, Any]:
    """The block every declaring artifact carries: its grid step and its thresholds per cell."""
    return {
        "version": THRESHOLD_DOCUMENT_VERSION,
        "th_step": float(th_step),
        "declared_thresholds": {
            cell: {"tau": float(taus[cell]), "at_grid_edge": bool(edges[cell])}
            for cell in CELLS
            if cell in taus
        },
    }


def applied_label(meta: Mapping[str, Any] | None) -> str | None:
    """The label a set applied from a fit names its one input by, or None.

    A set an apply step wrote from one input (a reading, one sub-source of a regime
    calibration) carries that input under its label in ``input_sets``; a set with no
    input or several (a combination) names no single label.
    """
    inputs = (meta or {}).get("input_sets")
    if isinstance(inputs, Mapping) and len(inputs) == 1:
        return str(next(iter(inputs)))
    return None


def _labelled_block(
    document: Mapping[str, Any], label: str | None, *, weights_id: str, kind: str
) -> Any:
    """The block to read: a regime calibration's source's, by the label the set applied.

    A document of sources (a regime calibration or a reading) declares its thresholds
    on its calibrated scale, per source, so it is read only for a set applied from one
    of its sources under that source's label: a raw set (no label) or a set of several
    inputs is refused, even where a fit of one source repeats its block at the top
    level. Any other document is read at its top-level block.
    """
    sources = document.get("sources")
    if not isinstance(sources, Mapping):
        return document.get("declared_thresholds")
    labels = sorted(sources)
    if label is None or label not in labels:
        raise DeclaredThresholdUnreadable(
            f"weights {weights_id} ({kind}) declare thresholds per source ({labels}) on their "
            f"calibrated scale; the set read at them applies {label!r}, and a set is read at "
            "the thresholds its own fit declared for the source it applied"
        )
    return sources[label].get("declared_thresholds")


def parse_declared_threshold(
    document: Mapping[str, Any], *, weights_id: str, kind: str, label: str | None = None
) -> DeclaredThreshold:
    """Read the declared block of a weights artifact, refusing one that does not carry it.

    ``label`` is the input label of the set being read (:func:`applied_label`); a
    document of several sources is read at that label's block.
    """
    block = _labelled_block(document, label, weights_id=weights_id, kind=kind)
    if document.get("version") != THRESHOLD_DOCUMENT_VERSION or not isinstance(block, Mapping):
        raise DeclaredThresholdUnreadable(
            f"weights {weights_id} ({kind}) carries no declared-threshold block of version "
            f"{THRESHOLD_DOCUMENT_VERSION}, so it declares no threshold a reading can be read at"
        )
    unknown = sorted(set(block) - set(CELLS))
    if unknown:
        raise DeclaredThresholdUnreadable(
            f"weights {weights_id} ({kind}) declares thresholds for {unknown}, which are not cells"
        )
    return DeclaredThreshold(
        weights_id=weights_id,
        kind=kind,
        th_step=float(document["th_step"]),
        taus={cell: float(entry["tau"]) for cell, entry in block.items()},
        at_grid_edge={cell: bool(entry["at_grid_edge"]) for cell, entry in block.items()},
    )


def canonical_document(document: Mapping[str, Any]) -> bytes:
    """The bytes a declaring artifact is stored as: sorted keys, no spaces, ASCII."""
    return json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def declaring_document(session: Session, weights_id: str, store: Any) -> tuple[Any, dict[str, Any]]:
    """A declaring weights row and its document, read after its bytes are checked."""
    from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights

    try:
        key = uuid.UUID(str(weights_id))
    except ValueError as exc:
        raise DeclaredThresholdUnreadable(f"{weights_id!r} is not a weights id") from exc
    weights = session.get(ModelWeights, key)
    if weights is None:
        raise DeclaredThresholdUnreadable(f"no model_weights row {weights_id}")
    if weights.kind not in DECLARING_WEIGHT_KINDS:
        raise DeclaredThresholdUnreadable(
            f"weights {weights_id} are of kind {weights.kind!r}, which declares no per-cell "
            f"threshold; the kinds that do are {list(DECLARING_WEIGHT_KINDS)}"
        )
    blob = store.get(weights.uri)
    digest = hashlib.sha256(blob).hexdigest()
    if digest != weights.sha256:
        raise DeclaredThresholdUnreadable(
            f"weights {weights_id}: {weights.uri} hashes to {digest}, not to the registered "
            f"{weights.sha256}; a threshold read from other bytes is not the one declared"
        )
    return weights, json.loads(blob)


def load_declared_threshold(
    session: Session, weights_id: str, store: Any, *, label: str | None = None
) -> DeclaredThreshold:
    """A weights row's declared thresholds, read from its artifact after its bytes are checked.

    ``label`` is the input label of the set read at them (:func:`applied_label`).
    """
    weights, document = declaring_document(session, weights_id, store)
    return parse_declared_threshold(
        document, weights_id=str(weights.id), kind=weights.kind, label=label
    )


@dataclass(frozen=True)
class ReadAt:
    """A set read at a declared threshold: its whole ``prediction_set`` row, and the window."""

    row: Mapping[str, Any]
    window_id: str


def load_declared_threshold_for(
    session: Session, weights_id: str, store: Any, read: ReadAt
) -> DeclaredThreshold:
    """The thresholds a set is read at on a window, refused unless they may be read there.

    The one path a reading, a comparison at a fixed point and the coverage guarantee
    read a declared threshold by: the weights are checked against the set and the
    window (:func:`protea.core.operating_point.declared_for.refuse_unless_declared_for`)
    and read at the block of the input label the set applied (:func:`applied_label`).
    """
    from protea.core.operating_point.declared_for import refuse_unless_declared_for

    weights, document = declaring_document(session, weights_id, store)
    refuse_unless_declared_for(session, weights, document, read)
    return parse_declared_threshold(
        document,
        weights_id=str(weights.id),
        kind=weights.kind,
        label=applied_label(read.row.get("meta")),
    )


__all__ = [
    "CELLS",
    "DECLARING_WEIGHT_KINDS",
    "THRESHOLD_DOCUMENT_VERSION",
    "DeclaredThreshold",
    "DeclaredThresholdUnreadable",
    "ReadAt",
    "applied_label",
    "canonical_document",
    "cell_key",
    "declared_block",
    "declaring_document",
    "load_declared_threshold",
    "load_declared_threshold_for",
    "parse_declared_threshold",
]
