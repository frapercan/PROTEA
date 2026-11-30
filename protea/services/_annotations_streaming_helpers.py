"""Streaming + per-row TSV helpers extracted from ``annotations_service``.

These pure functions own the streaming bytes/strings that
``StreamingResponse`` consumes (one stored evaluation artefact and the
per-namespace metrics TSV). They have no domain-exception coupling, so they
live in this sibling module independently of the service layer. The zip of a
result's files rebuilds what the store no longer holds, so it reads the
database and lives in :mod:`._evaluation_artifact_files`.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from protea.infrastructure.orm.models.annotation.evaluation_result import EvaluationResult


def _artifact_store() -> Any:
    """The artifact store from settings; callers do not thread it through."""
    from protea.infrastructure.settings import load_settings
    from protea.infrastructure.storage import get_artifact_store

    project_root = __import__("pathlib").Path(__file__).resolve().parents[2]
    return get_artifact_store(load_settings(project_root))


def iter_evaluation_artifact(key: str) -> Iterator[bytes]:
    """Stream one stored evaluation artefact in chunks, as it was uploaded."""
    yield from _artifact_store().iter_chunks(key)


#: The metrics table's columns after the setting and the namespace, each one a key of
#: a cell of the result: Fmax with its precision, recall, threshold and coverage, the
#: proteins scored, and S's minimum with its threshold in both weightings. A run
#: without an information-accretion table records no weighted pair, and its fields
#: are empty.
_METRICS_COLUMNS: tuple[str, ...] = (
    "fmax",
    "precision",
    "recall",
    "tau",
    "coverage",
    "n_proteins",
    "smin",
    "tau_smin",
    "smin_w",
    "tau_smin_w",
)


def render_evaluation_metrics_tsv(
    result: EvaluationResult,
    aspect_codes: tuple[str, ...],
) -> Any:
    """Yield TSV rows for the per-(setting, namespace) metrics summary.

    The caller passes the aspect-codes tuple (``ASPECT_THREE_LETTER_CODES``)
    so the service stays free of the domain layer. Returns a
    generator suitable for ``StreamingResponse``.
    """
    yield "\t".join(("setting", "namespace", *_METRICS_COLUMNS)) + "\n"
    for setting in ("NK", "LK", "PK"):
        ns_data = result.results.get(setting, {})
        for ns in aspect_codes:
            m = ns_data.get(ns)
            if m is None:
                continue
            yield "\t".join((setting, ns, *(f"{m.get(c, '')}" for c in _METRICS_COLUMNS))) + "\n"
