"""What every explainer shares: the answer's types, its statuses and the cache of inputs.

An explainer answers one target of one set with an :class:`ExplainedTarget`: the
target's rows (:class:`ExplainedRow`, the stored score and its explanation), how they
were explained (``status``: :data:`COMPUTED`, :data:`STORED` or ``not available:
<reason>``) and the inputs it read (``explained_by``).

A set written with one explanation per row (``prediction_explanation``) is answered by one
reader here (:func:`stored_explanations_target`), shared by every explainer: that form is the
set's and not the family's, so the query and its three answers are the same whichever mechanism
wrote it.

The inputs an explainer reads (a set's evidence file, the weights its method pins) are
checked against the sha256 the set or the registry records and parsed once per process:
:func:`load_checked` keeps them by that sha256 in one cache shared by every explainer,
within :data:`CACHED_BYTES`, newest first.
"""

from __future__ import annotations

import threading
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core._artifact_identity import fetch_and_verify

#: A row recomputed, with its explanation, from the inputs the set's meta names.
COMPUTED = "computed"
#: A row of a set written with one explanation per row (``prediction_explanation``).
STORED = "stored"
#: The prefix of every answer without an explanation; a reason follows it.
NOT_AVAILABLE = "not available"
#: The bytes of parsed inputs a process keeps, newest first, by their sha256: a full set's
#: evidence is tens of MB, a mixture table about 90 KB and a count map tens of MB
#: (INFERRED), so this holds the few sets a page explains at once; one input larger than
#: the cap is kept alone.
CACHED_BYTES = 256 << 20

#: A protein's stored scores in a compact set (``prediction_score``), one row per term.
STORED_SCORES = text(
    "SELECT t.go_id, t.aspect, u.score FROM prediction_score s "
    "CROSS JOIN LATERAL unnest(s.go_term_ids, s.scores) AS u(go_term_id, score) "
    "JOIN go_term t ON t.id = u.go_term_id "
    "WHERE s.prediction_set_id = :s AND s.protein_accession = :a"
)


#: A protein's rows of a compact set with the explanation each one stored, when the set was
#: written with one explanation per row; the rows of a set written without them hold None.
STORED_EXPLANATIONS = text(
    "SELECT t.go_id, t.aspect, u.score, e.payload FROM prediction_score s "
    "CROSS JOIN LATERAL unnest(s.go_term_ids, s.scores) AS u(go_term_id, score) "
    "JOIN go_term t ON t.id = u.go_term_id "
    "LEFT JOIN prediction_explanation e ON e.prediction_set_id = s.prediction_set_id "
    "AND e.accession = s.protein_accession AND e.go_term_id = u.go_term_id "
    "WHERE s.prediction_set_id = :s AND s.protein_accession = :a"
)
#: Whether a set holds any stored explanation at all, which is what says which of the two forms
#: an explainer answers: one explanation per row, or the compact rows and an evidence file.
HOLDS_STORED_EXPLANATIONS = text(
    "SELECT EXISTS (SELECT 1 FROM prediction_explanation WHERE prediction_set_id = :s)"
)


@dataclass(frozen=True)
class ExplainedRow:
    """One row of a target: the term, its aspect, the stored score and its explanation."""

    go_id: str
    aspect: str
    score: float
    explanation: dict[str, Any] | None


@dataclass(frozen=True)
class ExplainedTarget:
    """A target's rows, how they were explained (``status``) and from which inputs."""

    prediction_set_id: str
    accession: str
    status: str
    explained_by: dict[str, Any] | None
    rows: tuple[ExplainedRow, ...] = field(default_factory=tuple)


def not_available(reason: str) -> str:
    """The status of an answer without an explanation, with its reason."""
    return f"{NOT_AVAILABLE}: {reason}"


def not_a_target(accession: str) -> str:
    """The status of a protein the set did not read."""
    return not_available(f"{accession} is not a target the set read")


def highest_first(rows: list[ExplainedRow]) -> list[ExplainedRow]:
    """Rows by score, highest first, ties by term."""
    return sorted(rows, key=lambda r: (-r.score, r.go_id))


_CACHE: OrderedDict[str, tuple[Any, int]] = OrderedDict()
_CACHE_LOCK = threading.Lock()


def clear_cache() -> None:
    """Drop every input the process keeps."""
    with _CACHE_LOCK:
        _CACHE.clear()


def cached_sizes() -> list[int]:
    """The bytes of each input kept, oldest first."""
    with _CACHE_LOCK:
        return [size for _, size in _CACHE.values()]


def cached_keys() -> list[str]:
    """The sha256 of each input kept, oldest first."""
    with _CACHE_LOCK:
        return list(_CACHE)


def cached(sha256: str, load: Callable[[], tuple[Any, int]]) -> Any:
    """``load()``'s value kept by the sha256 of the bytes it parsed, within :data:`CACHED_BYTES`.

    ``load`` returns the value and about how many bytes it holds. The cache is shared by
    the threads of one process, so every read and change of it holds the lock; the load
    runs outside it, and two threads that load the same file at once keep one copy.
    """
    with _CACHE_LOCK:
        if sha256 in _CACHE:
            _CACHE.move_to_end(sha256)
            return _CACHE[sha256][0]
    value, size = load()
    with _CACHE_LOCK:
        _CACHE[sha256] = (value, size)
        _CACHE.move_to_end(sha256)
        while len(_CACHE) > 1 and sum(held for _, held in _CACHE.values()) > CACHED_BYTES:
            _CACHE.popitem(last=False)
    return value


def load_checked(
    store: Any, uri: str, sha256: str, label: str, parse: Callable[[bytes], tuple[Any, int]]
) -> Any:
    """The file at ``uri`` checked against ``sha256`` and parsed, kept by its sha256.

    The store is asked on every request whether it still holds ``uri`` (one existence
    check, no read), so a file deleted after it was cached answers as a missing one and
    is never served from the cache. A file replaced in place is refused when it is next
    read from the store, its bytes no longer hashing to ``sha256``; until the cache drops
    it, the cache serves the bytes that were checked against that sha256.
    """
    if not store.exists(uri):
        raise FileNotFoundError(f"the {label} file {uri} is no longer in the artifact store")
    return cached(
        cache_key(sha256, parse), lambda: parse(fetch_and_verify(store, uri, sha256, label))
    )


def cache_key(sha256: str, parse: Callable[..., Any]) -> str:
    """The cache's key of bytes parsed by ``parse``: their sha256 and the parser's identity.

    Two explainers that parse the same bytes differently keep two objects, never each
    other's.
    """
    return f"{sha256}:{parse.__module__}.{parse.__qualname__}"


def stored_rows(session: Session, prediction_set_id: Any, accession: str) -> list[ExplainedRow]:
    """A protein's stored scores in a compact set, without explanations, highest first."""
    found = session.execute(STORED_SCORES, {"s": prediction_set_id, "a": accession})
    return highest_first([ExplainedRow(str(g), str(a), float(v), None) for g, a, v in found])


def stored_explanations_target(
    session: Session, prediction_set_id: Any, accession: str
) -> tuple[str, list[ExplainedRow]]:
    """A set written with one explanation per row: the target's rows with the ones it stored.

    Shared by every explainer, because the form is the set's and not the family's: a set
    written before its family's explainer existed holds its rows, and serving them is the same
    query and the same three answers (:data:`STORED`, no rows, or a row without one) whichever
    mechanism wrote it.
    """
    found = highest_first(
        [
            ExplainedRow(str(g), str(a), float(s), w)
            for g, a, s, w in session.execute(
                STORED_EXPLANATIONS, {"s": prediction_set_id, "a": accession}
            )
        ]
    )
    if not found:
        return not_a_target(accession), []
    missing = sum(1 for r in found if r.explanation is None)
    if missing:
        reason = f"{missing} of the target's {len(found)} rows hold no stored explanation"
        return not_available(reason), [
            ExplainedRow(r.go_id, r.aspect, r.score, None) for r in found
        ]
    return STORED, found


__all__ = [
    "CACHED_BYTES",
    "COMPUTED",
    "HOLDS_STORED_EXPLANATIONS",
    "NOT_AVAILABLE",
    "STORED",
    "STORED_EXPLANATIONS",
    "STORED_SCORES",
    "ExplainedRow",
    "ExplainedTarget",
    "cache_key",
    "cached",
    "cached_keys",
    "cached_sizes",
    "clear_cache",
    "highest_first",
    "load_checked",
    "not_a_target",
    "not_available",
    "stored_explanations_target",
    "stored_rows",
]
