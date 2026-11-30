"""GO aspect (namespace) — the three-way partition of the Gene Ontology.

Two encodings circulate in the codebase, both of them load-bearing:

* **Single-char codes** (``"P"`` / ``"F"`` / ``"C"``) — the wire format
  used by ``GOTerm.aspect`` in PostgreSQL and the ``go-basic.obo`` file
  itself. The ``go_term`` table CHECK constraint is on these codes.

* **Three-letter codes** (``"BPO"`` / ``"MFO"`` / ``"CCO"``): the
  format expected by ``cafaeval`` (the upstream Fmax / AuPRC evaluator)
  and surfaced in the UI for human readers. They were called the CAFA
  codes, after the evaluation that uses them, until 2026-11-30.

Until this module landed, both encodings appeared as bare string literals
in 30+ places — a textbook Primitive Obsession smell. The enum is the
single source of truth; everything else converts at the boundary.

Typical usage::

    from protea.core.domain.aspect import Aspect

    # Iterate the three aspects in a stable canonical order
    for aspect in Aspect:
        ...

    # Convert from a DB row
    aspect = Aspect.from_code(row.aspect)

    # Hand off to cafaeval
    result_dict[aspect.three_letter_code] = ...
"""

from __future__ import annotations

from enum import Enum


class Aspect(Enum):
    """Gene Ontology aspect / namespace.

    The three GO sub-ontologies. Iteration order is the canonical
    PROTEA order (P → F → C), matching the historical
    ``_ASPECTS = ("P", "F", "C")`` tuples this enum replaces.
    """

    BIOLOGICAL_PROCESS = "P"
    MOLECULAR_FUNCTION = "F"
    CELLULAR_COMPONENT = "C"

    @property
    def code(self) -> str:
        """Single-char code (``"P"`` / ``"F"`` / ``"C"``).

        Wire format in PostgreSQL (``go_term.aspect`` column) and the
        ``go-basic.obo`` file. Use this when reading/writing the DB or
        comparing against the ORM column.
        """
        return self.value

    @property
    def three_letter_code(self) -> str:
        """Three-letter code (``"BPO"`` / ``"MFO"`` / ``"CCO"``).

        Format expected by the upstream ``cafaeval`` package and the
        evaluation results JSON; also the canonical UI label.
        """
        return _CODE_TO_THREE_LETTER_CODE[self.value]

    @property
    def namespace(self) -> str:
        """Long GO namespace (``"biological_process"`` / ...).

        The form ``cafaeval`` emits, so it is what its own job events carry:
        a consumer matching a panel against one of those events needs this
        encoding and not :attr:`three_letter_code`.
        """
        return _CODE_TO_NAMESPACE[self.value]

    @classmethod
    def from_code(cls, code: str) -> Aspect:
        """Build an Aspect from its single-char wire code."""
        return _CODE_TO_ASPECT[code]

    @classmethod
    def from_three_letter_code(cls, three_letter_code: str) -> Aspect:
        """Build an Aspect from its three-letter code."""
        return _THREE_LETTER_CODE_TO_ASPECT[three_letter_code]


_CODE_TO_THREE_LETTER_CODE: dict[str, str] = {
    "P": "BPO",
    "F": "MFO",
    "C": "CCO",
}

_CODE_TO_NAMESPACE: dict[str, str] = {
    "P": "biological_process",
    "F": "molecular_function",
    "C": "cellular_component",
}

_THREE_LETTER_CODE_TO_CODE: dict[str, str] = {v: k for k, v in _CODE_TO_THREE_LETTER_CODE.items()}

_CODE_TO_ASPECT: dict[str, Aspect] = {a.code: a for a in Aspect}
_THREE_LETTER_CODE_TO_ASPECT: dict[str, Aspect] = {a.three_letter_code: a for a in Aspect}


#: Integer encoding of the aspect used as an ad-hoc reranker feature
#: (``aspect_code``). This is NOT the enum iteration order (which is
#: ``P -> F -> C``): it reproduces bit-for-bit the mapping the offline
#: ``protea-reranker-lab`` trainer bakes into every per-category booster
#: (``train_serve_reranker.py``:
#: ``df["aspect_code"] = df["aspect"].map({"mfo": 0, "bpo": 1, "cco": 2})``).
#: The lab keys on the lowercase three-letter code; PROTEA prediction rows carry the
#: single-char wire code (``P`` / ``F`` / ``C``), so serve/eval must translate
#: through the enum to land on the SAME integer the booster split on.
_THREE_LETTER_CODE_TO_RERANKER_CODE: dict[str, int] = {"MFO": 0, "BPO": 1, "CCO": 2}


def reranker_aspect_code(aspect: str | None) -> int | None:
    """Map any aspect encoding to the offline lab's ``aspect_code`` integer.

    Accepts the single-char wire code (``P`` / ``F`` / ``C``, as carried on
    PROTEA prediction rows) or the three-letter code in any case
    (``MFO`` / ``mfo`` / ...). Returns the lab's integer encoding
    (``mfo -> 0``, ``bpo -> 1``, ``cco -> 2``). Empty or unrecognised input
    returns ``None`` so a downstream numeric column routes it through
    LightGBM's native missing-value branch rather than crashing.
    """
    if not aspect:
        return None
    token = aspect.strip().upper()
    if len(token) == 1:
        asp = _CODE_TO_ASPECT.get(token)
    else:
        asp = _THREE_LETTER_CODE_TO_ASPECT.get(token)
    if asp is None:
        return None
    return _THREE_LETTER_CODE_TO_RERANKER_CODE[asp.three_letter_code]


# Canonical iteration tuples — kept as module-level constants so existing
# callers that destructure into ``for code in ASPECT_CODES`` keep working
# without importing the enum directly.
ASPECT_CODES: tuple[str, str, str] = tuple(a.code for a in Aspect)  # type: ignore[assignment]
ASPECT_THREE_LETTER_CODES: tuple[str, str, str] = tuple(a.three_letter_code for a in Aspect)  # type: ignore[assignment]


__all__ = [
    "ASPECT_CODES",
    "ASPECT_THREE_LETTER_CODES",
    "Aspect",
    "reranker_aspect_code",
]
