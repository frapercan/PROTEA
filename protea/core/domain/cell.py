"""The evaluator cell: a knowledge category read in one aspect, spelled ``"NK:BPO"``.

The evaluator scores each (protein, aspect) pair in one of its three settings, the
knowledge categories of :class:`protea.core.domain.category.Category`, and reports
every aspect apart: a cell is a setting and an aspect. A threshold is declared per
cell, and a calibration stratum is keyed by one
(:mod:`protea.core.calibration.calibration_stratum`).

The cells are defined here, once, from the domain's aspect, so that a module which
needs no database keys a cell with the function the platform's readings key it with:
the method runtime image applies a regime calibration's maps by stratum keys spelled
by :func:`cell_key`. :mod:`protea.core.operating_point` exports :data:`CELLS` and
:func:`cell_key` as its own, and the paired comparison's artifact module
(``protea.core.operations._paired_panels_artifact``) its :data:`SETTINGS` and
:data:`NAMESPACE_TO_THREE_LETTER_CODE`.

Standard library only.
"""

from __future__ import annotations

from protea.core.domain.aspect import Aspect

#: cafaeval's three settings, in the order every report lists them. Not listed from the
#: store: the store protocol has no list, and these are the only settings an evaluation
#: writes.
SETTINGS: tuple[str, ...] = ("NK", "LK", "PK")

#: Each setting's value of the semantic model's knowledge category (the concept
#: ``knowledge_category``), in the order of :data:`SETTINGS`, which is the model's order
#: of its values: how a stored record spells a knowledge category, as a prediction
#: set's declared coverage does (:mod:`protea.core.declared_coverage`).
#: ``tests/test_declared_coverage.py`` holds it equal to the vendored model's values.
KNOWLEDGE_CATEGORY_OF_SETTING: dict[str, str] = {
    "NK": "no_knowledge",
    "LK": "limited_knowledge",
    "PK": "partial_knowledge",
}

#: The setting each knowledge category value names: :data:`KNOWLEDGE_CATEGORY_OF_SETTING` read back.
SETTING_OF_KNOWLEDGE_CATEGORY: dict[str, str] = {
    category: setting for setting, category in KNOWLEDGE_CATEGORY_OF_SETTING.items()
}

#: cafaeval emits the long namespace, and every other table here speaks the aspect's
#: three-letter code. Derived from the aspect enum rather than restated, so that the
#: mapping has one copy.
NAMESPACE_TO_THREE_LETTER_CODE: dict[str, str] = {a.namespace: a.three_letter_code for a in Aspect}

#: The nine cells, ``<setting>:<three-letter aspect>``, over :data:`SETTINGS`, in the
#: report order of the paired comparison, whose nine panels they are
#: (:data:`protea.core.operations._paired_panels_payload.ALL_PANELS` is this tuple).
CELLS: tuple[str, ...] = tuple(
    f"{setting}:{aspect}" for setting in SETTINGS for aspect in ("MFO", "BPO", "CCO")
)


def cell_key(setting: str, namespace: str) -> str:
    """``"NK:BPO"`` from a setting and cafaeval's long namespace (or a three-letter code).

    The one namespace-to-code lookup a cell is keyed by:
    :data:`NAMESPACE_TO_THREE_LETTER_CODE`.
    """
    aspect = NAMESPACE_TO_THREE_LETTER_CODE.get(namespace, namespace)
    key = f"{setting}:{aspect}"
    if key not in CELLS:
        raise ValueError(f"{key!r} is not one of the nine cells {list(CELLS)}")
    return key


__all__ = [
    "CELLS",
    "KNOWLEDGE_CATEGORY_OF_SETTING",
    "NAMESPACE_TO_THREE_LETTER_CODE",
    "SETTINGS",
    "SETTING_OF_KNOWLEDGE_CATEGORY",
    "cell_key",
]
