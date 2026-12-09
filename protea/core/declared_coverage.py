"""A prediction set's declared coverage: the knowledge categories its rows are written for.

A method may be built to predict for some of the evaluator's three settings only.
Co-annotation reads a target's own known terms, so a target with no knowledge at the
cut gets no row from it (:mod:`protea.core.operations.run_co_annotation`). A set
says so in its record, under :data:`COVERED_KNOWLEDGE_CATEGORIES`: the knowledge
categories it covers, spelt as the semantic model's values
(:data:`protea.core.domain.cell.KNOWLEDGE_CATEGORY_OF_SETTING`), in the model's
order. A set without the key covers all three, which is what every set written
before the key existed declares by its silence.

Who reads the declaration, and what each does with it:

- a set derived from other sets carries it on. One derived from one set copies its
  source's; one combining several covers what any of them covers
  (:func:`declaration_of_the_union`); the coverage guarantee covers what the set it
  completes covers and every setting its thresholds name, since it forces a term
  wherever a threshold is declared (nothing declared when that is all three).
- the evaluator (``evaluate_prediction_set``) scores a setting outside the declared
  coverage nowhere: it checks that the set holds no row on that setting's targets,
  runs no evaluator for it, writes no file for it, and records it in the result under
  :data:`OUTSIDE_THE_DECLARED_COVERAGE`. A setting inside the coverage that scores
  nothing still fails the job, as it always has.
- every reader of a result's settings (the paired comparison, the operating point,
  the declared threshold, the stratification, the audit of the per-protein files and
  the per-protein view) reads a setting recorded there as outside the coverage: not as
  a failure, and not as a missing file. What a reader leaves out for that reason it
  lists, or labels, as :data:`LABEL_OUTSIDE_THE_DECLARED_COVERAGE`.

The key is an execution field of the method seal
(:mod:`protea.core._method_seal_execution_meta`): which targets a method writes rows
for follows from its code and its recipe, which the seal already holds.

Standard library only.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from protea.core.domain.cell import (
    CELLS,
    KNOWLEDGE_CATEGORY_OF_SETTING,
    SETTING_OF_KNOWLEDGE_CATEGORY,
    SETTINGS,
)

#: The key of a prediction set's ``meta`` that declares the knowledge categories it covers.
COVERED_KNOWLEDGE_CATEGORIES = "covered_knowledge_categories"

#: The key of an evaluation result's ``results`` that records, per setting outside the
#: set's declared coverage, its knowledge category, its targets and where the
#: declaration was read.
OUTSIDE_THE_DECLARED_COVERAGE = "knowledge_categories_outside_the_declared_coverage"

#: How a reader files what it left out because a result records it outside its set's
#: declared coverage: the key a comparison lists its panels under, a declared threshold
#: and a stratification their cells, and the state the audit of the per-protein files
#: labels such a setting with.
LABEL_OUTSIDE_THE_DECLARED_COVERAGE = "outside_the_declared_coverage"


class MalformedCoverageDeclaration(ValueError):
    """A declared coverage that is not a non-empty list of distinct knowledge categories."""


def covered_settings(meta: Mapping[str, Any] | None, *, owner: str = "the set") -> tuple[str, ...]:
    """The settings a set's ``meta`` declares it covers, in report order.

    All three when the key is absent. Refused, naming ``owner``, when the declaration
    is not a list, is empty, names a value that is not a knowledge category, or
    names one twice: a declaration a reader cannot read is not read as "everything".
    """
    if not meta or COVERED_KNOWLEDGE_CATEGORIES not in meta:
        return SETTINGS
    declared = meta[COVERED_KNOWLEDGE_CATEGORIES]
    known = list(SETTING_OF_KNOWLEDGE_CATEGORY)
    where = f"{owner} declares {COVERED_KNOWLEDGE_CATEGORIES} = {declared!r}"
    if not isinstance(declared, list) or not declared:
        raise MalformedCoverageDeclaration(
            f"{where}; a declared coverage is a non-empty list of knowledge categories, "
            f"some of {known}. A set that covers every category leaves the key out"
        )
    unknown = [v for v in declared if not isinstance(v, str) or v not in known]
    if unknown:
        raise MalformedCoverageDeclaration(
            f"{where}; {unknown} are not knowledge categories, which are {known}"
        )
    if len(set(declared)) != len(declared):
        raise MalformedCoverageDeclaration(f"{where}; a category is named more than once")
    return tuple(s for s in SETTINGS if KNOWLEDGE_CATEGORY_OF_SETTING[s] in declared)


def declaration(settings: Iterable[str]) -> dict[str, list[str]]:
    """The ``meta`` entry declaring that a set covers ``settings``: none when they are all three."""
    covered = set(settings)
    unknown = sorted(covered - set(SETTINGS))
    if unknown or not covered:
        raise ValueError(
            f"a set covers some of the settings {list(SETTINGS)}; {sorted(covered)} is not that"
        )
    if covered == set(SETTINGS):
        return {}
    return {
        COVERED_KNOWLEDGE_CATEGORIES: [
            KNOWLEDGE_CATEGORY_OF_SETTING[s] for s in SETTINGS if s in covered
        ]
    }


def declaration_of_the_union(metas: Iterable[Mapping[str, Any] | None]) -> dict[str, list[str]]:
    """What a set made from the sets of ``metas`` declares: every category one of them covers.

    One source gives its own declaration back (spelt canonically); several give the
    union, and none at all when the union is all three. Refuses a source whose
    declaration is malformed, as :func:`covered_settings` does.
    """
    covered: set[str] = set()
    for index, meta in enumerate(metas):
        covered |= set(covered_settings(meta, owner=f"input set {index + 1}"))
    return declaration(covered)


def listed_outside(record: Mapping[str, Any] | None) -> dict[str, Any]:
    """What a reader copies on from a record listing what it left outside a coverage.

    ``{LABEL_OUTSIDE_THE_DECLARED_COVERAGE: [...]}`` when the record lists something
    there (a comparison its panels, a declared threshold its cells), nothing otherwise,
    so a reader's output of a record without the list is what it always was.
    """
    listed = (record or {}).get(LABEL_OUTSIDE_THE_DECLARED_COVERAGE)
    return {LABEL_OUTSIDE_THE_DECLARED_COVERAGE: listed} if listed else {}


def settings_outside_the_declared_coverage(results: Mapping[str, Any] | None) -> tuple[str, ...]:
    """The settings an evaluation result records outside its set's declared coverage."""
    outside = (results or {}).get(OUTSIDE_THE_DECLARED_COVERAGE) or {}
    return tuple(s for s in SETTINGS if s in outside)


def cells_outside_the_declared_coverage(results: Mapping[str, Any] | None) -> tuple[str, ...]:
    """The cells (``"NK:BPO"``) of the settings a result records outside its set's coverage."""
    outside = settings_outside_the_declared_coverage(results)
    return tuple(cell for cell in CELLS if cell.split(":")[0] in outside)


__all__ = [
    "LABEL_OUTSIDE_THE_DECLARED_COVERAGE",
    "COVERED_KNOWLEDGE_CATEGORIES",
    "OUTSIDE_THE_DECLARED_COVERAGE",
    "MalformedCoverageDeclaration",
    "cells_outside_the_declared_coverage",
    "covered_settings",
    "declaration",
    "declaration_of_the_union",
    "listed_outside",
    "settings_outside_the_declared_coverage",
]
