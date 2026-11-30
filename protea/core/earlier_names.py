"""The earlier names of things renamed by their content, each with the name that replaced it.

On 2026-11-30 the author decided that a name says what a thing is, and that no code,
field, value, setting, route, slug or label carries the name of a competition, a
benchmark or a campaign: those are sources a thing may cite, never what it is. A
competition's own code keeps its name where it is cited as a source (the evaluator
package ``cafaeval``, LAFA's workflow and package in
:data:`protea.core.own_graph_frame.LAFA_WORKFLOW` and ``LAFA_PACKAGE``, the external
table ``IA_cafa6.tsv``), and ``tests/test_no_name_carries_a_competition.py`` refuses
any other.

Stored records keep the spelling they were written with: a job row its operation, an
event its name, a window its binding rule, an information accretion table its
evidence regime, a method its code. So every earlier name here resolves to the
current one where it is read (:func:`current`, and :func:`spellings` for a query that
must find the rows of both), and every writer writes the current name. No stored
row is rewritten: the renaming moves no row, and a migration only widens the three
check constraints that close a vocabulary, so a row may hold either spelling.

A method's code is part of its identity (``protea.core.contracts.method``), so a
renamed code names a new method, and the rows under the old code stay as history.
:func:`method_code_successor` tells a reader which current code replaces an old one, and
the readers of a native set resolve it: the set serves its current code's image-run
method (``protea.core.operations.export_bundle_inputs``), and the parity gate compares
it under the current code and states the spelling it resolved
(``protea.core.method_parity.side_of``).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from types import MappingProxyType

#: Operations, by their earlier name. The registry resolves them
#: (``protea.core.operation_catalog.ALIASES``), ``POST /jobs`` stores the current
#: name for a request that names an earlier one, and ``GET /jobs?operation=``
#: finds the rows of both.
OPERATIONS: Mapping[str, str] = MappingProxyType({"run_cafa_evaluation": "evaluate_prediction_set"})

#: Truth rule sets a ``generate_evaluation_set`` payload may name
#: (``protea.core.window_declarations.RULE_SET_ALIASES`` holds these and the earlier
#: names of other renamings). A window stores its rules and never their name.
TRUTH_RULE_SETS: Mapping[str, str] = MappingProxyType({"lafa-frame": "own-graph-frame"})

#: Protein-binding rules (``evaluation_set.binding_rule`` and the ``binding`` key of
#: ``evaluation_set.truth_rules``). The current name says what the rule drops: a
#: protein's propagated function side at t1 when it holds only protein binding and
#: its two ancestors.
BINDING_RULES: Mapping[str, str] = MappingProxyType({"cafa": "binding_and_ancestors_t1"})

#: Evidence regimes of an information accretion table
#: (``information_accretion_set.evidence_regime``): the thirteen experimental
#: evidence codes, and the strict six without the high-throughput variants and the
#: curator codes.
EVIDENCE_REGIMES: Mapping[str, str] = MappingProxyType(
    {"lafa": "experimental_evidence_codes", "experimental": "strict_experimental"}
)

#: The path that built a window, as ``evaluation_set.stats['mode']`` records it.
WINDOW_MODES: Mapping[str, str] = MappingProxyType({"lafa": "own_graph"})

#: The harness label of a result (``evaluation_result.frame``): the frame whose
#: number is held at parity with the reference pipeline's published one.
RESULT_FRAMES: Mapping[str, str] = MappingProxyType({"lafa": "parity"})

#: The variants of ``run_term_frequency``.
TERM_FREQUENCY_VARIANTS: Mapping[str, str] = MappingProxyType({"lafa_direct": "direct"})

#: The labels of the literature ladder, by rung (``protea.core.ladder_declaration``).
LADDER_LABELS: Mapping[str, Mapping[str, str]] = MappingProxyType(
    {
        "term_frequency": MappingProxyType({"lafa_direct": "direct"}),
        "top_hit_identity": MappingProxyType({"cafa5": "experimental_truth"}),
        "nearest_neighbour": MappingProxyType(
            {"lafa": "reviewed_experimental_truth", "cafa5": "experimental_truth"}
        ),
        "recipe_across_language_models": MappingProxyType(
            {
                "lafa_literal_against_cafa5_literal": (
                    "reviewed_experimental_against_experimental_donors"
                )
            }
        ),
    }
)

#: The prefix of the counts the own-graph frame records in a window's ``stats``
#: (``own_graph_t0_pairs_after_trim`` and the others). The two keys citing the
#: reference's sources, ``lafa_workflow`` and ``lafa_package``, keep their names.
WINDOW_STATS_PREFIXES: Mapping[str, str] = MappingProxyType({"lafa_": "own_graph_"})

#: Window ``stats`` keys that cite a source and keep their names.
CITED_STATS_KEYS: frozenset[str] = frozenset({"lafa_workflow", "lafa_package"})

#: The route of a prediction set's three-column export, under ``/v1/embeddings``.
#: The earlier route still answers, marked deprecated in the OpenAPI document.
ROUTES: Mapping[str, str] = MappingProxyType(
    {
        "/prediction-sets/{set_id}/predictions-cafa.tsv": (
            "/prediction-sets/{set_id}/predictions-three-columns.tsv"
        )
    }
)

#: Module constants and environment variables, by their earlier name. Reading an
#: earlier one still works and logs a deprecation line.
SETTINGS: Mapping[str, str] = MappingProxyType(
    {
        "CAFAEVAL_NORM": "EVALUATOR_NORM",
        "CAFAEVAL_PROP": "EVALUATOR_PROP",
        "CAFAEVAL_NO_ORPHANS": "EVALUATOR_NO_ORPHANS",
        "PROTEA_LAFA_ACCEPTANCE_DIR": "PROTEA_ACCEPTANCE_PACKAGE_DIR",
    }
)

#: Native method codes renamed whole.
METHOD_CODES: Mapping[str, str] = MappingProxyType(
    {
        "term-frequency-lafa-direct": "term-frequency-direct-reviewed-experimental",
        "own-annotations-nonexp-lafa": "own-annotations-nonexp-own-graph",
    }
)

#: The marker a native method's code carried when it read a window of the own-graph
#: frame, and the marker it carries now, ``-own-graph``, in an own annotation channel
#: set's code and in a count map's alike: ADR-D58's limit holds the longest code of
#: either (``protea.core.contracts.short_name.SHORT_NAME_MAX``). One pattern per family,
#: since what may follow the marker differs.
_EARLIER_FRAME_MARKER = "lafa"
_FRAME_MARKERS: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(rf"^(own-annotations-[a-z0-9-]+?)-{_EARLIER_FRAME_MARKER}(-container)?$"),
        r"\1-own-graph\2",
    ),
    (
        re.compile(
            rf"^(count-map-[a-z0-9-]+?)-{_EARLIER_FRAME_MARKER}((?:-accession)?(?:-grid)?)$"
        ),
        r"\1-own-graph\2",
    ),
)


def current(names: Mapping[str, str], name: str) -> str:
    """The current name of ``name`` in a vocabulary: itself, unless it is an earlier one."""
    return names.get(name, name)


def spellings(names: Mapping[str, str], name: str) -> tuple[str, ...]:
    """Every spelling a stored row may hold for ``name``: the current one, then the earlier ones.

    For a query that must find the rows written before the renaming as well as after.
    """
    now = current(names, name)
    return (now, *sorted(old for old, new in names.items() if new == now))


def event_spellings(event: str) -> tuple[str, ...]:
    """Both spellings of an event of a renamed operation: ``<operation>.<what>``.

    An event is named after the operation that emits it, so the events of a renamed
    operation were stored under its earlier name.
    """
    operation, dot, what = event.partition(".")
    now = current(OPERATIONS, operation)
    names = spellings(OPERATIONS, now)
    return tuple(f"{name}{dot}{what}" for name in names)


def method_code_successor(code: str) -> str | None:
    """The current code that replaces an earlier native method code, or None.

    Without the instance cut: a method's short name is its code and its cut
    (``protea.infrastructure.orm.models.method.method.method_short_name``).
    """
    stem, container, tail = code.partition("-container")
    if not tail and stem in METHOD_CODES:
        return METHOD_CODES[stem] + container
    for pattern, replacement in _FRAME_MARKERS:
        renamed, count = pattern.subn(replacement, code)
        if count:
            return renamed
    return None


def current_stats_key(key: str) -> str:
    """A window ``stats`` key under its current name; a cited source keeps its own."""
    if key in CITED_STATS_KEYS:
        return key
    for old, new in WINDOW_STATS_PREFIXES.items():
        if key.startswith(old):
            return new + key[len(old) :]
    return key


def current_window_stats(stats: Mapping[str, object]) -> dict[str, object]:
    """A window's ``stats`` under current names: its keys, and the mode and binding rule.

    For a writer that copies a stored window's stats into a new row (a window kept to
    a declared sample inherits its parent's), so the new row is written under the
    current names whatever its parent was written under.
    """
    renamed: dict[str, object] = {current_stats_key(key): value for key, value in stats.items()}
    for key, names in (("mode", WINDOW_MODES), ("binding_rule", BINDING_RULES)):
        value = renamed.get(key)
        if isinstance(value, str):
            renamed[key] = current(names, value)
    return renamed


def stats_value(stats: Mapping[str, object], key: str) -> object:
    """The value of a window ``stats`` key, read under its current name or its earlier one."""
    if key in stats:
        return stats[key]
    for old, new in WINDOW_STATS_PREFIXES.items():
        if key.startswith(new):
            return stats.get(old + key[len(new) :])
    return None


__all__ = [
    "BINDING_RULES",
    "CITED_STATS_KEYS",
    "EVIDENCE_REGIMES",
    "LADDER_LABELS",
    "METHOD_CODES",
    "OPERATIONS",
    "RESULT_FRAMES",
    "ROUTES",
    "SETTINGS",
    "TERM_FREQUENCY_VARIANTS",
    "TRUTH_RULE_SETS",
    "WINDOW_MODES",
    "WINDOW_STATS_PREFIXES",
    "current",
    "current_stats_key",
    "current_window_stats",
    "event_spellings",
    "method_code_successor",
    "spellings",
    "stats_value",
]
