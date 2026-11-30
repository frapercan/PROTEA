"""The names gate reports only the names a pull request introduces (WP-S4, as a report).

``scripts/new_names_absent_from_the_model.py`` runs the semantic model's names
report on the base and on the head and keeps the names absent at the head and not
at the base. These tests read reports written here, in the model report's format,
so they need neither the model's checkout nor the network.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "new_names_absent_from_the_model.py"

_BASE = """\
# Names PROTEA uses that the semantic model does not record

| Kind | Used | Out of scope | Recorded | Retired, still used | Absent | Absent, mentioned |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |

## Out of scope: 53 names

- Tables, 12: `job`, `user`

## Operation: 1 absent of 86

- `ping`: `protea/core/operations/ping.py`

## Payload field: 1 absent of 304

- `batch_size`: `ComputeEmbeddingsPayload (protea/core/operations/compute_embeddings.py)`

## Table: 0 absent of 57, and 12 out of scope

None.

## Retired in the model, still used: 0

None.
"""

_HEAD = _BASE.replace(
    "## Operation: 1 absent of 86\n\n- `ping`: `protea/core/operations/ping.py`\n",
    "## Operation: 2 absent of 87\n\n- `ping`: `protea/core/operations/ping.py`\n"
    "- `load_term_codes`: `protea/core/operations/load_term_codes.py`\n",
).replace(
    "## Table: 0 absent of 57, and 12 out of scope\n\nNone.\n",
    "## Table: 1 absent of 58, and 12 out of scope\n\n"
    "- `term_code`: `TermCode (protea/infrastructure/orm/models/annotation/term_code.py)`\n",
)


@pytest.fixture(scope="module")
def gate() -> ModuleType:
    spec = importlib.util.spec_from_file_location("new_names_absent_from_the_model", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_a_report_is_read_by_kind_without_its_out_of_scope_list(gate: ModuleType) -> None:
    absent = gate.parse_report(_BASE)
    assert absent == {
        "operation": {"ping": "`protea/core/operations/ping.py`"},
        "payload field": {
            "batch_size": "`ComputeEmbeddingsPayload (protea/core/operations/compute_embeddings.py)`"
        },
    }


def test_only_the_names_the_head_adds_are_reported(gate: ModuleType) -> None:
    new = gate.introduced(gate.parse_report(_BASE), gate.parse_report(_HEAD))
    assert {kind: sorted(names) for kind, names in new.items()} == {
        "operation": ["load_term_codes"],
        "table": ["term_code"],
    }


def test_a_name_the_head_drops_or_keeps_is_not_reported(gate: ModuleType) -> None:
    assert gate.introduced(gate.parse_report(_HEAD), gate.parse_report(_BASE)) == {}
    assert gate.introduced(gate.parse_report(_BASE), gate.parse_report(_BASE)) == {}


def test_the_report_says_what_to_do_or_that_nothing_is_new(gate: ModuleType) -> None:
    quiet = gate.render({}, "base", "head")
    assert "No public name this pull request introduces is missing" in quiet
    loud = gate.render({"operation": {"load_term_codes": "`x.py`"}}, "base", "head")
    assert "1 public name(s)" in loud and "- `load_term_codes`: `x.py`" in loud
    assert "ADR-D67, decision 16" in loud


def test_a_checkout_that_is_not_the_pinned_model_is_refused(
    gate: ModuleType, tmp_path: Path
) -> None:
    problems = gate.model_problems(tmp_path)
    assert any("is not at the pinned commit" in p for p in problems)
    assert any("is missing" in p for p in problems)
