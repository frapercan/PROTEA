"""A window marked ``held_out_test`` cannot be re-designated (ADR-D60, decision 5).

Only the final frozen method is evaluated on the held-out test, once, by the
author's word, so no rebind may move the window to another role, where it could
be fitted or selected on. Moving a window to ``held_out_test`` stays allowed:
that is how a window is declared the held-out test.
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from protea.core.operations.generate_evaluation_set import GenerateEvaluationSetOperation
from protea.core.window_declarations import WINDOW_ROLES


def _window(role: str | None) -> SimpleNamespace:
    return SimpleNamespace(id=uuid.uuid4(), window_role=role)


@pytest.mark.parametrize("role", [r for r in WINDOW_ROLES if r != "held_out_test"])
def test_a_held_out_test_refuses_every_other_role(role: str) -> None:
    held_out = _window("held_out_test")
    with pytest.raises(ValueError, match="is a held-out test"):
        GenerateEvaluationSetOperation._rebind_window_role(MagicMock(), held_out, role, MagicMock())
    assert held_out.window_role == "held_out_test"


def test_a_window_can_be_declared_the_held_out_test() -> None:
    window = _window("validation")
    emit = MagicMock()
    GenerateEvaluationSetOperation._rebind_window_role(MagicMock(), window, "held_out_test", emit)
    assert window.window_role == "held_out_test"
    emit.assert_called_once()


def test_asking_a_held_out_test_for_its_own_role_is_a_no_op() -> None:
    held_out = _window("held_out_test")
    emit = MagicMock()
    GenerateEvaluationSetOperation._rebind_window_role(MagicMock(), held_out, "held_out_test", emit)
    emit.assert_not_called()
