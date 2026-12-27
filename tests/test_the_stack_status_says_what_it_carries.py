"""The status the registry declares is one the published contract promises.

``GET /v1/stack`` documented ``status`` as "a coarse health signal sourced from the
repo's CI / release state (``green``, ``warn``, ``red``)". No entry of
``stack.yaml`` has ever carried one of those three words, and nothing in the
package or the tests ever read them: the registry declares where a repository is
in its life, which is a different question from whether it is healthy. Two entries
also called themselves ``active`` after leaving the dependency group, so a reader
of the public page was told ten components were active while ``pyproject.toml``
and the licences page said two of them were not.

The vocabulary now lives once, in :data:`protea.api.routers.stack.REPO_LIFECYCLES`,
and the field's description is built from it. These hold the registry to that
vocabulary from the other side, so a new word in either place has to be a word in
both.
"""

from __future__ import annotations

from pathlib import Path

import yaml

from protea.api.routers.stack import REPO_LIFECYCLES, RepoEntry

_REPO_ROOT = Path(__file__).resolve().parents[1]
_STACK_YAML = _REPO_ROOT / "docs" / "source" / "_data" / "stack.yaml"


def _declared_repositories() -> list[dict[str, object]]:
    loaded = yaml.safe_load(_STACK_YAML.read_text(encoding="utf-8"))
    repos = loaded["repos"] if isinstance(loaded, dict) else loaded
    assert isinstance(repos, list) and repos, "the registry declares no repository"
    return repos


class TestTheRegistryKeepsToTheVocabulary:
    """Every declared status is a word the contract names."""

    def test_every_declared_status_is_one_the_contract_documents(self) -> None:
        unknown = {
            str(repo.get("status")): str(repo.get("name"))
            for repo in _declared_repositories()
            if repo.get("status") not in REPO_LIFECYCLES
        }
        assert not unknown, (
            f"these statuses are declared but not documented: {unknown}; "
            f"the contract names {REPO_LIFECYCLES}"
        )

    def test_the_contract_spells_out_each_word_it_promises(self) -> None:
        described = RepoEntry.model_fields["status"].description or ""
        missing = [word for word in REPO_LIFECYCLES if f"``{word}``" not in described]
        assert not missing, f"the published description never spells out {missing}"

    def test_the_description_does_not_promise_a_health_signal(self) -> None:
        described = (RepoEntry.model_fields["status"].description or "").lower()
        for word in ("green", "warn", "red"):
            assert f"``{word}``" not in described, (
                f"the description promises {word!r}, a health word no entry carries"
            )


class TestWhatTheRegistryNowSays:
    """The two entries that had left the dependency group no longer claim otherwise."""

    def test_a_package_that_is_no_longer_installed_does_not_call_itself_active(self) -> None:
        pyproject = (_REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8")
        by_name = {str(repo.get("name")): repo for repo in _declared_repositories()}
        for name in ("protea-runners", "protea-reranker-lab"):
            entry = by_name.get(name)
            assert entry is not None, f"{name} left the registry"
            assert entry.get("status") != "active", (
                f"{name} calls itself active while pyproject.toml says it is not installed"
            )
            assert f"{name} = {{ git" not in pyproject, (
                f"{name} is a declared dependency again; its status needs revisiting"
            )
