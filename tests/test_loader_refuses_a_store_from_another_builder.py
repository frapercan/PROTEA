"""Invariant 28: the store is the deploy's.

``load_knowledge_presence`` compares every builder file a store's manifest records (the
store builder's import closure and its cluster job) with the running revision's files, and
refuses the store when one differs by a byte or is missing, and when the running revision's
builder closure holds a file the manifest does not record: a store built by other code is
rebuilt at the deploy revision, never loaded. The revision that built a store loads it.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from protea.core.knowledge_presence.manifest import BUILDER_JOB, builder_files
from protea.core.operations.load_knowledge_presence import KnowledgePresenceRefused, verify_store
from tests.helpers.presence_photos import ROOT
from tests.helpers.presence_stores import deployed_copy, rewritten_store, store_with_roles


def test_the_revision_that_built_a_store_loads_it(tmp_path: Path) -> None:
    folder, manifest = store_with_roles(tmp_path)
    assert manifest["builder_files"] == builder_files(ROOT)
    verified = verify_store(folder, folder.name, ROOT)
    assert verified.manifest_sha256 == folder.name
    assert verify_store(folder, folder.name, deployed_copy(tmp_path, manifest)) == verified


def test_a_builder_file_changed_by_one_byte_refuses_the_store(tmp_path: Path) -> None:
    folder, manifest = store_with_roles(tmp_path)
    deployed = deployed_copy(tmp_path, manifest)
    changed = deployed / "protea/core/knowledge_presence/keys.py"
    changed.write_bytes(changed.read_bytes() + b"\n")
    message = re.escape(
        "(invariant 28): 1 builder files disagree (protea/core/knowledge_presence/keys.py: "
        "the deployed file differs from the builder's)"
    )
    with pytest.raises(KnowledgePresenceRefused, match=message):
        verify_store(folder, folder.name, deployed)


def test_a_builder_file_missing_from_the_revision_refuses_the_store(tmp_path: Path) -> None:
    folder, manifest = store_with_roles(tmp_path)
    deployed = deployed_copy(tmp_path, manifest)
    (deployed / BUILDER_JOB).unlink()
    with pytest.raises(
        KnowledgePresenceRefused, match=re.escape(f"{BUILDER_JOB}: missing from the deployed")
    ):
        verify_store(folder, folder.name, deployed)


def test_a_store_that_does_not_record_a_closure_file_is_refused(tmp_path: Path) -> None:
    folder, manifest = store_with_roles(tmp_path)
    left_out = next(name for name in manifest["builder_files"] if name != BUILDER_JOB)
    rewritten = rewritten_store(folder, manifest=lambda m: m["builder_files"].pop(left_out))
    message = re.escape(f"{left_out}: in the deployed builder, not recorded by the store")
    with pytest.raises(KnowledgePresenceRefused, match=message):
        verify_store(rewritten, rewritten.name, ROOT)
