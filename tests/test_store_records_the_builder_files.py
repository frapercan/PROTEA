"""Invariant 28 (the store's half): the store names its builder.

The manifest records the sha256 of every file of the builder's import closure and of its
job; a deployed tree whose files differ is named file by file, which the loader refuses.
"""

from __future__ import annotations

import shutil
from pathlib import Path

from protea.core.knowledge_presence.manifest import (
    BUILDER_JOB,
    builder_files,
    builder_files_disagreements,
)
from tests.helpers.import_closure import closure
from tests.helpers.presence_photos import ROOT, scenario_store


def test_store_records_the_builder_files(tmp_path: Path) -> None:
    _, manifest = scenario_store(tmp_path / "store")
    files, _ = closure(("protea.core.knowledge_presence.build",))
    assert set(manifest["builder_files"]) == files | {BUILDER_JOB}
    assert manifest["builder_files"] == builder_files(ROOT)
    assert builder_files_disagreements(manifest, ROOT) == []
    deployed = tmp_path / "deployed"
    for name in manifest["builder_files"]:
        (deployed / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / name, deployed / name)
    changed = "protea/core/knowledge_presence/keys.py"
    (deployed / changed).write_text((ROOT / changed).read_text() + "\n# another revision\n")
    assert builder_files_disagreements(manifest, deployed) == [
        f"{changed}: the deployed file differs from the builder's"
    ]
