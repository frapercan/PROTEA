"""Invariant 16: no later sequence.

The sequence md5 of a protein at t0 is the t0 photo's, whatever later photos say.
"""

from __future__ import annotations

from pathlib import Path

from protea.core.knowledge_presence import read
from tests.helpers.presence_photos import P5, scenario_store


def test_sequence_input_is_read_at_t0(tmp_path: Path) -> None:
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    (early,) = read.members(store, 160, [P5])
    (late,) = read.members(store, 172, [P5])
    assert early["sequence_md5"] == "e" * 32
    assert late["sequence_md5"] == "f" * 32
    assert early["protein_existence"] == 1 and late["protein_existence"] is None
