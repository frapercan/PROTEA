"""Invariant 40, the seam: at every consecutive pair of snapshots, every key present at both
ends keeps its relation classes or the change is reported, per channel, by its classes before
and after.
"""

from __future__ import annotations

from pathlib import Path

from tests.helpers.presence_companions import relation_specs, with_companions
from tests.helpers.presence_photos import build_from, write_snapshot_list


def test_the_relation_seam_is_reported(tmp_path: Path) -> None:
    listed = write_snapshot_list(tmp_path, 183, relation_specs())
    _, manifest = build_from(tmp_path, with_companions(listed, relation_specs()))
    assert manifest["status"] == "complete"
    seams = {(s["from"], s["to"]): s for s in manifest["relation_seams"]}
    assert set(seams) == {(160, 172), (172, 183)}
    # Present at both ends: P11111's binding and catalysis, Q22222's nuclear key (its negated
    # twin is gone at 172), then O33333's arrives at 183.
    assert seams[(160, 172)]["keys_at_both"] == 3
    assert seams[(160, 172)]["class_changes"] == {
        "truth": {
            "contributes_to->unqualified": 1,
            "colocalizes_with->unqualified+colocalizes_with": 1,
        }
    }
    assert seams[(172, 183)]["class_changes"] == {
        "truth": {
            "unqualified->contributes_to": 1,
            "unqualified+colocalizes_with->unqualified": 1,
        }
    }
    # The written relations of each snapshot are counted beside the seam.
    rows = [record["sides"]["relation_rows"] for record in manifest["snapshots"]]
    assert rows[0]["contributes_to:contributes_to"] == 1
    assert rows[2]["unqualified:is_active_in"] == 1
