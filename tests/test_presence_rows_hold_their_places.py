"""A presence store's snapshot rows hold their companion, and its places are whole (ADR-D75).

Before a store of format 2 is declared, each snapshot row names its companion and its gaf
presence record by sha256, and its places on the history axes are whole: for every snapshot
and every axis the manifest names, exactly one place and no other. A store that names no
axis holds no place at all. The manifest may name only axes this revision checks a place on,
each by its manifest sha256, and only a store of format 2 names any.

Which axes a store has is declared, not fixed here, so these rows accept a store placed on
one axis alone: the format can say it. The platform cannot yet hold it, because it names the
declared store of each axis in a column of its own, and ``linked_sets`` refuses such a store
by name before anything is written. The two are tested together below, so the gap between
what the format can say and what the platform can hold is written down rather than implied.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import pyarrow.parquet as pq
import pytest

from protea.core.knowledge_presence.history_links import (
    SNAPSHOT_AXES,
    AxisPlace,
    snapshot_axes_table,
)
from protea.core.operations._knowledge_presence_history import (
    history_columns,
    linked_sets,
    place_rows,
    refuse_unlinked_rows,
)
from protea.core.operations._knowledge_presence_local_copy import KnowledgePresenceRefused

if TYPE_CHECKING:  # pragma: no cover - for the cast alone
    from sqlalchemy.orm import Session

NAMED = {"ontology_history": "a" * 64, "protein_facts": "b" * 64}


def _row(ordinal: int = 0, release: int = 160, **fields: Any) -> dict[str, Any]:
    return {
        "ordinal": ordinal,
        "release": release,
        "companion_sha256": "c" * 64,
        "gaf_presence_sha256": "d" * 64,
        **fields,
    }


def _place(ordinal: int = 0, axis: str = "ontology_history", **fields: Any) -> dict[str, Any]:
    return {
        "ordinal": ordinal,
        "axis": axis,
        "axis_ordinal": 0,
        "placed_by_sha256": "e" * 64,
        **fields,
    }


def _both(ordinal: int = 0) -> list[dict[str, Any]]:
    return [_place(ordinal), _place(ordinal, "protein_facts")]


def test_a_placed_and_an_unplaced_store_of_format_two_are_accepted() -> None:
    refuse_unlinked_rows(
        [_row(), _row(1, 172)],
        {"format": 2, "history_stores": NAMED},
        [*_both(), *_both(1)],
    )
    refuse_unlinked_rows([_row()], {"format": 2})
    refuse_unlinked_rows([{"ordinal": 0, "release": 160}], {"format": 1})


def test_a_store_placed_on_one_axis_alone_is_accepted_here_and_refused_by_the_platform() -> None:
    one = {"format": 2, "history_stores": {"ontology_history": "a" * 64}}
    refuse_unlinked_rows([_row()], one, [_place()])
    # What the platform can hold is narrower, and it says so by name, not by a constraint.
    with pytest.raises(KnowledgePresenceRefused, match="in a column of its own"):
        linked_sets(cast("Session", None), one, [_row()], [_place()])


def test_a_place_at_an_ordinal_no_snapshot_has_is_refused_by_name() -> None:
    """Its count can agree with the manifest and be self-consistent, so it is checked here."""
    manifest = {"format": 2, "history_stores": NAMED}
    whole = [_place(axis=axis) for axis in sorted(NAMED)]
    refuse_unlinked_rows([_row()], manifest, whole)
    with pytest.raises(KnowledgePresenceRefused, match="which name no snapshot of it"):
        refuse_unlinked_rows([_row()], manifest, [*whole, _place(ordinal=7)])


def test_the_place_rows_are_read_against_the_count_the_manifest_records(tmp_path: Path) -> None:
    """The count per axis is what a reader of the manifest trusts, so it is checked first."""
    one = {"ontology_history": "a" * 64}
    manifest = {"format": 2, "history_stores": one, "snapshot_axes": {"ontology_history": 1}}
    assert place_rows(tmp_path, {"format": 1}) == []
    with pytest.raises(KnowledgePresenceRefused, match="this has none"):
        place_rows(tmp_path, manifest)
    pq.write_table(
        snapshot_axes_table([[AxisPlace("ontology_history", 0, "e" * 64)]]),
        tmp_path / SNAPSHOT_AXES,
    )
    assert place_rows(tmp_path, manifest) == [
        {"ordinal": 0, "axis": "ontology_history", "axis_ordinal": 0, "placed_by_sha256": "e" * 64}
    ]
    with pytest.raises(KnowledgePresenceRefused, match="places per axis"):
        place_rows(tmp_path, {**manifest, "snapshot_axes": {"ontology_history": 2}})
    # An axis the manifest names and no row places is a zero on both sides, which the
    # builder records and this reads back, so neither can forget it quietly.
    both = {
        "format": 2,
        "history_stores": NAMED,
        "snapshot_axes": {"ontology_history": 1, "protein_facts": 0},
    }
    assert place_rows(tmp_path, both) == place_rows(tmp_path, manifest)
    with pytest.raises(KnowledgePresenceRefused, match="places per axis"):
        place_rows(tmp_path, {**both, "snapshot_axes": {"ontology_history": 1}})


@pytest.mark.parametrize(
    ("rows", "manifest", "places", "reason"),
    [
        ([_row()], {"format": 1, "history_stores": NAMED}, _both(), "only a store of format 2"),
        (
            [_row()],
            {"format": 2, "history_stores": {**NAMED, "protein_facts": "x"}},
            _both(),
            "by its manifest sha256",
        ),
        (
            [_row()],
            {"format": 2, "history_stores": {**NAMED, "interactions": "f" * 64}},
            _both(),
            "an axis this revision checks",
        ),
        (
            [_row(companion_sha256=None)],
            {"format": 2, "history_stores": NAMED},
            _both(),
            "no companion",
        ),
        # A named axis that skips a snapshot, and a snapshot that skips a named axis.
        ([_row(), _row(1, 172)], {"format": 2, "history_stores": NAMED}, _both(), "places no"),
        ([_row()], {"format": 2, "history_stores": NAMED}, [_place()], "places no"),
        # A place the manifest does not name an axis for, and one made twice.
        (
            [_row()],
            {"format": 2, "history_stores": {"ontology_history": "a" * 64}},
            _both(),
            "which the manifest does not name",
        ),
        (
            [_row()],
            {"format": 2, "history_stores": NAMED},
            [*_both(), _place()],
            "placed twice",
        ),
        (
            [_row()],
            {"format": 2, "history_stores": NAMED},
            [_place(placed_by_sha256="e"), _place(0, "protein_facts")],
            "names no file by sha256",
        ),
        # A store that names no axis, holding places all the same.
        ([_row()], {"format": 2}, _both(), "holds 2 place rows"),
    ],
)
def test_a_row_without_its_companion_or_a_place_that_is_not_whole_is_refused(
    rows: list[dict[str, Any]],
    manifest: dict[str, Any],
    places: list[dict[str, Any]],
    reason: str,
) -> None:
    with pytest.raises(KnowledgePresenceRefused, match=reason):
        refuse_unlinked_rows(rows, manifest, places)


def test_the_snapshot_columns_carry_the_format_and_the_companion() -> None:
    # The place is a row of its own table now, so no column of a snapshot names an axis.
    assert history_columns(_row(), 2) == {
        "format": 2,
        "companion_sha256": "c" * 64,
        "gaf_presence_sha256": "d" * 64,
    }
    assert history_columns({"release": 160}, 1) == {
        "format": 1,
        "companion_sha256": None,
        "gaf_presence_sha256": None,
    }
