"""A presence store's snapshot rows hold their companion and links whole (ADR-D75).

Before a store of format 2 is declared, each snapshot row names its companion and its gaf
presence record by sha256, and holds its links to the history stores whole: every row and
link field when the manifest names both stores, none when it names neither. A store of
format 1 names no history store, the manifest names the two stores by their keys and no
other, and a linked row names its GO release's go.obo by sha256.
"""

from __future__ import annotations

from typing import Any

import pytest

from protea.core.operations._knowledge_presence_history import (
    history_columns,
    refuse_unlinked_rows,
)
from protea.core.operations._knowledge_presence_local_copy import KnowledgePresenceRefused

NAMED = {"ontology_history": "a" * 64, "protein_facts": "b" * 64}


def _row(release: int = 160, **fields: Any) -> dict[str, Any]:
    return {
        "release": release,
        "companion_sha256": "c" * 64,
        "gaf_presence_sha256": "d" * 64,
        "go_ordinal": 0,
        "go_obo_sha256": "e" * 64,
        "uniprot_ordinal": 0,
        **fields,
    }


def _unlinked(**fields: Any) -> dict[str, Any]:
    return _row(go_ordinal=None, go_obo_sha256=None, uniprot_ordinal=None, **fields)


def test_a_linked_and_an_unlinked_store_of_format_two_are_accepted() -> None:
    refuse_unlinked_rows([_row(), _row(172)], {"format": 2, "history_stores": NAMED})
    refuse_unlinked_rows([_unlinked()], {"format": 2})
    refuse_unlinked_rows(
        [{"release": 160, "go_ordinal": None, "uniprot_ordinal": None}], {"format": 1}
    )


@pytest.mark.parametrize(
    ("rows", "manifest", "reason"),
    [
        ([_row()], {"format": 1, "history_stores": NAMED}, "only a store of format 2"),
        ([_row()], {"format": 2, "history_stores": {**NAMED, "protein_facts": "x"}}, "by its"),
        ([_row()], {"format": 2, "history_stores": {**NAMED, "other": "f" * 64}}, "each of"),
        ([_row()], {"format": 2, "history_stores": {"ontology_history": "a" * 64}}, "each of"),
        ([_row(companion_sha256=None)], {"format": 2, "history_stores": NAMED}, "no companion"),
        ([_row(uniprot_ordinal=None)], {"format": 2, "history_stores": NAMED}, "links every"),
        ([_row(), _unlinked()], {"format": 2, "history_stores": NAMED}, "links every"),
        ([_row()], {"format": 2}, "names neither none"),
        ([_row(go_obo_sha256="e")], {"format": 2, "history_stores": NAMED}, "no go.obo"),
    ],
)
def test_a_row_without_its_companion_or_with_half_its_links_is_refused(
    rows: list[dict[str, Any]], manifest: dict[str, Any], reason: str
) -> None:
    with pytest.raises(KnowledgePresenceRefused, match=reason):
        refuse_unlinked_rows(rows, manifest)


def test_the_snapshot_columns_carry_the_format_and_links() -> None:
    row = _row()
    assert history_columns(row, 2) == {
        "format": 2,
        **{k: v for k, v in row.items() if k != "release"},
    }
    assert history_columns({"release": 160}, 1) == {
        "format": 1,
        "companion_sha256": None,
        "gaf_presence_sha256": None,
        "go_obo_sha256": None,
        "go_ordinal": None,
        "uniprot_ordinal": None,
    }
