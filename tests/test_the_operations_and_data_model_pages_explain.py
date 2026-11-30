"""The operations page and the data model page explain; each piece documents itself in its code.

WP-S3 (surfaces design, section 4.6): ``docs/source/architecture/operations.rst`` keeps
what spans operations and ``docs/source/architecture/data_model.rst`` the groups of
tables and how they relate. An operation's own documentation is its ``description``
and its module docstring, a table's its model class's docstring, and each one's page
is generated from them at every build (``docs/source/_ext/semantic_model_pages.py``).
So no operation and no table is a section title of either page, and there is never a
second description to keep in step with the first.
"""

from __future__ import annotations

import importlib
import inspect
import re
from pathlib import Path

import pytest

from protea.core.semantic_model.declarations import Piece, operation_pieces, table_pieces

PAGES = Path(__file__).resolve().parent.parent / "docs" / "source" / "architecture"
#: An underline of a reStructuredText section title.
UNDERLINE = re.compile(r"^([=\-~^\"'`#*+])\1{2,}$")


def section_titles(text: str) -> list[str]:
    """Every section title of a page, its inline literals unwrapped."""
    lines = text.splitlines()
    titles = []
    for above, line in zip(lines, lines[1:], strict=False):
        title = above.strip()
        if title and UNDERLINE.match(line) and len(line) >= len(title):
            titles.append(title.replace("``", ""))
    return titles


@pytest.fixture(scope="module")
def operations() -> tuple[Piece, ...]:
    return operation_pieces()


@pytest.fixture(scope="module")
def tables() -> tuple[Piece, ...]:
    return table_pieces()


@pytest.mark.parametrize("page", ["operations.rst", "data_model.rst"])
def test_no_operation_or_table_is_a_section_title(
    page: str, operations: tuple[Piece, ...], tables: tuple[Piece, ...]
) -> None:
    names = {p.name for p in operations} | {p.name for p in tables}
    classes = {p.model.__name__ for p in tables if p.model is not None}
    titles = set(section_titles((PAGES / page).read_text(encoding="utf-8")))
    assert titles & (names | classes) == set()


def test_the_title_reader_finds_a_title_and_skips_a_literal_block() -> None:
    text = "insert_proteins\n---------------\n\n.. code-block:: text\n\n   a\n   -\n"
    assert section_titles(text) == ["insert_proteins"]


def test_every_operation_documents_itself(operations: tuple[Piece, ...]) -> None:
    for piece in operations:
        module = importlib.import_module(piece.where)
        (cls,) = [
            c
            for _, c in inspect.getmembers(module, inspect.isclass)
            if getattr(c, "name", None) == piece.name and c.__module__ == piece.where
        ]
        assert str(getattr(cls, "description", "")).strip(), piece.name
        assert (module.__doc__ or "").strip() or inspect.getdoc(cls), piece.name


def test_every_table_documents_itself(tables: tuple[Piece, ...]) -> None:
    for piece in tables:
        assert piece.model is not None and (piece.model.__doc__ or "").strip(), piece.name
