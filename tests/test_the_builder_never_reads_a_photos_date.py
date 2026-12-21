"""Invariant 3: the store's builder never reads a date, so no date can reach the store.

A cut photo holds the date a row carried in the release it came from (``cut_photo/rows.py``
writes a ``date`` column), and the knowledge state is presence in the annotation file and not a
date: a row is in the photo or it is not, and when it entered is a question about the series of
photos rather than about any one of them. The invariant is that the store's bytes do not depend
on that column at all.

The note against the real store prices the empirical reading of this invariant at a rebuild of
the whole series from photos whose dates have been shuffled, and the structural reading needs no
rebuild: **what is never lifted off the disk cannot be read.** Every read of a photo's rows in
the builder is projected, and no projection in the package names a date column, so the bytes
cannot depend on it whatever the column holds.

This file is the structural reading made permanent. By hand it was true on 2026-12-21; what it
guards against is a read added later without noticing, which is the only thing the rebuild would
still have bought, and it costs seconds instead of an hour of a compute node.

**Its limit, declared.** It covers the store's builder, the package ``knowledge_presence``, and
not the photo's: a photo may read and write whatever its own invariants allow, and a reader built
on the store rather than inside its builder is outside this reading too.
"""

from __future__ import annotations

import ast
import importlib
from pathlib import Path

import pytest

from protea.core.knowledge_presence.keys import ROW_COLUMNS

#: The package this reads. The builder's own files, not the photo's and not a reader's.
PACKAGE = Path(__file__).resolve().parents[1] / "protea" / "core" / "knowledge_presence"

#: The file a photo's rows are in, named where the builder opens it.
ROWS_FILE = "rows.parquet"

#: Reads of a parquet file: each of them takes ``columns`` and each is projected here.
READS = frozenset({"iter_batches", "read", "read_row_group", "read_row_groups", "to_table"})


def _modules() -> list[Path]:
    return sorted(path for path in PACKAGE.rglob("*.py") if path.name != "__init__.py")


def _functions_reading_a_photos_rows(tree: ast.AST, source: str) -> list[ast.AST]:
    """The function bodies that open a photo's rows file, found by the file they name."""
    bodies = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        if ROWS_FILE in (ast.get_source_segment(source, node) or ""):
            bodies.append(node)
    return bodies


def _projections(node: ast.AST) -> list[ast.AST]:
    """Every ``columns=`` argument of every parquet read under ``node``."""
    found = []
    for call in ast.walk(node):
        if not isinstance(call, ast.Call) or not isinstance(call.func, ast.Attribute):
            continue
        if call.func.attr not in READS:
            continue
        found.append(call)
    return found


def _named(argument: ast.AST, module: str) -> set[str]:
    """The column names a projection asks for, constants and named constants alike."""
    asked = set()
    for node in ast.walk(argument):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            asked.add(node.value)
        elif isinstance(node, ast.Name):
            loaded = importlib.import_module(f"protea.core.knowledge_presence.{module}")
            value = getattr(loaded, node.id, None)
            if isinstance(value, list | tuple | frozenset | set):
                asked.update(str(item) for item in value)
    return asked


def test_the_rows_of_a_photo_are_never_read_unprojected() -> None:
    """A read with no ``columns`` lifts the date off the disk, whether or not it is used."""
    unprojected, reads = [], 0
    for path in _modules():
        source = path.read_text(encoding="utf-8")
        if ROWS_FILE not in source:
            continue
        tree = ast.parse(source)
        for body in _functions_reading_a_photos_rows(tree, source):
            for call in _projections(body):
                reads += 1
                if not any(keyword.arg == "columns" for keyword in call.keywords):
                    where = f"{path.name}:{call.lineno} {call.func.attr}"  # type: ignore[union-attr]
                    unprojected.append(where)
    assert reads >= 3, f"the reads of a photo's rows were not found at all, only {reads}"
    assert not unprojected, f"a photo's rows read without a projection: {unprojected}"


def test_no_projection_in_the_builder_names_a_date() -> None:
    """The column exists in the photo; what the builder asks for never includes it."""
    dated, projections = [], 0
    for path in _modules():
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source)
        for call in _projections(tree):
            for keyword in call.keywords:
                if keyword.arg != "columns":
                    continue
                projections += 1
                for name in _named(keyword.value, path.stem):
                    if "date" in name.lower():
                        dated.append(f"{path.name}:{call.lineno} asks for {name}")
    assert projections >= 3, f"no projection was found at all, only {projections}"
    assert not dated, f"a projection in the builder names a date column: {dated}"


def test_the_key_of_a_row_has_no_date_among_its_fields() -> None:
    """``ROW_COLUMNS`` is what a row is read as, and a date is not part of what a row is."""
    assert ROW_COLUMNS, "the row columns are declared"
    assert not [name for name in ROW_COLUMNS if "date" in name.lower()], list(ROW_COLUMNS)


def test_the_reading_would_notice_a_date_that_was_asked_for() -> None:
    """A test that cannot fail reads as an answer and is not one: this is its negative control."""
    tree = ast.parse('rows.iter_batches(1024, columns=["accession", "date"])\n')
    asked = set()
    for call in _projections(tree):
        for keyword in call.keywords:
            if keyword.arg == "columns":
                asked |= _named(keyword.value, "keys")
    assert "date" in asked, asked
    unprojected = ast.parse("rows.iter_batches(1024)\n")
    assert _projections(unprojected), "the read itself is found"
    assert not any(k.arg == "columns" for k in _projections(unprojected)[0].keywords)  # type: ignore[union-attr]


@pytest.mark.parametrize("name", ["build", "build_sides"])
def test_the_modules_that_read_a_photo_are_the_ones_expected(name: str) -> None:
    """Which modules read a photo's rows is itself a fact worth pinning, not a search result."""
    source = (PACKAGE / f"{name}.py").read_text(encoding="utf-8")
    assert ROWS_FILE in source, f"{name} reads a photo's rows"
