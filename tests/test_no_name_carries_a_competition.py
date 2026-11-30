"""No name carries a competition's name: each one says what the thing is (2026-11-30).

The author decided on 2026-11-30 that no code, field, value, setting, route, slug or
label carries the name of a competition, a benchmark or a campaign (CAFA, CAFA5,
LAFA): those are sources a thing may cite, never what the thing is. This test reads
every name the code declares or uses and every value it spells without a space, in
the Python under ``protea/``, ``scripts/``, ``tests/`` and the migrations written
from that day on, in the web's TypeScript and in the keys of its messages, and
refuses each that carries one, unless it is one of three things:

* a competition's own code or data, cited as a source by its own name
  (:data:`CITED_NAMES`, :data:`CITED_VALUES`, :data:`CITED_PATH_PARTS`): the
  evaluator package ``cafaeval`` and its entry point ``cafa_eval``, LAFA's workflow
  and package, CAFA 6's published information accretion table;
* an earlier name a stored record or a caller may still cite, as a value and never
  as a name (:mod:`protea.core.earlier_names`, and the rule sets' earlier names);
* a path that carries one for a reason written beside it (:data:`CITED_PATHS`,
  :data:`RETIRING_PATHS`, :data:`HISTORY_PATHS`).

Prose is not read: a docstring, a comment or a message with a space in it may say
what the reference does and name it. A value inside a SQL text is read when it is
quoted, since it is compared with what a row holds.
"""

from __future__ import annotations

import ast
import json
import re
from collections.abc import Iterator
from pathlib import Path

import pytest

from protea.core import earlier_names
from protea.core.window_declarations import RULE_SET_ALIASES

ROOT = Path(__file__).resolve().parent.parent

#: What a name must not carry.
COMPETITION = re.compile(r"lafa|cafa", re.IGNORECASE)

#: Names of a competition's own code, cited where the code is called or imported.
CITED_NAMES: dict[str, str] = {
    "cafaeval": "the evaluator package (CAFA-evaluator, as forked in cafaeval-protea)",
    "cafa_eval": "the evaluator package's entry point",
    "LAFA_WORKFLOW": "the commit of LAFA's workflow the own-graph frame was written from",
    "LAFA_PACKAGE": "the commit of LAFA's package the own-graph frame was written from",
}

#: Values naming a competition's own code or data, cited as a source.
CITED_VALUES: dict[str, str] = {
    "cafaeval": "the evaluator package",
    "cafaeval-protea": "the evaluator package's fork, as the dependency names it",
    "cafa": "cafaeval's own name for its normalisation (EVALUATOR_NORM)",
    "lafa_workflow": "the window stats key that records LAFA_WORKFLOW",
    "lafa_package": "the window stats key that records LAFA_PACKAGE",
    "LAFA_WORKFLOW": "the constant's name, in its module's exports",
    "LAFA_PACKAGE": "the constant's name, in its module's exports",
    "IA_cafa6.tsv": "the information accretion table CAFA 6 published, by its file name",
    "LAFA-frame": "the web's badge for a result scored at parity with LAFA: a label citing it",
    "LAFA": "the board a label of the web cites",
    "CAFA": "the competition a label of the web cites",
    "rebuilt_vs_lafa": "a key of the acceptance package the reconstruction delivered",
    "protein_aspect_entries_lafa": "a key of the acceptance package the reconstruction delivered",
}

#: Parts of a path naming a competition's published data or a checkout of it.
CITED_PATH_PARTS: frozenset[str] = frozenset(
    {
        "lafa_t0_Sep_2025",  # LAFA's published release of the window starting September 2025
        "protea-lafa-knn",  # the laboratory's checkout that holds LAFA's published files
        "IA_cafa6.tsv",
        "democafa",
        "democafa_package",
        "CAFA_forever",
    }
)

#: Paths that are about a competition itself, kept under its name as a citation.
CITED_PATHS: dict[str, str] = {
    "scripts/lafa_check/": "runs LAFA's own pipeline beside the platform's, to compare the two",
    "tests/test_no_name_carries_a_competition.py": "this guard spells what it refuses",
}

#: Paths that retire with route step B4, keeping their names until then.
RETIRING_PATHS: tuple[str, ...] = (
    "apps/lafa_",
    "scripts/export_lafa_bundle.py",
    "tests/test_lafa_container_loaders.py",
    "tests/test_lafa_knn_8plm_container.py",
    "tests/test_lafa_knn_v1_container.py",
    "tests/test_lafa_sparse_knn_backbone.py",
    "tests/test_lafa_sparse_knn_container.py",
    "tests/test_lafa_sparse_knn_entrypoint.py",
    "tests/test_lafa_v18_container.py",
)

#: Modules of the retiring images, which another module may still import.
RETIRING_MODULES = re.compile(r"^apps\.lafa_")

#: Migrations written before 2026-11-30: a migration is the record of a change the
#: chain made, and its text stays as it ran.
HISTORY_PATHS: frozenset[str] = frozenset(
    {
        "alembic/versions/2b7e4d9a6c31_an_information_accretion_table_names_its_cohort.py",
        "alembic/versions/54e758c210c8_add_ia_url_to_ontology_snapshot.py",
        "alembic/versions/5d3a8c1f7b24_a_window_can_be_built_by_lafa_s_frame.py",
        "alembic/versions/7c2e9b4d1a6f_a_window_declares_its_protein_binding_rule.py",
        "alembic/versions/a7c3e91b4d26_swissprot_membership_per_release.py",
        "alembic/versions/b202e7d5_farm_auth_7_user_quota.py",
        "alembic/versions/b7c4e1a9f280_a_window_says_which_gains_count.py",
        "alembic/versions/c3d5e7f9a1b2_add_method_surface_provenance_to_evaluation_result.py",
        "alembic/versions/c4e88a1b6d30_a_result_carries_the_frame_it_was_scored_under.py",
        "alembic/versions/c5d7e9f1a3b8_add_term_cooccurrence_table.py",
        "alembic/versions/d4f6a8c1b3e5_archive_obo_on_ontology_snapshot.py",
        "alembic/versions/d7f3a9c1e5b2_add_ia_typed_column.py",
        "alembic/versions/e5b1c9d3a7f2_a_window_says_which_proteins_it_scores.py",
        "alembic/versions/f9b2c1a4d7e0_typed_lafa_columns.py",
    }
)

#: Where the code lives.
PYTHON_ROOTS: tuple[str, ...] = ("protea", "scripts", "tests", "alembic/versions")
WEB_ROOTS: tuple[str, ...] = (
    "apps/web/lib",
    "apps/web/app",
    "apps/web/components",
    "apps/web/tests",
    "apps/web/e2e",
    "apps/web/i18n",
)


def _earlier_values() -> frozenset[str]:
    """Every earlier name a value may spell, from the code that resolves them."""
    values: set[str] = set(RULE_SET_ALIASES)
    for names in (
        earlier_names.OPERATIONS,
        earlier_names.TRUTH_RULE_SETS,
        earlier_names.BINDING_RULES,
        earlier_names.EVIDENCE_REGIMES,
        earlier_names.WINDOW_MODES,
        earlier_names.RESULT_FRAMES,
        earlier_names.TERM_FREQUENCY_VARIANTS,
        earlier_names.ROUTES,
        earlier_names.SETTINGS,
        earlier_names.METHOD_CODES,
    ):
        values |= set(names)
    for labels in earlier_names.LADDER_LABELS.values():
        values |= set(labels)
    return frozenset(values)


EARLIER_VALUES = _earlier_values()
_CUT = re.compile(r"-\d+$")


def is_earlier_value(value: str) -> bool:
    """Whether ``value`` spells an earlier name a stored record or a caller may cite."""
    if value in EARLIER_VALUES:
        return True
    operation, dot, _what = value.partition(".")
    if dot and operation in earlier_names.OPERATIONS:
        return True  # an event of a renamed operation
    if any(value.startswith(prefix) for prefix in earlier_names.WINDOW_STATS_PREFIXES):
        return True  # a count the own-graph frame recorded under its earlier prefix
    code = _CUT.sub("", value)
    return earlier_names.method_code_successor(code) is not None


def is_cited_value(value: str) -> bool:
    """Whether ``value`` cites a competition's own code or data, or a migration's file."""
    if value in CITED_VALUES or value in CITED_NAMES or "://" in value:
        return True
    if Path(value).name in {Path(path).name for path in HISTORY_PATHS}:
        return True
    if value.startswith("cafaeval."):
        return True
    parts = [part for part in re.split(r"[/\\]", value) if COMPETITION.search(part)]
    return bool(parts) and all(
        part in CITED_PATH_PARTS or any(cited in part for cited in CITED_PATH_PARTS)
        for part in parts
    )


def is_cited_name(name: str) -> bool:
    """Whether ``name`` names a competition's own code, or an import of it or of a retiring image."""
    head = name.split(".")[0]
    return name in CITED_NAMES or head == "cafaeval" or bool(RETIRING_MODULES.match(name))


def _skipped(rel: str) -> bool:
    return (
        rel in HISTORY_PATHS
        or any(rel.startswith(path) for path in CITED_PATHS)
        or any(rel.startswith(path) for path in RETIRING_PATHS)
    )


def _files(roots: tuple[str, ...], suffixes: tuple[str, ...]) -> Iterator[tuple[str, Path]]:
    for root in roots:
        for path in sorted((ROOT / root).rglob("*")):
            rel = path.relative_to(ROOT).as_posix()
            if path.suffix in suffixes and "node_modules" not in rel and not _skipped(rel):
                yield rel, path


def _docstrings(tree: ast.AST) -> set[int]:
    found: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
            body = node.body
            if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant):
                found.add(id(body[0].value))
    return found


_QUOTED = re.compile(r"'([^'\s]+)'")


def python_tokens(source: str) -> Iterator[tuple[str, str, int]]:
    """``(kind, token, line)`` for every name and every value of a Python source.

    ``kind`` is ``name`` (a name declared, used or imported) or ``value`` (a string
    without a space, or a quoted token inside one with a space).
    """
    tree = ast.parse(source)
    docstrings = _docstrings(tree)
    for node in ast.walk(tree):
        line = getattr(node, "lineno", 0)
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            yield "name", node.name, line
        elif isinstance(node, ast.Name):
            yield "name", node.id, line
        elif isinstance(node, ast.Attribute):
            yield "name", node.attr, line
        elif isinstance(node, ast.arg):
            yield "name", node.arg, line
        elif isinstance(node, ast.keyword) and node.arg:
            yield "name", node.arg, line
        elif isinstance(node, ast.alias):
            yield "name", node.name, line
            if node.asname:
                yield "name", node.asname, line
        elif isinstance(node, ast.ImportFrom) and node.module:
            yield "name", node.module, line
        elif (
            isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and id(node) not in docstrings
        ):
            text = node.value
            if not re.search(r"\s", text):
                yield "value", text.strip("'\""), line
            else:
                for quoted in _QUOTED.findall(text):
                    yield "value", quoted, line


_TS_DECLARED = re.compile(
    r"\b(?:const|let|var|function|class|interface|type|enum)\s+([A-Za-z_$][\w$]*)"
)
_TS_KEY = re.compile(r"(?:^|[{,])\s*([A-Za-z_$][\w$]*)\??\s*:", re.MULTILINE)
_TS_MEMBER = re.compile(r"\.\s*([A-Za-z_$][\w$]*)")
_TS_IMPORT = re.compile(r"\bimport\s+(?:type\s+)?\{([^}]*)\}|\bimport\s+([A-Za-z_$][\w$]*)")


def _split_typescript(source: str) -> tuple[str, list[tuple[str, int]]]:
    """The code with its comments and strings blanked, and its strings with their lines."""
    code: list[str] = []
    strings: list[tuple[str, int]] = []
    i, line, n = 0, 1, len(source)
    while i < n:
        ch = source[i]
        if source.startswith("//", i):
            end = source.find("\n", i)
            i = n if end < 0 else end
            continue
        if source.startswith("/*", i):
            end = source.find("*/", i + 2)
            end = n if end < 0 else end + 2
            line += source.count("\n", i, end)
            code.append("\n" * source.count("\n", i, end))
            i = end
            continue
        if ch in "\"'`":
            j, buf = i + 1, []
            while j < n and source[j] != ch:
                if source[j] == "\\" and j + 1 < n:
                    buf.append(source[j : j + 2])
                    j += 2
                    continue
                buf.append(source[j])
                j += 1
            text = "".join(buf)
            strings.append((text, line))
            line += text.count("\n")
            code.append(" " + "\n" * text.count("\n"))
            i = j + 1
            continue
        if ch == "\n":
            line += 1
        code.append(ch)
        i += 1
    return "".join(code), strings


def typescript_tokens(source: str) -> Iterator[tuple[str, str, int]]:
    """``(kind, token, line)`` for the names a TypeScript source declares or reads, and its values.

    A name is one a declaration, a key, a member access or an import spells; text a
    page shows between its tags is prose and is not read.
    """
    code, strings = _split_typescript(source)
    for pattern in (_TS_DECLARED, _TS_KEY, _TS_MEMBER):
        for match in pattern.finditer(code):
            yield "name", match.group(1), code.count("\n", 0, match.start()) + 1
    for match in _TS_IMPORT.finditer(code):
        line = code.count("\n", 0, match.start()) + 1
        for name in re.findall(r"[A-Za-z_$][\w$]*", match.group(1) or match.group(2) or ""):
            yield "name", name, line
    for text, line in strings:
        if not re.search(r"\s", text):
            yield "value", text, line


def refused(kind: str, token: str) -> bool:
    """Whether ``token`` carries a competition's name it may not carry."""
    if not COMPETITION.search(token):
        return False
    if kind == "name":
        return not is_cited_name(token)
    return not (is_cited_value(token) or is_earlier_value(token))


def _offences() -> list[str]:
    found: list[str] = []
    for rel, path in _files(PYTHON_ROOTS, (".py",)):
        if COMPETITION.search(rel):
            found.append(f"{rel}: the file's own name")
        for kind, token, line in python_tokens(path.read_text()):
            if refused(kind, token):
                found.append(f"{rel}:{line}: {kind} {token!r}")
    for rel, path in _files(WEB_ROOTS, (".ts", ".tsx")):
        if COMPETITION.search(rel):
            found.append(f"{rel}: the file's own name")
        for kind, token, line in typescript_tokens(path.read_text()):
            if refused(kind, token):
                found.append(f"{rel}:{line}: {kind} {token!r}")
    for path in sorted((ROOT / "apps/web/messages").glob("*.json")):
        found.extend(
            f"{path.relative_to(ROOT).as_posix()}: key {key!r}"
            for key in _message_keys(json.loads(path.read_text()))
            if COMPETITION.search(key)
        )
    return found


def _message_keys(messages: object) -> Iterator[str]:
    if isinstance(messages, dict):
        for key, value in messages.items():
            yield key
            yield from _message_keys(value)


def test_no_name_or_value_carries_a_competition() -> None:
    """Every name and value says what the thing is; a competition is only cited."""
    offences = _offences()
    assert not offences, (
        f"{len(offences)} names or values carry a competition's name; name each by what it "
        "is (protea.core.earlier_names keeps an earlier name a stored record cites):\n"
        + "\n".join(offences)
    )


@pytest.mark.parametrize(
    ("kind", "token"),
    [
        ("name", "lafa_cut_state"),
        ("name", "RunCafaEvaluationOperation"),
        ("name", "CAFAEVAL_NORM"),
        ("value", "lafa-frame-check"),
        ("value", "own-annotations-nonexp-cafa5"),
        ("name", "aspectCafa"),
    ],
)
def test_a_new_name_with_a_competition_is_refused(kind: str, token: str) -> None:
    """The guard refuses what it is for: a name or a value it was not told to cite."""
    assert refused(kind, token)


@pytest.mark.parametrize(
    ("kind", "token"),
    [
        ("name", "cafaeval"),
        ("name", "cafaeval.evaluation"),
        ("name", "cafa_eval"),
        ("name", "LAFA_WORKFLOW"),
        ("value", "run_cafa_evaluation"),
        ("value", "run_cafa_evaluation.per_protein_grid_namespace_dropped"),
        ("value", "lafa-frame"),
        ("value", "cafa"),
        ("value", "own-annotations-nonexp-lafa-211"),
        ("value", "count-map-families-permissive-lexico-93k-lafa-accession-grid"),
        ("value", "lafa_t0_pairs_after_trim"),
        ("value", "https://github.com/anphan0828/CAFA_forever"),
        ("value", "/data/lafa_t0_Sep_2025/IA.tsv"),
    ],
)
def test_a_citation_or_an_earlier_name_passes(kind: str, token: str) -> None:
    """A source cited by its own name, and an earlier name a record may still cite."""
    assert not refused(kind, token)


def test_an_earlier_name_is_never_a_name() -> None:
    """An earlier name may be spelled as a value, never declared again as a name."""
    assert refused("name", "run_cafa_evaluation")
    assert refused("name", "lafa_direct")
