"""What the platform's writers write, read from their source: set meta keys and pin roles.

Readers meet everything a writer writes. The method seal (:mod:`protea.core.method_seal`)
reads every key of a prediction set's ``meta`` and refuses a key it does not classify. The
window fields (:mod:`protea.core.operating_point.window_fields`) and the check of whose
thresholds a set is read at (:mod:`protea.core.operating_point.declared_for`) read every pin
role of the method that wrote the set. A list of what each writer writes, kept by hand
beside those readers' tests, goes stale on the day a writer adds a key, and the refusal is
then met by a stage on a running instance rather than by a test. So the join tests read the
writers' source here (:mod:`ast`), and follow each dictionary a set's ``meta`` is built
from into the helpers that return it.

**What counts as a meta write.** In any function of a module:

- the ``meta`` keyword of a ``SetContext``, ``PredictionSet`` or ``AppliedRows`` call;
- an assignment to a name ``meta`` or to an attribute ``.meta``;
- an item assigned to either (``meta["written_counts"] = ...``), or a dictionary merged
  into either (``meta.update(...)``).

Its keys are the string keys of the dictionary written, the dictionaries spread into it
(``**``), both branches of a conditional, the items assigned to a name it is built from,
and the dictionaries a called helper returns, followed into the helper's own module. A
spread of ``.meta``, or of a name ``meta``, is what the set or the caller already holds,
and is read where that is built.

**What it cannot read is a refusal.** A key that is not a string constant, a helper that
is not a plain function, a name no assignment binds, a dictionary changed in place in any
other way: each raises :class:`UnreadWrite`, naming the file and the line. A writer this
reading does not follow fails its test rather than passing unread.

**Pin roles.** Every call of the method contract's ``Pin`` names its role first: a string
constant, a module's constant, or an expression computed from what the call is given.
:attr:`PinSite.role` is None at a computed site, and the tests enumerate each such site's
roles by calling it.

**Keywords.** :func:`keyword_values` reads the values a keyword is given in a module's
calls, each a constant: the weights kinds the runtime's declarations apply, for one.
"""

from __future__ import annotations

import ast
import importlib
import inspect
from collections.abc import Iterator
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any

from protea.core.contracts.method import Pin

#: The repository's root, and the package read under it.
ROOT = Path(__file__).resolve().parents[2]
PACKAGE = ROOT / "protea"

#: The calls that write a prediction set's row.
SET_WRITERS: frozenset[str] = frozenset({"new_prediction_set", "write_applied", "PredictionSet"})
#: The calls whose ``meta`` keyword becomes a set's meta.
META_CARRIERS: frozenset[str] = frozenset({"SetContext", "PredictionSet", "AppliedRows"})
#: The methods that change a dictionary in place; ``update`` is read, the others refused.
_IN_PLACE: frozenset[str] = frozenset(
    {"update", "setdefault", "pop", "popitem", "clear", "__setitem__", "__ior__"}
)
_MISSING = object()

Function = ast.FunctionDef | ast.AsyncFunctionDef


class UnreadWrite(ValueError):
    """A write this reading cannot follow, named by its file and line."""


@dataclass(frozen=True)
class PinSite:
    """One call of the method contract's ``Pin``: where it is, and the role it names.

    ``role`` is None where the role is computed from what the call is given.
    """

    module: str
    function: str
    line: int
    role: str | None


def module_of(path: Path) -> str:
    """The dotted name of a module under the repository."""
    parts = path.relative_to(ROOT).with_suffix("").parts
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


@cache
def source_of(module: str) -> tuple[Path, ast.Module]:
    """A module's file and its parsed source."""
    path = Path(inspect.getfile(importlib.import_module(module)))
    return path, ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def functions(tree: ast.AST, prefix: str = "") -> Iterator[tuple[str, Function]]:
    """Every function under ``tree`` with its qualified name, methods and nested ones too."""
    for node in ast.iter_child_nodes(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            name = f"{prefix}{node.name}"
            yield name, node
            yield from functions(node, f"{name}.<locals>.")
        elif isinstance(node, ast.ClassDef):
            yield from functions(node, f"{prefix}{node.name}.")
        else:
            yield from functions(node, prefix)


def own_nodes(function: Function) -> Iterator[ast.AST]:
    """The nodes of a function's own body: nested functions, classes and lambdas left out."""
    todo: list[ast.AST] = list(function.body)
    while todo:
        node = todo.pop()
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef | ast.Lambda):
            continue
        yield node
        todo.extend(ast.iter_child_nodes(node))


def called_name(call: ast.Call) -> str | None:
    """The name a call is spelled with: ``f`` for ``f(...)`` and ``g`` for ``x.g(...)``."""
    if isinstance(call.func, ast.Name):
        return call.func.id
    if isinstance(call.func, ast.Attribute):
        return call.func.attr
    return None


def _is_meta(node: ast.AST) -> bool:
    return (isinstance(node, ast.Name) and node.id == "meta") or (
        isinstance(node, ast.Attribute) and node.attr == "meta"
    )


def _targets(node: ast.AST) -> list[ast.expr]:
    if isinstance(node, ast.Assign):
        return list(node.targets)
    if isinstance(node, ast.AnnAssign | ast.AugAssign):
        return [node.target]
    return []


def _bound_names(node: ast.AST) -> set[str]:
    """The names a statement or a comprehension binds."""
    found: list[ast.expr] = _targets(node)
    if isinstance(node, ast.For | ast.AsyncFor | ast.comprehension):
        found.append(node.target)
    if isinstance(node, ast.With | ast.AsyncWith):
        found.extend(item.optional_vars for item in node.items if item.optional_vars is not None)
    if isinstance(node, ast.NamedExpr):
        found.append(node.target)
    return {name.id for target in found for name in ast.walk(target) if isinstance(name, ast.Name)}


class _Reading:
    """One function read for what it writes into a set's meta, in the module it runs in."""

    def __init__(self, module: str, function: Function) -> None:
        self.module = module
        self.namespace = importlib.import_module(module)
        self.path = source_of(module)[0]
        self.function = function
        self.nodes = list(own_nodes(function))
        given = function.args
        self.parameters = {
            argument.arg for argument in (*given.posonlyargs, *given.args, *given.kwonlyargs)
        } | {extra.arg for extra in (given.vararg, given.kwarg) if extra is not None}
        self.locals = self.parameters.union(*(_bound_names(node) for node in self.nodes))

    def refuse(self, node: ast.AST, what: str) -> UnreadWrite:
        line = getattr(node, "lineno", "?")
        return UnreadWrite(f"{self.path.relative_to(ROOT)}:{line}: {what}")

    # What the function writes ------------------------------------------------------

    def written(self) -> set[str]:
        """Every key this function writes into a set's meta."""
        keys: set[str] = set()
        for node in self.nodes:
            if isinstance(node, ast.Call):
                keys |= self._carried(node)
            elif isinstance(node, ast.Assign | ast.AnnAssign | ast.AugAssign):
                keys |= self._assigned(node)
        return keys

    def _carried(self, call: ast.Call) -> set[str]:
        func = call.func
        if isinstance(func, ast.Attribute) and _is_meta(func.value) and func.attr in _IN_PLACE:
            return self._changed_in_place(call, "meta")
        if called_name(call) not in META_CARRIERS:
            return set()
        return set().union(*(self.keys_of(k.value) for k in call.keywords if k.arg == "meta"))

    def _assigned(self, node: ast.Assign | ast.AnnAssign | ast.AugAssign) -> set[str]:
        keys: set[str] = set()
        for target in _targets(node):
            item = isinstance(target, ast.Subscript) and _is_meta(target.value)
            if not (_is_meta(target) or item):
                continue
            if isinstance(node, ast.AugAssign):
                raise self.refuse(node, "an augmented assignment to a set's meta")
            if item:
                assert isinstance(target, ast.Subscript)
                keys.add(self.key(target.slice))
            elif node.value is not None:
                keys |= self.keys_of(node.value)
        return keys

    def _changed_in_place(self, call: ast.Call, name: str) -> set[str]:
        assert isinstance(call.func, ast.Attribute)
        if call.func.attr == "update" and len(call.args) == 1 and not call.keywords:
            return self.keys_of(call.args[0])
        raise self.refuse(call, f"{name}.{call.func.attr}(...) changes a set's meta in place")

    # The keys of an expression ------------------------------------------------------

    def keys_of(self, expr: ast.expr) -> set[str]:
        """The keys of the dictionary ``expr`` gives, as this module's docstring reads them."""
        if isinstance(expr, ast.Dict):
            keys: set[str] = set()
            for key, value in zip(expr.keys, expr.values, strict=True):
                keys |= self.keys_of(value) if key is None else {self.key(key)}
            return keys
        if isinstance(expr, ast.DictComp):
            return self._comprehension_keys(expr)
        if isinstance(expr, ast.IfExp):
            return self.keys_of(expr.body) | self.keys_of(expr.orelse)
        if isinstance(expr, ast.BoolOp):
            return set().union(*(self.keys_of(value) for value in expr.values))
        if _is_meta(expr):
            return set()
        if isinstance(expr, ast.Name):
            return self._name_keys(expr)
        if isinstance(expr, ast.Call):
            return self._returned_keys(expr)
        raise self.refuse(expr, f"a meta built from {ast.unparse(expr)!r}")

    def key(self, node: ast.expr) -> str:
        """A key spelled by a string constant or by a module's string constant."""
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return node.value
        value = self.module_value(node)
        if isinstance(value, str):
            return value
        raise self.refuse(node, f"a meta key spelled {ast.unparse(node)!r}, which names no string")

    def module_value(self, node: ast.expr) -> Any:
        """The value of a name, or of attributes of a name, the module binds; else missing."""
        chain: list[str] = []
        while isinstance(node, ast.Attribute):
            chain.append(node.attr)
            node = node.value
        if not isinstance(node, ast.Name) or node.id in self.locals:
            return _MISSING
        value = getattr(self.namespace, node.id, _MISSING)
        for attribute in reversed(chain):
            value = getattr(value, attribute, _MISSING)
        return value

    def _comprehension_keys(self, expr: ast.DictComp) -> set[str]:
        """The keys of ``{name: ... for name in ITEMS}``, ``ITEMS`` spelled out or a constant."""
        generator, *more = expr.generators
        keyed = (
            not more
            and not generator.ifs
            and isinstance(generator.target, ast.Name)
            and isinstance(expr.key, ast.Name)
            and expr.key.id == generator.target.id
        )
        if isinstance(generator.iter, ast.Tuple | ast.List):
            items: Any = [self.key(element) for element in generator.iter.elts]
        else:
            items = self.module_value(generator.iter)
        if not keyed or not isinstance(items, tuple | list | frozenset | set):
            raise self.refuse(expr, "a meta comprehension that does not key by a constant's items")
        if not all(isinstance(item, str) for item in items):
            raise self.refuse(expr, "a meta comprehension over items that are not strings")
        return set(items)

    def _name_keys(self, expr: ast.Name) -> set[str]:
        name = expr.id
        bound = [
            node.value
            for node in self.nodes
            if isinstance(node, ast.Assign | ast.AnnAssign)
            and node.value is not None
            and any(isinstance(t, ast.Name) and t.id == name for t in _targets(node))
        ]
        if not bound:
            raise self.refuse(expr, f"a meta built from {name!r}, which no assignment here binds")
        keys = set().union(*(self.keys_of(value) for value in bound))
        for node in self.nodes:
            for target in _targets(node):
                if (
                    isinstance(target, ast.Subscript)
                    and isinstance(target.value, ast.Name)
                    and target.value.id == name
                ):
                    if isinstance(node, ast.AugAssign):
                        raise self.refuse(node, f"an augmented assignment to an item of {name}")
                    keys.add(self.key(target.slice))
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == name
                and node.func.attr in _IN_PLACE
            ):
                keys |= self._changed_in_place(node, name)
        return keys

    def _returned_keys(self, call: ast.Call) -> set[str]:
        callee = self.module_value(call.func)
        callee = inspect.unwrap(callee) if callable(callee) else callee
        if not inspect.isfunction(callee):
            raise self.refuse(call, f"a meta built by {ast.unparse(call.func)}(...), no function")
        return set(returned_keys(callee.__module__, callee.__qualname__))


@cache
def returned_keys(module: str, qualname: str) -> frozenset[str]:
    """The keys of every dictionary the function ``qualname`` of ``module`` returns."""
    found = dict(functions(source_of(module)[1])).get(qualname)
    if found is None:
        raise UnreadWrite(f"{module}.{qualname} is not a function of its module's source")
    reading = _Reading(module, found)
    returns = [node for node in reading.nodes if isinstance(node, ast.Return)]
    if not returns or any(node.value is None for node in returns):
        raise UnreadWrite(f"{module}.{qualname} returns something other than a dictionary")
    return frozenset().union(*(reading.keys_of(node.value) for node in returns if node.value))


@cache
def meta_keys_written(module: str) -> frozenset[str]:
    """Every key ``module`` writes into a prediction set's meta, in any of its functions."""
    tree = source_of(module)[1]
    return frozenset().union(*(_Reading(module, f).written() for _, f in functions(tree)))


@cache
def modules_calling(names: frozenset[str]) -> dict[str, frozenset[str]]:
    """Every module under ``protea/`` that calls one of ``names``, with the names it calls."""
    found: dict[str, frozenset[str]] = {}
    for path in sorted(PACKAGE.rglob("*.py")):
        text = path.read_text(encoding="utf-8")
        if not any(f"{name}(" in text for name in names):
            continue
        calls = {
            name
            for node in ast.walk(ast.parse(text, filename=str(path)))
            if isinstance(node, ast.Call) and (name := called_name(node)) in names
        }
        if calls:
            found[module_of(path)] = frozenset(calls)
    return found


def modules_writing_sets() -> dict[str, frozenset[str]]:
    """Every module under ``protea/`` that writes a prediction set's row, with its writers."""
    return modules_calling(SET_WRITERS)


def _calls_in_functions(module: str) -> Iterator[tuple[str, _Reading, ast.Call]]:
    """Every call in the functions of ``module``, with the function's name and its reading."""
    for qualname, function in functions(source_of(module)[1]):
        reading = _Reading(module, function)
        for node in reading.nodes:
            if isinstance(node, ast.Call):
                yield qualname, reading, node


def _refuse_calls_outside_functions(module: str, name: str) -> None:
    """Refuse a module whose calls spelled ``name`` are not all in its functions' own bodies."""
    spelled = sum(
        isinstance(node, ast.Call) and called_name(node) == name
        for node in ast.walk(source_of(module)[1])
    )
    read = sum(called_name(call) == name for _, _, call in _calls_in_functions(module))
    if spelled != read:
        raise UnreadWrite(
            f"{module} calls {name} {spelled} times and {read} of them are in a function's own "
            "body; a call at module level, in a class body or in a lambda is not read here"
        )


def keyword_values(module: str, keyword: str) -> frozenset[Any]:
    """Every value the keyword ``keyword`` is given in a call of ``module``'s functions.

    Each is a constant or a module's constant; one computed from what a function is given
    is refused (:class:`UnreadWrite`).
    """
    values: set[Any] = set()
    read = 0
    for _, reading, call in _calls_in_functions(module):
        for given in call.keywords:
            if given.arg != keyword:
                continue
            read += 1
            if isinstance(given.value, ast.Constant):
                values.add(given.value.value)
                continue
            value = reading.module_value(given.value)
            if value is _MISSING:
                raise reading.refuse(
                    given.value, f"{keyword}={ast.unparse(given.value)} is computed"
                )
            values.add(value)
    spelled = sum(
        isinstance(node, ast.keyword) and node.arg == keyword
        for node in ast.walk(source_of(module)[1])
    )
    if spelled != read:
        raise UnreadWrite(
            f"{module} gives {keyword} {spelled} times and {read} of them in a function's own "
            "body; one at module level, in a class body or in a lambda is not read here"
        )
    return frozenset(values)


def pin_sites() -> tuple[PinSite, ...]:
    """Every call of the method contract's ``Pin`` under ``protea/``, with the role it names."""
    sites: list[PinSite] = []
    for module in modules_calling(frozenset({"Pin"})):
        found = [
            PinSite(module, qualname, call.lineno, _role(reading, call))
            for qualname, reading, call in _calls_in_functions(module)
            if reading.module_value(call.func) is Pin
        ]
        _refuse_calls_outside_functions(module, "Pin")
        sites.extend(found)
    return tuple(sorted(sites, key=lambda site: (site.module, site.line)))


def _role(reading: _Reading, call: ast.Call) -> str | None:
    given = call.args[0] if call.args else None
    given = given or next((k.value for k in call.keywords if k.arg == "role"), None)
    if given is None:
        raise reading.refuse(call, "a pin that names no role")
    if isinstance(given, ast.Constant) and isinstance(given.value, str):
        return given.value
    value = reading.module_value(given)
    return value if isinstance(value, str) else None


__all__ = [
    "META_CARRIERS",
    "PACKAGE",
    "ROOT",
    "SET_WRITERS",
    "PinSite",
    "UnreadWrite",
    "called_name",
    "functions",
    "keyword_values",
    "meta_keys_written",
    "module_of",
    "modules_calling",
    "modules_writing_sets",
    "own_nodes",
    "pin_sites",
    "returned_keys",
    "source_of",
]
