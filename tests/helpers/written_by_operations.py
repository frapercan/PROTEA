"""What the platform's writers write, read from their source: set meta keys, pin roles, kinds.

Readers meet everything a writer writes. The method seal (:mod:`protea.core.method_seal`)
reads every key of a prediction set's ``meta`` and refuses a key it does not classify. The
window fields (:mod:`protea.core.operating_point.window_fields`) and the check of whose
thresholds a set is read at (:mod:`protea.core.operating_point.declared_for`) read every pin
role of the method that wrote the set. A list of what each writer writes, kept by hand
beside those readers' tests, goes stale on the day a writer adds a key, and the refusal is
then met by a stage on a running instance rather than by a test. So the join tests read the
writers' source here (:mod:`ast`).

**Where a set's meta is written.** In every function of a module that calls a carrier or a
set writer, or that gives a dictionary to a parameter that reaches a set's meta:

- the ``meta`` argument of a carrier (``SetContext``, ``AppliedRows``, ``PredictionSet``),
  given by keyword or by position;
- an assignment to an attribute ``.meta``, an item assigned to one, or a dictionary merged
  into one (``.update(...)`` or ``|=``).

**How its keys are followed.** A dictionary's keys are its string keys, the keys of the
dictionaries spread into it (``**``) or joined to it (``|``), both branches of a conditional,
and the keys a called function of the package returns, read in that function. A name is
followed to every statement of its function that binds it (``=`` or ``|=``), every item
assigned to it and every dictionary merged into it. A name that is its function's parameter
is followed to every call of the function in the package: the argument each call gives is
read in the caller, and its keys are written by the caller's module. A spread of ``X.meta``
is the meta a set or a carrier already holds, read where that was written: ``X`` is a
parameter annotated as a carrier, a name bound only by a carrier or a set writer, or the
object whose meta the same statement assigns.

**What it cannot read is a refusal.** A key that is not a string constant; a callee that is
not a function of the package; a name bound or changed in place any other way; the meta of
any other object; a parameter of a method or of a nested function; a parameter no call
gives; a reference to a followed function that is not a call of it; a call that spreads its
arguments: each raises :class:`UnreadWrite`, naming the file and the line.

**What it does not see.** A followed dictionary handed to another function that fills it
(``_fill(meta, counts)``), a second name bound to it (``alias = meta``), ``setattr(pset,
"meta", ...)`` and ``dataclasses.replace(context, meta=...)`` are neither read nor refused. No
writer of the package uses them today; a writer that starts to is not covered until this
reading follows or refuses that form.

**Values.** :meth:`Reading.origins` follows a value through the same names and parameters
to the expressions it comes from, and :meth:`Reading.strings_of` reads the strings it holds:
the kinds a fit is registered or read with, for one. :func:`keyword_values` reads the
constants a keyword is given in a module's calls.

**Pin roles.** Every call of the method contract's ``Pin`` names its role first: a string
constant, a module's constant, or an expression computed from what the call is given.
:attr:`PinSite.role` is None at a computed site, and the tests enumerate each such site's
roles by calling it.

**Edited sources.** :class:`Package` reads the package with some modules' text replaced, so
a test can show what the reading makes of a writer written another way.
"""

from __future__ import annotations

import ast
import importlib
import inspect
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from functools import cache, cached_property
from pathlib import Path
from typing import Any

from protea.core.contracts.method import Pin
from protea.core.method_write import SetContext
from protea.core.operations._calibration_records import AppliedRows
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet

#: The repository's root, and the directory of the package read under it.
ROOT = Path(__file__).resolve().parents[2]
PACKAGE_DIRECTORY = ROOT / "protea"

#: The calls that write a prediction set's row.
SET_WRITERS: frozenset[str] = frozenset({"new_prediction_set", "write_applied", "PredictionSet"})
#: The classes whose ``meta`` becomes a set's meta, by the name they are called with.
META_CARRIERS: Mapping[str, type] = {
    "SetContext": SetContext,
    "AppliedRows": AppliedRows,
    "PredictionSet": PredictionSet,
}
#: The methods that change a dictionary, a list or a set in place; a dictionary's ``update``
#: is read, every other one refused.
_MUTATORS: frozenset[str] = frozenset(
    {
        "update",
        "setdefault",
        "pop",
        "popitem",
        "clear",
        "append",
        "extend",
        "insert",
        "add",
        "remove",
        "discard",
        "__setitem__",
        "__ior__",
    }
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


def _unwrapped(value: Any) -> Any:
    """A callable without the decorators that wrap it; anything else as it is."""
    try:
        return inspect.unwrap(value) if callable(value) else value
    except ValueError:
        return value


def _is_meta(node: ast.AST) -> bool:
    """An attribute ``X.meta``."""
    return isinstance(node, ast.Attribute) and node.attr == "meta"


def _targets(node: ast.AST) -> list[ast.expr]:
    if isinstance(node, ast.Assign):
        return list(node.targets)
    if isinstance(node, ast.AnnAssign | ast.AugAssign):
        return [node.target]
    return []


def _stores(target: ast.AST, name: str) -> bool:
    """Whether an assignment's target binds ``name``."""
    return any(
        isinstance(node, ast.Name) and node.id == name and isinstance(node.ctx, ast.Store)
        for node in ast.walk(target)
    )


def _bound_names(node: ast.AST) -> set[str]:
    """The names a statement or an expression binds in its function's scope.

    A comprehension's own variables are left out: they are the comprehension's, not the
    function's.
    """
    found: list[ast.AST] = list(_targets(node))
    if isinstance(node, ast.For | ast.AsyncFor):
        found.append(node.target)
    if isinstance(node, ast.With | ast.AsyncWith):
        found.extend(item.optional_vars for item in node.items if item.optional_vars is not None)
    if isinstance(node, ast.NamedExpr):
        found.append(node.target)
    names = {
        name.id
        for target in found
        for name in ast.walk(target)
        if isinstance(name, ast.Name) and isinstance(name.ctx, ast.Store)
    }
    if isinstance(node, ast.ExceptHandler) and node.name:
        names.add(node.name)
    if isinstance(node, ast.Import | ast.ImportFrom):
        names |= {(alias.asname or alias.name).split(".")[0] for alias in node.names}
    return names


def _spells(node: ast.AST, names: set[str]) -> bool:
    """Whether a name or an attribute is spelled with one of ``names``."""
    return (isinstance(node, ast.Name) and node.id in names) or (
        isinstance(node, ast.Attribute) and node.attr in names
    )


def _global_value(namespace: Any, node: ast.AST) -> Any:
    """The value a name, or attributes of a name, has in a module's namespace; else missing."""
    chain: list[str] = []
    while isinstance(node, ast.Attribute):
        chain.append(node.attr)
        node = node.value
    if not isinstance(node, ast.Name):
        return _MISSING
    value = getattr(namespace, node.id, _MISSING)
    for attribute in reversed(chain):
        value = getattr(value, attribute, _MISSING)
    return value


@cache
def _file_text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


@cache
def _file_tree(path: Path) -> ast.Module:
    return ast.parse(_file_text(path), filename=str(path))


def argument(
    reading: Reading, call: ast.Call, function: Callable[..., Any], parameter: str
) -> ast.expr:
    """The expression a call gives a function's parameter, by keyword or by position."""
    name = getattr(function, "__qualname__", repr(function))
    if any(isinstance(given, ast.Starred) for given in call.args) or any(
        given.arg is None for given in call.keywords
    ):
        raise reading.refuse(call, f"a call of {name} that spreads its arguments")
    for given in call.keywords:
        if given.arg == parameter:
            return given.value
    parameters = inspect.signature(function).parameters
    positional = [
        found.name
        for found in parameters.values()
        if found.kind in (found.POSITIONAL_ONLY, found.POSITIONAL_OR_KEYWORD)
    ]
    if parameter in positional and positional.index(parameter) < len(call.args):
        return call.args[positional.index(parameter)]
    raise reading.refuse(call, f"a call of {name} that leaves {parameter!r} to its default")


class Reading:
    """One function of the package, read for what it writes into a set's meta and for the
    values it hands on.

    ``follows_callers`` is False where the caller is read at the call itself (a function
    whose returned dictionary a meta is built from): a parameter met there is noted in
    :attr:`open` and read at that call.
    """

    def __init__(
        self,
        package: Package,
        module: str,
        qualname: str,
        function: Function,
        *,
        follows_callers: bool = True,
    ) -> None:
        self.package = package
        self.module = module
        self.qualname = qualname
        self.function = function
        self.follows_callers = follows_callers
        self.namespace = importlib.import_module(module)
        self.path = package.path(module)
        self.nodes = list(own_nodes(function))
        given = function.args
        arguments = [*given.posonlyargs, *given.args, *given.kwonlyargs]
        self.arguments = {argument.arg: argument for argument in arguments}
        self.gathering = {extra.arg for extra in (given.vararg, given.kwarg) if extra is not None}
        self.parameters = set(self.arguments) | self.gathering
        self.locals = self.parameters.union(*(_bound_names(node) for node in self.nodes))
        #: The parameters whose dictionaries reach a set's meta: their callers give the keys.
        self.open: set[str] = set()
        self._following: set[str] = set()
        self._holders: list[str] = []

    def refuse(self, node: ast.AST, what: str) -> UnreadWrite:
        line = getattr(node, "lineno", "?")
        return UnreadWrite(f"{self.path.relative_to(ROOT)}:{line}: {what}")

    # Names and calls ----------------------------------------------------------------

    def module_value(self, node: ast.expr) -> Any:
        """The value of a name, or of attributes of a name, the module binds; else missing."""
        root = node
        while isinstance(root, ast.Attribute):
            root = root.value
        if isinstance(root, ast.Name) and root.id in self.locals:
            return _MISSING
        return _global_value(self.namespace, node)

    def callee(self, expr: ast.expr) -> Any:
        """What a call calls, without its decorators, if the module binds it; else None."""
        if not isinstance(expr, ast.Call):
            return None
        value = self.module_value(expr.func)
        return None if value is _MISSING else _unwrapped(value)

    def function_object(self) -> Any:
        """The module-level function this reading reads, as its module binds it."""
        found = _MISSING if "." in self.qualname else getattr(self.namespace, self.qualname, None)
        found = _unwrapped(found)
        if not inspect.isfunction(found):
            raise self.refuse(self.function, f"{self.qualname} is not a function its module binds")
        return found

    # What the function writes ------------------------------------------------------

    def written(self) -> set[str]:
        """Every key this function writes into a set's meta itself."""
        keys: set[str] = set()
        for node in self.nodes:
            if isinstance(node, ast.Call):
                keys |= self._carried(node) | self._merged_into_meta(node)
            elif isinstance(node, ast.Assign | ast.AnnAssign | ast.AugAssign):
                keys |= self._assigned(node)
        return keys

    def _carried(self, call: ast.Call) -> set[str]:
        """The keys of the meta a carrier is given."""
        spelled = called_name(call) or ""
        carrier = META_CARRIERS.get(spelled)
        if carrier is None:
            return set()
        if any(isinstance(given, ast.Starred) for given in call.args):
            raise self.refuse(call, f"a {spelled} given its arguments by a spread")
        keys: set[str] = set()
        for given in call.keywords:
            if given.arg == "meta":
                keys |= self.keys_of(given.value)
            elif given.arg is None and "meta" in self._spread_names(given.value):
                raise self.refuse(given.value, f"a {spelled} given its meta inside a spread")
        fields = list(inspect.signature(carrier).parameters)
        if "meta" in fields and fields.index("meta") < len(call.args):
            keys |= self.keys_of(call.args[fields.index("meta")])
        return keys

    def _spread_names(self, expr: ast.expr) -> set[str]:
        """The keywords a ``**`` spread gives a call, read where each origin of it spells
        them: a dictionary's keys, a comprehension's, or those a function returns."""
        names: set[str] = set()
        for reading, origin in self.origins(expr):
            names |= reading._spelled_names(origin)
        return names

    def _spelled_names(self, expr: ast.expr) -> set[str]:
        if isinstance(expr, ast.Dict) and None not in expr.keys:
            return {self.key(key) for key in expr.keys if key is not None}
        if isinstance(expr, ast.DictComp):
            return self._comprehension_keys(expr)
        callee = self.callee(expr)
        if inspect.isfunction(callee) and callee.__module__ in self.package.paths:
            keys, given = self.package.returned(callee)
            if not given:
                return set(keys)
        raise self.refuse(expr, f"keywords spread from {ast.unparse(expr)!r}, which it cannot name")

    def _merged_into_meta(self, call: ast.Call) -> set[str]:
        """The keys merged into an attribute ``.meta`` in place."""
        func = call.func
        if not (isinstance(func, ast.Attribute) and _is_meta(func.value)):
            return set()
        if func.attr not in _MUTATORS:
            return set()
        if func.attr == "update" and len(call.args) == 1 and not call.keywords:
            return self._held_while(func.value, call.args[0])
        raise self.refuse(call, f"{ast.unparse(func)}(...) changes a set's meta in place")

    def _assigned(self, node: ast.Assign | ast.AnnAssign | ast.AugAssign) -> set[str]:
        """The keys an assignment to an attribute ``.meta``, or to one of its items, writes."""
        keys: set[str] = set()
        for target in _targets(node):
            if _is_meta(target):
                if isinstance(node, ast.AugAssign) and not isinstance(node.op, ast.BitOr):
                    raise self.refuse(node, "an augmented assignment to a set's meta other than |=")
                if node.value is not None:
                    keys |= self._held_while(target, node.value)
            elif isinstance(target, ast.Subscript) and _is_meta(target.value):
                if isinstance(node, ast.AugAssign):
                    raise self.refuse(node, "an augmented assignment to an item of a set's meta")
                keys.add(self.key(target.slice))
            elif any(
                _is_meta(part) or (isinstance(part, ast.Subscript) and _is_meta(part.value))
                for part in ast.walk(target)
                if isinstance(getattr(part, "ctx", None), ast.Store)
            ):
                raise self.refuse(node, "a set's meta assigned by unpacking")
        return keys

    def _held_while(self, attribute: ast.expr, value: ast.expr) -> set[str]:
        """The keys of ``value``, assigned to ``attribute``: its object's meta, spread into
        it, is the meta that object already holds."""
        holder = attribute.value if isinstance(attribute, ast.Attribute) else None
        name = holder.id if isinstance(holder, ast.Name) else None
        if name is not None:
            self._holders.append(name)
        try:
            return self.keys_of(value)
        finally:
            if name is not None:
                self._holders.pop()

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
        if isinstance(expr, ast.BinOp) and isinstance(expr.op, ast.BitOr):
            return self.keys_of(expr.left) | self.keys_of(expr.right)
        if isinstance(expr, ast.Name):
            return self._name_keys(expr)
        if isinstance(expr, ast.Call):
            return self._returned_keys(expr)
        if _is_meta(expr):
            return self._held(expr)
        raise self.refuse(expr, f"a meta built from {ast.unparse(expr)!r}")

    def key(self, node: ast.expr) -> str:
        """A key spelled by a string constant or by a module's string constant."""
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return node.value
        value = self.module_value(node)
        if isinstance(value, str):
            return value
        raise self.refuse(node, f"a meta key spelled {ast.unparse(node)!r}, which names no string")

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
        """The keys a name holds: every statement that binds or changes it, and, for a
        parameter, what its function's callers give it."""
        name = expr.id
        if name in self._following:
            # The name in its own binding (``meta = {**meta, ...}``): the outer reading of the
            # name gathers every binding, so this one adds none.
            return set()
        if name not in self.locals:
            raise self.refuse(
                expr, f"a meta built from {name!r}, which this function does not bind"
            )
        self._following.add(name)
        try:
            keys: set[str] = set()
            for node in self.nodes:
                keys |= self._binding_keys(node, name)
            if name in self.parameters:
                keys |= self._parameter_keys(expr)
            return keys
        finally:
            self._following.discard(name)

    def _binding_keys(self, node: ast.AST, name: str) -> set[str]:
        """What one statement of the function puts under ``name``, or a refusal."""
        if isinstance(node, ast.Global | ast.Nonlocal) and name in node.names:
            raise self.refuse(node, f"{name!r} declared {type(node).__name__.lower()}")
        if isinstance(node, ast.Call):
            func = node.func
            changes = (
                isinstance(func, ast.Attribute)
                and isinstance(func.value, ast.Name)
                and func.value.id == name
                and func.attr in _MUTATORS
            )
            if not changes:
                return set()
            assert isinstance(func, ast.Attribute)
            if func.attr == "update" and len(node.args) == 1 and not node.keywords:
                return self.keys_of(node.args[0])
            raise self.refuse(node, f"{name}.{func.attr}(...) changes a meta in place")
        keys: set[str] = set()
        for target in _targets(node):
            item = (
                isinstance(target, ast.Subscript)
                and isinstance(target.value, ast.Name)
                and target.value.id == name
            )
            if item:
                if isinstance(node, ast.AugAssign):
                    raise self.refuse(node, f"an augmented assignment to an item of {name!r}")
                assert isinstance(target, ast.Subscript)
                keys.add(self.key(target.slice))
        if name not in _bound_names(node):
            return keys
        if isinstance(node, ast.Assign):
            if any(_stores(t, name) and not isinstance(t, ast.Name) for t in node.targets):
                raise self.refuse(node, f"{name!r} bound by unpacking")
            return keys | self.keys_of(node.value)
        if isinstance(node, ast.AnnAssign):
            return keys | (self.keys_of(node.value) if node.value is not None else set())
        if isinstance(node, ast.AugAssign) and isinstance(node.op, ast.BitOr):
            return keys | self.keys_of(node.value)
        raise self.refuse(node, f"{name!r} bound by {ast.unparse(node).splitlines()[0]!r}")

    def _parameter_keys(self, expr: ast.Name) -> set[str]:
        """A parameter's keys, which its function's callers give: noted to be read there."""
        if expr.id in self.gathering:
            raise self.refuse(expr, f"a meta gathered by *{expr.id} or **{expr.id}")
        if self.follows_callers and "." in self.qualname:
            raise self.refuse(
                expr,
                f"a meta given to the parameter {expr.id!r} of {self.qualname}, a method or a "
                "nested function, whose callers this reading does not follow",
            )
        self.open.add(expr.id)
        return set()

    def _held(self, expr: ast.Attribute) -> set[str]:
        """The meta a set or a carrier already holds: read where it was written."""
        holder = expr.value
        if isinstance(holder, ast.Name) and (
            holder.id in self._holders
            or self._annotated_as_a_carrier(holder.id)
            or self._bound_to_a_set(holder.id)
        ):
            return set()
        raise self.refuse(
            expr, f"a meta spread from {ast.unparse(expr)}, which is no set's or carrier's own"
        )

    def _bindings(self, name: str) -> list[ast.AST]:
        return [node for node in self.nodes if name in _bound_names(node)]

    def _annotated_as_a_carrier(self, name: str) -> bool:
        """A parameter annotated as a carrier, which the function does not bind again."""
        given = self.arguments.get(name)
        if given is None or given.annotation is None or self._bindings(name):
            return False
        annotation = given.annotation
        if isinstance(annotation, ast.Constant) and isinstance(annotation.value, str):
            return annotation.value.rsplit(".", 1)[-1] in META_CARRIERS
        spelled = annotation.attr if isinstance(annotation, ast.Attribute) else None
        spelled = annotation.id if isinstance(annotation, ast.Name) else spelled
        resolved = _global_value(self.namespace, annotation)
        return spelled in META_CARRIERS or resolved in META_CARRIERS.values()

    def _bound_to_a_set(self, name: str) -> bool:
        """A local bound only by a call of a carrier or of a set writer."""
        bindings = self._bindings(name)
        return (
            name not in self.parameters
            and bool(bindings)
            and all(
                isinstance(node, ast.Assign)
                and all(isinstance(target, ast.Name) for target in node.targets)
                and isinstance(node.value, ast.Call)
                and called_name(node.value) in SET_WRITERS | set(META_CARRIERS)
                for node in bindings
            )
        )

    def _returned_keys(self, call: ast.Call) -> set[str]:
        """The keys a called function's returned dictionary holds, its parameters read here."""
        callee = self.callee(call)
        if not inspect.isfunction(callee) or callee.__module__ not in self.package.paths:
            raise self.refuse(
                call, f"a meta built by {ast.unparse(call.func)}(...), no function of the package"
            )
        keys, given = self.package.returned(callee)
        found = set(keys)
        for parameter in sorted(given):
            found |= self.keys_of(argument(self, call, callee, parameter))
        return found

    # Values handed on ---------------------------------------------------------------

    def origins(self, expr: ast.expr) -> list[tuple[Reading, ast.expr]]:
        """The expressions a value comes from, each with the reading it is read in.

        A name is followed to the statements of its function that bind it, a parameter to
        the arguments every call of its function gives it; any other expression is its own
        origin. A name bound or changed in place any other way is refused.
        """
        if not (isinstance(expr, ast.Name) and expr.id in self.locals):
            return [(self, expr)]
        name = expr.id
        if name in self._following:
            return []
        self._following.add(name)
        try:
            found: list[tuple[Reading, ast.expr]] = []
            for node in self.nodes:
                found.extend(self._bound_values(node, name))
            if name in self.parameters:
                found.extend(self._given_by_callers(expr))
        finally:
            self._following.discard(name)
        if not found:
            raise self.refuse(expr, f"{name!r}, which nothing this reading follows binds")
        return found

    def _bound_values(self, node: ast.AST, name: str) -> list[tuple[Reading, ast.expr]]:
        if isinstance(node, ast.Global | ast.Nonlocal) and name in node.names:
            raise self.refuse(node, f"{name!r} declared {type(node).__name__.lower()}")
        func = node.func if isinstance(node, ast.Call) else None
        if (
            isinstance(func, ast.Attribute)
            and isinstance(func.value, ast.Name)
            and func.value.id == name
            and func.attr in _MUTATORS
        ):
            raise self.refuse(node, f"{name}.{func.attr}(...) changes {name!r} in place")
        for target in _targets(node):
            if (
                isinstance(target, ast.Subscript)
                and isinstance(target.value, ast.Name)
                and target.value.id == name
            ):
                raise self.refuse(node, f"an item of {name!r} assigned")
        if name not in _bound_names(node):
            return []
        if isinstance(node, ast.Assign) and all(
            isinstance(target, ast.Name) for target in node.targets if _stores(target, name)
        ):
            return self.origins(node.value)
        if isinstance(node, ast.AnnAssign) and node.value is not None:
            return self.origins(node.value)
        raise self.refuse(node, f"{name!r} bound by {ast.unparse(node).splitlines()[0]!r}")

    def _given_by_callers(self, expr: ast.Name) -> list[tuple[Reading, ast.expr]]:
        if expr.id in self.gathering or "." in self.qualname:
            raise self.refuse(
                expr,
                f"the parameter {expr.id!r} of {self.qualname}, whose callers this reading does "
                "not follow (a method's, a nested function's, or one that gathers arguments)",
            )
        target = self.function_object()
        calls = self.package.calls_of(target)
        if not calls:
            raise self.refuse(expr, f"the parameter {expr.id!r} of {self.qualname}, no call gives")
        found: list[tuple[Reading, ast.expr]] = []
        for caller, call in calls:
            found.extend(caller.origins(argument(caller, call, target, expr.id)))
        return found

    def strings_of(self, expr: ast.expr) -> frozenset[str]:
        """The strings a value holds, read where each of its origins spells them: a string
        constant, a module's string or collection of strings, or a tuple, list or set of
        them."""
        found: set[str] = set()
        for reading, origin in self.origins(expr):
            found |= reading._spelled_strings(origin)
        return frozenset(found)

    def _spelled_strings(self, expr: ast.expr) -> set[str]:
        if isinstance(expr, ast.Constant) and isinstance(expr.value, str):
            return {expr.value}
        if isinstance(expr, ast.Tuple | ast.List | ast.Set):
            return set().union(*(self.strings_of(element) for element in expr.elts))
        value = self.module_value(expr)
        if isinstance(value, str):
            return {value}
        if isinstance(value, tuple | list | set | frozenset) and all(
            isinstance(item, str) for item in value
        ):
            return set(value)
        raise self.refuse(expr, f"{ast.unparse(expr)!r}, which spells no string")


@dataclass(frozen=True)
class _MetaWrites:
    """What the package writes into sets' meta: the keys each module writes, the refusal
    met in a module, and the functions whose parameters reach a set's meta."""

    keys: Mapping[str, frozenset[str]]
    unread: Mapping[str, UnreadWrite]
    reaching: Mapping[tuple[str, str], frozenset[str]]


class Package:
    """The package's source as the join tests read it, some modules' text replaced if asked.

    A module whose text is replaced keeps its imported namespace: the names it resolves are
    the ones the module binds, and only its statements are read from the text given.
    """

    def __init__(self, edited: Mapping[str, str] | None = None) -> None:
        self.edited = dict(edited or {})
        self._trees: dict[str, ast.Module] = {}
        self._calling: dict[frozenset[str], dict[str, frozenset[str]]] = {}
        self._calls: dict[Any, tuple[tuple[Reading, ast.Call], ...]] = {}
        self._returned: dict[Any, tuple[frozenset[str], frozenset[str]]] = {}
        self._returning: set[Any] = set()

    # The source ---------------------------------------------------------------------

    @cached_property
    def paths(self) -> dict[str, Path]:
        """Every module of the package, by its dotted name."""
        return {module_of(path): path for path in sorted(PACKAGE_DIRECTORY.rglob("*.py"))}

    def path(self, module: str) -> Path:
        found = self.paths.get(module)
        if found is None:
            raise UnreadWrite(f"{module} is not a module of the package")
        return found

    def text(self, module: str) -> str:
        return self.edited.get(module) or _file_text(self.path(module))

    def tree(self, module: str) -> ast.Module:
        if module not in self.edited:
            return _file_tree(self.path(module))
        if module not in self._trees:
            self._trees[module] = ast.parse(self.text(module), filename=str(self.path(module)))
        return self._trees[module]

    def functions(self, module: str) -> dict[str, Function]:
        """Every function of a module, by its qualified name."""
        return dict(functions(self.tree(module)))

    def reading(self, module: str, qualname: str, *, follows_callers: bool = True) -> Reading:
        found = self.functions(module).get(qualname)
        if found is None:
            raise UnreadWrite(f"{module}.{qualname} is not a function of its module's source")
        return Reading(self, module, qualname, found, follows_callers=follows_callers)

    def readings(self, module: str) -> Iterator[Reading]:
        """A reading of every function of a module."""
        for qualname, function in self.functions(module).items():
            yield Reading(self, module, qualname, function)

    def calling(self, names: Iterable[str]) -> dict[str, frozenset[str]]:
        """Every module that calls one of ``names``, with the names it calls."""
        wanted = frozenset(names)
        if wanted not in self._calling:
            found: dict[str, frozenset[str]] = {}
            for module in self.paths:
                if not any(f"{name}(" in self.text(module) for name in wanted):
                    continue
                calls = {
                    name
                    for node in ast.walk(self.tree(module))
                    if isinstance(node, ast.Call) and (name := called_name(node)) in wanted
                }
                if calls:
                    found[module] = frozenset(calls)
            self._calling[wanted] = found
        return self._calling[wanted]

    # Calls of a function -------------------------------------------------------------

    def calls_of(self, function: Callable[..., Any]) -> tuple[tuple[Reading, ast.Call], ...]:
        """Every call of a module-level function of the package, in its functions' bodies.

        Every other reference to it is refused, so no call goes unread: one handed on as a
        value; one in a lambda, a default, a decorator, a class body or at module level; one
        this reading cannot resolve (an attribute of a name the function binds).
        """
        target = _unwrapped(function)
        if target in self._calls:
            return self._calls[target]
        name = getattr(target, "__name__", "")
        if (
            not inspect.isfunction(target)
            or target.__qualname__ != name
            or target.__module__ not in self.paths
        ):
            raise UnreadWrite(f"{target!r} is not a module-level function of the package")
        found: list[tuple[Reading, ast.Call]] = []
        spelled = {name}
        read: set[str] = set()
        while todo := [
            module
            for module in self.paths
            if module not in read and any(alias in self.text(module) for alias in spelled)
        ]:
            for module in todo:
                read.add(module)
                namespace = importlib.import_module(module)
                aliases = {n for n, v in vars(namespace).items() if _unwrapped(v) is target}
                spelled |= aliases
                found.extend(self._calls_in(module, target, aliases | {name}))
        self._calls[target] = tuple(found)
        return self._calls[target]

    def _calls_in(
        self, module: str, target: Any, names: set[str]
    ) -> list[tuple[Reading, ast.Call]]:
        found: list[tuple[Reading, ast.Call]] = []
        inside: set[int] = set()
        for reading in self.readings(module):
            called = {id(node.func): node for node in reading.nodes if isinstance(node, ast.Call)}
            for node in reading.nodes:
                inside.add(id(node))
                if not isinstance(node, ast.Name | ast.Attribute) or not _spells(node, names):
                    continue
                if isinstance(node, ast.Name) and (
                    not isinstance(node.ctx, ast.Load) or node.id in reading.locals
                ):
                    continue
                resolved = _unwrapped(reading.module_value(node))
                if resolved is _MISSING:
                    raise reading.refuse(
                        node,
                        f"{ast.unparse(node)}, which this reading cannot resolve; a call of "
                        f"{target.__qualname__} through it would go unread",
                    )
                if resolved is not target:
                    continue
                call = called.get(id(node))
                if call is None:
                    raise reading.refuse(
                        node, f"{target.__qualname__} handed on as a value: its calls go unread"
                    )
                found.append((reading, call))
        namespace = importlib.import_module(module)
        for node in ast.walk(self.tree(module)):
            if id(node) in inside or not _spells(node, names):
                continue
            if isinstance(node, ast.Name) and not isinstance(node.ctx, ast.Load):
                continue
            if _unwrapped(_global_value(namespace, node)) in (target, _MISSING):
                raise UnreadWrite(
                    f"{self.path(module).relative_to(ROOT)}:{getattr(node, 'lineno', '?')}: "
                    f"{target.__qualname__} named outside a function's own body (a lambda, a "
                    "default, a decorator, a class body or module level): its calls go unread"
                )
        return found

    # A set's meta -------------------------------------------------------------------

    def returned(self, function: Any) -> tuple[frozenset[str], frozenset[str]]:
        """The keys of every dictionary a function returns, and the parameters they come
        from, which the call that builds a meta from it gives."""
        if function in self._returned:
            return self._returned[function]
        where = f"{function.__module__}.{function.__qualname__}"
        if function in self._returning:
            raise UnreadWrite(f"{where} returns a meta built from its own return")
        self._returning.add(function)
        try:
            reading = self.reading(
                function.__module__, function.__qualname__, follows_callers=False
            )
            returns = [node for node in reading.nodes if isinstance(node, ast.Return)]
            if not returns or any(node.value is None for node in returns):
                raise reading.refuse(reading.function, f"{where} returns no dictionary")
            keys = set().union(*(reading.keys_of(node.value) for node in returns if node.value))
            self._returned[function] = (frozenset(keys), frozenset(reading.open))
        finally:
            self._returning.discard(function)
        return self._returned[function]

    @cached_property
    def _meta(self) -> _MetaWrites:
        """Every module's meta writes, each parameter that reaches a set's meta followed to
        every call that gives it."""
        keys: dict[str, set[str]] = {}
        unread: dict[str, UnreadWrite] = {}
        reaching: dict[tuple[str, str], set[str]] = {}
        modules = sorted(self.calling(SET_WRITERS | set(META_CARRIERS)), reverse=True)
        read: set[str] = set()
        pending: list[Reading] = []
        followed: set[tuple[str, str, str]] = set()
        while modules or pending:
            if modules:
                module = modules.pop()
                if module in read:
                    continue
                read.add(module)
                keys.setdefault(module, set())
                for reading in self.readings(module):
                    try:
                        keys[module] |= reading.written()
                    except UnreadWrite as refused:
                        unread.setdefault(module, refused)
                    else:
                        pending.append(reading)
                continue
            reading = pending.pop()
            for parameter in sorted(reading.open):
                where = (reading.module, reading.qualname)
                if (*where, parameter) in followed:
                    continue
                followed.add((*where, parameter))
                reaching.setdefault(where, set()).add(parameter)
                try:
                    target = reading.function_object()
                    calls = self.calls_of(target)
                    if not calls:
                        raise reading.refuse(
                            reading.function,
                            f"{reading.qualname} gives its parameter {parameter!r} to a set's "
                            "meta, and no call in the package gives it",
                        )
                except UnreadWrite as refused:
                    unread.setdefault(reading.module, refused)
                    continue
                for caller, call in calls:
                    given = self.reading(caller.module, caller.qualname)
                    try:
                        written = given.keys_of(argument(given, call, target, parameter))
                    except UnreadWrite as refused:
                        unread.setdefault(caller.module, refused)
                        continue
                    keys.setdefault(caller.module, set()).update(written)
                    modules.append(caller.module)
                    pending.append(given)
        return _MetaWrites(
            keys={module: frozenset(found) for module, found in keys.items()},
            unread=unread,
            reaching={where: frozenset(found) for where, found in reaching.items()},
        )

    def modules_writing_meta(self) -> tuple[str, ...]:
        """Every module that writes into a set's meta, or calls a set writer."""
        return tuple(sorted(self._meta.keys))

    def meta_keys_written(self, module: str) -> frozenset[str]:
        """Every key ``module`` writes into a prediction set's meta, in any of its functions."""
        meta = self._meta
        if module in meta.unread:
            raise meta.unread[module]
        if module not in meta.keys:
            raise UnreadWrite(f"{module} writes into no set's meta this reading finds")
        return meta.keys[module]

    def layers_of(self, module: str) -> frozenset[str]:
        """The other modules a set ``module`` writes passes through on its way to its row:
        those of the set writers it calls and of the functions it gives a meta to."""
        reaching = self._meta.reaching
        found: set[str] = set()
        for reading in self.readings(module):
            for node in reading.nodes:
                callee = reading.callee(node) if isinstance(node, ast.Call) else None
                if not inspect.isfunction(callee) or callee.__module__ == module:
                    continue
                through = (callee.__module__, callee.__qualname__) in reaching
                if through or (callee.__name__ in SET_WRITERS and callee.__module__ in self.paths):
                    found.add(callee.__module__)
        return frozenset(found)

    def keys_of_sets_written_by(self, module: str) -> frozenset[str]:
        """Every meta key a set ``module`` writes carries: its own, and its layers'."""
        keys: set[str] = set()
        todo, seen = [module], set()
        while todo:
            found = todo.pop()
            if found in seen:
                continue
            seen.add(found)
            keys |= self.meta_keys_written(found)
            todo.extend(self.layers_of(found))
        return frozenset(keys)


@cache
def default_package() -> Package:
    """The package as it is."""
    return Package()


def modules_calling(names: Iterable[str]) -> dict[str, frozenset[str]]:
    """Every module under ``protea/`` that calls one of ``names``, with the names it calls."""
    return default_package().calling(names)


def modules_writing_sets() -> dict[str, frozenset[str]]:
    """Every module under ``protea/`` that writes a prediction set's row, with its writers."""
    return modules_calling(SET_WRITERS)


def calls_of(function: Callable[..., Any]) -> tuple[tuple[Reading, ast.Call], ...]:
    """Every call of a module-level function of the package (:meth:`Package.calls_of`)."""
    return default_package().calls_of(function)


def modules_writing_meta() -> tuple[str, ...]:
    """Every module that writes into a set's meta (:meth:`Package.modules_writing_meta`)."""
    return default_package().modules_writing_meta()


def layers_of(module: str) -> frozenset[str]:
    """The modules a set ``module`` writes passes through (:meth:`Package.layers_of`)."""
    return default_package().layers_of(module)


def keys_of_sets_written_by(module: str) -> frozenset[str]:
    """Every meta key a set ``module`` writes carries (:meth:`Package.keys_of_sets_written_by`)."""
    return default_package().keys_of_sets_written_by(module)


def _calls_in_functions(module: str) -> Iterator[tuple[str, Reading, ast.Call]]:
    """Every call in the functions of ``module``, with the function's name and its reading."""
    for reading in default_package().readings(module):
        for node in reading.nodes:
            if isinstance(node, ast.Call):
                yield reading.qualname, reading, node


def _refuse_calls_outside_functions(module: str, name: str) -> None:
    """Refuse a module whose calls spelled ``name`` are not all in its functions' own bodies."""
    spelled = sum(
        isinstance(node, ast.Call) and called_name(node) == name
        for node in ast.walk(default_package().tree(module))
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
        for node in ast.walk(default_package().tree(module))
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


def _role(reading: Reading, call: ast.Call) -> str | None:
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
    "PACKAGE_DIRECTORY",
    "ROOT",
    "SET_WRITERS",
    "Package",
    "PinSite",
    "Reading",
    "UnreadWrite",
    "argument",
    "called_name",
    "calls_of",
    "default_package",
    "functions",
    "keys_of_sets_written_by",
    "keyword_values",
    "layers_of",
    "module_of",
    "modules_calling",
    "modules_writing_meta",
    "modules_writing_sets",
    "own_nodes",
    "pin_sites",
]
