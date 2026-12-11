"""The files a set of entry points imports inside ``protea/``, read from the source.

The cluster's file stages (``deploy/cluster/builder_files.txt``) and the method runtime
image (``apps/method_runtime/Dockerfile``) both ship exactly the import closure of their
entry points, and need nothing a database-free node lacks. Both tests read it here: the
modules are parsed, never imported, so the closure needs neither the platform's
dependencies nor a database.
"""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def path_of(module: str) -> Path | None:
    """The source file of a module under the repository, or None outside it."""
    for candidate in (
        ROOT / (module.replace(".", "/") + ".py"),
        ROOT / module.replace(".", "/") / "__init__.py",
    ):
        if candidate.is_file():
            return candidate
    return None


def _ours(module: str) -> bool:
    """Whether ``module`` is PROTEA's own: ``protea`` or under it, not ``protea_contracts``
    or another package whose name only begins the same, which a node must have installed."""
    return module == "protea" or module.startswith("protea.")


def closure(entry_points: tuple[str, ...]) -> tuple[set[str], set[str]]:
    """The files under ``protea/`` the entry points import, and every outside module."""
    todo, seen, outside = list(entry_points), set(), set()
    while todo:
        module = todo.pop()
        path = path_of(module)
        if path is None or module in seen:
            continue
        seen.add(module)
        parts = module.split(".")
        todo.extend(".".join(parts[:i]) for i in range(1, len(parts)))
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
                if _ours(node.module):
                    todo.append(node.module)
                    todo.extend(f"{node.module}.{alias.name}" for alias in node.names)
                else:
                    outside.add(node.module.split(".")[0])
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    if _ours(alias.name):
                        todo.append(alias.name)
                    else:
                        outside.add(alias.name.split(".")[0])
    files = {str(p.relative_to(ROOT)) for m in seen if (p := path_of(m)) is not None}
    return files, outside
