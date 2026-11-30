#!/usr/bin/env python3
"""Check that every operation and every table declares the concept it implements (WP-S2).

Reads the vendored semantic model (``protea/core/semantic_model``), the operation
catalog and the ORM models, and prints, from
:func:`protea.core.semantic_model.declarations.declaration_problems`, every piece
without a declaration that the allowance does not list, every identifier the model
does not hold, every family a rung refuses and every allowance entry that is stale.
Then the coverage: how many operations and tables in scope declare a concept, and
what the allowance still holds, by proposal.

Exits 1 when it finds a problem, 0 otherwise. The same check runs in
``tests/test_every_piece_declares_its_concept.py`` and in the documentation's build.

Usage::

    python scripts/check_concept_declarations.py
"""

from __future__ import annotations

import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from protea.core import semantic_model  # noqa: E402
from protea.core.semantic_model import declarations  # noqa: E402


def main() -> int:
    model = semantic_model.load()
    pin = semantic_model.read_pin()
    operations = declarations.operation_pieces()
    tables = declarations.table_pieces()
    problems = semantic_model.copy_problems() + declarations.declaration_problems(
        model, operations, tables
    )
    for problem in problems:
        print(f"concept declarations: {problem}", file=sys.stderr)
    covered = declarations.coverage(operations, tables)
    print(f"semantic model {pin.tag} ({pin.commit[:8]}), {len(model.concepts)} concepts")
    for kind, (declared, total) in covered.items():
        print(f"  {kind}s declaring a concept: {declared} of {total}")
    outside = sorted(declarations.OPERATIONS_OUTSIDE_THE_MODEL)
    print(f"  operations outside the model: {', '.join(outside) or 'none'}")
    waiting: dict[str, list[str]] = defaultdict(list)
    for key, proposal in declarations.AWAITING_A_CONCEPT.items():
        waiting[proposal].append(key)
    print(f"  awaiting the author: {len(declarations.AWAITING_A_CONCEPT)} pieces")
    for proposal, keys in sorted(waiting.items()):
        print(f"    {proposal}: {', '.join(sorted(keys))}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
