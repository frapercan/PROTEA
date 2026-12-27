# protea/core/contracts/registry.py
from __future__ import annotations

from collections.abc import Callable

from protea.core.contracts.operation import Operation
from protea.core.operation_spec import OperationSpec

#: One row of the catalog: how to build an operation, and the spec it declares. The catalog
#: lists its domains in rows of this shape (:mod:`protea.core.operation_catalog`), a domain of
#: its own module when it has one, and a registry is built from them.
OperationRow = tuple[Callable[[], Operation], OperationSpec]


class OperationRegistry:
    """Operations by name, each with the spec it declared (ADR-D60, decision 6).

    Routing, the consumer a worker runs, the checks of ``POST /jobs`` and the stages
    the cluster may run as file stages all read the specs, so an operation without one
    cannot enter.
    """

    def __init__(self) -> None:
        self._ops: dict[str, Operation] = {}
        self._specs: dict[str, OperationSpec] = {}
        self._aliases: dict[str, str] = {}

    def register(self, op: Operation, spec: OperationSpec) -> None:
        """Register ``op`` under its name with the spec it declares.

        Refused: a name already registered or kept as an old name, a missing spec, and a
        spec whose queue already carries the other kind of message, since one queue has
        one consumer.
        """
        if op.name in self._ops or op.name in self._aliases:
            raise ValueError(f"Operation already registered: {op.name}")
        if not isinstance(spec, OperationSpec):
            raise TypeError(
                f"Operation {op.name} declares no OperationSpec: every operation states "
                "its domain, kind, queue, purity, resource, family, publishes_to and "
                "status (ADR-D60, decision 6)"
            )
        clash = self._other_consumer_on(spec)
        if clash is not None:
            raise ValueError(
                f"Operation {op.name} is a {spec.kind} on {spec.queue}, where {clash} is a "
                f"{self._specs[clash].kind}: a queue carries Job ids or operation "
                "messages, never both"
            )
        self._ops[op.name] = op
        self._specs[op.name] = spec

    def _other_consumer_on(self, spec: OperationSpec) -> str | None:
        """A registered operation on ``spec``'s queue that needs the other consumer."""
        for name, other in self._specs.items():
            if other.queue == spec.queue and other.carries_jobs != spec.carries_jobs:
                return name
        return None

    def alias(self, old: str, name: str) -> None:
        """Let ``old``, a renamed operation's former name, resolve to ``name``.

        A job row keeps the operation name it was stored with, so a renamed operation
        keeps its old name here: ``get`` and ``spec`` resolve it, for the worker that
        runs a stored job and the pages that describe one. ``specs`` lists each
        operation once, under its own name, so routing and ``POST /jobs`` read the new
        name only. Refused: an old name that is a registered operation, and a name
        that is not registered.
        """
        if old in self._ops:
            raise ValueError(f"{old} is a registered operation, not an old name of one")
        if name not in self._ops:
            raise ValueError(f"{old} cannot resolve to {name}, which is not registered")
        self._aliases[old] = name

    def aliases(self) -> dict[str, str]:
        """Every old name and the operation it resolves to (a copy)."""
        return dict(self._aliases)

    def _resolved(self, name: str) -> str:
        return self._aliases.get(name, name)

    def get(self, name: str) -> Operation:
        try:
            return self._ops[self._resolved(name)]
        except KeyError as e:
            raise KeyError(f"Unknown operation: {name}") from e

    def spec(self, name: str) -> OperationSpec:
        """The spec ``name`` declared when it was registered (an old name resolves)."""
        try:
            return self._specs[self._resolved(name)]
        except KeyError as e:
            raise KeyError(f"Unknown operation: {name}") from e

    def specs(self) -> dict[str, OperationSpec]:
        """Every registered operation's spec, by its own name (a copy)."""
        return dict(self._specs)
