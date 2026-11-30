# protea/core/operations/ping.py
"""The smoke test: a job that proves a job consumer answers.

Smoke-test operation. Accepts no required payload fields, emits a single
``ping.pong`` event, and returns immediately. Used to verify end-to-end
connectivity of the job queue without touching the protein data tables.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, Operation, OperationResult


class PingOperation(Operation):
    name = "ping"
    description = "Smoke-test operation that emits two events and returns immediately."

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        emit("ping.start", "Ping received", {"payload_keys": list(payload.keys())}, "info")
        emit("ping.done", "Ping finished", {}, "info")
        return OperationResult(result={"ok": True})

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        return ""
