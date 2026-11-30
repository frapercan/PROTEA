"""``python -m protea.core.method_runtime``: the runtime image's entry point (ADR-D70)."""

from protea.core.method_runtime.verbs import main

if __name__ == "__main__":
    raise SystemExit(main())
