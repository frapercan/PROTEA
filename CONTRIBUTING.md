# Contributing to PROTEA

Thank you for your interest in contributing! PROTEA welcomes contributions from research institutions and individual developers.

## Branch Strategy

```
main        ← stable releases only (protected, requires PR + review + CI)
develop     ← integration branch (protected, requires PR + CI)
feature/*   ← new features
fix/*       ← bug fixes
docs/*      ← documentation improvements
```

All contributions go through `develop` first. `develop` is merged into `main` for releases.

## Workflow

1. **Fork** the repository
2. **Create a branch** from `develop`:
   ```bash
   git checkout develop
   git checkout -b feature/my-feature
   ```
3. **Make your changes**: follow the code style (ruff + mypy enforced in CI)
4. **Run checks locally** before pushing:
   ```bash
   poetry run task lint       # ruff (incl. flake8-bugbear B-rules)
   poetry run mypy protea     # type checking
   poetry run pytest          # unit tests
   ```
5. **Open a Pull Request** targeting `develop`
6. CI must pass and at least one review approval is required

## Development Setup

```bash
# Install runtime + the dev groups you actually need.
# Groups are opt-in (`optional = true`); `poetry install` alone gets only
# main runtime dependencies.
poetry install --with lint,test,docs

# (GPU embedding worker only) flip torch from CPU to CUDA build:
bash scripts/install_gpu_torch.sh

# Start the full stack (requires PostgreSQL and RabbitMQ)
bash scripts/manage.sh start

# Run tests
poetry run pytest

# Run integration tests (requires Docker)
poetry run pytest --with-postgres
```

## Code Style

- **Python**: ruff (formatter + linter, incl. ported flake8-bugbear B-rules) + mypy
- **Line length**: 100 characters (ruff ignores E501; flake8 with 130-char limit was retired)
- **Type hints**: required for all public functions
- **Docstrings**: NumPy style preferred

## Adding a New Operation

1. Create `protea/core/operations/my_operation.py` implementing `name`, a short `description` and `execute(session, payload, *, emit)`; its module docstring is its documentation (what it does, what it reads and writes, what it refuses, its payload fields)
2. Add one row to `CATALOG` in `protea/core/operation_catalog.py`: the class and the `OperationSpec` it declares (ADR-D60, decision 6), with `implements`, the concepts of the semantic model it implements; the registry refuses an operation without a spec, and the tests and the docs build refuse one without a concept
3. Add tests in `tests/`
4. Its page is generated from that code at every docs build (`docs/source/reference/components/`); a new table declares `implements_concepts` on its model class and documents itself in the class docstring

## Names

Every new canonical name (an operation, a table, a column, a payload or record key, a weights kind, a meta key, a feature family, a record vocabulary) is accepted by the author before the code that carries it merges (ADR-D67, decision 16), in four steps:

1. **Accept the name**: the pull request that introduces it proposes it, as a new card of the [semantic model](https://github.com/frapercan/protein-function-prediction-semantic-model) or as a current name of an existing card, and the author accepts it.
2. **Release the model**: a pull request on the model records it; the author merges it and tags the release.
3. **Bump the pin**: `python scripts/sync_semantic_model.py --tag <tag> --commit <its commit>` vendors that release into `protea/core/semantic_model/`.
4. **Merge**: the names gate (`.github/workflows/names-gate.yml`) shows no new name the pinned model does not record.

The details are in `docs/source/architecture/naming.rst`.

## Questions

Open an issue on GitHub or reach out via the repository discussions.
