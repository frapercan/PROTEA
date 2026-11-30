# Contributing to PROTEA

PROTEA (PROtein functional Embedding-based Annotation) is the open science platform of a
doctoral thesis on protein function prediction. Research institutions and individual
developers are welcome to contribute: bug reports, questions and pull requests alike.

## Before you start

- Ask questions and report bugs in [issues](https://github.com/frapercan/PROTEA/issues);
  the repository has no discussion forum.
- Report security problems privately, as [SECURITY.md](SECURITY.md) explains.
- Everyone taking part follows the [code of conduct](CODE_OF_CONDUCT.md).
- For a change larger than a fix, open an issue first, so that the design is agreed before
  the code is written.

## Branches

`develop` is the integration branch and `main` holds releases; both are protected. Branch
from `develop` and name the branch by what it does:

- `feat/...` for new behaviour;
- `fix/...` for a bug fix;
- `docs/...` for documentation;
- `chore/...`, `ci/...`, `perf/...`, `refactor/...` or `test/...` for the rest.

Pull requests target `develop`; `develop` is merged into `main` for a release.

## Pull requests

- Open every pull request as a **draft**, and mark it ready for review only when it is
  complete and its checks pass. A pull request into `develop` that is not a draft is
  merged automatically as soon as its required checks pass, so the draft state is what
  keeps a change open for review.
- One purpose per pull request. Its description says why the change is made and how it
  was checked.
- Commit messages and descriptions are written in English and carry no attribution lines
  added by coding assistants (co-author trailers, session links, "generated with"
  footers); the `coauthor-guard` check fails a pull request that carries one.
- The checks `develop` requires are lint, the unit tests, the integration tests, the
  agreement between `docs/openapi.json` and the code, the deployment slice, the
  documentation token lint, the attribution and stash scans, and the critical user flows
  of the web interface.

## Development setup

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

## Local checks

Run what the lint, test and docs workflows run before you push:

```bash
poetry check --lock
poetry run ruff check protea scripts
poetry run mypy protea
poetry run python scripts/check_smells.py
python scripts/check_no_em_dashes.py
poetry run python scripts/check_doc_refs.py
poetry run python scripts/check_feature_docs.py
python scripts/check_autodoc_coverage.py
poetry run pytest
poetry run make html -C docs
```

`.github/workflows/lint.yml` lists the remaining guards (row alignment, band registry,
cutoff, OpenAPI cross-references, declared sets).

## Code style

- **Python**: ruff (formatter and linter, including the ported flake8-bugbear rules) and
  mypy.
- **Line length**: 100 characters.
- **Type hints**: required for all public functions.
- **Docstrings**: NumPy style preferred.
- **Prose**: English, with plain punctuation: no em-dashes, no typographic quotes.
  Descriptive names rather than acronyms; one concept keeps one name in code, database,
  interface and documentation, as the
  [semantic model](https://github.com/frapercan/protein-function-prediction-semantic-model)
  records it.

## Adding a new operation

1. Create `protea/core/operations/my_operation.py` implementing `name` and
   `execute(session, payload, *, emit)`.
2. Add one row to `CATALOG` in `protea/core/operation_catalog.py`: the class and the
   `OperationSpec` it declares (ADR-D60, decision 6); the registry refuses an operation
   without one.
3. Add tests in `tests/`.
4. Document it in `docs/source/architecture/operations.rst`.

## Licence

PROTEA is released into the public domain under the [Unlicense](LICENSE). By contributing
you agree that your contribution is released under the same licence. The data and models
the platform reads keep their own licences: the documentation page
`docs/source/appendix/licences.rst` lists them with the attribution each one asks for.
