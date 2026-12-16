"""The migration that widens every short name to ADR-D58's limit, loaded by path.

The migrations that created the tables with a short name each installed the check of
its form and length at 64 characters. ``6b1e4d8a2f57`` replaced those checks with
:data:`protea.core.contracts.short_name.SHORT_NAME_CHECK`, at the limit the platform's
longest derived name sets, and keeps the earlier text as ``PREVIOUS_SHORT_NAME_CHECK``
for its downgrade. A test that holds a table's own migration and its model to one check
reads the two texts from here: the table's migration installed the earlier one, and the
model declares the one the widening installs. A table created after the widening installs
the models' check itself, at the widened limit (:data:`CREATED_AT_THE_LIMIT`): the widening
neither widens nor restores it.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType

VERSIONS = Path(__file__).resolve().parents[2] / "alembic" / "versions"
#: The widening migration's revision and file.
WIDENING_REVISION = "6b1e4d8a2f57"
WIDENING_PATH = (
    VERSIONS / f"{WIDENING_REVISION}_a_short_name_holds_every_name_the_platform_derives.py"
)

#: Each table created after the widening with a short name, by the migration that created
#: it with the check at the widened limit. In the chain its own downgrade drops it before
#: the widening's downgrade runs, so the widening's tests leave it out.
CREATED_AT_THE_LIMIT: dict[str, str] = {
    "knowledge_presence_set": "9c3ef359ca60",
    "ontology_history_set": "fc9dbf3c9b3c",
    "protein_facts_set": "fc9dbf3c9b3c",
    "observation_set": "fc9dbf3c9b3c",
}


def load_revision(revision: str) -> ModuleType:
    """A migration loaded by path: ``alembic/`` is not a package."""
    (path,) = VERSIONS.glob(f"{revision}_*.py")
    spec = importlib.util.spec_from_file_location(f"_{revision}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def widening_migration() -> ModuleType:
    """The widening migration."""
    return load_revision(WIDENING_REVISION)
