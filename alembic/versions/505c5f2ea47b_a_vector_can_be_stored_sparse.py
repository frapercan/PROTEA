"""A vector can be stored sparse: sequence_embedding.sparse_embedding

The lexicon theme mass (ADR-D72) holds a few of a lexicon's 32,768 themes per protein (1 to
196 in lexico-93k's mass pass, 9.87 on average over its 2,523,987 sequences), and its exact
cosine is a plain sparse cosine. The author chose to store it in a ``sparsevec`` column beside
the dense ``halfvec`` ("Columna sparsevec", 2026-12-05), loaded by the bank loader like any
bank. This revision declares what that needs, and reads and writes no row of a table:

- ``embedding_config.vector_storage``: which column holds a configuration's vectors, ``dense``
  or ``sparse``; NOT NULL with the server default ``dense``, which every existing
  configuration is. A constant default is stored in the catalog, so adding the column rewrites
  no row. Its CHECK ``ck_embedding_config_vector_storage`` is added valid: the table holds a
  few hundred rows.
- ``sequence_embedding.sparse_embedding``: ``sparsevec``, nullable and with no default, so
  adding it rewrites no row.
- ``sequence_embedding.embedding``: nullable, a change of the catalog alone.
- ``ck_sequence_embedding_one_vector``: each row holds exactly one of the two vectors. Added
  NOT VALID, so no row is read while it is added, then validated, which reads the table's heap
  once and writes nothing; the values, out of line in the table's TOAST, are not read. Every
  existing row passes by construction (``embedding`` was NOT NULL, ``sparse_embedding`` is
  new), so the scan only records that.

THE COST, measured on the pinned image (PostgreSQL 18, pgvector 0.8.6) with a table of the
development store's shape at a tenth of its rows: 2,520,000 rows of two dense configurations
(768 dimensions held in the heap, 1,024 out of line), 1.7 GB of heap and 6.3 GB in all. The
upgrade took 0.22 to 0.24 seconds over three runs, of which the statements before the
validation 0.002 and the validation the rest; the downgrade 0.23 to 0.27. The heap was held in
memory, so the development store's 17 GB of heap is about two seconds read from memory, and
otherwise its sequential read from disk. The first statement on ``sequence_embedding`` takes
its ACCESS EXCLUSIVE lock, which holds the table's reads too until the upgrade's transaction
commits, so it runs at a pause, with the API and the workers stopped first.

THE WAIT FOR A LOCK IS BOUNDED. Each direction's first statement is ``SET LOCAL lock_timeout =
'10s'`` (``SET_LOCK_TIMEOUT``). Without it, a transaction holding any lock on either table (one
a worker or the API left open and idle, a ``pg_dump``, an autovacuum that prevents wraparound,
which unlike an ordinary one is not cancelled) would hold the upgrade waiting for its ACCESS
EXCLUSIVE lock, and every later query on the table would queue behind the waiting upgrade.
With it, a statement that waits ten seconds for a lock fails, the transaction rolls back with
nothing changed and the revision where it was, and the upgrade can be run again. An ordinary
autovacuum is cancelled once the upgrade has waited ``deadlock_timeout`` (one second by
default), well inside the ten. ``SET LOCAL`` lasts to the end of the transaction, and alembic
runs one upgrade in one, so the later revisions of the same run wait ten seconds at most too.

``sparsevec`` came with pgvector 0.7.0 (April 2024). The upgrade reads the database's type first
and stops, changing nothing, when it is missing, naming the extension's update. The images the
repository pins by digest (``docker-compose.yml``, the integration workflow, the development
platform's quadlet) ship pgvector 0.8.6; the unpinned ``pgvector/pgvector:pg16`` of the bundle,
the swarm stack, the Helm chart and the disaster recovery script ships a later pgvector than
0.7.0 when pulled today, and a host holding an older pull stops here.

The downgrade refuses while a configuration declares sparse storage: its rows hold no dense
vector, and the restored NOT NULL could not hold them. Otherwise it drops the check, restores
NOT NULL on ``embedding`` (a scan of the heap), and drops the sparse column, the storage check
and the storage column.

Revision ID: 505c5f2ea47b
Revises: c92e6c7507f4
Create Date: 2026-12-05 07:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from pgvector.sqlalchemy import HALFVEC, SPARSEVEC

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "505c5f2ea47b"
down_revision: str | Sequence[str] | None = "c92e6c7507f4"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

#: The models' checks, by the same text; a test compares them.
VECTOR_STORAGE_CHECK = "vector_storage IN ('dense', 'sparse')"
ONE_VECTOR_CHECK = "(embedding IS NULL) <> (sparse_embedding IS NULL)"

#: The first pgvector with ``sparsevec``.
SPARSEVEC_SINCE = "0.7.0"
#: The first statement of each direction: a statement that waits more than ten seconds for a
#: lock fails, and the migration rolls back with nothing changed. A literal, so the public
#: instance's follower reads it as it audits a migration's SQL.
SET_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '10s'"


def _refuse_without_sparsevec() -> None:
    """Stop before any change when the database's pgvector has no ``sparsevec``.

    Read online only: an offline script (``--sql``) has no database to read.
    """
    if op.get_context().as_sql:
        return
    bind = op.get_bind()
    if bind.execute(sa.select(sa.func.to_regtype("sparsevec").isnot(None))).scalar_one():
        return
    extensions = sa.table("pg_extension", sa.column("extname"), sa.column("extversion"))
    version = bind.execute(
        sa.select(extensions.c.extversion).where(extensions.c.extname == "vector")
    ).scalar_one_or_none()
    raise RuntimeError(
        f"sequence_embedding.sparse_embedding is a sparsevec column, which pgvector provides "
        f"from {SPARSEVEC_SINCE}, and this database's pgvector is {version or 'not installed'}: "
        "run ALTER EXTENSION vector UPDATE on a server whose image ships pgvector "
        f"{SPARSEVEC_SINCE} or later, then upgrade again. Nothing was changed."
    )


def upgrade() -> None:
    """Upgrade schema: the storage column, the sparse column and the one-vector check."""
    op.execute(SET_LOCK_TIMEOUT)
    _refuse_without_sparsevec()
    op.add_column(
        "embedding_config",
        sa.Column("vector_storage", sa.String(), nullable=False, server_default="dense"),
    )
    op.create_check_constraint(
        "ck_embedding_config_vector_storage", "embedding_config", VECTOR_STORAGE_CHECK
    )
    op.add_column("sequence_embedding", sa.Column("sparse_embedding", SPARSEVEC(), nullable=True))
    op.alter_column("sequence_embedding", "embedding", existing_type=HALFVEC(), nullable=True)
    op.create_check_constraint(
        "ck_sequence_embedding_one_vector",
        "sequence_embedding",
        ONE_VECTOR_CHECK,
        postgresql_not_valid=True,
    )
    # Alembic has no operation that validates a constraint added NOT VALID.
    op.execute(
        "ALTER TABLE sequence_embedding VALIDATE CONSTRAINT ck_sequence_embedding_one_vector"
    )


def downgrade() -> None:
    """Downgrade schema: refused while a configuration is stored sparse, else what upgrade added."""
    op.execute(SET_LOCK_TIMEOUT)
    configs = sa.table("embedding_config", sa.column("vector_storage"))
    sparse = (
        op.get_bind()
        .execute(
            sa.select(sa.func.count())
            .select_from(configs)
            .where(configs.c.vector_storage == "sparse")
        )
        .scalar_one()
    )
    if sparse:
        raise RuntimeError(
            f"{sparse} embedding configurations store their vectors sparse, and their rows hold "
            "no dense vector the restored NOT NULL could keep; delete their banks and "
            "configurations first. The downgrade stops here and changes nothing."
        )
    op.drop_constraint("ck_sequence_embedding_one_vector", "sequence_embedding", type_="check")
    op.alter_column("sequence_embedding", "embedding", existing_type=HALFVEC(), nullable=False)
    op.drop_column("sequence_embedding", "sparse_embedding")
    op.drop_constraint("ck_embedding_config_vector_storage", "embedding_config", type_="check")
    op.drop_column("embedding_config", "vector_storage")
