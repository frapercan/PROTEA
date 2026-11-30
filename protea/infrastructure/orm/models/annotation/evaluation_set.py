from __future__ import annotations

import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from protea.infrastructure.orm.base import Base

if TYPE_CHECKING:
    from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
    from protea.infrastructure.orm.models.job import Job

#: ADR D40's two roles and ADR-D60's three. Spelled out rather than built from
#: ``protea.core.window_declarations.WINDOW_ROLES`` so the model imports nothing
#: from core; ``tests/test_window_roles_and_truth_rules.py`` fails when the two
#: lists disagree, and the migration that installs it carries the same text.
WINDOW_ROLE_CHECK = (
    "window_role IS NULL OR window_role IN "
    "('valid', 'test', 'training', 'validation', 'held_out_test')"
)

#: The five keys of ``truth_rules`` and the values each may take: the
#: vocabularies of :mod:`protea.core._truth_rules`, the closures of
#: :mod:`protea.core.window_declarations` and the binding rules of
#: :mod:`protea.core._binding_rule`, checked against all three by the same test.
#: The binding rules close with the earlier spelling a stored row may hold
#: (:data:`protea.core.earlier_names.BINDING_RULES`), which reads as its current name.
TRUTH_RULES_CHECK = (
    "truth_rules IS NULL OR ("
    "jsonb_typeof(truth_rules) = 'object' "
    "AND COALESCE(truth_rules ->> 'profile', '') IN ('as_closed', 'projected', 'own_graph') "
    "AND COALESCE(truth_rules ->> 'toi_rule', '') IN "
    "('pivot_terms', 'live_in_both_ends', 'both_ends_trimmed') "
    "AND COALESCE(truth_rules ->> 'not_codes', '') IN ('any', 'experimental') "
    "AND COALESCE(truth_rules ->> 'closure', '') IN "
    "('per_side', 't0_graph', 't1_graph', 'per_side_t0_pivot', 'explicit', 'direct_terms') "
    "AND COALESCE(truth_rules ->> 'binding', '') IN "
    "('descendants_both_ends', 'binding_and_ancestors_t1', 'none', 'cafa'))"
)

#: A supersession is all three of its fields or none, and never points at the
#: window itself; the migration that installs it carries the same text.
SUPERSESSION_CHECK = (
    "(superseded_by_id IS NULL) = (superseded_at IS NULL) "
    "AND (superseded_by_id IS NULL) = (supersession_note IS NULL) "
    "AND (superseded_by_id IS NULL OR superseded_by_id <> id)"
)

#: The binding rules a payload can ask for, spelled out for the same reason as
#: the checks above, and the earlier spelling a stored row may hold; the migration
#: that installs it carries the same text.
BINDING_RULE_CHECK = "binding_rule IN ('descendants_both_ends', 'binding_and_ancestors_t1', 'cafa')"


#: The vocabulary of :data:`protea.core._window_population.TARGET_POPULATIONS`,
#: spelled out so the model imports nothing from core; the migration that
#: installs it carries the same text and a test compares the three.
TARGET_POPULATION_CHECK = (
    "target_population IN ('every_protein', 'superset_at_t0', 'swissprot_same_sequence')"
)

#: The profiles and gain rules a row may ask for, spelled out for the same
#: reason; the migration that installs them carries the same text.
TRUTH_PROFILE_CHECK = "truth_profile IN ('as_closed', 'projected', 'own_graph')"
TOI_RULE_CHECK = "toi_rule IN ('pivot_terms', 'live_in_both_ends', 'both_ends_trimmed')"


class EvaluationSet(Base):
    """Result of comparing two AnnotationSets to produce CAFA-style evaluation data.

    Stores metadata and statistics about the delta between an old and a new GOA
    annotation set.  The actual ground-truth rows are computed on-demand from
    the stored annotation sets and streamed directly to the client.

    ``old_annotation_set_id`` is the reference (training) snapshot.
    ``new_annotation_set_id`` is the evaluation (ground-truth) snapshot.
    Delta proteins are those that gained at least one new experimental annotation
    between old → new.  NK/LK classification and NOT-qualifier propagation are
    applied during both generation and export.

    ``window_role`` binds this set to one of the rolling-origin protocol
    windows of ADR D40: ``"valid"`` marks the selection / threshold-tuning
    window (t-1 -> t0), ``"test"`` marks the report-once window (t0 -> t1),
    and ``None`` leaves the set unbound (ad-hoc episodes). A cell can be
    scored on the VALID set first and only then on the TEST set, which is
    the structural piece that lets selection happen off the reported
    window (no winner's-curse). The field is metadata only: it does not
    change how the delta is computed. ADR-D60 adds the roles of a frame,
    ``"training"``, ``"validation"`` and ``"held_out_test"``; see
    :mod:`protea.core.window_declarations` for what each one allows.

    ``truth_rules`` is what the build APPLIED, as a JSON object with five
    keys (``profile``, ``toi_rule``, ``not_codes``, ``closure``, ``binding``), and it is
    the field a frame compares across cuts. NULL on every row built before it
    existed, which reads as legacy: nothing says, never "the defaults".

    ``pivot_snapshot_id``, ``old_native_snapshot_id`` and
    ``new_native_snapshot_id`` are the opposite: they change the delta, and
    they are part of the row's identity for that reason. Each side's ancestors
    are closed under its native DAG and the result is intersected with the
    pivot's term universe, so a rewiring between two ontology releases can put
    a term in the gain set that nobody annotated. Measured on GOA 220 -> 227,
    choosing native-per-side over pivot-for-both moves the PK bucket by 21
    percent of its annotations and by 51 percent of its proteins. Two rows
    differing only in these three are two different measurements and coexist.

    Stores the CAFA-style temporal holdout delta between two annotation sets
    (old → new). The ``stats`` JSONB column contains NK/LK/PK protein and
    annotation counts, delta protein count, and per-namespace breakdowns.
    """

    __tablename__ = "evaluation_set"
    implements_concepts: ClassVar[tuple[str, ...]] = ("evaluation_window",)
    __table_args__ = (
        # T3.5: list endpoints order by ``created_at DESC``.
        Index("ix_evaluation_set_created_at", "created_at"),
        # What identifies one evaluation episode. The (old, new) pair alone
        # used to, and it does not: the same pair under a different
        # propagation graph is a different measurement, by 21 percent of the
        # PK bucket's annotations on the 220 -> 227 window. The pivot fixes
        # the term universe both sides are read into and the two natives fix
        # the DAG each side's ancestors are closed under, so all five are the
        # key. Enforced at the DB level via alembic revision
        # ``d4b8c2f10a37_evaluation_set_identity_includes_graphs``.
        # ``truth_profile`` joined them for the same reason the two natives
        # did: it decides what the delta IS. Under ``projected`` a t1 term
        # with no node at t0 is replaced by its first live ancestors instead
        # of being dropped by the closure, which on the 211 -> 227 window is
        # 646 proteins and 2,610 entries of difference. Without it in the key
        # the two truths could not coexist: the five ids are the same, so the
        # second one would be refused as a duplicate of the first.
        # ``target_query_set_id`` is the eleventh: a window restricted to a
        # declared sample of its targets is another window than its parent, and
        # NULLS NOT DISTINCT makes NULL one value, "the whole population", so two
        # unrestricted windows still collide and two restricted to one sample do.
        UniqueConstraint(
            "old_annotation_set_id",
            "new_annotation_set_id",
            "pivot_snapshot_id",
            "old_native_snapshot_id",
            "new_native_snapshot_id",
            "truth_profile",
            "toi_rule",
            "not_codes",
            "target_population",
            "binding_rule",
            "target_query_set_id",
            name="uq_evaluation_set_identity",
            postgresql_nulls_not_distinct=True,
        ),
        # ADR D40: keep the protocol-window vocabulary closed at the DB
        # level without a native enum type (cheaper to extend later). ADR-D60
        # extended it with the three roles of a frame; the two of D40 stay
        # because stored rows carry them.
        CheckConstraint(
            WINDOW_ROLE_CHECK,
            name="ck_evaluation_set_window_role",
        ),
        # The declared rules close their vocabularies at the DB level too, and
        # a missing key or a JSON null fails rather than passing: ``->>`` gives
        # NULL for both, and a CHECK that evaluates to NULL is a CHECK that
        # passes, hence the COALESCE.
        CheckConstraint(
            TRUTH_RULES_CHECK,
            name="ck_evaluation_set_truth_rules",
        ),
        # Same reasoning, and NOT NULL rather than nullable: a NULL would be
        # distinct from every other NULL in the unique constraint above, so
        # two windows with no profile declared would both be accepted and the
        # key would stop being one.
        CheckConstraint(
            TRUTH_PROFILE_CHECK,
            name="ck_evaluation_set_truth_profile",
        ),
        CheckConstraint(
            TOI_RULE_CHECK,
            name="ck_evaluation_set_toi_rule",
        ),
        CheckConstraint(
            "not_codes IN ('any', 'experimental')",
            name="ck_evaluation_set_not_codes",
        ),
        CheckConstraint(
            TARGET_POPULATION_CHECK,
            name="ck_evaluation_set_target_population",
        ),
        CheckConstraint(
            BINDING_RULE_CHECK,
            name="ck_evaluation_set_binding_rule",
        ),
        CheckConstraint(
            SUPERSESSION_CHECK,
            name="ck_evaluation_set_supersession",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    old_annotation_set_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("annotation_set.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    new_annotation_set_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("annotation_set.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    # The three graphs that decide the delta, stored RESOLVED rather than as
    # the overrides that were requested: a row says which DAG actually ran, so
    # it can be read without its producing job. See the class docstring.
    pivot_snapshot_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("ontology_snapshot.id", ondelete="RESTRICT"),
        nullable=False,
    )
    old_native_snapshot_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("ontology_snapshot.id", ondelete="RESTRICT"),
        nullable=False,
    )
    new_native_snapshot_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("ontology_snapshot.id", ondelete="RESTRICT"),
        nullable=False,
    )
    job_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("job.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    stats: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    groundtruth_uri: Mapped[str | None] = mapped_column(String(512), nullable=True)
    #: The sha256 of the bytes ``groundtruth_uri`` points at.
    #:
    #: A uri is a LOCATOR and a sha is an IDENTITY, and this row carried the
    #: first without the second: ``load_evaluation_data_for_set`` fetched the
    #: parquet and verified nothing, because there was nothing to verify
    #: against. The read looked exactly like a verified one. Five other
    #: artefacts in this project do carry their digest -- ``obo_sha256``,
    #: ``information_accretion_set.content_sha256`` -- and this was the odd
    #: one out.
    #:
    #: NULL on every row written before the column, which is 133 of them, and
    #: it cannot be backfilled from here: it would mean fetching 133 parquets
    #: out of the object store inside a migration. NULL means "nothing can
    #: say whether these are the right bytes", never "they are fine".
    #: :func:`protea.core._artifact_identity.fetch_and_verify` reports that
    #: case instead of passing it in silence.
    groundtruth_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    # ADR D40: rolling-origin protocol window this set is bound to.
    # ``"valid"`` | ``"test"`` | ``None`` (unbound), and since ADR-D60 the
    # frame roles ``"training"`` | ``"validation"`` | ``"held_out_test"``,
    # which is why the column is 16 wide and no longer 8. Nullable so legacy
    # rows and ad-hoc episodes carry no role; a CHECK constraint keeps
    # the value set closed without a native enum (cheaper to evolve).
    window_role: Mapped[str | None] = mapped_column(String(16), nullable=True)
    #: The truth rules the build APPLIED, read from the path it took and the
    #: graphs it resolved, never copied from the payload: on the
    #: same-snapshot path the three rule columns below record a request that
    #: ``compute_evaluation_data`` never reads. Four keys, ``profile``,
    #: ``toi_rule``, ``not_codes`` and ``closure``, the last one saying how
    #: the three graph ids relate to the window's own ends, which is the only
    #: form that compares across cuts. See
    #: :mod:`protea.core.window_declarations`.
    #:
    #: NOT IN THE IDENTITY, because it is a function of it: the path a build
    #: takes and the graphs it resolves are both decided by the eight identity
    #: columns. NULL on every row built before the column, and NULL reads as
    #: legacy. It is not backfilled: what a past build applied is a question
    #: about the code that ran then, and ``code_revision`` is NULL on most of
    #: those rows.
    #: ``none_as_null`` keeps a Python None as SQL NULL (legacy) instead of a JSON null,
    #: which ``ck_evaluation_set_truth_rules`` would refuse.
    truth_rules: Mapped[dict[str, str] | None] = mapped_column(
        JSONB(none_as_null=True), nullable=True
    )
    #: How this window's t1 truth was built. ``as_closed`` is what every row
    #: written before this column existed did: a term the pivot cannot name
    #: is dropped by the closure intersection and the gain goes with it.
    #: ``projected`` replaces such a term by its first live ancestors at t0
    #: (see :mod:`protea.core._truth_projection`) before the binding rule and
    #: the closure.
    #:
    #: It is part of the identity above, not metadata: unlike
    #: ``window_role``, this one changes the delta. The counters of what the
    #: projection did land in ``stats``, because they are a property of the
    #: build and not of the truth.
    truth_profile: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default="as_closed"
    )
    #: Which terms the GAIN may contain. ``pivot_terms`` is what every row
    #: written before this column did: the gain is whatever the pivot can
    #: name, and the restriction to the terms of interest happens later, when
    #: cafaeval is told what to score. ``live_in_both_ends`` restricts it
    #: BEFORE the delta is classified, which is what the lab's frame does: a
    #: protein whose only gain is a term obsolete by t1 is not a target at
    #: all.
    #:
    #: In the identity for the same reason as ``truth_profile``, and
    #: SEPARATE from it for a different one: the projection decides what a
    #: gain CAN be and this decides which gains COUNT. Four combinations, not
    #: two, and folding them into one field would be the single-field
    #: comparison this project keeps paying for.
    #:
    #: ``live_in_both_ends`` ASKS FOR THE ID AND NOT FOR THE IDENTITY, which
    #: is a declared limitation and not an oversight: measured on the window
    #: furthest from the pivot, a version by identity would recover 3 terms
    #: over 11 proteins. See
    #: :func:`protea.core._truth_rules._terms_of_interest`.
    toi_rule: Mapped[str] = mapped_column(String(24), nullable=False, server_default="pivot_terms")
    #: Which NOT annotations may take truth away. ``any`` is what every row
    #: written before this column did: every NOT row whatever its evidence,
    #: so a ``NOT|IBA`` removes a term from a truth whose positives are
    #: experimental only. ``experimental`` restricts the negation to the
    #: thirteen experimental codes, which is the lab's frame and what
    #: Francisco declared for the long validation window on 2026-10-27.
    #:
    #: In the identity for the same reason as the other two: it changes the
    #: delta. Measured on 211 -> 227 it is three proteins of the delta, two
    #: of them LK, and nine projected entries: small, and exactly the
    #: difference between reproducing the lab's truth and missing it.
    not_codes: Mapped[str] = mapped_column(String(16), nullable=False, server_default="any")
    #: Which proteins the window may score. ``every_protein`` is what every row
    #: written before this column did: any protein that gained between the two
    #: ends. ``superset_at_t0`` keeps the superset of the photo of the window's
    #: start (ADR-D59), the Swiss-Prot list of the release paired with that
    #: cut, fixed before the window opens as CAFA fixes its targets; the author
    #: chose it for the four windows of the frame on 2026-11-16 (ADR-D60).
    #:
    #: In the identity because it changes the delta, like the three rules
    #: above, and separate from them because it answers another question:
    #: they decide which TERMS are truth, this decides which PROTEINS are
    #: targets. The proteins it left out are counted by bucket in ``stats``.
    target_population: Mapped[str] = mapped_column(
        String(24), nullable=False, server_default="every_protein"
    )
    #: Which protein-binding rule builds the F side
    #: (:mod:`protea.core._binding_rule`). ``descendants_both_ends`` is what every
    #: row written before this column was built with: PROTEA's own rule, on
    #: direct annotations at both ends. ``binding_and_ancestors_t1`` is CAFA's and
    #: LAFA's, at t1 after propagation, which the author chose for the benchmark on
    #: 2026-11-20; a window built before 2026-11-30 holds its earlier spelling,
    #: ``cafa``, which reads as the current one
    #: (:data:`protea.core.earlier_names.BINDING_RULES`). In the identity because
    #: it changes the F side of the delta.
    binding_rule: Mapped[str] = mapped_column(
        String(24), nullable=False, server_default="descendants_both_ends"
    )
    #: The declared sample of its targets the window scores (a ``window_sample``
    #: query set), or NULL for its whole population. A restricted window is its
    #: parent's identity over fewer proteins: ``generate_evaluation_set`` keeps the
    #: parent's verified truth to the sample, and never recomputes it. In the
    #: identity, since it changes which proteins the window scores. RESTRICT: a
    #: sample a window scores is not one to delete under it. Created after both
    #: tables (``use_alter``), since the sample names its own window back.
    target_query_set_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            "query_set.id",
            ondelete="RESTRICT",
            name="fk_evaluation_set_target_query_set_id",
            use_alter=True,
        ),
        nullable=True,
    )
    #: WHICH CODE BUILT THIS ROW, from :func:`protea.core.code_revision`.
    #:
    #: The three rule columns above say what the delta IS by declaration. This
    #: one says it by implementation, and the two are not the same thing: on
    #: 2026-11-07 a fix to the synonym map's anchoring changed the delta of
    #: every window whose corpus era is not its closing graph, with all eight
    #: identity fields untouched. Before this column, the only way to ask
    #: which code built a window was to match its ``created_at`` against the
    #: dated blocks of ``agent-farm/plans/DECLARED-REVISION.txt``. That is
    #: archaeology, and 130 of the 133 rows that existed when this landed can
    #: only be read that way: their producing job predates the revision stamp
    #: on ``job.started``, so the backfill leaves them NULL rather than
    #: guessing. NULL means "ask the dated declaration", never "same as this
    #: one".
    #:
    #: NOT IN THE IDENTITY ABOVE, and that is a known limitation rather than a
    #: judgement. It belongs there by the project's own rule, since it decides
    #: the delta; it is kept out because putting it there would let every
    #: deploy mint a duplicate of every window.
    #:
    #: THE CONSEQUENCE, AND I FIRST WROTE IT WRONG. I said the unique
    #: constraint "refuses it as a duplicate". It never gets the chance:
    #: ``_maybe_reuse_existing`` SERVES the existing row before the operation
    #: reaches an insert. So asking for a window whose identity already exists
    #: does not give a new one and does not fail either. It gives the old
    #: truth back, and until 2026-11-08 it did so under an ``info`` event.
    #: That function now says which revision built what it serves, and rises
    #: to ``warning`` when the two are known to differ or when the row cannot
    #: say. Correcting such a row still means deleting it first, which is
    #: destructive and needs the researcher to say so knowing it.
    #:
    #: ``+dirty`` or ``unknown`` are recorded verbatim when that is the truth.
    #: :func:`protea.core.code_revision.revisions_conflict` is the only right
    #: way to compare two of these: it refuses to conclude anything from an
    #: unidentifying value instead of reporting agreement.
    code_revision: Mapped[str | None] = mapped_column(String(64), nullable=True)
    #: What the row IS, in a sentence its writer derives (ADR-D58's long
    #: descriptor); NULL on rows written before the column, which read as
    #: "nothing says", never as a default.
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    #: The window that superseded this one, when it was marked and why, written by
    #: ``supersede_evaluation_sets``. NULL for a window nothing has superseded. The
    #: row stays, and so do the results computed on it: they are records of what
    #: was measured, and the pointer says where the measurement moved to.
    superseded_by_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            "evaluation_set.id", ondelete="RESTRICT", name="fk_evaluation_set_superseded_by_id"
        ),
        nullable=True,
        index=True,
    )
    superseded_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    supersession_note: Mapped[str | None] = mapped_column(Text, nullable=True)

    old_annotation_set: Mapped[AnnotationSet] = relationship(
        "AnnotationSet", foreign_keys=[old_annotation_set_id]
    )
    new_annotation_set: Mapped[AnnotationSet] = relationship(
        "AnnotationSet", foreign_keys=[new_annotation_set_id]
    )
    job: Mapped[Job | None] = relationship("Job")
