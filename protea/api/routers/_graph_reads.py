"""Every database read behind ``GET /v1/graph``, and nothing else.

Split out of the router so the whole read surface of that endpoint is visible in
one file and can be audited in one pass. Two properties are load-bearing and
both are checked by ``tests/test_graph_endpoint.py``:

* every statement here is a SELECT, so the endpoint cannot write;
* the statements are module constants, so a test can answer them by identity
  instead of matching on SQL text, and the router can be exercised with no
  database at all.

Cost. All of these are small. Two reach a large table: the candidate rows
grouped by prediction set, and the stored-embedding rows grouped by embedding
configuration. The planner satisfies both with a parallel index-only scan in a
few hundred milliseconds. Nothing here is cached, because a surface whose job is
to report what the record holds right now must not answer from a copy of what it
held earlier.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from sqlalchemy import TextClause, text
from sqlalchemy.orm import Session

from protea.api.routers._arm_identity import with_arm_identity
from protea.core import earlier_names
from protea.infrastructure.orm.models.experiment_run import ExperimentRunStatus

_Q_EVALUATION_SETS = text(
    """
    SELECT es.id::text                               AS id,
           es.window_role                            AS window_role,
           es.stats ->> 'mode'                       AS mode,
           es.stats ->> 'pivot_ontology_snapshot_id' AS pivot_snapshot_id,
           os.obo_version                            AS pivot_version,
           lo.source_version                         AS window_from,
           hi.source_version                         AS window_to,
           -- A release number names a file and dates nothing. 220 and 227 are
           -- fourteen months apart, and a reader who cannot see that cannot
           -- judge how much annotation the window had room to accumulate,
           -- which is the first thing anyone asks of a temporal benchmark.
           lo.source_published_at::date::text        AS window_from_date,
           hi.source_published_at::date::text        AS window_to_date,
           es.old_annotation_set_id::text            AS bank_annotation_set_id,
           es.groundtruth_uri                        AS groundtruth_uri
    FROM evaluation_set es
    LEFT JOIN annotation_set lo ON lo.id = es.old_annotation_set_id
    LEFT JOIN annotation_set hi ON hi.id = es.new_annotation_set_id
    LEFT JOIN ontology_snapshot os
           ON os.id::text = es.stats ->> 'pivot_ontology_snapshot_id'
    ORDER BY es.created_at DESC
    """
)

#: Accretion tables, with the two facts that settle the frame's edge: whether a
#: producing job named this one, and whether it is eligible at all, which is a
#: question about the pivot snapshot it was computed over. A table built on a
#: different snapshot is not a rejected alternative, it is not an alternative,
#: because it weights terms the frame does not contain.
#:
#: ``in_use`` reaches through the job because no column on ``evaluation_result``
#: records the weighting. The producing job's payload names it, and that payload
#: is the only surviving statement of which accretion table a published number
#: was weighted by.
_Q_ACCRETION = text(
    """
    SELECT ia.id::text                   AS id,
           ia.ontology_snapshot_id::text AS ontology_snapshot_id,
           ia.evidence_regime            AS regime,
           ia.content_sha256             AS sha256,
           EXISTS (
               SELECT 1
               FROM evaluation_result er
               JOIN job j ON j.id = er.job_id
               WHERE j.payload ->> 'information_accretion_set_id' = ia.id::text
           )                             AS in_use,
           -- The first published number this table weighted. ``ia.created_at``
           -- dates the table; this dates its entry into the campaign.
           (SELECT min(er.created_at)::date::text
            FROM evaluation_result er
            JOIN job j ON j.id = er.job_id
            WHERE j.payload ->> 'information_accretion_set_id' = ia.id::text)
                                         AS first_used_on
    FROM information_accretion_set ia
    ORDER BY ia.created_at
    """
)

_Q_QUERY_SETS = text(
    """
    SELECT qs.id::text              AS id,
           qs.name                  AS name,
           COALESCE(e.entries, 0)   AS entries,
           EXISTS (SELECT 1 FROM prediction_set ps WHERE ps.query_set_id = qs.id) AS in_use,
           (SELECT min(ps.created_at)::date::text
            FROM prediction_set ps
            WHERE ps.query_set_id = qs.id) AS first_used_on
    FROM query_set qs
    -- Grouped once and joined, not one correlated count per set. The
    -- correlated form cost 106 ms for two rows, because the planner cannot
    -- estimate a correlated value and sizes the filter at the whole table.
    -- ``prediction_set`` holds eight rows, so its EXISTS stays correlated.
    LEFT JOIN (
        SELECT query_set_id, count(*) AS entries
        FROM query_set_entry
        GROUP BY query_set_id
    ) e ON e.query_set_id = qs.id
    ORDER BY qs.created_at
    """
)

#: Every registered representation with the two facts a level needs: whether a
#: prediction set instantiated it, and whether it could be instantiated at all.
#: A configuration with no stored embedding is not an untried alternative, it is
#: an unbuilt one, and counting it as available would overstate what was passed
#: over.
#:
#: ``stored`` is what settles that second question with a number rather than a
#: boolean. It is a row count, and a row is a sequence only while chunking is
#: off, so ``use_chunking`` travels beside it and the caller refuses to turn a
#: chunked count into a coverage ratio.
#:
#: ``param_count`` is nullable and null for several of these. It is carried
#: through as null rather than filled in, and nothing here orders by it: a
#: column that is missing for half the rows cannot rank them.
#:
#: ``trained_on_annotation_set_id`` splits the list in two. An encoding fitted
#: against an annotation release and a pretrained backbone used as it ships are
#: not two settings of one knob, so the release it was fitted against is read
#: here rather than left as an opaque id.
_Q_SUBSTRATES = text(
    """
    SELECT ec.id::text                              AS id,
           ec.model_name                            AS model_name,
           ec.model_backend                         AS model_backend,
           ec.layer_indices::text                   AS layer_indices,
           ec.layer_agg                             AS layer_agg,
           ec.pooling                               AS pooling,
           ec.normalize::text                       AS normalize,
           ec.normalize_residues::text              AS normalize_residues,
           ec.max_length::text                      AS max_length,
           ec.use_chunking::text                    AS use_chunking,
           ec.chunk_size::text                      AS chunk_size,
           ec.chunk_overlap::text                   AS chunk_overlap,
           COALESCE(ec.display_name, ec.model_name) AS label,
           ec.display_name                          AS display_name,
           ec.family                                AS family,
           ec.param_count                           AS param_count,
           ec.trained_on_annotation_set_id::text    AS trained_on_id,
           tr.source                                AS trained_on_source,
           tr.source_version                        AS trained_on_version,
           tr.source_published_at::date::text       AS trained_on_date,
           COALESCE(cov.stored, 0)                  AS stored,
           use.first_used IS NOT NULL               AS in_use,
           -- WHEN this configuration became a LEVEL, which is not when it was
           -- registered. ``ec.created_at`` dates the row; a representation
           -- becomes a level of this node the day something is retrieved
           -- against it, and the two are months apart for the nine that never
           -- were. Reading the wrong one would date every unbuilt alternative
           -- as though it had been tried.
           use.first_used::date::text               AS first_used_on,
           -- The SAME FACT as ``stored > 0``, and it used to be asked for a
           -- second time as a correlated EXISTS. That cost 905 ms of the
           -- graph's 1.37 s of reads, for ten rows: the planner cannot
           -- estimate ``embedding_config_id = ec.id``, sizes the filter at
           -- the whole table and picks a sequential scan, so the EXISTS
           -- scanned all 615,643 rows ONCE PER CONFIGURATION -- ten passes
           -- over a gigabyte, 1,055,187 blocks read, to answer a question
           -- the aggregate below had already answered in 37 ms.
           --
           -- Verified equal on the live record before the change: ten
           -- configurations, ten agreements, the one built representation
           -- true in both and the nine unbuilt ones false in both.
           COALESCE(cov.stored, 0) > 0              AS producible
    FROM embedding_config ec
    LEFT JOIN annotation_set tr ON tr.id = ec.trained_on_annotation_set_id
    -- Grouped once and joined, not one correlated count per configuration.
    -- The grouping is an index-only scan over ix_sequence_embedding_
    -- embedding_config_id; thirteen correlated counts would each walk the
    -- heap instead.
    LEFT JOIN (
        SELECT embedding_config_id, count(*) AS stored
        FROM sequence_embedding
        GROUP BY embedding_config_id
    ) cov ON cov.embedding_config_id = ec.id
    -- Grouped for the same reason, and it REPLACES the correlated EXISTS that
    -- answered ``in_use``: one scan of an eight-row table now answers both
    -- whether a prediction set names this configuration and when the first one
    -- did. Two correlated subqueries for one fact and its date is the shape
    -- #1055 took out of this query. Verified equal on the live record before
    -- the change: ten configurations, ten agreements.
    LEFT JOIN (
        SELECT embedding_config_id, min(created_at) AS first_used
        FROM prediction_set
        GROUP BY embedding_config_id
    ) use ON use.embedding_config_id = ec.id
    ORDER BY ec.model_name
    """
)

#: The corpus a representation's coverage is a fraction OF. Sequences and not
#: proteins: embeddings are stored per distinct amino-acid sequence, so proteins
#: sharing a sequence share one row and a protein count would put the ratio
#: under one against a fully embedded corpus.
_Q_CORPUS = text(
    """
    SELECT count(*) AS sequences FROM sequence
    """
)

#: The retriever and the bank both live on the prediction set, one row per run.
#: The donor policy is split into its three fields rather than fetched whole,
#: because the question asked of it is whether anybody ever set it, and that is
#: a question about each field on its own.
_Q_PREDICTION_SETS = text(
    """
    SELECT ps.id::text                             AS id,
           ps.created_at::date::text               AS created_on,
           ps.embedding_config_id::text            AS embedding_config_id,
           ps.annotation_set_id::text              AS annotation_set_id,
           a.source                                AS bank_source,
           a.source_version                        AS bank_version,
           ps.query_set_id::text                   AS query_set_id,
           -- A prediction set has no scored depth: it is the RETRIEVAL
           -- depth here, and it is correct. One set can be evaluated at many
           -- depths, and each of those results carries its own cut. The
           -- surfaces that read a RESULT use DEPTH_IDENTITY_COLUMN, which
           -- says which of the three quantities it rendered. This one is not
           -- prefixed: every row of this read is a retrieval depth, so there
           -- is nothing here to tell apart, and the retriever node prints
           -- these values in a sentence that already names them.
           ps.limit_per_entry::text                AS depth,
           ps.distance_threshold::text             AS distance_threshold,
           ps.meta ->> 'metric'                    AS metric,
           ps.meta ->> 'search_backend'            AS search_backend,
           ps.meta ->> 'aspect_separated_knn'      AS aspect_separated,
           ps.meta ->> 'expand_votes_to_ancestors' AS expand_to_ancestors,
           -- Null on every set written before the flag existed, which is not the
           -- same as false and must not be coalesced into it: null says the run
           -- predates the question, false says the run was asked and allowed it.
           ps.meta ->> 'exclude_self_neighbour'     AS exclude_self_neighbour,
           ps.meta -> 'donor_policy' ->> 'reviewed_only'  AS donor_reviewed_only,
           ps.meta -> 'donor_policy' ->> 'evidence_codes' AS donor_evidence_codes,
           ps.meta -> 'donor_policy' ->> 'exclude_reference_prefixes' AS donor_exclusions,
           ps.meta -> 'donor_policy' ->> 'admitted_by_release' AS donor_admitted_by_release,
           (SELECT string_agg(f.value, ', ' ORDER BY f.value)
            FROM jsonb_array_elements_text(
                     CASE WHEN jsonb_typeof(ps.meta -> 'features') = 'array'
                          THEN ps.meta -> 'features' ELSE '[]'::jsonb END
                 ) AS f(value))                    AS features
    FROM prediction_set ps
    LEFT JOIN annotation_set a ON a.id = ps.annotation_set_id
    ORDER BY ps.created_at
    """
)

_Q_BANKS = text(
    """
    SELECT a.id::text       AS id,
           a.source         AS source,
           a.source_version AS source_version,
           -- The day this corpus became a level: the first prediction set
           -- drawn from it, not the day the release was loaded.
           (SELECT min(ps.created_at)::date::text
            FROM prediction_set ps
            WHERE ps.annotation_set_id = a.id) AS first_used_on,
           EXISTS (
               SELECT 1 FROM prediction_set ps WHERE ps.annotation_set_id = a.id
           )                AS in_use
    FROM annotation_set a
    ORDER BY a.source_version
    """
)

_Q_SCORING = text(
    """
    SELECT sc.id::text               AS id,
           sc.name                   AS name,
           sc.formula                AS formula,
           sc.weights::text          AS weights,
           sc.evidence_weights::text AS evidence_weights,
           sc.params::text           AS params,
           (SELECT count(*) FROM evaluation_result er WHERE er.scoring_config_id = sc.id)
                                     AS results,
           -- A scoring configuration becomes a level when it scores something.
           (SELECT min(er.created_at)::date::text
            FROM evaluation_result er
            WHERE er.scoring_config_id = sc.id)
                                     AS first_used_on
    FROM scoring_config sc
    ORDER BY sc.name
    """
)

#: One row per published result, carrying the identity of every node it fixes.
#: This is what makes a node's result count a count of surviving evidence rather
#: than of dispatched work. The job table is not consulted for counting anywhere
#: in this endpoint, because it outlived the results once already.
_Q_RESULTS = text(
    """
    SELECT er.id::text                  AS id,
           er.created_at::date::text    AS created_on,
           er.evaluation_set_id::text   AS evaluation_set_id,
           er.prediction_set_id::text   AS prediction_set_id,
           er.scoring_config_id::text   AS scoring_config_id,
           er.reranker_model_id::text   AS reranker_model_id,
           -- The seal, not the harness label. ``frame`` is varchar(8) under a
           -- check constraint admitting only a harness label, so it says which
           -- harness produced a number and nothing about the parameters that
           -- decide whether two numbers can be read side by side. A result is
           -- attributable when it carries a digest of those parameters.
           --
           -- ALIASED BY ITS OWN NAME. This used to come out as ``frame``, so
           -- the key ``frame`` carried a digest here and the harness label at
           -- /v1/benchmark/matrix (since retired), where the frontend tested it
           -- against a harness label. Two endpoints, one key, two meanings: the trap
           -- this campaign exists to avoid, and the panel query one screen
           -- down already aliased the same column correctly.
           er.frame_digest              AS frame_digest,
           ps.embedding_config_id::text AS embedding_config_id,
           ps.annotation_set_id::text   AS annotation_set_id,
           -- WHICH query set and WHICH accretion table THIS result was read
           -- over. Both used to be answered globally, by the first row in the
           -- record that anything had ever used, so a window whose own results
           -- resolved neither got described by another window's.
           --
           -- Null in either is a FACT and is published as one. An ingested
           -- method carries no query set, and the weighting of any arm lives
           -- only in the producing job's payload, because no column on
           -- ``evaluation_result`` records it.
           ps.query_set_id::text        AS query_set_id,
           j.payload ->> 'information_accretion_set_id' AS accretion_id
    FROM evaluation_result er
    LEFT JOIN prediction_set ps ON ps.id = er.prediction_set_id
    -- LEFT, like the join above it: a result whose producing job is gone still
    -- happened, and an inner join here would lose it from every count on this
    -- page while the row sat in the table.
    LEFT JOIN job j ON j.id = er.job_id
    ORDER BY er.created_at
    """
)

#: The results blob unnested to one row per (result, panel). Both lateral joins
#: are guarded with a type test, because the blob also carries an ``artifacts``
#: key whose value is an object of lists, and an unguarded ``jsonb_each`` over a
#: non-object raises rather than skipping.
_Q_PANELS = text(
    with_arm_identity(
        """
    SELECT er.id::text                              AS result_id,
           -- The seal, carried into the panels so a comparison can refuse two
           -- arms that were not scored under the same frame. Without it
           -- separated_from_floor compared a floor against every level that
           -- happened to land in the same panel, across windows and corpora.
           er.frame_digest                          AS frame_digest,
           sc.name                                  AS scoring_name,
           COALESCE(ec.display_name, ec.model_name) AS embedding_name,
{DEPTH_IDENTITY_COLUMN},
           -- The donor policy is a level of the Bank node, so two arms that
           -- differ only in it are two levels. Leaving it out of the fields a
           -- level is named by rendered both under one name, which made the
           -- head of a panel ambiguous and folded the bank effect into what
           -- reads as scoring spread.
{ARM_IDENTITY_COLUMNS},
           ps.meta ->> 'metric'                     AS metric,
           cat.k                                    AS category,
           asp.k                                    AS aspect,
           (asp.v ->> 'f_micro_w')::float8          AS f_micro_w,
           (asp.v ->> 'tau')::float8                AS tau,
           (asp.v ->> 'n_proteins')::int            AS n_at_tau,
           (asp.v ->> 'coverage_at_tau')::float8    AS coverage_at_tau
    FROM evaluation_result er
    LEFT JOIN scoring_config sc ON sc.id = er.scoring_config_id
    LEFT JOIN prediction_set ps ON ps.id = er.prediction_set_id
    LEFT JOIN embedding_config ec ON ec.id = ps.embedding_config_id
    CROSS JOIN LATERAL jsonb_each(
        CASE WHEN jsonb_typeof(er.results) = 'object' THEN er.results ELSE '{}'::jsonb END
    ) AS cat(k, v)
    CROSS JOIN LATERAL jsonb_each(
        CASE WHEN jsonb_typeof(cat.v) = 'object' THEN cat.v ELSE '{}'::jsonb END
    ) AS asp(k, v)
    WHERE asp.v ? 'f_micro_w'
    ORDER BY er.created_at
    """
    )
)

#: The candidate rows, as the catalog's row estimate (``pg_class.reltuples``). An exact
#: ``count(*) ... GROUP BY prediction_set_id`` reads the whole of go_prediction:
#: on the development store (93 GB, 355 million rows) it took about 100 s on every
#: request, past the web proxy's patience, so the evaluation page never loaded.
#: The node states only the total, in a sentence, so the estimate (refreshed by
#: every ANALYZE and autovacuum) is enough and is labelled as one. A table never
#: analysed reports -1, read as unknown. A parent with partitions or children
#: holds no estimate of their rows, so it returns no row, also read as unknown.
_Q_CANDIDATES = text(
    """
    SELECT NULL::text          AS prediction_set_id,
           c.reltuples::bigint AS candidates
    FROM pg_class c
    WHERE c.oid = 'go_prediction'::regclass
      AND NOT c.relhassubclass
    """
)

#: Whether the candidate table can hold a term that arrived without a donor. A
#: NOT NULL column is a stronger statement than any row count: it says the shape
#: of the record forbids the other mechanism, not merely that nobody ran it.
#: Read from the catalog so it tracks the migration rather than a comment.
_Q_DONOR_COLUMN = text(
    """
    SELECT is_nullable AS is_nullable
    FROM information_schema.columns
    WHERE table_schema = 'public'
      AND table_name = 'go_prediction'
      AND column_name = 'ref_protein_accession'
    """
)

#: Every feature selection that ever reached a consumer, named by the schema
#: digest the booster was fitted against. It is the only place in this schema
#: where a selection of features is named at all: a candidate carries the
#: families its run computed, but a family is not a selection, and choosing
#: among them is a decision only a model can make. ``schema_sha_v2`` is the
#: canonical digest and ``feature_schema_sha`` the one rows written before it
#: carry, so the coalesce is a fallback to the older column and not a guess.
#:
#: Rows with neither are dropped rather than counted as one nameless selection.
#: A consumer that does not record what it consumed has not instantiated a level
#: of that node, it has left one UNRECOVERABLE, and reading the model count as a
#: level count would publish selections nobody can name and a contrast between
#: them that never happened.
_Q_FEATURE_SELECTIONS = text(
    """
    SELECT DISTINCT COALESCE(rm.schema_sha_v2, rm.feature_schema_sha) AS schema_sha
    FROM reranker_model rm
    WHERE COALESCE(rm.schema_sha_v2, rm.feature_schema_sha) IS NOT NULL
    """
)

_Q_ARTIFACTS = text(
    """
    SELECT (SELECT count(*) FROM reranker_model)      AS reranker_model,
           (SELECT count(*) FROM interpro_annotation) AS interpro_annotation,
           (SELECT count(*) FROM interpro_go_mapping) AS interpro_go_mapping,
           (SELECT count(*) FROM evaluation_result WHERE reranker_model_id IS NOT NULL)
                                                      AS reranked_results
    """
)


class UnclassifiedRunStatus(ValueError):
    """A lifecycle state that the floor policy neither honours nor withdraws.

    Raised while this module is built, before any floor can be read, because the
    alternative is silence: an unclassified state would decide whether a
    declaration governs a published word by whichever way the sets below happen
    to be written, and both ways are wrong for the same reason.
    """


#: Which states of an ``experiment_run`` leave a floor it declared STANDING, and
#: which withdraw it. Written as two sets rather than as one ``<> 'abandoned'``
#: test so a state added to the lifecycle cannot fall into either half by
#: default: the guard below refuses to build the read at all until somebody says
#: which it is.
#:
#: ``planned`` stands. A floor is a declaration, not a result, and the floors of
#: this campaign are declared before their comparison is dispatched, so a
#: predicate that demanded a finished run would stop the next declared floor
#: from governing anything at all. ``running`` and ``done`` stand for the same
#: reason: the declaration is still owned. ``abandoned`` is the withdrawal
#: itself, and it is the only one of the four that a run uses to take its own
#: plan back.
_FLOOR_STANDS_IN: frozenset[str] = frozenset({"planned", "running", "done"})
_FLOOR_WITHDRAWN_IN: frozenset[str] = frozenset({"abandoned"})


def standing_floor_statuses(lifecycle: Iterable[str]) -> tuple[str, ...]:
    """The states a declared floor still governs from, sorted.

    Takes the lifecycle from ``ExperimentRunStatus`` rather than from a list
    repeated here, and refuses in both directions of drift: a state that enum
    holds and nobody classified, and a state this module honours that the enum
    does not hold, which would otherwise put a literal in the SQL below that
    Postgres rejects halfway through serving a request.

    What it compares against is the ORM enum, not the ``experiment_run_status``
    type in the database. Those two have drifted before -- the ``values_callable``
    hint on the column exists because SQLAlchemy was persisting member NAMES
    against a type holding lowercase labels -- and this guard cannot see that
    happen, because it runs while the module is built and a round trip to the
    server is not available to it. ``tests/test_experiment_run_enum_pg.py`` is
    what pins the enum to the column; this pins the policy to the enum.
    """
    states = {str(s) for s in lifecycle}
    unclassified = states - _FLOOR_STANDS_IN - _FLOOR_WITHDRAWN_IN
    unknown = (_FLOOR_STANDS_IN | _FLOOR_WITHDRAWN_IN) - states
    if unclassified or unknown:
        drift: list[str] = []
        if unclassified:
            drift.append(f"{sorted(unclassified)} is a state nothing here classifies")
        if unknown:
            drift.append(f"{sorted(unknown)} is classified here and the column cannot hold it")
        raise UnclassifiedRunStatus(
            "the floor policy and experiment_run.status disagree about the run lifecycle: "
            + "; ".join(drift)
            + ". A floor is read off a run's config, so a state nobody classified either "
            "lets a withdrawn declaration govern a published word or silently stops a "
            "live one from governing."
        )
    return tuple(sorted(states & _FLOOR_STANDS_IN))


#: The standing states as SQL literals. Interpolated and not bound because
#: ``read_record`` runs everything in ``QUERIES`` without arguments; the values
#: are this codebase's own enum members, checked by the guard above, and never
#: anything a request can reach.
_STANDING_FLOOR_STATUSES = ", ".join(
    f"'{state}'" for state in standing_floor_statuses(ExperimentRunStatus)
)

#: The only place in this schema where a comparison can name its floor. An
#: experiment run already carries a declared intent, so a floor rides on its
#: config rather than on a column invented for the purpose. A run declares one
#: with ``config`` holding ``graph_node`` (the node key the comparison is about)
#: and ``floor`` (the level it is measured against).
#:
#: A declaration can also be TAKEN BACK, and the state predicate is what reads
#: the retraction. Without it this query selected the two keys off any run in any
#: state, and the one row in the store that carries both is
#: ``campana-limpia-eje-A-sustrato-220-227``: status ``abandoned``, findings
#: saying it was never dispatched and that its floor stops being a starting
#: point. The retraction was in the database and nothing read it, so a run that
#: had withdrawn its own floor still handed that floor to the substrate node.
_Q_FLOORS = text(
    f"""
    SELECT er.config ->> 'graph_node' AS node,
           er.config ->> 'floor'      AS floor,
           er.name                    AS name,
           er.created_at::date::text  AS declared_on
    FROM experiment_run er
    WHERE er.config ? 'graph_node' AND er.config ? 'floor'
      AND er.status IN ({_STANDING_FLOOR_STATUSES})
    """
)

#: The read surface, by name. Iterating this is the only way the router talks to
#: the database.

#: Everything the record can place on a date, annotation releases and ontology
#: releases alike. They are read together because the frame is built from both
#: and a reader judging a window needs to see them on one axis: which releases
#: fall inside it, which ontology it is scored under, and where that ontology
#: sits relative to the ends it is reconciling.
_TIMELINE = text("""
    SELECT 'annotation_set'                       AS kind,
           'GOA ' || a.source_version             AS label,
           a.source_version                       AS version,
           a.source_published_at::date::text      AS date,
           a.id::text                             AS id
    FROM annotation_set a
    WHERE a.source_published_at IS NOT NULL
    UNION ALL
    SELECT 'ontology_snapshot',
           o.obo_version,
           o.obo_version,
           NULLIF(REPLACE(o.obo_version, 'releases/', ''), '')::date::text,
           o.id::text
    FROM ontology_snapshot o
    WHERE o.obo_version LIKE 'releases/%'
    ORDER BY 4
""")

#: What each window reproduces, and how much of it was comparable.
#:
#: ``compared`` travels with ``agreed`` because a claim without its
#: denominator is unreadable: twenty-six of twenty-six and one of one are both
#: "reproduces", and only the first says anything. Newest first, so the frame
#: shows the claim made against the latest bytes of a contract that can be
#: regenerated.
_Q_REPRODUCTIONS = text(
    """
    SELECT rr.evaluation_set_id::text AS evaluation_set_id,
           rr.reference_key           AS reference_key,
           rr.reference_digest        AS reference_digest,
           rr.reference_commit        AS reference_commit,
           rr.compared                AS compared,
           rr.agreed                  AS agreed,
           jsonb_array_length(rr.disagreements) AS disagreements,
           rr.created_at::date::text  AS verified_on
    FROM reference_reproduction rr
    ORDER BY rr.created_at DESC
    """
)


QUERIES: dict[str, TextClause] = {
    "timeline": _TIMELINE,
    "evaluation_sets": _Q_EVALUATION_SETS,
    "accretion": _Q_ACCRETION,
    "query_sets": _Q_QUERY_SETS,
    "substrates": _Q_SUBSTRATES,
    "corpus": _Q_CORPUS,
    "prediction_sets": _Q_PREDICTION_SETS,
    "banks": _Q_BANKS,
    "scoring": _Q_SCORING,
    "results": _Q_RESULTS,
    "panels": _Q_PANELS,
    "candidates": _Q_CANDIDATES,
    "donor_column": _Q_DONOR_COLUMN,
    "artifacts": _Q_ARTIFACTS,
    "feature_selections": _Q_FEATURE_SELECTIONS,
    "floors": _Q_FLOORS,
    "reproductions": _Q_REPRODUCTIONS,
}


#: The parameterised reads. They cannot sit in ``QUERIES`` because that dict is
#: run without arguments, but leaving them unregistered made the read surface
#: wider than the module declared it to be, and a test double built from
#: ``QUERIES`` alone refused a statement the endpoint legitimately issues.
PARAM_QUERIES: dict[str, TextClause] = {}  # populated below, after the statements exist


#: Stored values read under their current names, by read and column: a window built
#: and an accretion table computed before the renaming store the earlier spelling
#: (:mod:`protea.core.earlier_names`).
_CURRENT_NAMES: dict[tuple[str, str], Any] = {
    ("evaluation_sets", "mode"): earlier_names.WINDOW_MODES,
    ("accretion", "regime"): earlier_names.EVIDENCE_REGIMES,
}


def read_record(session: Session) -> dict[str, list[dict[str, Any]]]:
    """Run every read once and return the rows by name.

    Separated from the assembly so the assembly is a pure function of rows and
    can be exercised without a database. A value stored under an earlier name
    reads under its current one (:data:`_CURRENT_NAMES`).
    """
    record = {
        name: [dict(row) for row in session.execute(clause).mappings().all()]
        for name, clause in QUERIES.items()
    }
    for (name, column), names in _CURRENT_NAMES.items():
        for row in record.get(name, []):
            if row.get(column) is not None:
                row[column] = earlier_names.current(names, row[column])
    return record


#: The aspect of every term of one ontology snapshot. Keyed by the GO accession
#: and not by the row id, because the accession is what the ground truth stores
#: and the row id is scoped to a snapshot, so joining on it across releases
#: matches nothing while looking like it matched.
_PIVOT_ASPECTS = text("""
    SELECT go_id, aspect
    FROM go_term
    WHERE ontology_snapshot_id = :snapshot_id
      AND aspect IS NOT NULL
""")


def read_pivot_aspects(session: Session, record: dict[str, list[dict[str, Any]]]) -> dict[str, str]:
    """Map each GO accession to its aspect under the window's own pivot.

    The pivot is the graph the ground truth is expressed in, so it is the only
    snapshot that can say which panel a gained term belongs to. Returns an empty
    mapping when no window is recorded, which the caller reads as a population
    it cannot count rather than one that is zero.
    """
    head = record["evaluation_sets"][0] if record["evaluation_sets"] else None
    snapshot_id = (head or {}).get("pivot_snapshot_id")
    if not snapshot_id:
        return {}
    rows = session.execute(_PIVOT_ASPECTS, {"snapshot_id": snapshot_id}).mappings().all()
    return {str(r["go_id"]): str(r["aspect"]) for r in rows}


def read_timeline(session: Session) -> list[dict[str, Any]]:
    """Every dated release the record holds, annotation and ontology together.

    Rows without a usable date are dropped rather than stacked at one end. A
    release whose publication date was never fetched is not a release that
    happened at an unknown edge of the axis, and placing it there invents a
    position the record does not support.
    """
    return [dict(r) for r in session.execute(_TIMELINE).mappings().all()]


PARAM_QUERIES["pivot_aspects"] = _PIVOT_ASPECTS
