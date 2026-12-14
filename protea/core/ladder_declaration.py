"""Which rung of the literature ladder a reading or a comparison belongs to, declared before the read.

A reading (``read_operating_point``) or a comparison (``compare_paired_panels``)
may carry a ``ladder_declaration``: the rung it belongs to, what it is within the
rung (a reading's variant, a comparison's role), the label that tells it from its
siblings, the stack version for the rungs whose arms read one, and, for a choice's
confirmation, the job that picked the candidate it confirms. The declaration is
written before the read and recorded with the job (its payload, and its result),
so a resolver can find the record of each rung later; nothing about it changes
what the job computes.

**The vocabulary is constant here.** The rungs are the concept cards of the
semantic model that carry a ladder order, in that order (:data:`RUNG_CONCEPTS`);
the roles, the variants and the labels are the names the author accepted with
them. Nothing reads the semantic model at run time: a test pins
:data:`RUNG_CONCEPTS` to the platform's copy of the model
(:mod:`protea.core.semantic_model`, pinned to a release tag), so a rung in the code
and not in the model, or the other way round, fails the build rather than a job; a
rung a later release of the model adds reaches the build when the pin is bumped to
that release.

**What a declaration may say.** A reading names a variant and no role; a
comparison names a role and no variant. Each rung lists, per variant and per role,
the labels it takes (:data:`LABELS`): a variant or role the rung does not list is
refused, a label outside the listed ones is refused, a label is required where the
list names some and refused where it names none. A stack version is required, a
positive integer, exactly for :data:`STACK_VERSION_RUNGS`. A choice's confirmation
names the job of its pick.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from protea.core import earlier_names
from protea.core.calibration.calibration_stratum import SOURCE_KINDS
from protea.core.cut_photo.channels import CHANNELS

#: The rung cards of the semantic model, in ladder order (their ``ladder_order``).
RUNG_CONCEPTS: tuple[str, ...] = (
    "term_frequency",
    "own_annotations",
    "top_hit_identity",
    "homology_vote",
    "nearest_neighbour",
    "neighbourhood_vote",
    "reading_of_an_arm",
    "search_space_transform",
    "recipe_across_language_models",
    "regime_calibration",
    "calibrated_maximum",
    "own_annotation_ranker",
    "supervised_head",
    "reranker_over_sources",
    "copy_refine_generate_reader",
    "count_map",
    "segment_encoder",
    "annotation_world_model",
    "stratum_mixture",
)

#: What a comparison answers, in display order: the rung against its declared
#: reference or its secondary reference; an axis of the ladder; the segment
#: encoder between two lexicons, and between two corpus sizes (its data scale); a
#: choice's confirmation; a sub-source's regime calibration against its per-cell
#: reading; a literature comparator against the recipe rule; a stack version against
#: the previous one; the coverage guarantee's cost; a dry comparison checking an
#: expected axis; a stratum diagnostic; a comparison reported and never adopted.
COMPARISON_ROLES: tuple[str, ...] = (
    "against_reference",
    "against_secondary_reference",
    "axis",
    "lexicon_comparison",
    "data_scale_comparison",
    "choice_confirmation",
    "sub_source_calibration",
    "comparator",
    "against_previous_stack_version",
    "coverage_guarantee_cost",
    "axis_check",
    "diagnostic",
    "reported_only",
)

#: The roles whose verdict line is shown; every other role decides nothing.
ADOPTION_ROLES: tuple[str, ...] = (
    "against_reference",
    "choice_confirmation",
    "sub_source_calibration",
    "comparator",
    "against_previous_stack_version",
)

#: The kind of arm a reading belongs to: a published method's literal, the variant
#: that may enter the recipe, the mirror arm, or any other arm a comparison reads.
READING_VARIANTS: tuple[str, ...] = (
    "literal_variant",
    "recipe_variant",
    "mirror_arm",
    "comparison_arm",
)

#: The rungs whose arms read a stack version, and so declare one.
STACK_VERSION_RUNGS: tuple[str, ...] = (
    "regime_calibration",
    "calibrated_maximum",
    "reranker_over_sources",
)


@dataclass(frozen=True)
class LabelRule:
    """The labels a variant or a role of a rung takes: listed ones, and patterns of built ones.

    A rule that lists none refuses every label; one that lists some requires one.
    """

    labels: tuple[str, ...] = ()
    patterns: tuple[str, ...] = ()

    @property
    def required(self) -> bool:
        return bool(self.labels or self.patterns)

    def admits(self, label: str) -> bool:
        return label in self.labels or any(re.fullmatch(p, label) for p in self.patterns)


_NONE = LabelRule()

#: The breadth levels, the evidence channels (a photo's own, ADR-D59) and the source
#: kinds labels are built from.
_LEVELS = "(experimental|experimental_or_reviewed|plus_curated_inference|every_member)"
_CHANNELS = f"({'|'.join(CHANNELS)})"
_SOURCE_KINDS = f"({'|'.join(SOURCE_KINDS)})"
#: A label read from an embedding configuration's model name: lowercase, other characters as underscores.
_MODEL_LABEL = "[a-z0-9]+(_[a-z0-9]+)*"
#: Rung 4's scorings. ``kernel_fraction`` weighs a donor at distance d by h / (h + d) with
#: goPredSim's h = 0.5; ``kernel_fraction_fitted_bandwidth`` is the same signal under a
#: configuration that names a bandwidth fitted on the fitting windows' labels, with those
#: windows (``params.kernel_fraction``, :mod:`protea.core.operations._kernel_bandwidth`).
_PRESETS = (
    "(embedding_only|vote_fraction|similarity_vote|kernel_fraction"
    "|kernel_fraction_fitted_bandwidth)"
)
_TRANSFORMS = (
    "raw",
    "center",
    "standardize",
    "remove_dominant_directions",
    "whiten",
    "whiten_above_storage_noise",
)
_CALIBRATED_MAXIMUM_COMPARATORS = (
    "identity_weighted_mix",
    "homology_then_neighbour_cascade",
    "convex_mix_per_aspect",
)
_RERANKER_COMPARATORS = ("weighted_vote_by_out_of_fold_average_precision", "consensus")
_RECIPE_CHANNEL_CANDIDATES = (
    "truth",
    "truth_curated",
    "truth_curated_phylogenetic",
    "truth_curated_phylogenetic_orthology_electronic",
    "recipe_channels",
)
_LEXICON_VARIANTS = (
    "lexico_93k_families_permissive",
    "lexico_93k_families_strict",
    "lexico_93k_themes",
    "lexico_final_families_permissive",
)
#: The blocks of a head fitted on the label rule by evidence group
#: (``own_graph_cut_state_by_evidence_group``), one per evidence group in the groups' order
#: (:mod:`protea.core.heads.evidence_labels`). Each block is applied as a method of its own,
#: whose code names the head and then the group (``multilayer-perceptron-truth``), and a
#: reading of a block is labelled by that head and group, spelled with underscores. The
#: multilayer perceptron alone is fitted on that rule, and ``no_data`` rows enter no group,
#: so the per-term logistic has no block and no head has a ``no_data`` one.
_EVIDENCE_GROUP_BLOCKS = (
    "multilayer_perceptron_truth",
    "multilayer_perceptron_curated",
    "multilayer_perceptron_phylogenetic",
    "multilayer_perceptron_orthology_electronic",
    "multilayer_perceptron_reviewed_field_electronic",
    "multilayer_perceptron_signature_electronic",
)

#: Rung 12c's candidates of its choice of term-code sources: one source, or two joined.
_TERM_CODE_SOURCE_CANDIDATES = ("ontology", "typed_relation_profile", "text", "text_and_ontology")
#: Rung 12c's candidates of its choice of the latent prediction loss's weight, 0.25 and 0.
_LATENT_LOSS_WEIGHT_CANDIDATES = ("latent_loss_weight_0_25", "latent_loss_weight_0")

#: Per rung, per variant (a reading) or role (a comparison), the labels it takes.
#: A comparator's reading carries its comparison's label, and a choice's candidate
#: readings carry the labels its pick lists. Rung 11b (copy_refine_generate_reader),
#: designed and not built, lists nothing: the semantic model records no variant, role or
#: label of the ladder declaration for it yet, so every declaration on it is refused until
#: the pull request that builds the method names what it declares.
LABELS: Mapping[str, Mapping[str, LabelRule]] = {
    # A comparison reported and never adopted (``reported_only``) is labelled by what it sets
    # against what: on rungs 0 and 1 the literal against the recipe variant.
    "term_frequency": {
        "literal_variant": LabelRule(("direct",)),
        "recipe_variant": LabelRule(("propagated",)),
        "reported_only": LabelRule(("literal_against_recipe",)),
    },
    "own_annotations": {
        "literal_variant": _NONE,
        "recipe_variant": _NONE,
        "against_reference": _NONE,
        "reported_only": LabelRule(("literal_against_recipe",)),
    },
    "top_hit_identity": {
        "literal_variant": LabelRule(("experimental_truth",)),
        "recipe_variant": _NONE,
        "against_reference": _NONE,
    },
    "homology_vote": {
        "recipe_variant": _NONE,
        # The homology variant's candidates: the top hit's rule (``run_homology_transfer``
        # with rule ``top_hit_identity``, local identity) and the votes' combinations. Over
        # level-1 truth donors the top hit's run is rung 2a's literal set, which the transfer
        # hands back: that candidate is read from rung 2a's reading, whose row refuses a
        # second declaration. ``top_hit_identity`` is declared here only on a run whose
        # donors make a set of its own.
        "comparison_arm": LabelRule(
            ("top_hit_identity",),
            patterns=(
                r"(bitscore_vote|bitscore_identity_vote)_(any_aspect|same_aspect)"
                r"(_hit_cap_100)?(_by_sequence)?",
                f"level_{_LEVELS}",
                f"channel_{_CHANNELS}",
            ),
        ),
        "against_reference": _NONE,
        "axis": LabelRule(
            ("channels",),
            patterns=("breadth_(experimental|experimental_or_reviewed|plus_curated_inference)",),
        ),
        "choice_confirmation": LabelRule(("homology_variant",)),
        "axis_check": LabelRule(("cross_family",)),
    },
    "nearest_neighbour": {
        # ``experimental_truth_depth_3`` is the experimental donors' literal read at three
        # neighbours, its own run, so its key is not the five-neighbour reading's.
        "literal_variant": LabelRule(
            (
                "fantasia",
                "reviewed_experimental_truth",
                "experimental_truth",
                "experimental_truth_depth_3",
            )
        ),
        "recipe_variant": _NONE,
        "mirror_arm": _NONE,
        "comparison_arm": LabelRule(
            ("level_experimental_truth_channel", *_RECIPE_CHANNEL_CANDIDATES),
            patterns=(f"level_{_LEVELS}",),
        ),
        "against_reference": _NONE,
        "axis": LabelRule(("mirror_arm", "level_experimental_truth_channel")),
        "choice_confirmation": LabelRule(("donor_pool_breadth", "recipe_channels")),
        # The FANTASIA literal against ours, the recipe variant.
        "reported_only": LabelRule(("fantasia_literal_against_ours",)),
    },
    # Depth 60 is the depth criterion's contingency: when depth 30 does not suffice, the
    # neighbourhoods are written at depth 60 and the sweep is read again.
    "neighbourhood_vote": {
        "comparison_arm": LabelRule(patterns=(f"depth_(1|2|3|5|10|20|30|60)_{_PRESETS}",)),
        "against_reference": _NONE,
        "choice_confirmation": LabelRule(("depth_and_preset",)),
    },
    "reading_of_an_arm": {
        "comparison_arm": LabelRule(("raw", "percentile_rank", "calibrated")),
        "against_reference": _NONE,
    },
    "search_space_transform": {
        "comparison_arm": LabelRule(_TRANSFORMS),
        "literal_variant": LabelRule(("remove_dominant_directions_fixed_count",)),
        "choice_confirmation": LabelRule(("search_space_transform",)),
        "reported_only": LabelRule(("remove_dominant_directions_fixed_count",)),
        "diagnostic": LabelRule(
            ("identity_band_none", "identity_band_30_to_60", "identity_band_60_to_90")
        ),
    },
    # Rung 6b reads each model raw, labelled by its model, and whitened, the same label with
    # ``_whiten``. A comparison reported only is labelled by the model when it sets the model
    # against Ankh base, and by ``<model label>_whiten_against_raw`` when it sets the model's
    # whitened reading against its raw one: a form the model labels already admit, under a key
    # apart from the bare model's, one for each model read both ways.
    "recipe_across_language_models": {
        "comparison_arm": LabelRule(patterns=(_MODEL_LABEL,)),
        "axis": LabelRule(("reviewed_experimental_against_experimental_donors",)),
        "reported_only": LabelRule(patterns=(_MODEL_LABEL,)),
    },
    "regime_calibration": {
        "comparison_arm": LabelRule(
            ("local", "global"), patterns=(f"{_SOURCE_KINDS}_{_CHANNELS}",)
        ),
        "sub_source_calibration": LabelRule(patterns=(f"{_SOURCE_KINDS}_{_CHANNELS}",)),
        # Three choices: the calibration identity (local or global); the reading of
        # co-annotation from known GO terms (its join and its shrinkage), picked among
        # the calibrations of each reading's sets; and the order within the maps'
        # blocks, a calibration that keeps the raw order within each block
        # (``keep_raw_order_within_blocks``) against the plain one.
        "choice_confirmation": LabelRule(
            ("calibration_identity", "co_annotation_reading", "order_within_blocks")
        ),
    },
    "calibrated_maximum": {
        "recipe_variant": _NONE,
        "comparison_arm": LabelRule(_CALIBRATED_MAXIMUM_COMPARATORS),
        "against_reference": _NONE,
        "comparator": LabelRule(_CALIBRATED_MAXIMUM_COMPARATORS),
        "against_previous_stack_version": _NONE,
        "coverage_guarantee_cost": _NONE,
    },
    "own_annotation_ranker": {
        "recipe_variant": _NONE,
        "against_reference": _NONE,
    },
    # Rung 10: a reading of each head and of each block of a head by evidence group; a
    # comparison against the reference names one of the two heads.
    "supervised_head": {
        "comparison_arm": LabelRule(
            ("per_term_logistic", "multilayer_perceptron", *_EVIDENCE_GROUP_BLOCKS)
        ),
        "against_reference": LabelRule(("per_term_logistic", "multilayer_perceptron")),
    },
    "reranker_over_sources": {
        "comparison_arm": LabelRule(("binary", "lambdarank", *_RERANKER_COMPARATORS)),
        "against_reference": _NONE,
        "choice_confirmation": LabelRule(("reranker_objective",)),
        "comparator": LabelRule(_RERANKER_COMPARATORS),
        "coverage_guarantee_cost": _NONE,
    },
    # Rung 11b, designed and not built.
    "copy_refine_generate_reader": {},
    "count_map": {
        "comparison_arm": LabelRule(_LEXICON_VARIANTS),
        "against_reference": _NONE,
        "against_secondary_reference": _NONE,
        "choice_confirmation": LabelRule(("lexicon_variant",)),
    },
    "segment_encoder": {
        "recipe_variant": _NONE,
        "against_reference": _NONE,
        "lexicon_comparison": _NONE,
        "data_scale_comparison": _NONE,
    },
    # Rung 12c, the annotation world model: its two choices in order (the term-code sources,
    # then the latent prediction loss's weight), each candidate a reading of the world
    # source, and the world source read against the rung's reference.
    "annotation_world_model": {
        "comparison_arm": LabelRule(
            (*_TERM_CODE_SOURCE_CANDIDATES, *_LATENT_LOSS_WEIGHT_CANDIDATES)
        ),
        "against_reference": _NONE,
        "choice_confirmation": LabelRule(("term_code_sources", "latent_loss_weight")),
    },
    # Rung 13, the stratum mixture: a reading of its set, its confirmation against the
    # recipe's final arm, the coverage guarantee's cost when it is applied over it, and one
    # choice, its members (``mixture_members``): mixtures that differ in their members
    # alone, picked on their own out-of-fold images.
    "stratum_mixture": {
        "recipe_variant": _NONE,
        "against_reference": _NONE,
        "choice_confirmation": LabelRule(("mixture_members",)),
        "coverage_guarantee_cost": _NONE,
    },
}


#: Every choice a pick may declare, as its confirmation's label names it, with its rung.
CHOICE_RUNGS: dict[str, str] = {
    label: rung
    for rung, roles in LABELS.items()
    for label in roles.get("choice_confirmation", _NONE).labels
}


def _with_article(word: str) -> str:
    """A role or a variant with its indefinite article, for a refusal message."""
    return f"{'an' if word[:1] in 'aeiou' else 'a'} {word}"


class LadderDeclaration(BaseModel):
    """The rung a reading or a comparison belongs to, and what it is within the rung."""

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    rung: str
    role: str | None = None
    variant: str | None = None
    label: str | None = None
    stack_version: Annotated[int | None, Field(default=None, ge=1)]
    choice_pick_job_id: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _label_under_its_current_name(cls, data: Any) -> Any:
        """A label the author renamed by its content reads under its current name.

        A declaration written before 2026-11-30 may name a literal by the source it
        reproduces (``lafa``, ``cafa5``); :data:`protea.core.earlier_names.LADDER_LABELS`
        holds each with its current name, by rung, and the record keeps the current one.
        """
        if not isinstance(data, Mapping):
            return data
        renamed = earlier_names.LADDER_LABELS.get(str(data.get("rung")), {})
        label = data.get("label")
        if isinstance(label, str) and label in renamed:
            return {**data, "label": renamed[label]}
        return data

    @field_validator("choice_pick_job_id")
    @classmethod
    def _a_job_id(cls, value: str | None) -> str | None:
        """A job id, recorded in its canonical spelling (lower case, hyphenated)."""
        return None if value is None else str(uuid.UUID(value))

    @model_validator(mode="after")
    def _within_its_rung(self) -> LadderDeclaration:
        if self.rung not in RUNG_CONCEPTS:
            raise ValueError(f"unknown rung {self.rung!r}; the rungs are {list(RUNG_CONCEPTS)}")
        if (self.role is None) == (self.variant is None):
            raise ValueError(
                "a declaration names a variant (a reading) or a role (a comparison), never "
                "both and never neither"
            )
        kind = self.role if self.role is not None else self.variant
        assert kind is not None
        vocabulary = COMPARISON_ROLES if self.role is not None else READING_VARIANTS
        if kind not in vocabulary:
            raise ValueError(f"{kind!r} is not one of {list(vocabulary)}")
        rule = LABELS[self.rung].get(kind)
        if rule is None:
            listed = sorted(k for k in LABELS[self.rung] if k in vocabulary)
            raise ValueError(
                f"rung {self.rung!r} has no {kind!r}; what it declares of that kind is {listed}"
            )
        self._label_within(rule, kind)
        self._stack_version_within()
        self._pick_within()
        return self

    def _label_within(self, rule: LabelRule, kind: str) -> None:
        if self.label is None:
            if rule.required:
                raise ValueError(
                    f"{_with_article(kind)} of rung {self.rung!r} names its label (one of "
                    f"{list(rule.labels)}"
                    + (f" or the forms {list(rule.patterns)}" if rule.patterns else "")
                    + ")"
                )
            return
        if not rule.required:
            raise ValueError(
                f"{_with_article(kind)} of rung {self.rung!r} takes no label, not {self.label!r}"
            )
        if not rule.admits(self.label):
            raise ValueError(
                f"{self.label!r} is not a label of {_with_article(kind)} of rung {self.rung!r}: the labels are "
                f"{list(rule.labels)}"
                + (f" and the forms {list(rule.patterns)}" if rule.patterns else "")
            )

    def _stack_version_within(self) -> None:
        takes = self.rung in STACK_VERSION_RUNGS
        if takes and self.stack_version is None:
            raise ValueError(f"rung {self.rung!r} reads a stack version: declare stack_version")
        if not takes and self.stack_version is not None:
            raise ValueError(f"rung {self.rung!r} reads no stack version; drop stack_version")

    def _pick_within(self) -> None:
        confirms = self.role == "choice_confirmation"
        if confirms and self.choice_pick_job_id is None:
            raise ValueError(
                "a choice's confirmation names the job that picked the candidate it confirms "
                "(choice_pick_job_id)"
            )
        if not confirms and self.choice_pick_job_id is not None:
            raise ValueError("choice_pick_job_id belongs to a choice's confirmation only")

    @property
    def is_reading(self) -> bool:
        return self.variant is not None

    @property
    def adopts(self) -> bool:
        """Whether this is a comparison whose verdict line is shown (an adoption role)."""
        return self.role in ADOPTION_ROLES

    def record(self) -> dict[str, Any]:
        """The declaration as the job records it: every key, the unset ones as null."""
        return self.model_dump()


def refuse_unless_reading(declaration: LadderDeclaration | None) -> None:
    """A reading's declaration names a variant; a role belongs to a comparison."""
    if declaration is not None and not declaration.is_reading:
        raise ValueError(
            f"a reading declares a variant, not a role ({declaration.role!r} is a comparison's)"
        )


def refuse_unless_comparison(declaration: LadderDeclaration | None) -> None:
    """A comparison's declaration names a role; a variant belongs to a reading."""
    if declaration is not None and declaration.is_reading:
        raise ValueError(
            f"a comparison declares a role, not a variant ({declaration.variant!r} is a reading's)"
        )


def summary_prefix(payload: Mapping[str, Any], kind: str) -> str:
    """The declared rung, its ``kind`` (a comparison's role, a reading's variant) and label.

    The prefix of a job's one-line summary, read from its stored payload; nothing
    when the payload declares no rung. A label stored under its earlier name reads
    as its current one (:data:`protea.core.earlier_names.LADDER_LABELS`).
    """
    declared = payload.get("ladder_declaration")
    if not isinstance(declared, dict) or not declared.get("rung"):
        return ""
    renamed = earlier_names.LADDER_LABELS.get(str(declared["rung"]), {})
    stored = declared.get("label")
    label = f" {renamed.get(stored, stored)}" if stored else ""
    return f"rung {declared['rung']}, {declared.get(kind)}{label}: "


__all__ = [
    "ADOPTION_ROLES",
    "CHOICE_RUNGS",
    "COMPARISON_ROLES",
    "LABELS",
    "READING_VARIANTS",
    "RUNG_CONCEPTS",
    "STACK_VERSION_RUNGS",
    "LabelRule",
    "LadderDeclaration",
    "refuse_unless_comparison",
    "refuse_unless_reading",
    "summary_prefix",
]
