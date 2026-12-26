"""The two supervised heads of rung 10: what each one is, its grid and its constants.

Rung 10 fits a model on a cut's own experimental state that scores every GO term of its
vocabulary from a protein's embedding vector. The vocabulary is fixed by the cut's
ontology alone (:data:`VOCABULARY_RULE`): every live term but the three roots, whether or
not a training member holds it. A term that none of a fit's training proteins holds is a
column of negatives in 10b's training loss, over the proteins labelled in its aspect; 10a
does not fit it, and leaves it at zero weights and the logit of 1e-6, so it scores 1e-6.
Two heads are fitted per cut:

- **10a**, ``per_term_logistic``: one linear layer with a sigmoid per term, the
  literature's logistic regression per GO term (NetGO 3.0's LR-ESM, GOLabeler's LR
  components). Its objective is, per term, the mean binary cross-entropy over the
  proteins labelled in the term's aspect plus one shared L2 penalty on the weights (the
  bias is not penalised); summed over the terms it decomposes term by term, so its
  optimum is the independent per-term regressions; the one joint L-BFGS run that fits it
  shares its steps and its stopping rule among the terms, so where it stops for one term
  depends on the others. It is fitted to convergence with L-BFGS
  (:data:`MAXIMUM_ITERATIONS`, :data:`GRADIENT_TOLERANCE`, a strong Wolfe line search,
  :data:`MAXIMUM_EVALUATIONS` so the iteration bound is what stops a fit that does not
  converge) in double precision, so the gradient tolerance is reachable. The penalty is
  chosen by nested selection from :data:`PENALTY_GRID`; a choice whose pick, on its own
  curve, lies at an edge of the grid ranges over the grid extended by one decade on that
  side, once (:func:`extended_grid`), and the record says so.
- **10b**, ``multilayer_perceptron``: the laboratory's head (``LayerNorm``, a linear layer
  to :data:`HIDDEN_WIDTH`, the exact GELU, dropout :data:`DROPOUT`, a linear layer to the
  terms), trained with AdamW (:data:`LEARNING_RATE`, :data:`WEIGHT_DECAY`) on minibatches
  of :data:`BATCH_SIZE` proteins, its loss the binary cross-entropy over the labelled
  (protein, term) pairs of the batch. Its width and dropout are the head's recorded
  definition, not tuned. The number of epochs is chosen by nested selection: the argmin
  of the inner curve up to :data:`EPOCH_BOUND` epochs; a choice whose argmin, on its own
  curve, is the bound ranges up to twice the bound in the same run, its curve grown
  again to it, once, and the record says so.

Both heads read the same labels (:mod:`protea.core.heads.labels`) and the same shared
folds, and both are chosen on the same loss: the per-label mean binary cross-entropy of
the inner fold ``g(f)`` over the terms the inner fit's training folds hold, the mean over
those labels of each label's mean over the proteins labelled in its aspect. The inner
fold replaces the laboratory's held-out twentieth.

Every constant here is written into ``head.json`` by the cluster stage
(:func:`constants`), so a fitted head names the definition it was fitted under, with the
label rule its training set names and that rule's vocabulary rule. Standard library only:
the platform, the cluster stage and the method runtime image read this one copy.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from typing import Any, Literal

#: The two heads, in the ladder's order (10a, then 10b).
HEAD_KINDS: tuple[str, ...] = ("per_term_logistic", "multilayer_perceptron")
#: A head's kind, as a payload or a record names it.
HeadKind = Literal["per_term_logistic", "multilayer_perceptron"]
#: Each head's place on the ladder.
LADDER_POSITIONS: dict[str, str] = {"per_term_logistic": "10a", "multilayer_perceptron": "10b"}
#: Each head's method code: the native apply's (``apply_supervised_head``), which the
#: image-run method's code extends with ``-container``, and the stem of its weights' name.
METHOD_CODE: dict[str, str] = {
    "per_term_logistic": "per-term-logistic",
    "multilayer_perceptron": "multilayer-perceptron",
}
#: The training population a head's plain method code stands for: every truth member of the
#: cut's photo with a sequence. A head fitted on another population carries that population's
#: name in its code (:func:`method_code`), so two heads of one kind at one cut are two methods.
CANONICAL_POPULATION = "every-experimental-member"
#: The weights kind a fitted head is registered under: its six models in one file.
WEIGHTS_KIND = "supervised_head"
#: The role of the pin a head's applied set names its weights by (``apply_supervised_head``).
#: A head is fitted at each window's cut, so this pin is dated by the cut
#: (``protea.core.operating_point.window_fields.WINDOW_VARYING_PIN_ROLES``).
HEAD_PIN_ROLE = WEIGHTS_KIND.replace("_", "-")

# 10a, the logistic regression per term ---------------------------------------------

#: The shared L2 penalty's candidates, in the declared order (ties go to the first).
PENALTY_GRID: tuple[float, ...] = (1e-6, 1e-5, 1e-4, 1e-3, 1e-2)
#: The factor of one decade, by which a grid extends past an edge its pick fell on.
DECADE = 10.0
#: The most L-BFGS iterations of one fit.
MAXIMUM_ITERATIONS = 500
#: The most evaluations of the objective in one fit, across its line searches: twenty-five
#: per iteration of the bound, the strong Wolfe search's own limit on its steps (a fit
#: takes one to two per iteration), so the iteration bound, not torch's default cap of five
#: evaluations for every four iterations, ends a fit that does not converge.
MAXIMUM_EVALUATIONS = 25 * MAXIMUM_ITERATIONS
#: A fit has converged when no coordinate of the gradient exceeds this in magnitude.
GRADIENT_TOLERANCE = 1e-6
#: The curvature pairs L-BFGS keeps (scipy's default for L-BFGS-B).
HISTORY_SIZE = 10
#: No fit stops on a small change of its loss or its step: the gradient tolerance or the
#: iteration bound ends it.
CHANGE_TOLERANCE = 0.0
#: The line search of every L-BFGS step.
LINE_SEARCH = "strong_wolfe"

# 10b, the multilayer perceptron -------------------------------------------------------

#: The most epochs an inner curve is grown to; a choice whose argmin is the bound ranges
#: up to twice the bound, once.
EPOCH_BOUND = 50
#: The width of the hidden layer.
HIDDEN_WIDTH = 1024
#: The dropout after the activation, active in training only.
DROPOUT = 0.1
#: AdamW's learning rate and weight decay.
LEARNING_RATE = 1e-3
WEIGHT_DECAY = 1e-4
#: Proteins per minibatch.
BATCH_SIZE = 512
#: The layer normalisation's epsilon (torch's default, recorded).
LAYER_NORM_EPSILON = 1e-5

# Both heads ---------------------------------------------------------------------------

#: The seed of every training: the weights' initialisation, the dropout and the order of
#: the minibatches.
SEED = 0
#: Proteins scored at a time when a loss or a score is read.
EVALUATION_ROWS = 4096
#: The aspects, in the order a row of three holds them.
ASPECTS: tuple[str, ...] = ("P", "F", "C")
#: The root of each aspect (:data:`protea.core.term_frequency.ROOT_OF`, which a test holds
#: equal; this module imports nothing of the platform).
ROOT_OF: dict[str, str] = {"P": "GO:0008150", "F": "GO:0003674", "C": "GO:0005575"}
#: The three roots, left out of every vocabulary: every labelled protein holds the root of
#: its aspect, so a root's label says nothing a mask does not.
ROOTS: frozenset[str] = frozenset(ROOT_OF.values())

# The labels ----------------------------------------------------------------------------

#: The label rule every head of this revision is fitted on, as a payload names it.
LABEL_RULE = "own_graph_cut_state"
#: Each label rule's part of a head's method code. The rule every head of the ladder is fitted
#: on adds none; a rule without an entry has no method code, so a head fitted on it is refused.
#: The label rule by evidence group (:mod:`protea.core.heads.evidence_labels`), whose head
#: is applied one block at a time: its method code names the block's group in place of a
#: rule part.
EVIDENCE_LABEL_RULE = "own_graph_cut_state_by_evidence_group"
LABEL_RULE_CODE: dict[str, str] = {LABEL_RULE: "", EVIDENCE_LABEL_RULE: ""}
#: The evidence rule's population without a declared set: every member of the photo with a
#: sequence that holds a label in some evidence group (the author's decision E1).
EVERY_ANNOTATED_MEMBER = "every-annotated-member"
#: Each label rule's canonical population, the one its method code leaves unnamed.
CANONICAL_POPULATION_OF: dict[str, str] = {
    LABEL_RULE: "every-experimental-member",
    EVIDENCE_LABEL_RULE: EVERY_ANNOTATED_MEMBER,
}
#: The label rule in words: what the training set records.
LABEL_RULE_TEXT = (
    "per protein and aspect, the experimental terms of the cut's own annotation set, named "
    "under the cut's own ontology, each experimental NOT term and everything under it taken "
    "out, closed upwards through is_a and part_of inside the aspect "
    "(protea.core.own_graph_frame.end_state at the cut); a protein is labelled in an aspect "
    "when it holds a term there, negative for every term of the vocabulary in that aspect it "
    "does not hold, and masked in an aspect where it holds none"
)

# The vocabulary ------------------------------------------------------------------------

#: The vocabulary rule every head of this revision scores, as a training set names it.
VOCABULARY_RULE = "cut_ontology_live_terms"
#: The vocabulary rule in words: what the training set records.
VOCABULARY_RULE_TEXT = (
    "every live (not obsolete) GO term of the cut's own ontology, the three roots out, "
    "whether or not a training member holds it, with no frequency cut: fixed by the ontology "
    "alone, never by a label, so every fit of a head scores the same terms whatever any fold "
    "holds"
)

#: The vocabulary of a head whose labels are grouped by evidence (one output block per
#: group): per group, the terms its members hold.
GROUPED_VOCABULARY_RULE = "evidence_group_held_terms"
#: The grouped vocabulary rule in words.
GROUPED_VOCABULARY_RULE_TEXT = (
    "per evidence group, in the order of the groups, every live GO term of the cut's own "
    "ontology but the three roots that some training member holds in that group's closed state "
    "at the cut, by GO id: one output block per group, each holding the terms its group names "
    "at the cut, with no frequency cut; a term a group never names is not one of its columns"
)
#: Each label rule's vocabulary rule, as a head's record names the two.
VOCABULARY_RULE_OF: dict[str, str] = {
    LABEL_RULE: VOCABULARY_RULE,
    EVIDENCE_LABEL_RULE: GROUPED_VOCABULARY_RULE,
}
#: The label rules each head is fitted on: the per-term logistic stays on the experimental
#: rule (the author's decision E3 of 2026-12-10), and the multilayer perceptron reads both.
LABEL_RULES_OF: dict[str, tuple[str, ...]] = {
    "per_term_logistic": (LABEL_RULE,),
    "multilayer_perceptron": (LABEL_RULE, EVIDENCE_LABEL_RULE),
}

# The check the apply reproduces ---------------------------------------------------------

#: Members per fold whose scores the cluster stage writes for the apply to reproduce: the
#: first by accession in each fold, so every one of the six models is read.
CHECK_MEMBERS_PER_FOLD = 20
#: The largest difference allowed between the cluster's scores and the apply's.
PARITY_TOLERANCE = 1e-5

#: The names of the six models of one head, in the order the weights hold them: the fold
#: model that excluded each fold, then the full model.
FULL_MODEL = "full"


def fold_model(fold: int) -> str:
    """The name of the fold model trained on every fold but ``fold``."""
    return f"fold-{fold}"


def model_names(count: int) -> tuple[str, ...]:
    """The six models of a head on ``count`` folds: the fold models, then the full model."""
    return (*(fold_model(f) for f in range(count)), FULL_MODEL)


def extended_grid(grid: Sequence[float], low: bool, high: bool) -> tuple[float, ...]:
    """The grid with one decade added below its first point and above its last, as asked."""
    points = list(grid)
    if low:
        points.insert(0, float(f"{points[0] / DECADE:.12g}"))
    if high:
        points.append(float(f"{points[-1] * DECADE:.12g}"))
    return tuple(points)


#: The loss both heads are chosen on, in words, as ``head.json`` records it.
_SELECTION_LOSS = (
    "the per-label mean binary cross-entropy of the inner fold over the terms the inner fit's "
    "training folds hold: per label, the mean over the proteins labelled in its aspect, then "
    "the mean over those labels"
)
#: The loss each head trains on, in words, as ``head.json`` records it.
_TRAINING_LOSS = {
    "per_term_logistic": (
        "per term a training protein holds, the mean binary cross-entropy over the proteins "
        "labelled in its aspect, summed over those terms, plus the penalty; a term no training "
        "protein holds is not fitted and keeps zero weights and the logit of 1e-6"
    ),
    "multilayer_perceptron": (
        "the binary cross-entropy over the batch's labelled pairs, every term of the "
        "vocabulary a column, a term no training protein holds a column of negatives"
    ),
}


def vocabulary_rule_of(kind: str, label_rule: str) -> str:
    """The vocabulary rule of ``label_rule`` (:data:`VOCABULARY_RULE_OF`), refused for an
    unknown head and for a rule the head is not fitted on (:data:`LABEL_RULES_OF`)."""
    if kind not in LABEL_RULES_OF:
        raise ValueError(f"unknown head {kind!r}; the heads are {HEAD_KINDS}")
    if label_rule not in LABEL_RULES_OF[kind]:
        raise ValueError(
            f"the head {kind} is fitted on {', '.join(LABEL_RULES_OF[kind])} only, not on "
            f"{label_rule!r}"
        )
    return VOCABULARY_RULE_OF[label_rule]


def constants(
    kind: str, epoch_bound: int = EPOCH_BOUND, label_rule: str = LABEL_RULE
) -> dict[str, Any]:
    """What ``head.json`` records of a head's definition (the module docstring), with the
    epoch bound the fit grew its curves to (10b), the label rule its training set names and
    that rule's vocabulary rule (:func:`vocabulary_rule_of`). Under the experimental rule
    the record is the one every head of this revision has written."""
    common = {
        "seed": SEED,
        "selection_loss": _SELECTION_LOSS,
        "roots": sorted(ROOTS),
        "label_rule": label_rule,
        "vocabulary_rule": vocabulary_rule_of(kind, label_rule),
        "check_members_per_fold": CHECK_MEMBERS_PER_FOLD,
        "parity_tolerance": PARITY_TOLERANCE,
    }
    if kind == "per_term_logistic":
        return {
            **common,
            "kind": kind,
            "ladder_position": LADDER_POSITIONS[kind],
            "penalty_grid": list(PENALTY_GRID),
            "training_loss": _TRAINING_LOSS[kind],
            "penalty": "the shared L2 penalty times the sum of the squared weights; the bias "
            "is not penalised",
            "edge_extension": (
                "one decade on the side of an edge a choice's own pick lies on, for that "
                "choice, once"
            ),
            "maximum_iterations": MAXIMUM_ITERATIONS,
            "maximum_evaluations": MAXIMUM_EVALUATIONS,
            "gradient_tolerance": GRADIENT_TOLERANCE,
            "history_size": HISTORY_SIZE,
            "change_tolerance": CHANGE_TOLERANCE,
            "line_search": LINE_SEARCH,
            "precision": "float64 in training, the weights stored in float32",
        }
    if kind == "multilayer_perceptron":
        return {
            **common,
            "kind": kind,
            "ladder_position": LADDER_POSITIONS[kind],
            "epoch_bound": epoch_bound,
            "doubling_rule": (
                "a choice whose own argmin is the bound ranges up to twice the bound, its "
                "curve grown again to it in the same run, once"
            ),
            "hidden_width": HIDDEN_WIDTH,
            "activation": "GELU (exact, through the error function)",
            "dropout": DROPOUT,
            "layer_norm_epsilon": LAYER_NORM_EPSILON,
            "optimizer": "AdamW",
            "learning_rate": LEARNING_RATE,
            "weight_decay": WEIGHT_DECAY,
            "batch_size": BATCH_SIZE,
            "training_loss": _TRAINING_LOSS[kind],
            "precision": "float32 in training and in the stored weights",
        }
    raise ValueError(f"unknown head {kind!r}; the heads are {HEAD_KINDS}")


#: The fields of a members' set's declaration (``declare_photo_member_set``) that say which
#: members it chooses, whatever the cut: its flag rule and its sample.
DECLARATION_FIELDS: tuple[str, ...] = ("any_of", "all_of", "none_of", "sample")


def declaration_digest(declaration: Mapping[str, Any]) -> str:
    """The sha256 of a declaration's rule (:data:`DECLARATION_FIELDS`, as canonical JSON, each
    flag list sorted): the same at every cut, while the members it chooses differ."""
    text = json.dumps(_rule(declaration), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode()).hexdigest()


#: The canonical population's declaration: every member entered by truth, no sample.
CANONICAL_DECLARATION: dict[str, Any] = {
    "any_of": ["truth"],
    "all_of": [],
    "none_of": [],
    "sample": None,
}


def _rule(declaration: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "any_of": sorted(declaration.get("any_of") or []),
        "all_of": sorted(declaration.get("all_of") or []),
        "none_of": sorted(declaration.get("none_of") or []),
        "sample": declaration.get("sample") or None,
    }


def population_name(
    members: int,
    experimental_members: int,
    declaration: Mapping[str, Any] | None,
    *,
    canonical_possible: bool = True,
) -> str:
    """The name of a head's training population, read from the rule that declared its set, so
    one rule names one population at every cut (a recipe reads a head across windows opening
    at different cuts, whose members differ).

    With the declaration: the canonical population when the rule is the canonical one
    (:data:`CANONICAL_DECLARATION`; ``canonical_possible`` is false under any rule but the
    experimental one), else ``sample-<size>-<8 hex>`` for a sample and ``members-<8 hex>``
    otherwise, the hex the first eight of :func:`declaration_digest`. Without one (a set
    declared before its job was kept): the canonical population when its members are every
    experimental member of the photo, refused otherwise (``ValueError``), since nothing else
    names its rule."""
    if declaration is None:
        if canonical_possible and members == experimental_members:
            return CANONICAL_POPULATION
        raise ValueError("a population that is not every experimental member needs its declaration")
    if canonical_possible and _rule(declaration) == _rule(CANONICAL_DECLARATION):
        return CANONICAL_POPULATION
    digest = declaration_digest(declaration)[:8]
    sample = declaration.get("sample")
    if sample:
        return f"sample-{int(sample['size'])}-{digest}"
    return f"members-{digest}"


# The embedding base ----------------------------------------------------------------------

#: The embedding configuration a head's plain method code stands for: Ankh base at full
#: length (``ankh_base_full_length``), which reads every residue of a sequence. The author
#: made it the base of the heads and of the nearest-neighbour rungs on 2026-12-11.
CANONICAL_EMBEDDING_BASE = "52f3d682-73fd-5c6b-aac0-dd060c3bb800"
#: Each accepted embedding base's part of a head's method code, by the id of the
#: configuration a head's training set names. The canonical base adds none. A configuration
#: without an entry has no method code, so a head fitted on it is refused rather than named
#: ad hoc: a base is named here before a head fitted on it is applied. Ankh base cut at 1,022
#: tokens (``ankh_base``), the base of the first heads the ladder read, is
#: ``ankh-base-1022-tokens``. The own segment encoder, label-free and free of protein
#: language models, is ``own-segment-encoder-3a7084d93812``, after the configuration its
#: bank is named by: a head over it answers what the representation is worth at one cut
#: when every other input of the fit is held identical.
EMBEDDING_BASE_CODE: dict[str, str] = {
    CANONICAL_EMBEDDING_BASE: "",
    "e7ba37da-c18d-5261-b5b4-49a3093d9d4d": "ankh-base-1022-tokens",
    "74f0649b-87ff-54ad-8b5f-edab17082b73": "own-segment-encoder-3a7084d93812",
}


def method_code(
    kind: str,
    population: str,
    label_rule: str,
    group: str | None = None,
    *,
    embedding_config_id: str,
) -> str:
    """A head's method code: its kind's, then the evidence group of the block applied (a head
    by evidence is one method per group), then its population's name and its label rule's
    part where they are not the rule's canonical ones, then the embedding base it was fitted
    on where that is not the canonical one (:data:`EMBEDDING_BASE_CODE`), so two heads of one
    kind at one cut fitted on two bases are two methods. A label rule or a configuration with
    no entry has no code, and is refused."""
    if label_rule not in LABEL_RULE_CODE:
        raise ValueError(f"the label rule {label_rule!r} has no method code")
    base = EMBEDDING_BASE_CODE.get(str(embedding_config_id))
    if base is None:
        raise ValueError(
            f"the embedding configuration {embedding_config_id} has no accepted base name "
            "(EMBEDDING_BASE_CODE in protea.core.heads.definitions), so a head fitted on it "
            "has no method code"
        )
    if (group is None) != (label_rule != EVIDENCE_LABEL_RULE):
        raise ValueError(
            "a head by evidence group is applied one group's block at a time, and only it"
        )
    parts = [METHOD_CODE[kind]]
    if group is not None:
        parts.append(group.replace("_", "-"))
    if population != CANONICAL_POPULATION_OF[label_rule]:
        parts.append(population)
    if LABEL_RULE_CODE[label_rule]:
        parts.append(LABEL_RULE_CODE[label_rule])
    if base:
        parts.append(base)
    return "-".join(parts)


__all__ = [
    "population_name",
    "declaration_digest",
    "CANONICAL_DECLARATION",
    "DECLARATION_FIELDS",
    "method_code",
    "CANONICAL_EMBEDDING_BASE",
    "EMBEDDING_BASE_CODE",
    "LABEL_RULE_CODE",
    "CANONICAL_POPULATION_OF",
    "EVERY_ANNOTATED_MEMBER",
    "EVIDENCE_LABEL_RULE",
    "CANONICAL_POPULATION",
    "ASPECTS",
    "BATCH_SIZE",
    "CHANGE_TOLERANCE",
    "CHECK_MEMBERS_PER_FOLD",
    "DECADE",
    "DROPOUT",
    "EPOCH_BOUND",
    "EVALUATION_ROWS",
    "FULL_MODEL",
    "GRADIENT_TOLERANCE",
    "HEAD_KINDS",
    "HEAD_PIN_ROLE",
    "HIDDEN_WIDTH",
    "HISTORY_SIZE",
    "LABEL_RULE",
    "LABEL_RULE_TEXT",
    "LADDER_POSITIONS",
    "LAYER_NORM_EPSILON",
    "LEARNING_RATE",
    "LINE_SEARCH",
    "MAXIMUM_EVALUATIONS",
    "MAXIMUM_ITERATIONS",
    "METHOD_CODE",
    "PARITY_TOLERANCE",
    "PENALTY_GRID",
    "ROOTS",
    "ROOT_OF",
    "SEED",
    "VOCABULARY_RULE",
    "VOCABULARY_RULE_TEXT",
    "GROUPED_VOCABULARY_RULE",
    "GROUPED_VOCABULARY_RULE_TEXT",
    "LABEL_RULES_OF",
    "VOCABULARY_RULE_OF",
    "vocabulary_rule_of",
    "WEIGHTS_KIND",
    "WEIGHT_DECAY",
    "HeadKind",
    "constants",
    "extended_grid",
    "fold_model",
    "model_names",
]
