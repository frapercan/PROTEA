"""The stratum mixture: the members' calibrated probabilities mixed by weights per stratum.

Routing by stratum, as the ladder first named it, is a learned combiner placed after
the closing comparison and before the coverage guarantee. Its score of a (protein,
term) is ``s(p, t) = sum_m w[S(p, a), m] * c_m(p, t)``:

- ``c_m`` is member ``m``'s calibrated, restored probability: its own calibration's
  reading when it has one, otherwise a regime calibration with the cell as its only key
  fitted on the same fitting windows and folds, since an arm's raw score is not a
  probability; 0 when the member wrote no row;
- ``S(p, a)`` is the protein's stratum in the term's aspect, read at t0 only: the t0
  category and the aspect, then the identity band of its closest truth member, then
  its length band, as every reading is stratified (:mod:`.table`);
- ``w`` is on the simplex, fitted per stratum by the information-accretion weighted
  cross-entropy of the mixed score on the members' out-of-fold image, pulled toward the
  parent stratum's weights with a strength chosen in inner folds, a child kept only
  when it lowers the inner-fold loss against inheriting its parent's (:mod:`.fit`).

The hierarchy is restored after mixing, and the mixture declares its own operating
threshold per cell on its own out-of-fold image. Each predicted row is explained by
its stratum, the level and weights that mixed it and its top contributing member
(:mod:`.apply`). The one-member-per-stratum selector is the same fit with one-hot
weights, a diagnostic read on the fitting windows only.

The modules are pure, so the operations (``fit_stratum_mixture``,
``apply_stratum_mixture``) and the method image import them without the database.
"""

from protea.core.stratum_mixture.apply import (
    Mixed,
    explanation,
    mixed_scores,
    path_outside_photo,
    row_explanation,
)
from protea.core.stratum_mixture.fit import (
    ONE_MEMBER_PER_STRATUM,
    SIMPLEX,
    STRENGTHS,
    WEIGHTINGS,
    MixtureFit,
    MixtureInputs,
    MixtureUnfittable,
    fit_mixture,
    mix,
)
from protea.core.stratum_mixture.table import (
    LEVELS,
    RULE_VERSION,
    MixtureTable,
    StratumTree,
    StratumUnreadable,
    key_text,
    leaf_path,
)

__all__ = [
    "LEVELS",
    "ONE_MEMBER_PER_STRATUM",
    "RULE_VERSION",
    "SIMPLEX",
    "STRENGTHS",
    "WEIGHTINGS",
    "Mixed",
    "MixtureFit",
    "MixtureInputs",
    "MixtureTable",
    "MixtureUnfittable",
    "StratumTree",
    "StratumUnreadable",
    "explanation",
    "fit_mixture",
    "key_text",
    "leaf_path",
    "mix",
    "mixed_scores",
    "path_outside_photo",
    "row_explanation",
]
