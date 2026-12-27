"""The payloads of the calibration operations: what a fit reads and what an apply applies.

One shape for every fit: a ``name`` for its weights, the ``fitting_windows``, the
``sources`` it reads (the identity gate's ``sub_sources``, as its document's
``recipe.sub_sources``; each by ``label`` and ``kind``, with the inputs of each window:
one prediction set per fitting window for an unfitted source, or a lower level's
out-of-fold artifact by its weights and the label inside them), the shared ``folds``
(``count`` and ``seed``) and, per fitting window, the information-accretion set its
out-of-fold grid is weighted by (``information_accretion_set_ids``): one table per
window, computed on the window's own graph from a corpus dated at or before its
start. One shape for every apply: the weights applied
(``calibration_weights_id``), the window applied to and its ``inputs`` by label.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from protea.core.calibration.calibration_stratum import SOURCE_KINDS, validate_strata
from protea.core.calibration.maximum import TWO_SOURCE_RULES
from protea.core.contracts.operation import ProteaPayload
from protea.core.cut_photo.channels import CHANNELS
from protea.core.ladder_declaration import CHOICE_RUNGS
from protea.services import model_weights_service as weights_service

SourceKind = Literal[
    "own_annotations",
    "homology_vote",
    "nearest_neighbour",
    "prior",
    "own_annotations_ranked",
    "supervised_head",
    "count_map",
    "co_annotation",
    "world_model",
]
assert tuple(SourceKind.__args__) == SOURCE_KINDS  # type: ignore[attr-defined]

#: A source's channel: an evidence channel of ADR-D59, or the label of the recipe's
#: admitted set for a source not split by channel.
_CHANNEL_LABELS = ("recipe_channels",)

#: A source label: a slug a calibrated set and a stratum key carry.
_LABEL_PATTERN = r"^[a-z0-9][a-z0-9_-]{0,63}$"


def _uuid(value: str, what: str) -> str:
    try:
        return str(uuid.UUID(str(value)))
    except ValueError as exc:
        raise ValueError(f"{what} {value!r} is not a uuid") from exc


class _Strict(BaseModel):
    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")


class Folds(_Strict):
    """The shared fold assignment's count and seed (``ladder-folds-1`` for instance 211)."""

    count: Annotated[int, Field(ge=3, le=20)] = 5
    seed: Annotated[str, Field(min_length=1, max_length=64)]


class FitInputs(_Strict):
    """A source's inputs on the fitting windows: sets per window, or a lower level's artifact."""

    prediction_sets: dict[str, str] | None = None
    out_of_fold_weights_id: str | None = None
    label_in_weights: str | None = None

    @model_validator(mode="after")
    def _one_way(self) -> FitInputs:
        sets = self.prediction_sets is not None
        weights = self.out_of_fold_weights_id is not None
        if sets == weights:
            raise ValueError(
                "a source names its fitting-window inputs one way: prediction_sets (one set per "
                "window) or out_of_fold_weights_id with label_in_weights"
            )
        if weights and self.label_in_weights is None:
            raise ValueError("out_of_fold_weights_id names the label it reads (label_in_weights)")
        if sets and self.label_in_weights is not None:
            raise ValueError("label_in_weights belongs to an out-of-fold input")
        if sets:
            for window, pset in (self.prediction_sets or {}).items():
                _uuid(window, "a fitting window")
                _uuid(pset, "a prediction set")
        else:
            _uuid(str(self.out_of_fold_weights_id), "out_of_fold_weights_id")
        return self


class SourceDeclaration(_Strict):
    """One source a fit reads: its label, its kind, its channel and its fitting-window inputs."""

    label: Annotated[str, Field(pattern=_LABEL_PATTERN)]
    kind: SourceKind
    channel: str | None = None
    fit_inputs: FitInputs

    @field_validator("channel")
    @classmethod
    def _known_channel(cls, value: str | None) -> str | None:
        if value is not None and value not in (*CHANNELS, *_CHANNEL_LABELS):
            raise ValueError(
                f"channel {value!r} is neither an evidence channel {list(CHANNELS)} nor the "
                f"label of an admitted set {list(_CHANNEL_LABELS)}"
            )
        return value


def _distinct_labels(sources: list[SourceDeclaration]) -> list[SourceDeclaration]:
    labels = [s.label for s in sources]
    repeated = sorted({label for label in labels if labels.count(label) > 1})
    if repeated:
        raise ValueError(f"source labels {repeated} are given more than once")
    return sources


class _FitPayload(ProteaPayload, frozen=True):
    """What every fit shares: its name, its fitting windows, its folds, its weighting.

    The sources a fit reads are each fit's own field, checked by :meth:`check_inputs`:
    a regime calibration's ``sources``, the identity gate's ``sub_sources``.
    """

    name: str
    fitting_windows: Annotated[list[str], Field(min_length=1)]
    folds: Folds
    information_accretion_set_ids: Annotated[dict[str, str], Field(min_length=1)]

    @field_validator("name")
    @classmethod
    def _a_weights_name(cls, value: str) -> str:
        return weights_service.validate_name(value)

    @field_validator("fitting_windows")
    @classmethod
    def _distinct_windows(cls, value: list[str]) -> list[str]:
        ids = [_uuid(v, "a fitting window") for v in value]
        if len(set(ids)) != len(ids):
            raise ValueError(f"a fitting window is listed twice: {value}")
        return ids

    @field_validator("information_accretion_set_ids")
    @classmethod
    def _ia_uuids(cls, value: dict[str, str]) -> dict[str, str]:
        return {
            _uuid(window, "a fitting window"): _uuid(ia_set, f"the accretion set of {window}")
            for window, ia_set in value.items()
        }

    def check_inputs(self, sources: list[SourceDeclaration]) -> None:
        """Each source's sets, and the accretion sets, name exactly the fitting windows."""
        windows = set(self.fitting_windows)
        weighted = set(self.information_accretion_set_ids)
        if weighted != windows:
            raise ValueError(
                f"information_accretion_set_ids names windows {sorted(weighted)}, and the fit "
                f"reads {sorted(windows)}: one accretion set per fitting window"
            )
        for source in sources:
            sets = source.fit_inputs.prediction_sets
            if sets is not None and set(sets) != windows:
                raise ValueError(
                    f"source {source.label!r} names sets for windows {sorted(sets)}, and the fit "
                    f"reads {sorted(windows)}: one set per fitting window"
                )


#: The fields that say how a fit runs through a cluster stage, not what it fits.
STAGE_FIELDS: tuple[str, ...] = (
    "export_inputs",
    "fit_dir",
    "record_sha256",
    "reproduces_weights_id",
)


class _StagedFitPayload(_FitPayload, frozen=True):
    """A fit that may run through a cluster stage (:mod:`protea.core.calibration_files`).

    ``export_inputs`` writes the rows the fit would fit on to the store, for a cluster
    stage, and fits nothing. ``fit_dir`` and ``record_sha256``, together, read a cluster
    stage's fit of this payload's export (its folder on the host the job runs on and the
    sha256 of its record) instead of fitting it; ``reproduces_weights_id`` then refuses the
    read, registering nothing, unless it is that fit made on the platform, to the byte.
    """

    export_inputs: bool = False
    fit_dir: str | None = None
    record_sha256: str | None = None
    reproduces_weights_id: str | None = None

    @field_validator("record_sha256", mode="before")
    @classmethod
    def _digest(cls, value: Any) -> str | None:
        if value is None:
            return None
        text = str(value).strip().lower()
        if len(text) != 64 or any(c not in "0123456789abcdef" for c in text):
            raise ValueError("record_sha256 is 64 hexadecimal characters")
        return text

    @field_validator("reproduces_weights_id")
    @classmethod
    def _weights_id(cls, value: str | None) -> str | None:
        return None if value is None else _uuid(value, "reproduces_weights_id")

    @model_validator(mode="after")
    def _one_stage(self) -> _StagedFitPayload:
        if (self.fit_dir is None) != (self.record_sha256 is None):
            raise ValueError(
                "fit_dir and record_sha256 come together: a cluster fit's folder and the "
                "sha256 of its record"
            )
        if self.export_inputs and self.fit_dir is not None:
            raise ValueError(
                "export_inputs writes a fit's inputs and fit_dir reads a cluster's fit of "
                "them: a job does one or the other"
            )
        if self.reproduces_weights_id is not None and self.fit_dir is None:
            raise ValueError(
                "reproduces_weights_id holds a cluster's fit, read with fit_dir and "
                "record_sha256, to a fit made on the platform"
            )
        return self

    def stage_digest(self) -> str:
        """The sha256 of what the fit fits: the payload without its name and stage fields.

        An export, the cluster's fit of it and the read of that fit name the same fit
        when they name the same digest.
        """
        body = self.model_dump(mode="json", exclude={"name", *STAGE_FIELDS})
        encoded = json.dumps(body, sort_keys=True, separators=(",", ":")).encode()
        return hashlib.sha256(encoded).hexdigest()


class FitRegimeCalibrationPayload(_StagedFitPayload, frozen=True):
    """Rungs 5 and 7: the strata, the identity of the bands, the calibrator and the merges.

    ``keep_raw_order_within_blocks`` (false by default) reads every fitted map keeping the
    raw order within its blocks (:mod:`protea.core.calibration.isotonic`): the out-of-fold
    scores, the declared thresholds and every apply read it so, and the merges and the maps
    are the plain fit's. The document's recipe records it only when it is true.
    """

    sources: Annotated[list[SourceDeclaration], Field(min_length=1)]
    strata: Annotated[list[str], Field(min_length=1)]
    identity: Literal["local", "global"] = "local"
    calibrator: Literal["isotonic"] = "isotonic"
    merge: Literal["adjacent_out_of_fold_brier"] = "adjacent_out_of_fold_brier"
    keep_raw_order_within_blocks: bool = False

    @field_validator("sources")
    @classmethod
    def _distinct_sources(cls, value: list[SourceDeclaration]) -> list[SourceDeclaration]:
        return _distinct_labels(value)

    @field_validator("strata")
    @classmethod
    def _known_strata(cls, value: list[str]) -> list[str]:
        return list(validate_strata(value))

    @model_validator(mode="after")
    def _coherent(self) -> FitRegimeCalibrationPayload:
        self.check_inputs(self.sources)
        if "channel" in self.strata:
            silent = [s.label for s in self.sources if s.channel is None]
            if silent:
                raise ValueError(
                    f"strata names the channel and sources {silent} declare none; a source not "
                    "split by channel declares the label of its admitted channel set"
                )
        return self


class FitCalibratedMaximumPayload(_StagedFitPayload, frozen=True):
    """Rungs 8 and 11a: the rule over sub-sources read through their out-of-fold artifacts.

    ``sub_sources`` declares each one as a regime calibration's ``sources`` declares a
    source; the fit's document keeps them as ``recipe.sub_sources``. Rung 8's three
    comparators read one ``homology_vote`` and one ``nearest_neighbour`` sub-source;
    the maximum and rung 11a's two comparators read every sub-source declared.
    """

    sub_sources: Annotated[list[SourceDeclaration], Field(min_length=1)]
    rule: Literal[
        "calibrated_maximum",
        "identity_weighted_mix",
        "homology_then_neighbour_cascade",
        "convex_mix_per_aspect",
        "weighted_vote_by_out_of_fold_average_precision",
        "consensus",
    ] = "calibrated_maximum"

    @field_validator("sub_sources")
    @classmethod
    def _distinct_sub_sources(cls, value: list[SourceDeclaration]) -> list[SourceDeclaration]:
        return _distinct_labels(value)

    @model_validator(mode="after")
    def _coherent(self) -> FitCalibratedMaximumPayload:
        self.check_inputs(self.sub_sources)
        direct = [s.label for s in self.sub_sources if s.fit_inputs.prediction_sets is not None]
        if direct:
            raise ValueError(
                f"sub-sources {direct} name raw sets; the maximum reads each sub-source's "
                "calibrated probabilities through its out-of-fold artifact "
                "(out_of_fold_weights_id)"
            )
        if self.rule in TWO_SOURCE_RULES:
            kinds = sorted(s.kind for s in self.sub_sources)
            if kinds != ["homology_vote", "nearest_neighbour"]:
                raise ValueError(
                    f"{self.rule} combines one homology_vote source and one nearest_neighbour "
                    f"source, not {kinds}"
                )
        return self


class MixtureMember(_Strict):
    """One member of a stratum mixture: its label and its calibrated out-of-fold image.

    The image is a fit's out-of-fold artifact (``out_of_fold_weights_id``) and the label
    inside it: the member's own calibration, the regime calibration fitted for it on the
    same fitting windows and folds, or the trees over the sources, whose artifact holds
    one label, their kind (``reranker_over_sources``).
    """

    label: Annotated[str, Field(pattern=_LABEL_PATTERN)]
    out_of_fold_weights_id: str
    label_in_weights: Annotated[str, Field(min_length=1, max_length=64)]

    @field_validator("out_of_fold_weights_id")
    @classmethod
    def _weights_id(cls, value: str) -> str:
        return _uuid(value, "out_of_fold_weights_id")


class OverMembersPayload(_StagedFitPayload, frozen=True):
    """A fit over calibrated members read through their out-of-fold artifacts.

    Two mechanisms are fitted over the same members and so take the same member block: the
    stratum mixture, which weights them per stratum, and the router, which reads a row's whole
    member vector (:class:`FitStratumMixturePayload`, :class:`FitStratumRouterPayload`).
    """

    members: Annotated[list[MixtureMember], Field(min_length=2)]

    @field_validator("members")
    @classmethod
    def _distinct_members(cls, value: list[MixtureMember]) -> list[MixtureMember]:
        labels = [m.label for m in value]
        repeated = sorted({label for label in labels if labels.count(label) > 1})
        if repeated:
            raise ValueError(f"member labels {repeated} are given more than once")
        return value

    @model_validator(mode="after")
    def _coherent(self) -> OverMembersPayload:
        self.check_inputs([])
        return self


class FitStratumMixturePayload(OverMembersPayload, frozen=True):
    """The stratum mixture: its members, read through their out-of-fold artifacts.

    ``weighting`` is ``simplex`` for the mixture, or ``one_member_per_stratum`` for the
    selector, a diagnostic read on the fitting windows only.
    """

    weighting: Literal["simplex", "one_member_per_stratum"] = "simplex"


class RouterShapePayload(_Strict):
    """What the router is allowed to try: the shape of the boosters, not of the rows.

    The defaults are the values the router was measured at. They are payload fields and not
    constants in the code so that a fit states what it chose and a later fit can choose
    otherwise without an edit to the platform.
    """

    rounds: Annotated[int, Field(ge=1, le=5000)] = 200
    learning_rate: Annotated[float, Field(gt=0.0, le=1.0)] = 0.08
    leaves: Annotated[int, Field(ge=2, le=4096)] = 63
    minimum_rows_per_leaf: Annotated[int, Field(ge=1, le=1_000_000)] = 200
    feature_fraction: Annotated[float, Field(gt=0.0, le=1.0)] = 0.9
    bagging_fraction: Annotated[float, Field(gt=0.0, le=1.0)] = 0.8
    seed: Annotated[int, Field(ge=0)] = 20261226


class FitStratumRouterPayload(OverMembersPayload, frozen=True):
    """The router over the same members the mixture mixes, read per row instead of per stratum.

    It takes no ``weighting``: a router produces no weights. What it produces is one booster per
    fold, which make the out-of-fold image a threshold is declared on, and one over every row,
    which is what an apply reads.
    """

    shape: RouterShapePayload = RouterShapePayload()


class ApplyPayload(ProteaPayload, frozen=True):
    """An apply: the weights applied, the window applied to and its inputs by label.

    ``fitting_window_check`` declares an apply on one of the fit's own fitting windows,
    which is refused otherwise: such a set checks the apply against its fit and is never
    scored there (the evaluator's guard refuses it).
    """

    calibration_weights_id: str
    evaluation_set_id: str
    inputs: Annotated[dict[str, str], Field(min_length=1)]
    fitting_window_check: bool = False

    @field_validator("calibration_weights_id", "evaluation_set_id")
    @classmethod
    def _ids(cls, value: str) -> str:
        return _uuid(value, "an id")

    @field_validator("inputs")
    @classmethod
    def _input_sets(cls, value: dict[str, str]) -> dict[str, str]:
        return {label: _uuid(pset, f"input {label!r}") for label, pset in value.items()}


class ApplyCoverageGuaranteePayload(ProteaPayload, frozen=True):
    """The recipe's last step: the set, the window, the threshold, the reserve and the rule."""

    prediction_set_id: str
    evaluation_set_id: str
    declared_threshold_id: str
    reserve_prediction_set_id: str
    rule: Literal["raise_best_unknown_term_to_declared_threshold"]

    @field_validator(
        "prediction_set_id",
        "evaluation_set_id",
        "declared_threshold_id",
        "reserve_prediction_set_id",
    )
    @classmethod
    def _ids(cls, value: str) -> str:
        return _uuid(value, "an id")

    @model_validator(mode="after")
    def _two_sets(self) -> ApplyCoverageGuaranteePayload:
        if self.prediction_set_id == self.reserve_prediction_set_id:
            raise ValueError("the reserve is another set than the one the guarantee completes")
        return self


class ChoiceCandidate(_Strict):
    """One candidate of a choice: its label and the weights its image is read from."""

    label: Annotated[str, Field(min_length=1, max_length=120)]
    weights_id: str
    label_in_weights: str | None = None

    @field_validator("weights_id")
    @classmethod
    def _weights(cls, value: str) -> str:
        return _uuid(value, "weights_id")


class PickOnFittingWindowsPayload(ProteaPayload, frozen=True):
    """A choice declared before any read: its name, candidates, reference and order.

    ``choice`` is the choice's name, the label its confirmation declares
    (:data:`protea.core.ladder_declaration.CHOICE_RUNGS`).
    """

    choice: str
    candidates: Annotated[list[ChoiceCandidate], Field(min_length=2)]
    reference: str
    order: Annotated[list[str], Field(min_length=2)]

    @field_validator("choice")
    @classmethod
    def _a_choice(cls, value: str) -> str:
        if value not in CHOICE_RUNGS:
            raise ValueError(f"{value!r} is not a choice; the choices are {sorted(CHOICE_RUNGS)}")
        return value

    def choice_declaration(self) -> dict[str, Any]:
        """The choice as declared, in one canonical form whatever order it was listed in.

        Its name; the reference's candidate first, then the others sorted by their
        canonical form (label, weights id spelt canonically, label in the weights); the
        reference; and the declared order, which breaks ties, kept as a field.
        """
        listed = {
            c.label: {
                "label": c.label,
                "weights_id": str(uuid.UUID(c.weights_id)),
                "label_in_weights": c.label_in_weights,
            }
            for c in self.candidates
        }
        others = sorted(
            (found for label, found in listed.items() if label != self.reference),
            key=lambda found: json.dumps(found, sort_keys=True),
        )
        return {
            "choice": self.choice,
            "candidates": [listed[self.reference], *others],
            "reference": self.reference,
            "order": list(self.order),
        }

    def choice_digest(self) -> str:
        """The sha256 of the canonical declaration's JSON: one of the keys "once per choice" reads."""
        blob = json.dumps(self.choice_declaration(), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(blob.encode()).hexdigest()

    @model_validator(mode="after")
    def _declared(self) -> PickOnFittingWindowsPayload:
        labels = [c.label for c in self.candidates]
        if len(set(labels)) != len(labels):
            raise ValueError(f"a candidate label is given twice: {labels}")
        if self.reference not in labels:
            raise ValueError(f"the reference {self.reference!r} is not a candidate of {labels}")
        if sorted(self.order) != sorted(labels):
            raise ValueError(f"the order {self.order} lists every candidate {labels} once")
        if self.order[0] != self.reference:
            raise ValueError("the order lists the reference first")
        return self


__all__ = [
    "ApplyCoverageGuaranteePayload",
    "ApplyPayload",
    "ChoiceCandidate",
    "FitCalibratedMaximumPayload",
    "FitInputs",
    "FitRegimeCalibrationPayload",
    "FitStratumMixturePayload",
    "FitStratumRouterPayload",
    "Folds",
    "MixtureMember",
    "OverMembersPayload",
    "PickOnFittingWindowsPayload",
    "RouterShapePayload",
    "STAGE_FIELDS",
    "SourceDeclaration",
    "SourceKind",
]
