"""The methods this revision's runtime declares, and the files each one's bundle holds.

A declaration is what ``describe`` answers for a method code and what ``build`` checks
a bundle's inputs against: the method's family, whether it explains its predictions,
the device it runs on, and each file its bundle holds, by its path and what it is. A
bundle holds those files and nothing else.

AN IMAGE-RUN METHOD IS A METHOD OF ITS OWN. Its spec's runtime is ``container``, so its
id differs from the native method it reproduces, and its code differs too: the
platform's short name is the code and the instance release, unique among methods
(ADR-D58), so the code that runs a native method's outputs through the image ends in
``-container``. A declaration names the native code it reproduces (``native_code``),
and ``check_method_parity`` (:mod:`.parity`) compares the two sets.

THE DONORS GO IN THE CODE. A native homology transfer keeps its donors in its set's
receipt, so the ladder's arms that differ only in their donors share one native code at
one cut. Through the image the donors are in the bundle, so each such arm is a method of
its own and needs a code of its own (the author's decision on the ADR-D58 question,
2026-11-30): every arm that shares a native code with another arm is named by what its
donors are, ``<rule>-<cut>-<who donates>-<evidence>-container``: the native rule
(the native code without ``homology-``), the knowledge cut the donor set is taken at,
the donors by their breadth (``experimental``, ``experimental-or-reviewed``,
``plus-curated-inference``, ``every-member``) or ``reviewed-experimental`` (the members
both reviewed and experimental), and the evidence channels they donate through
(``truth``, the experimental evidence codes; ``recipe``, the five recipe channels; or one
channel), as in ``top-hit-211-reviewed-experimental-truth-container``. Its declaration
states those donors (:class:`DeclaredDonors`). An arm whose native code no other arm
shares keeps the native code plus ``-container``: every native code says what its method
is (the author, 2026-11-30; the codes it replaced are in :mod:`protea.core.earlier_names`).
:func:`image_declaration` finds the image-run method of a native code and its donors.

A COUNT MAP KEEPS ITS UNITS, ITS LEXICON AND ITS FRAME IN THE CODE. A native count map's
code names its units, its lexicon, the frame its window states t0 in, what a reading
leaves out and the depth (``count-map-<units>-<lexicon>-<frame>-accession-grid``), and
with ``-container`` the longest of them would not fit the 64 characters a compartment's
key gives a code. Its image-run code keeps what tells one map from another at a cut,
``count-map-<units>-<lexicon>-own-graph-container``, and its declaration names the
native code it reproduces, whose reading (the exclusion and the depth) the bundle's
``reading.json`` states and the predict path checks. A second reading of one map at one
cut through the image would need a code of its own.

THE SEGMENT ENCODER'S NEIGHBOURS NAME THEIR ENCODER. Rung 12b's native arm is a
nearest-neighbour search over an embedding configuration, ``jepa-segments/<sha256 of the
encoder's weights>``, whose sets carry no method row. Its image-run code names what the
search reads, in the words of the codes named by their donors:
``jepa-segments-<the sha256's first twelve characters>-<cut>-<who donates>-<evidence>-container``,
and the bundle's ``retrieval.json`` states the search and its reading (30 neighbours per
aspect, the target's own accession out, depth 1, ``embedding_only``).

A REGIME CALIBRATION'S SOURCES ARE METHODS OF THEIR OWN. Rung 7's apply writes one
calibrated set per source of its fit, every one under the fitted method's code,
``regime-calibration-<the first twelve characters of the fit's content digest>``, and each
naming its input by the source's label. Through the image each source is a method of its
own, ``<the fit's code>-<the source's name>-container``, the name being the channel's word
for the homology vote's channel sub-sources (``regime-calibration-60a95e96e3b7-truth-container``).
Its declaration names the fit's code and the source's label (``source_label``), which the
bundle's ``source.json`` must name, and applies the fit's maps (``applies_weights``);
:func:`calibrated_declaration` finds it. A fit is declared by its code, so another fit, or
a source of it this revision does not name, has no image-run method.

THE OWN-ANNOTATION RANKER IS NAMED BY ITS FIT: rung 9's image-run code is the fit's code
plus ``-container`` (:data:`.own_annotation_ranker.CODE`). Each stage fits the ranker again,
after the revision that applies it was built, so :func:`declaration` declares every fit by
that form, not one by one in :data:`DECLARED`, and two fits at one cut are two methods.

``predict`` is the function the image's ``predict`` verb calls for the method: given
the bundle's folder, verified, and the queries (accession to sequence, in the order of
the query file), it yields one row per (protein, term): the protein, the GO id, its
aspect and the score. Each query's rows depend on that query alone. Each method's
predict path reads its bundle's files and calls the one apply its native operation
calls (route step B2): term frequency's vector (:mod:`.term_frequency`), a target's own
annotations (:mod:`.own_annotations`), and the homology transfer's votes
(:mod:`.homology_transfer`); the reading of a count map (:mod:`.count_map`) and the
segment encoder's nearest donor (:mod:`.segment_encoder`), route step B3; a supervised
head's cross-fitted scores (:mod:`.supervised_head`), route step C6; and a regime
calibration's maps over one source's rows (:mod:`.regime_calibration`), route step C2.

THE RESOURCES a method declares are what ``run_method`` gives its container: the
device, the memory ceiling, and on the card the free memory it waits for. They are
ceilings set per method, to be replaced by the peaks a run measures.

Standard library only, but for the predict paths' parquet files (pyarrow, which the
image installs), the count map's reading and a regime calibration's maps (numpy and scipy,
which it installs too) and the segment encoder's search and transfer (protea-method, which
it installs).
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from types import MappingProxyType
from typing import Literal

from protea.core.method_runtime import (
    count_map,
    homology_transfer,
    own_annotation_ranker,
    own_annotations,
    regime_calibration,
    segment_encoder,
    supervised_head,
    term_frequency,
)
from protea.core.method_runtime.contract import BundleRefused

#: One row of a prediction: the protein, the GO id, its aspect and the score.
PredictionRow = tuple[str, str, str, float]
#: A method's predict path: the verified bundle folder and the queries, to its rows.
Predictor = Callable[[Path, Mapping[str, str]], Iterable[PredictionRow]]
#: Where a method runs: on the processor or on the node's card, spelled as an
#: operation's ``resource`` is (``protea.core.operation_spec.Resource``).
Device = Literal["cpu", "gpu"]


@dataclass(frozen=True)
class DeclaredInput:
    """One file of a method's bundle: its path inside the bundle and what it holds."""

    path: str
    about: str


@dataclass(frozen=True)
class DeclaredDonors:
    """The donors an image-run arm's code names: the cut, the donor set's rule, the channels.

    ``cut_release`` is the knowledge cut the donors are taken at (the photo of the donor
    set, or the photo every member belongs to); ``any_of`` and ``all_of`` are the flag
    rule of the donor set (a declared set of the photo's members,
    ``protea.core.cut_photo.members.FlagRule``), both empty for every member, that is, no
    donor set; ``channels`` are the evidence channels the donor policy admits. Kept as
    sets, so two spellings of one rule are one rule.
    """

    cut_release: int
    any_of: frozenset[str] = field(default_factory=frozenset)
    all_of: frozenset[str] = field(default_factory=frozenset)
    channels: frozenset[str] = field(default_factory=frozenset)


@dataclass(frozen=True)
class MethodDeclaration:
    """What the runtime says about one method code (see the module docstring)."""

    code: str
    family: str
    explains: bool
    device: Device
    inputs: tuple[DeclaredInput, ...]
    predict: Predictor | None = None
    #: The container's memory ceiling, in GB.
    memory_gb: int = 4
    #: On the card, the free memory the run waits for, in MiB; None on the processor.
    min_free_card_mib: int | None = None
    #: The native method code this image-run method reproduces; the code without
    #: ``-container`` when not given.
    native_code: str | None = None
    #: The donors its code names, for an arm that shares its native code with others.
    donors: DeclaredDonors | None = None
    #: The weights kind of the native fit whose model the bundle holds, for a method the
    #: image applies in place of a native apply: ``build_method_bundle`` pins the fit's
    #: weights as the weights the method applied, so its sets are read at the fit's
    #: declared thresholds.
    applies_weights: str | None = None
    #: The label of the source whose calibrated set the method reproduces, for a source of
    #: a regime calibration: the fit's sources share its native code, each a method of its own.
    source_label: str | None = None

    @property
    def reproduces(self) -> str:
        """The native method code this image-run method reproduces."""
        return self.native_code or self.code.removesuffix("-container")

    def resources(self) -> dict[str, object]:
        """The ``resources`` block of the ``describe`` document."""
        found: dict[str, object] = {"device": self.device, "memory_gb": self.memory_gb}
        if self.min_free_card_mib is not None:
            found["min_free_card_mib"] = self.min_free_card_mib
        return found

    def document(self) -> dict[str, object]:
        """The method's part of the ``describe`` document."""
        return {
            "method": {
                "code": self.code,
                "family": self.family,
                "runtime": "container",
                "explains": self.explains,
            },
            "inputs": [{"path": i.path, "about": i.about} for i in self.inputs],
            "resources": self.resources(),
        }


#: Rung 0's bundle: the count table its native operation writes as the set's evidence.
_TERM_FREQUENCY_TABLE = DeclaredInput(
    path=term_frequency.COUNT_TABLE,
    about=(
        "The count table of term frequency at the instance cut, as run_term_frequency "
        "writes it for a window that starts there (the set's evidence artifact): per "
        "counted term its GO id, aspect, proteins, the aspect's denominator and its score. "
        "Every query receives each term that has a score."
    ),
)

#: Rung 1's bundle: the targets' own terms, as its native operation writes them.
_OWN_TERMS_TABLE = DeclaredInput(
    path=own_annotations.OWN_TERMS_TABLE,
    about=(
        "Per target of the window the bundle was built for, every term run_own_annotations "
        "writes for it (its reconciled own non-experimental terms at t0 in the admitted "
        "channels, roots, denials and terms the window's pivot lacks out), with its aspect, "
        "the codes of the direct annotations that imply it and its channel mask. A query "
        "receives its own terms, each scored 1; a query the table does not name, none."
    ),
)

#: Rungs 2a and 2b's bundle: what the native operation gathers at the cut for its targets.
_TRANSFER_INPUTS = (
    DeclaredInput(
        path=homology_transfer.RULE_FILE,
        about=(
            "The rule and its variants (rule, identity, denominator, multiplicity, hit_cap), "
            "the self exclusion and, as a record, the donor policy the donors were admitted by."
        ),
    ),
    DeclaredInput(
        path=homology_transfer.HITS_FILE,
        about=(
            "Each target sequence's hits of the cut's homology table, the first hit_cap by "
            "bit score when the rule caps them: query and target md5, fident, alnlen, evalue "
            "and bits."
        ),
    ),
    DeclaredInput(
        path=homology_transfer.DONORS_FILE,
        about=(
            "Each admitted donor's state at t0 by the sequence it donates through: md5, "
            "accession, GO id and aspect, roots out; a donor with no state is not listed."
        ),
    ),
    DeclaredInput(
        path=homology_transfer.SEQUENCES_FILE,
        about=(
            "Per sequence the transfer reads, its length when the rule reads global identity "
            "and its self score when the rule weighs by bit score."
        ),
    ),
)


#: Rung 12a's bundle: what the native count map reads at the cut, for the photo's members.
_COUNT_MAP_INPUTS = (
    DeclaredInput(
        path=count_map.MAP_FILE,
        about=(
            "The count map the native run fitted on the donors alone and registered as "
            "count_map weights, unchanged: per aspect its columns, K (units x terms), N per "
            "unit, the base rates and the strength m."
        ),
    ),
    DeclaredInput(
        path=count_map.READING_FILE,
        about=(
            "How the map is read: its units (themes, or the families of one scope), what a "
            "query's reading leaves out (the donors of its accession, or of its sequence), the "
            "depth (top, or null at the grid floor), and the native method code it reproduces."
        ),
    ),
    DeclaredInput(
        path=count_map.UNITS_FILE,
        about=(
            "Every sequence the bundle holds, by md5, with its units, sorted: the lexicon's "
            "themes of its segments or the families of its cores in the scope, as the photo's "
            "lexicon bank or segment families give them. The sequences of the photo's truth and "
            "superset members and of the targets of the window the bundle was built for; a "
            "query whose sequence is not here receives no row."
        ),
    ),
    DeclaredInput(
        path=count_map.DONORS_FILE,
        about=(
            "Every donor (a truth member with a sequence) with its state at t0, one row per "
            "term that is a column of the map: md5, accession, GO id and aspect. What a query's "
            "reading leaves out when the query is a donor, or shares a donor's sequence."
        ),
    ),
    DeclaredInput(
        path=count_map.DENIALS_FILE,
        about=(
            "Every protein's denied terms at t0 (its NOT terms and their descendants) that are "
            "columns of the map: accession, GO id and aspect."
        ),
    ),
)


#: Rung 12b's bundle: what the native nearest-donor arm reads at the cut, for its donors and
#: its targets.
_SEGMENT_ENCODER_INPUTS = (
    DeclaredInput(
        path=segment_encoder.VECTORS_FILE,
        about=(
            "The encoder's vector of every sequence the bundle reads, by md5, 256 values in half "
            "precision as the photo's embedding bank gives them: each donor's and each held "
            "target's. A query whose sequence has no vector here receives no row."
        ),
    ),
    DeclaredInput(
        path=segment_encoder.DONORS_FILE,
        about=(
            "Every donor's admitted rows: the photo's members with a vector and at least one "
            "positive row in the admitted evidence channels, each row (md5, accession, GO id, "
            "aspect, evidence code, qualifier) as the photo loaded it, not propagated."
        ),
    ),
    DeclaredInput(
        path=segment_encoder.DENIALS_FILE,
        about=(
            "Each held target's denied terms at t0: its NOT terms in the bank's annotation set "
            "and everything under them (accession, GO id, aspect)."
        ),
    ),
    DeclaredInput(
        path=segment_encoder.RETRIEVAL_FILE,
        about=(
            "The search and its reading: the encoder's embedding configuration, the neighbours "
            "searched per aspect, the target's own accession out, the aspects apart, depth 1 "
            "read with the embedding_only arithmetic."
        ),
    ),
)


def _term_frequency(native_code: str) -> MethodDeclaration:
    """Rung 0 through the image: the native variant's count table, the same vector per query."""
    return MethodDeclaration(
        code=f"{native_code}-container",
        family="explainable-units",
        explains=False,
        device="cpu",
        inputs=(_TERM_FREQUENCY_TABLE,),
        predict=term_frequency.predict,
        memory_gb=4,
        native_code=native_code,
    )


def _own_annotations(native_code: str) -> MethodDeclaration:
    """Rung 1 through the image: the targets' own terms, read by accession."""
    return MethodDeclaration(
        code=f"{native_code}-container",
        family="explainable-units",
        explains=False,
        device="cpu",
        inputs=(_OWN_TERMS_TABLE,),
        predict=own_annotations.predict,
        memory_gb=4,
        native_code=native_code,
    )


def _homology_transfer(
    native_code: str, named: str | None = None, donors: DeclaredDonors | None = None
) -> MethodDeclaration:
    """Rungs 2a and 2b through the image: the native rule over the gathered hits and donors.

    ``named`` and ``donors`` name an arm that shares its native code with others: its
    code is ``named``, which says what its donors are, plus ``-container``.
    """
    return MethodDeclaration(
        code=f"{named or native_code}-container",
        family="explainable-units",
        explains=False,
        device="cpu",
        inputs=_TRANSFER_INPUTS,
        predict=partial(homology_transfer.predict, native_code=native_code),
        memory_gb=8,
        native_code=native_code,
        donors=donors,
    )


def _count_map(native_code: str, named: str) -> MethodDeclaration:
    """Rung 12a through the image: the native run's map, read for the photo's members.

    ``named`` keeps the units, the lexicon and the frame of the native code (the module
    docstring); the declaration names the native code, whose exclusion and depth the
    bundle's reading states.
    """
    return MethodDeclaration(
        code=f"{named}-container",
        family="explainable-units",
        explains=False,
        device="cpu",
        inputs=_COUNT_MAP_INPUTS,
        predict=partial(count_map.predict, native_code=native_code),
        memory_gb=16,
        native_code=native_code,
    )


#: Rung 9's bundle: the fit's full model, how it reads the table, the window's candidates
#: with their features at t0, and each candidate term's ancestors.
_RANKER_INPUTS = (
    DeclaredInput(
        path=own_annotation_ranker.BOOSTER_FILE,
        about=(
            "The full model of a fit_own_annotation_ranker, as LightGBM writes it: trees "
            "fitted on the fitting windows only, their leaves, minimum leaf and rounds chosen "
            "by nested selection in the shared folds."
        ),
    ),
    DeclaredInput(
        path=own_annotation_ranker.MODEL_INPUTS_FILE,
        about=(
            "Which column of the table feeds each of the booster's features, in its order, "
            "and the categories of the categorical ones (the t0 category, the aspect, the "
            "organisms the fitting rows hold); as a record, the fit's weights and the "
            "channels its table counts."
        ),
    ),
    DeclaredInput(
        path=own_annotation_ranker.CANDIDATES_FILE,
        about=(
            "Per target of the window the bundle was built for, every own term "
            "run_own_annotations writes for it, with the features of the term and of the "
            "target at the window's t0 (protea.core.own_annotation_ranker.features). A "
            "query receives its own terms, ranked; a query the table does not name, none."
        ),
    ),
    DeclaredInput(
        path=own_annotation_ranker.TERM_ANCESTORS_FILE,
        about=(
            "Each candidate term's ancestors under the window's ontology, itself included, "
            "as the evaluator's parser reads them: the restoration's graph."
        ),
    ),
)


def _own_annotation_ranker(code: str) -> MethodDeclaration:
    """Rung 9: the image applies the model of the fit ``code`` names (the fit writes no set)."""
    return MethodDeclaration(
        code=code,
        family="explainable-units",
        explains=False,
        device="cpu",
        inputs=_RANKER_INPUTS,
        predict=own_annotation_ranker.predict,
        memory_gb=8,
        applies_weights=own_annotation_ranker.APPLIED_KIND,
    )


#: Rung 10's bundle: a head's weights, the vectors its native apply read, their backend.
_SUPERVISED_HEAD_INPUTS: tuple[DeclaredInput, ...] = (
    DeclaredInput(
        path=supervised_head.MODELS_FILE,
        about=(
            "A supervised head as load_head_weights registered it: the five fold models and "
            "the full model, fitted nested in the instance's shared folds on the cut's own "
            "experimental labels, with the vocabulary and the training members' folds the "
            "cross-fitting rule reads."
        ),
    ),
    DeclaredInput(
        path=supervised_head.VECTORS_FILE,
        about=(
            "The stored vector of each sequence the native apply read (every target of the "
            "window, at the photo it opens on) and of each training member, by md5, in half "
            "precision at the configuration's width."
        ),
    ),
    DeclaredInput(
        path=supervised_head.EMBEDDING_FILE,
        about=(
            "The embedding backend the vectors come from: the configuration's id and the "
            "recipe that derives it, the bank's manifest sha256, the width and the transform "
            "(none); the image embeds a sequence the bundle does not hold through it."
        ),
    ),
)


def _supervised_head(kind: str) -> MethodDeclaration:
    """Rung 10: the image applies the head its native apply applies, by the same rule."""
    return MethodDeclaration(
        code=supervised_head.CODES[kind],
        family="embedding-reranker",
        explains=False,
        device="cpu",
        inputs=_SUPERVISED_HEAD_INPUTS,
        predict=supervised_head.predict,
        memory_gb=16,
        applies_weights=supervised_head.APPLIED_KIND,
    )


#: The knowledge cut the ladder's toy windows open at, where each arm's donors are taken.
_DONOR_CUT = 211
#: The five recipe channels (design-final 4.2) in the order of
#: ``protea.core.cut_photo.channels.CHANNELS``, and each one's word in a code (the words the
#: own-annotation codes use; the truth channel is the experimental evidence codes).
_RECIPE_CHANNELS: tuple[str, ...] = (
    "truth",
    "curated",
    "phylogenetic",
    "orthology_electronic",
    "reviewed_field_electronic",
)
_CHANNEL_WORDS: Mapping[str, str] = MappingProxyType(
    {
        "truth": "truth",
        "curated": "curated",
        "phylogenetic": "phylogenetic",
        "orthology_electronic": "orthology",
        "reviewed_field_electronic": "reviewed-field",
    }
)
#: Who donates, by the flag rule of the donor set (any_of, all_of): the members both
#: reviewed and experimental, and the donor pool's breadth levels; every member is no set.
_WHO_DONATES: Mapping[str, tuple[frozenset[str], frozenset[str]]] = MappingProxyType(
    {
        "reviewed-experimental": (frozenset(), frozenset({"truth", "superset"})),
        "experimental": (frozenset({"truth"}), frozenset()),
        "experimental-or-reviewed": (frozenset({"truth", "superset"}), frozenset()),
        "plus-curated-inference": (frozenset({"truth", "superset", "curated"}), frozenset()),
        "every-member": (frozenset(), frozenset()),
    }
)


def _named_by_donors(native_code: str, who: str, channels: tuple[str, ...]) -> MethodDeclaration:
    """An arm that shares its native code: ``<rule>-<cut>-<who donates>-<evidence>-container``."""
    any_of, all_of = _WHO_DONATES[who]
    evidence = "recipe" if channels == _RECIPE_CHANNELS else _CHANNEL_WORDS[channels[0]]
    rule = native_code.removeprefix("homology-")
    donors = DeclaredDonors(_DONOR_CUT, any_of, all_of, frozenset(channels))
    return _homology_transfer(native_code, f"{rule}-{_DONOR_CUT}-{who}-{evidence}", donors)


def configuration_code(model_name: str, donors: DeclaredDonors) -> str:
    """The code a nearest-neighbour arm is read under: its configuration, cut, donors, evidence.

    A nearest-neighbour arm's sets carry no method row: they name an embedding
    configuration, and their receipt the donors. This is the code they are read under, in
    the words of the codes named by their donors: the configuration's model name with its
    weights' sha256 cut to its first twelve characters (``jepa-segments-6ef9e94010ae``),
    the knowledge cut, who donates and the evidence they donate through. Refused for donors
    those words do not name.
    """
    family, _, digest = model_name.partition("/")
    slug = f"{family}-{digest[:12]}" if digest else family
    rule = (donors.any_of, donors.all_of)
    who = next((w for w, flags in _WHO_DONATES.items() if flags == rule), None)
    channels = tuple(c for c in _RECIPE_CHANNELS if c in donors.channels)
    whole = channels == _RECIPE_CHANNELS
    if who is None or len(channels) != len(donors.channels) or (not whole and len(channels) != 1):
        raise BundleRefused(f"no code names the donors {donors} of {model_name}")
    evidence = "recipe" if whole else _CHANNEL_WORDS[channels[0]]
    return f"{slug}-{donors.cut_release}-{who}-{evidence}"


def _segment_encoder(configuration: str) -> MethodDeclaration:
    """Rung 12b through the image: the nearest donor in the encoder's space, at depth 1.

    ``configuration`` is the encoder's embedding configuration, ``jepa-segments/`` and the
    first twelve characters of its weights' sha256 (the module docstring); every member of
    the photo donates, through the five recipe channels.
    """
    donors = DeclaredDonors(_DONOR_CUT, channels=frozenset(_RECIPE_CHANNELS))
    named = configuration_code(configuration, donors)
    return MethodDeclaration(
        code=f"{named}-container",
        family="world-model",
        explains=False,
        device="cpu",
        inputs=_SEGMENT_ENCODER_INPUTS,
        predict=partial(segment_encoder.predict, configuration=configuration),
        memory_gb=16,
        native_code=named,
        donors=donors,
    )


#: Rung 7's bundle: a regime calibration's fit and one source's rows on a window at its t0.
_REGIME_CALIBRATION_INPUTS: tuple[DeclaredInput, ...] = (
    DeclaredInput(
        path=regime_calibration.CALIBRATION_FILE,
        about=(
            "The document of a fit_regime_calibration as its weights store it, unchanged: the "
            "recipe (the strata it keys by) and, per source, its maps (an isotonic step "
            "function per final stratum and the source's own), its channel and the stratum "
            "values its fitting windows held."
        ),
    ),
    DeclaredInput(
        path=regime_calibration.SOURCE_FILE,
        about=(
            "The native method the bundle reproduces (the fit's code) and the label of the "
            "source it applies; as a record, the window, the input set and the fit's weights."
        ),
    ),
    DeclaredInput(
        path=regime_calibration.ROWS_FILE,
        about=(
            "The source's rows on the declared targets of the window the bundle was built for, "
            "as apply_regime_calibration reads them: the input set's scores restored under the "
            "window's ancestry, rows of no aspect left out, each with the route and the identity "
            "band its evidence gives at t0 ('*' for a key the fit does not declare). A query "
            "the table does not name receives no row."
        ),
    ),
    DeclaredInput(
        path=regime_calibration.CATEGORIES_FILE,
        about=(
            "Each target's t0 category (no, limited or partial knowledge) in each aspect, read "
            "from the window's t0 side alone."
        ),
    ),
    DeclaredInput(
        path=regime_calibration.TERM_ANCESTORS_FILE,
        about=(
            "Each term of the rows that the window's ontology holds, with its ancestors, itself "
            "included, as the evaluator's parser reads them: the restoration's graph."
        ),
    ),
)


def regime_calibration_source(native_code: str, label: str, named: str) -> MethodDeclaration:
    """Rung 7 through the image: source ``label`` of the regime calibration ``native_code``.

    ``named`` is the source's name in the code, ``<native code>-<named>-container`` (the
    module docstring). The declaration binds the fit's code and the label, which the
    bundle's ``source.json`` must name, and applies the fit's maps.
    """
    return MethodDeclaration(
        code=f"{native_code}-{named}-container",
        family="embedding-reranker",
        explains=False,
        device="cpu",
        inputs=_REGIME_CALIBRATION_INPUTS,
        predict=partial(regime_calibration.predict, native_code=native_code, label=label),
        memory_gb=8,
        native_code=native_code,
        applies_weights=regime_calibration.APPLIED_KIND,
        source_label=label,
    )


_TOP_HIT = "homology-top-hit"
#: The S2 rule of the ladder (the bit score and global identity vote, any-aspect denominator).
_S2 = "homology-bits-identity"
#: The regime calibration route step C2 fitted on the ladder's three toy fitting windows
#: (fit job cc37f04b, weights a444b9b5, instance 211): the S2 vote of each recipe channel
#: as a source of its own (``homology_vote_<channel>``), keyed by cell, source, channel,
#: route and identity band under local identity.
_HOMOLOGY_CHANNELS_CALIBRATION = "regime-calibration-60a95e96e3b7"

#: Every method this revision's runtime declares one by one, by code (rung 9's by its form):
#: the native arms of rungs 0, 1, 2a and 2b and the count maps of rung 12a that the toy
#: windows of the ladder read, each through the image. The arms of the top hit and of S2
#: differ in their donors, so each is named by what they are; the sources of rung 7's regime
#: calibration share the fit's code, so each is named by its source.
DECLARED: Mapping[str, MethodDeclaration] = MappingProxyType(
    {
        d.code: d
        for d in (
            _term_frequency("term-frequency-direct-reviewed-experimental"),
            _term_frequency("term-frequency-propagated-reviewed-experimental"),
            _term_frequency("term-frequency-propagated-experimental"),
            _own_annotations("own-annotations-nonexp-own-graph"),
            _own_annotations("own-annotations-recipe-channels-own-graph"),
            _named_by_donors(_TOP_HIT, "reviewed-experimental", ("truth",)),
            _named_by_donors(_TOP_HIT, "experimental", ("truth",)),
            _homology_transfer("homology-bits"),
            _named_by_donors(_S2, "experimental", ("truth",)),
            *(
                _named_by_donors(_S2, who, _RECIPE_CHANNELS)
                for who in (
                    "experimental",
                    "experimental-or-reviewed",
                    "plus-curated-inference",
                    "every-member",
                )
            ),
            *(_named_by_donors(_S2, "every-member", (c,)) for c in _RECIPE_CHANNELS),
            _homology_transfer("homology-bits-identity-same-aspect"),
            _homology_transfer("homology-bits-identity-top-100"),
            # Rung 10: the two supervised heads, each the native apply's code plus -container.
            _supervised_head("per_term_logistic"),
            _supervised_head("multilayer_perceptron"),
            # Rung 12a: the count maps the ladder's toy reads (route step A7), by accession
            # at the grid floor on windows of the own-graph frame.
            _count_map(
                "count-map-themes-lexico-93k-own-graph-accession-grid",
                "count-map-themes-lexico-93k-own-graph",
            ),
            _count_map(
                "count-map-families-permissive-lexico-93k-own-graph-accession-grid",
                "count-map-families-permissive-lexico-93k-own-graph",
            ),
            # Rung 12b: the segment encoder pretrained on the full UniRef50 sample (route step
            # A7, the ladder's stage S9b), every member donating through the recipe channels.
            _segment_encoder("jepa-segments/6ef9e94010ae"),
            # Rung 12b: the encoder the route carries into its bundles (segments with their
            # residues, a learned summary and homologous pairs), with the same donors.
            _segment_encoder("jepa-segments/e35a0d966b26"),
            # Rung 7: the five sources of the regime calibration route step C2 fitted, each
            # named by its channel's word.
            *(
                regime_calibration_source(
                    _HOMOLOGY_CHANNELS_CALIBRATION, f"homology_vote_{c}", _CHANNEL_WORDS[c]
                )
                for c in _RECIPE_CHANNELS
            ),
        )
    }
)


def image_declaration(native_code: str, donors: DeclaredDonors | None) -> MethodDeclaration:
    """The image-run method of a native code and the donors a native set read.

    A native code whose arms differ in their donors has one image-run method per donors
    (the module docstring), and ``donors`` picks it; any other has one, whatever the
    donors. Refused when this revision declares none, or none names these donors. The
    sources of a regime calibration are picked by their label
    (:func:`calibrated_declaration`), never here.
    """
    reproducing = [d for d in DECLARED.values() if d.reproduces == native_code]
    candidates = [d for d in reproducing if d.source_label is None]
    if reproducing and not candidates:
        raise BundleRefused(
            f"the native code {native_code!r} is a regime calibration's, whose sources this "
            "revision declares one by one: a calibrated set is exported with the fit it applied "
            "(model_weights_id), and its source's label picks the image-run method"
        )
    plain = [d for d in candidates if d.donors is None]
    if len(plain) == 1 and len(candidates) == 1:
        return plain[0]
    named = [d for d in candidates if d.donors is not None and d.donors == donors]
    if len(named) != 1:
        raise BundleRefused(
            f"this revision's runtime declares {sorted(d.code for d in candidates)} for the "
            f"native code {native_code!r}, and none of them names the donors {donors}: a code "
            "names its donors when its native code's arms differ in them"
        )
    return named[0]


def calibrated_declaration(native_code: str, label: str) -> MethodDeclaration:
    """The image-run method of source ``label`` of the regime calibration ``native_code``.

    Refused when this revision declares none: a fit is declared by its code, each of its
    sources by its label (the module docstring).
    """
    sources = [d for d in DECLARED.values() if d.reproduces == native_code and d.source_label]
    found = [d for d in sources if d.source_label == label]
    if len(found) != 1:
        raise BundleRefused(
            f"this revision's runtime declares no image-run method of source {label!r} of "
            f"{native_code!r}; of that fit it declares the sources "
            f"{sorted(str(d.source_label) for d in sources)}"
        )
    return found[0]


def declaration(code: str) -> MethodDeclaration:
    """The declaration of ``code`` (rung 9's by its form), refused when none is declared."""
    found = DECLARED.get(code)
    if found is None and own_annotation_ranker.CODE.fullmatch(code):
        found = _own_annotation_ranker(code)
    if found is None:
        raise BundleRefused(
            f"this revision's runtime declares no method {code!r}; it declares {sorted(DECLARED)},"
            f" and each fit of the own-annotation ranker as {own_annotation_ranker.CODE.pattern}"
        )
    return found


__all__ = [
    "DECLARED",
    "DeclaredDonors",
    "DeclaredInput",
    "Device",
    "MethodDeclaration",
    "PredictionRow",
    "Predictor",
    "calibrated_declaration",
    "configuration_code",
    "declaration",
    "image_declaration",
    "regime_calibration_source",
]
