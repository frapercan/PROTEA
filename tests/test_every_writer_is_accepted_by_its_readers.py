"""Every writer's output is accepted by every reader it meets: the joins between operations.

A stage of the literature ladder chains operations: one writes a prediction set, a method's
pins or a fit's weights, and the next reads them. Joins like these stopped toy stages hours
into their runs before any test met them: a pin role the check of whose thresholds a set is
read at did not name, a meta key the method seal did not classify, a weights kind a reader
did not take. These tests meet every join at the lists the readers keep, and read what the
writers write from their source (:mod:`tests.helpers.written_by_operations`), so a writer
that adds a role, a key or a kind fails here before a stage meets it.

**Pin roles.** Every role an operation pins is dated by the cut
(:data:`~protea.core.operating_point.window_fields.WINDOW_VARYING_PIN_ROLES`) or the same at
every window of one arm (:data:`WINDOW_CONSTANT_PIN_ROLES`, each with why), and it names the
weights a set applied (:data:`~protea.core.operating_point.declared_for.APPLIED_PIN_ROLES`)
or it does not (:data:`NOT_APPLIED_PIN_ROLES`, each with why).

**The method seal.** One set of each kind, its whole row with every meta key its writer
writes, passes the seal (:mod:`protea.core.method_seal`), and two such sets of one method,
written by two runs, are one method. Every key any other writer writes is classified, and a
set that names neither its query set nor its population is refused.

**Compositions.** Each composition the ladder declaration allows reaches its reader's check
of the weights kind and passes it: a member of the stratum mixture from every earlier rung
whose fit declares thresholds (``fit_stratum_mixture.member_levels``), the coverage guarantee
over every rung that declares its cost (``FINAL_KINDS``), a pick among the fits of every rung
a choice is on (``IMAGE_KINDS``), and the calibration identity among rung 8's maxima
(``identity_image``).

**Known gaps.** A join that no merged change has fixed is a strict expected failure that
names its gap and the draft that fixes it, or says that none does yet. The day the fix
merges the test passes, the strict mark fails the suite, and the mark leaves with the fix.
A gap of unclassified meta keys names the keys exactly: any other key fails as itself.
"""

from __future__ import annotations

import hashlib
import importlib
import json
import uuid
from collections.abc import Callable, Iterable, Mapping
from functools import cache
from types import SimpleNamespace
from typing import Any

import pytest

from protea.core._method_seal_execution_meta import EXECUTION_META
from protea.core.ladder_declaration import CHOICE_RUNGS, LABELS, RUNG_CONCEPTS
from protea.core.method_runtime import methods
from protea.core.method_runtime import own_annotation_ranker as ranker
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_seal import (
    _IDENTITY_META,
    EXECUTION_ONLY_FIELDS,
    CrossedMethodAxes,
    assert_one_axis,
    identity_digest,
    method_identity,
)
from protea.core.operating_point import DECLARING_WEIGHT_KINDS
from protea.core.operating_point.declared_for import APPLIED_PIN_ROLES
from protea.core.operating_point.window_fields import WINDOW_VARYING_PIN_ROLES
from protea.core.operation_catalog import CATALOG
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations.apply_coverage_guarantee import ApplyCoverageGuaranteeOperation
from protea.core.operations.build_method_bundle import applied_pins
from protea.core.operations.fit_stratum_mixture import member_levels
from protea.core.operations.pick_on_fitting_windows import (
    IDENTITY_CHOICE,
    candidate_image,
    identity_image,
)
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from tests.helpers.written_by_operations import (
    Package,
    UnreadWrite,
    argument,
    default_package,
    keys_of_sets_written_by,
    keyword_values,
    layers_of,
    modules_calling,
    modules_writing_meta,
    modules_writing_sets,
    pin_sites,
)
from tests.test_native_writers_write_one_way import WRITERS_META

# ---------------------------------------------------------------------------
# Known gaps
# ---------------------------------------------------------------------------

#: What a gap's reason says when no draft fixes it.
NO_DRAFT = "no draft fixes it yet"


def gap(name: str, why: str, fixed_by: str, raises: type[BaseException]) -> pytest.MarkDecorator:
    """A strict expected failure: the gap ``name``, why its reader refuses, and what fixes it."""
    return pytest.mark.xfail(strict=True, raises=raises, reason=f"gap {name}: {why}; {fixed_by}")


def params(values: Iterable[str], gaps: Mapping[str, pytest.MarkDecorator]) -> list[Any]:
    """``values`` as parameters, each known gap's value marked; a mark for no value is refused,
    so a gap cannot pass by losing its parameter."""
    ordered = sorted(values)
    stray = sorted(set(gaps) - set(ordered))
    if stray:
        raise ValueError(f"gap marks name values that are not parameters: {stray}")
    return [pytest.param(value, marks=gaps.get(value, ()), id=value) for value in ordered]


def edited(module: str, *changes: tuple[str, str]) -> Package:
    """The package with ``module``'s text changed, each text it replaces found exactly once."""
    text = default_package().text(module)
    for old, new in changes:
        assert text.count(old) == 1, f"{module} no longer holds {old!r} once"
        text = text.replace(old, new)
    return Package({module: text})


# ---------------------------------------------------------------------------
# What a reader is handed
# ---------------------------------------------------------------------------


def weights_of(kind: str, blob: bytes = b"") -> SimpleNamespace:
    """A weights row of ``kind``, as a reader is handed one, registered for ``blob``."""
    return SimpleNamespace(
        id=uuid.uuid4(),
        kind=kind,
        sha256=hashlib.sha256(blob).hexdigest(),
        uri=f"memory://{kind}/{uuid.uuid4()}",
    )


def stored_fit(kind: str, document: Mapping[str, Any]) -> tuple[SimpleNamespace, bytes]:
    """A fit of ``kind`` and the bytes of its document, as the store holds them."""
    blob = json.dumps({"kind": kind, **document}).encode()
    return weights_of(kind, blob), blob


def registered_fit(kind: str) -> records.Registered:
    """A fit of ``kind`` with the least document its fitted method is spelled from."""
    document = {
        "kind": kind,
        "instance": {"release": 211, "ontology_snapshot_id": str(uuid.uuid4())},
        "recipe": {},
    }
    return records.Registered(weights_of(kind), document)  # type: ignore[arg-type]


class Rows:
    """A session that holds some weights rows and nothing else."""

    def __init__(self, *weights: SimpleNamespace) -> None:
        self.weights = {str(row.id): row for row in weights}

    def get(self, _model: object, row_id: object) -> SimpleNamespace | None:
        return self.weights.get(str(row_id))


class BytesReached(Exception):
    """The reader asked the store for bytes it does not hold: its checks so far had passed."""


class Store:
    """A store that holds some fits' documents and reports every other read, so a test sees
    how far a reader got."""

    def __init__(self, *held: tuple[SimpleNamespace, bytes]) -> None:
        self.blobs = {weights.uri: blob for weights, blob in held}

    def get(self, uri: str) -> bytes:
        if uri not in self.blobs:
            raise BytesReached(uri)
        return self.blobs[uri]


def bundle_pins(kind: str) -> tuple[Any, ...]:
    """The pins an image-run method that applies a fit of ``kind`` writes beside its bundle."""
    weights = weights_of(kind)
    declared = SimpleNamespace(code=f"{kind}-image", applies_weights=kind)
    named = SimpleNamespace(refs=[f"model_weights:{weights.id}"])
    return applied_pins(Rows(weights), declared, [named])  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Pin roles
# ---------------------------------------------------------------------------

#: The calls a fit reaches the spec of its fitted method through, by the parameter of each
#: that names its kinds: registered by its fit, or read by an apply or an export.
FIT_KIND_PARAMETERS: dict[Callable[..., Any], str] = {
    records.register_fit: "kind",
    records.read_fit: "kinds",
}


def fitted_method_kinds(package: Package | None = None) -> set[str]:
    """The weights kinds a fitted method is spelled for (``records.fitted_spec``).

    The fit each call is given is followed through every name and parameter it passes to
    where it was registered or read, and the kinds are read there, wherever they are
    spelled; a fit that reaches the spec any other way, or a kind that is computed, is
    refused (:class:`~tests.helpers.written_by_operations.UnreadWrite`).
    """
    package = package or default_package()
    kinds: set[str] = set()
    for reading, call in package.calls_of(records.fitted_spec):
        given = argument(reading, call, records.fitted_spec, "registered")
        for origin, value in reading.origins(given):
            source = origin.callee(value)
            if source not in FIT_KIND_PARAMETERS:
                raise origin.refuse(
                    value, "a fit that reaches fitted_spec neither registered nor read"
                )
            kinds |= origin.strings_of(argument(origin, value, source, FIT_KIND_PARAMETERS[source]))
    return kinds


def bundle_applied_kinds() -> set[str]:
    """Every weights kind an image-run method the runtime declares applies (``applies_weights``)."""
    return {
        kind
        for module in modules_calling(frozenset({"MethodDeclaration"}))
        for kind in keyword_values(module, "applies_weights")
        if kind is not None
    }


def roles_of_fitted_methods() -> set[str]:
    """The role each fitted method pins its weights under."""
    roles: set[str] = set()
    for kind in fitted_method_kinds():
        roles |= {pin.role for pin in records.fitted_spec(registered_fit(kind)).pins}
    return roles


def roles_of_bundles() -> set[str]:
    """The role each image-run method pins the fit it applies under."""
    return {pin.role for kind in bundle_applied_kinds() for pin in bundle_pins(kind)}


#: Every pin site whose role is computed from what it is given, with the roles it writes.
COMPUTED_PIN_SITES: dict[tuple[str, str], Callable[[], set[str]]] = {
    ("protea.core.operations._calibration_records", "fitted_spec"): roles_of_fitted_methods,
    ("protea.core.operations.build_method_bundle", "applied_pins"): roles_of_bundles,
    # A method row's spec is the pins the row stores, each written by one of the sites here.
    ("protea.infrastructure.orm.models.method.method", "Method.spec"): set,
}


@cache
def written_pin_roles() -> dict[str, tuple[str, ...]]:
    """Every pin role an operation writes, with the functions that write it."""
    found: dict[str, set[str]] = {}
    for site in pin_sites():
        computed = COMPUTED_PIN_SITES.get((site.module, site.function), set)
        for role in {site.role} if site.role is not None else computed():
            found.setdefault(role, set()).add(f"{site.module}.{site.function}")
    return {role: tuple(sorted(where)) for role, where in sorted(found.items())}


_FITTED_ONCE = "a fit's weights: fitted once on its fitting windows and applied at every window"
#: The pin roles that are the same at every window of one arm, each with why. A role neither
#: here nor dated by the cut would be compared across windows without anyone having said so.
WINDOW_CONSTANT_PIN_ROLES: dict[str, str] = {
    "lexicon": "the lexicon's weights, trained once without labels: every window reads one lexicon",
    "lexicon-bank": (
        "one lexicon's codes over the members of several photos: an arm reads one bank at "
        "every window it covers"
    ),
    "embedding-bank": (
        "one configuration's vectors over the members of several photos: an arm reads one "
        "bank at every window it covers"
    ),
    "calibration-input": (
        "a lower level's fit that a fit read, itself fitted once and read at every window"
    ),
    "declared-threshold": (
        "the fit whose declared thresholds the guarantee completed a set at, one fit at every "
        "window"
    ),
    **dict.fromkeys(
        (
            "regime-calibration",
            "calibrated-maximum",
            "own-annotation-ranker",
            "reranker-over-sources",
            "stratum-mixture",
        ),
        _FITTED_ONCE,
    ),
}

#: The roles the window fields list as dated by the cut that no operation pins yet, with why.
VARYING_AHEAD_OF_A_WRITER: dict[str, str] = {
    "donor-set": "listed with the window fields (#1318) for a method that pins its donor set",
    "space-statistics": (
        "listed with the window fields (#1318) for a method that pins its search space's statistics"
    ),
}

#: The pin roles that name no weights a set applied, each with why.
NOT_APPLIED_PIN_ROLES: dict[str, str] = {
    "photo": "the cut photo a native method read: data, with no thresholds",
    "homology-table": "the homology search's hits at the window's photo: data",
    "homology-self-scores": "each query's homology score against itself: data",
    "lexicon": "label-free weights, which declare no threshold",
    "lexicon-bank": "label-free codes: data",
    "segment-families": "label-free segment families: data",
    "count-map": "a count map's weights, which declare no threshold",
    "supervised-head": "a head's weights, which declare no threshold",
    "embedding-bank": "stored vectors: data",
    "calibration-input": (
        "a lower level that a fit read: a fit's set is not read at a sub-source's thresholds"
    ),
    "bundle": (
        "a method's packaged inputs; the fit a bundle applies is pinned beside it under its "
        "own role"
    ),
}

BUNDLE_DATED_BY_ITS_WINDOW = gap(
    "bundle-dated-by-its-window",
    "a method bundle is built at its window's instance from inputs dated by that window's t0 "
    "(build_method_bundle), and its root covers inputs.json, which records the instance, so "
    "one image-run arm at two windows pins two bundles, which the window fields compare since "
    "they do not list the role as dated by the cut; latent, since no reader pools an "
    "image-run arm's sets across windows yet",
    "no draft fixes it yet: #1453 lists the role, on hold, since ingested image-run sets also "
    "carry producer and predictions_sha256, and some codes state settings only in their bundle",
    AssertionError,
)

TREES_NOT_APPLIED = gap(
    "trees-at-their-declared-thresholds",
    "the trees' fitted method pins their weights as reranker-over-sources, which "
    "APPLIED_PIN_ROLES does not name, so a set of the trees is refused at the thresholds its "
    "own fit declared",
    "fixed by draft #1447",
    AssertionError,
)

BUNDLE_ROLE_SPELLING = gap(
    "bundle-role-spelling",
    "build_method_bundle pins a stratum mixture's weights as stratum-mixture-weights, the kind "
    "spelled with hyphens, where the mixture's fitted method pins them as stratum-mixture, the "
    "role the readers look for; latent, since no image-run method applies a mixture yet",
    "fixed by draft #1447",
    AssertionError,
)


def test_every_pin_role_computed_at_its_site_is_enumerated_here() -> None:
    computed = {(site.module, site.function) for site in pin_sites() if site.role is None}
    assert computed == set(COMPUTED_PIN_SITES)


def test_the_reading_finds_roles_pinned_at_constant_and_at_computed_sites() -> None:
    # An anchor for the reading: roles pinned at a constant site and at both computed sites.
    written = written_pin_roles()
    assert {"photo", "count-map", "supervised-head", "bundle", "calibration-input"} <= set(written)
    assert written["regime-calibration"] == (
        "protea.core.operations._calibration_records.fitted_spec",
        "protea.core.operations.build_method_bundle.applied_pins",
    )


def test_the_kinds_of_fitted_methods_are_read_where_each_fit_is_registered_or_read() -> None:
    # An anchor for the reading: every fit that writes a fitted method, by its fit and by the
    # applies that open it, the shared opener's callers and the export's included.
    assert fitted_method_kinds() == {
        "regime_calibration",
        "calibrated_maximum",
        "reranker_over_sources",
        "stratum_mixture_weights",
    }


def test_a_fits_kind_is_read_however_its_module_spells_it() -> None:
    # Spelled in the call, not by a constant named KIND: the kind is still found.
    module = "protea.core.operations.fit_reranker_over_sources"
    spelled = edited(
        module,
        (
            "records.register_fit(session, store, KIND, document, artifact)",
            'records.register_fit(session, store, "reranker_over_sources", document, artifact)',
        ),
    )
    assert fitted_method_kinds(spelled) == fitted_method_kinds()


def test_a_fits_kind_the_reading_cannot_spell_is_refused_with_its_file_and_line() -> None:
    module = "protea.core.operations.fit_reranker_over_sources"
    computed = edited(
        module,
        (
            "records.register_fit(session, store, KIND, document, artifact)",
            'records.register_fit(session, store, document["kind"], document, artifact)',
        ),
    )
    with pytest.raises(
        UnreadWrite, match=r"^protea/core/operations/fit_reranker_over_sources\.py:\d+: "
    ):
        fitted_method_kinds(computed)


@pytest.mark.parametrize(
    "role", params(written_pin_roles(), {"bundle": BUNDLE_DATED_BY_ITS_WINDOW})
)
def test_every_pin_role_is_dated_by_the_cut_or_the_same_at_every_window(role: str) -> None:
    varying = role in WINDOW_VARYING_PIN_ROLES
    constant = role in WINDOW_CONSTANT_PIN_ROLES
    assert varying != constant, (
        f"pin role {role!r}, written by {written_pin_roles()[role]}, is "
        + (
            "both dated by the cut and listed as the same at every window"
            if varying
            else "neither dated by the cut (window_fields.WINDOW_VARYING_PIN_ROLES) nor listed "
            "as the same at every window (WINDOW_CONSTANT_PIN_ROLES)"
        )
    )


def test_the_window_lists_name_only_roles_an_operation_writes() -> None:
    written = set(written_pin_roles())
    assert set(WINDOW_VARYING_PIN_ROLES) - written == set(VARYING_AHEAD_OF_A_WRITER)
    assert set(WINDOW_CONSTANT_PIN_ROLES) - written == set()


@pytest.mark.parametrize(
    "role", params(written_pin_roles(), {"reranker-over-sources": TREES_NOT_APPLIED})
)
def test_every_pin_role_names_weights_a_set_applied_or_says_why_not(role: str) -> None:
    applied = role in APPLIED_PIN_ROLES
    not_applied = role in NOT_APPLIED_PIN_ROLES
    assert applied != not_applied, (
        f"pin role {role!r}, written by {written_pin_roles()[role]}, is "
        + (
            "both applied and listed as not applied"
            if applied
            else "neither applied (declared_for.APPLIED_PIN_ROLES) nor listed as not applied "
            "(NOT_APPLIED_PIN_ROLES)"
        )
    )


def test_the_applied_lists_name_only_roles_an_operation_writes() -> None:
    written = set(written_pin_roles())
    assert set(APPLIED_PIN_ROLES) - written == set()
    assert set(NOT_APPLIED_PIN_ROLES) - written == set()


def test_no_fit_that_declares_thresholds_is_pinned_under_a_role_listed_as_not_applied() -> None:
    fitted = {records.method_name_of_kind(kind) for kind in DECLARING_WEIGHT_KINDS}
    assert fitted & set(NOT_APPLIED_PIN_ROLES) == set()


@pytest.mark.parametrize(
    "kind", params(DECLARING_WEIGHT_KINDS, {"stratum_mixture_weights": BUNDLE_ROLE_SPELLING})
)
def test_a_fit_and_a_bundle_pin_a_kinds_weights_under_one_role(kind: str) -> None:
    (fitted,) = records.fitted_spec(registered_fit(kind)).pins
    (bundled,) = bundle_pins(kind)
    assert bundled.role == fitted.role


# ---------------------------------------------------------------------------
# The method seal
# ---------------------------------------------------------------------------

#: The kinds of set the ladder's stages write through a native writer, an apply or an image
#: run, by the module that writes each.
SET_KINDS: dict[str, str] = {
    "term frequency": "protea.core.operations.run_term_frequency",
    "own annotations": "protea.core.operations.run_own_annotations",
    "homology transfer": "protea.core.operations.run_homology_transfer",
    "co-annotation": "protea.core.operations.run_co_annotation",
    "regime calibration": "protea.core.operations.apply_regime_calibration",
    "calibrated maximum": "protea.core.operations.apply_calibrated_maximum",
    "supervised head": "protea.core.operations.apply_supervised_head",
    "trees over the sources": "protea.core.operations.apply_reranker_over_sources",
    "count map": "protea.core.operations.run_count_map",
    "stratum mixture": "protea.core.operations.apply_stratum_mixture",
    "coverage guarantee": "protea.core.operations.apply_coverage_guarantee",
    "method bundle": "protea.core.operations.ingest_method_predictions",
}

#: The writers whose meta this reading does not follow, each with where its keys are classified.
READ_ELSEWHERE: dict[str, str] = {
    "protea.core.operations.predict_go_terms._coordinator": (
        "the run's receipt (run_receipt), classified key by key in "
        "tests/test_a_comparison_declares_its_axis.py, and an exact search's receipt block, a "
        "method of the search object"
    ),
}

#: Every other module that writes into a set's meta: the writing layers, the scorer, the
#: InterPro path.
OTHER_WRITERS: list[str] = sorted(
    set(modules_writing_meta()) - set(SET_KINDS.values()) - set(READ_ELSEWHERE)
)

#: The meta keys the method seal classifies, as identity or as execution.
CLASSIFIED_META: frozenset[str] = frozenset(_IDENTITY_META) | frozenset(EXECUTION_META)

INTERPRO = "protea.core.operations.predict_go_terms_from_interpro"

#: The meta keys a known gap leaves unclassified, exactly, by the module that writes them.
UNCLASSIFIED_BY_A_GAP: dict[str, frozenset[str]] = {
    SET_KINDS["trees over the sources"]: frozenset({"information_accretion_set"}),
    INTERPRO: frozenset(
        {"interpro_mapping_source_version", "ipr_release_floor", "ipr_releases_seen", "pending"}
    ),
}


class UnclassifiedKeys(AssertionError):
    """A known gap's meta keys, which the method seal classifies as neither identity nor
    execution; any other unclassified key fails as a plain assertion."""


def refuse_unclassified(module: str, keys: Iterable[str]) -> None:
    """Pass when every key is classified; a gap's exact keys raise :class:`UnclassifiedKeys`,
    so its strict mark holds them, and any other unclassified key fails as itself."""
    stray = set(keys) - CLASSIFIED_META
    known = UNCLASSIFIED_BY_A_GAP.get(module, frozenset())
    assert not stray or stray == known, (
        f"{module} writes meta keys the method seal does not classify: {sorted(stray)}"
        + (f", where its gap names {sorted(known)}" if known else "")
    )
    if stray:
        raise UnclassifiedKeys(f"{module}: {sorted(stray)}")


TREES_UNSEALED = gap(
    "trees-at-their-declared-thresholds",
    "apply_reranker_over_sources writes information_accretion_set, which the method seal "
    "classifies as neither identity nor execution, so every comparison and every apply that "
    "reads a set of the trees refuses it",
    "fixed by draft #1447",
    UnclassifiedKeys,
)

_INTERPRO_WHY = "No rung of the ladder reads an InterPro set"

INTERPRO_UNCLASSIFIED = gap(
    "interpro-set-unsealed",
    "predict_go_terms_from_interpro writes interpro_mapping_source_version, ipr_release_floor "
    "and ipr_releases_seen, and pending while its run is unfinished, which the method seal "
    f"classifies as neither identity nor execution. {_INTERPRO_WHY}",
    NO_DRAFT,
    UnclassifiedKeys,
)

INTERPRO_UNRECORDED = gap(
    "interpro-set-unsealed",
    "predict_go_terms_from_interpro writes its set without new_prediction_set, so its meta "
    "records neither code_revision nor dependency_revisions, which the method seal requires "
    f"of every set it compares (MUST_BE_RECORDED). {_INTERPRO_WHY}",
    NO_DRAFT,
    CrossedMethodAxes,
)


def whole_row(keys: Iterable[str], query_set_id: str | None = None) -> dict[str, Any]:
    """A set's whole row as the seal reads it: every column, ``keys`` in its meta, and the
    query set it names its proteins by, if any; else its meta's population must name them."""
    row = {column.name: f"<{column.name}>" for column in PredictionSet.__table__.columns}
    meta = {key: f"<{key}>" for key in sorted(keys)}
    return {**row, "method_id": str(uuid.uuid4()), "query_set_id": query_set_id, "meta": meta}


def another_run(row: Mapping[str, Any]) -> dict[str, Any]:
    """The same method's set written by another run: every execution field holds another value."""

    def again(name: str, value: Any) -> Any:
        return f"{value} again" if name in EXECUTION_ONLY_FIELDS else value

    columns = {name: again(name, value) for name, value in row.items() if name != "meta"}
    return {**columns, "meta": {key: again(key, value) for key, value in row["meta"].items()}}


def test_every_module_that_writes_a_set_is_read_here() -> None:
    writers = set(modules_writing_meta())
    assert set(modules_writing_sets()) - writers == set()
    assert set(SET_KINDS.values()) - writers == set()
    assert set(READ_ELSEWHERE) - writers == set()
    layers = set().union(*(layers_of(module) for module in SET_KINDS.values()))
    assert layers - set(OTHER_WRITERS) == set()


@pytest.mark.parametrize("module", sorted(READ_ELSEWHERE))
def test_a_writer_read_elsewhere_is_one_this_reading_refuses(module: str) -> None:
    # The reading refuses what it cannot follow; a writer it learns to follow leaves the list.
    with pytest.raises(UnreadWrite):
        keys_of_sets_written_by(module)


@pytest.mark.parametrize("writer", sorted(set(WRITERS_META) - {"every native set"}))
def test_the_reading_finds_every_key_a_native_writer_is_listed_with(writer: str) -> None:
    # An anchor for the reading: what the hand list of the native writers names, it finds.
    listed = WRITERS_META[writer] | WRITERS_META["every native set"]
    found = keys_of_sets_written_by(f"protea.core.operations.{writer}")
    assert listed - found == set()


def test_the_reading_follows_a_meta_through_the_functions_it_is_handed_to() -> None:
    # An anchor for the reading: an apply's own keys reach its set through the shared
    # applied_rows, the writing layers add theirs, and the guarantee's through delivered_rows.
    mixture, guarantee = SET_KINDS["stratum mixture"], SET_KINDS["coverage guarantee"]
    assert layers_of(mixture) == {
        "protea.core.operations._calibration_apply",
        "protea.core.operations._calibration_records",
    }
    assert {"table_sha256", "written_counts", "evaluation_set_id", "code_revision"} <= (
        keys_of_sets_written_by(mixture)
    )
    assert "written_counts" in keys_of_sets_written_by(guarantee)


MIXTURE_META = (
    "    meta = {\n        **records.input_record(mixed.rows),",
    "    applied = applied_rows(mixed.restored, description, meta)",
)


def test_a_meta_is_read_whatever_name_it_is_handed_on_under() -> None:
    module = SET_KINDS["stratum mixture"]
    built, handed = MIXTURE_META
    renamed = edited(
        module,
        (built, built.replace("meta = {", "set_meta = {")),
        (handed, handed.replace("description, meta)", "description, set_meta)")),
    )
    assert renamed.keys_of_sets_written_by(module) == keys_of_sets_written_by(module)


def test_a_meta_joined_with_or_is_read() -> None:
    module = SET_KINDS["coverage guarantee"]
    joined = edited(
        module,
        (
            "    return records.AppliedRows(\n        proteins,\n",
            "    built = {**meta}\n"
            '    built |= {"written_counts": {**done.counts, "rows": len(proteins)}}\n'
            "    return records.AppliedRows(\n        proteins,\n",
        ),
        (
            '        meta={**meta, "written_counts": {**done.counts, "rows": len(proteins)}},\n',
            "        meta=built,\n",
        ),
    )
    assert joined.keys_of_sets_written_by(module) == keys_of_sets_written_by(module)


#: Writers changed in a way the reading does not follow, by what each change does.
UNFOLLOWED: dict[str, tuple[str, tuple[str, str]]] = {
    "changed in place other than by update": (
        SET_KINDS["calibrated maximum"],
        (
            '        meta["written_counts"] = counts\n',
            '        meta.setdefault("written_counts", counts)\n',
        ),
    ),
    "bound by a loop": (
        SET_KINDS["stratum mixture"],
        (MIXTURE_META[1], f"    for meta in (meta,):\n        pass\n{MIXTURE_META[1]}"),
    ),
    "another object's meta spread": (
        SET_KINDS["stratum mixture"],
        (
            '        "table_sha256": mixed.table.sha256,\n',
            '        "table_sha256": mixed.table.sha256,\n        **ctx.registered.weights.meta,\n',
        ),
    ),
    "the shared builder handed on as a value": (
        SET_KINDS["stratum mixture"],
        (MIXTURE_META[1], f"    build = applied_rows\n{MIXTURE_META[1]}"),
    ),
}


@pytest.mark.parametrize("change", sorted(UNFOLLOWED))
def test_a_meta_the_reading_does_not_follow_is_refused_with_its_file_and_line(change: str) -> None:
    module, replaced = UNFOLLOWED[change]
    path = module.replace(".", "/")
    with pytest.raises(UnreadWrite, match=rf"^{path}\.py:\d+: "):
        edited(module, replaced).keys_of_sets_written_by(module)


@pytest.mark.parametrize("kind", params(SET_KINDS, {"trees over the sources": TREES_UNSEALED}))
def test_a_set_of_each_kind_passes_the_method_seal_whole(kind: str) -> None:
    keys = keys_of_sets_written_by(SET_KINDS[kind])
    refuse_unclassified(SET_KINDS[kind], keys)
    row = whole_row(keys)
    method_identity(row, name=kind)
    again = another_run(row)
    assert assert_one_axis([], row, again) == ()
    assert identity_digest(row) == identity_digest(again)


@pytest.mark.parametrize("named_by", ["population", "query set"])
def test_a_set_names_the_proteins_it_was_asked_about_by_its_query_set_or_its_population(
    named_by: str,
) -> None:
    keys = keys_of_sets_written_by(SET_KINDS["regime calibration"])
    if named_by == "query set":
        row = whole_row(keys - {"query_population"}, query_set_id="<targets>")
    else:
        row = whole_row(keys)
    method_identity(row, name=f"a set named by its {named_by}")


def test_the_seal_refuses_a_set_that_names_no_proteins() -> None:
    keys = keys_of_sets_written_by(SET_KINDS["regime calibration"]) - {"query_population"}
    with pytest.raises(CrossedMethodAxes, match=r"does not record \['query_set_id'\]"):
        method_identity(whole_row(keys), name="a set of no proteins")


@pytest.mark.parametrize("module", params(OTHER_WRITERS, {INTERPRO: INTERPRO_UNCLASSIFIED}))
def test_every_key_any_other_writer_writes_is_classified(module: str) -> None:
    refuse_unclassified(module, keys_of_sets_written_by(module))


@INTERPRO_UNRECORDED
def test_an_interpro_set_records_the_code_and_the_libraries_that_wrote_it() -> None:
    # Its classified keys only, and its query set named, so the one refusal left is what the
    # set does not record.
    keys = keys_of_sets_written_by(INTERPRO) & CLASSIFIED_META
    method_identity(whole_row(keys, query_set_id="<targets>"), name="an InterPro set")


# ---------------------------------------------------------------------------
# Compositions the ladder declaration allows
# ---------------------------------------------------------------------------


@cache
def rung_kinds() -> dict[str, str]:
    """The weights kind each rung's fit registers, by the rung the catalog says it implements.

    A fit's module names its kind (``KIND``) and the operation catalog names the rung concepts
    the fit implements. Only kinds that declare thresholds are kept: the readers below take
    no other.
    """
    found: dict[str, set[str]] = {}
    for factory, spec in CATALOG:
        module = importlib.import_module(getattr(factory, "__module__", __name__))
        kind = getattr(module, "KIND", None)
        if kind not in DECLARING_WEIGHT_KINDS:
            continue
        for concept in spec.implements:
            if concept in RUNG_CONCEPTS:
                found.setdefault(concept, set()).add(kind)
    several = {rung: sorted(kinds) for rung, kinds in found.items() if len(kinds) > 1}
    if several:
        raise ValueError(f"rungs whose fits register several kinds: {several}")
    return {rung: kinds.pop() for rung, kinds in found.items()}


#: Every rung the ladder orders before the stratum mixture whose fit declares thresholds: the
#: mixture routes by stratum among the arms of the rungs below it, each read through its fit.
MIXTURE_MEMBER_RUNGS: list[str] = [
    rung for rung in RUNG_CONCEPTS[: RUNG_CONCEPTS.index("stratum_mixture")] if rung in rung_kinds()
]
#: Every rung whose declaration reads the coverage guarantee's cost over its set.
GUARANTEED_RUNGS: list[str] = [
    rung for rung in RUNG_CONCEPTS if "coverage_guarantee_cost" in LABELS[rung]
]
#: Every choice a pick declares on a rung whose fit declares thresholds.
FITTED_CHOICES: list[str] = [
    choice for choice, rung in CHOICE_RUNGS.items() if rung in rung_kinds()
]


def candidate_kind(choice: str) -> str:
    """The kind of a choice's candidates: the fits of the rung the choice is on, but for the
    calibration identity, picked once on rung 8's calibrated maxima (``identity_image``)."""
    return rung_kinds()["calibrated_maximum" if choice == IDENTITY_CHOICE else CHOICE_RUNGS[choice]]


TREES_NOT_A_MEMBER = gap(
    "trees-as-a-mixture-member",
    "fit_stratum_mixture reads each member's fit through LOWER_KINDS (regime calibrations, "
    "calibrated maxima and the own-annotation ranker), which do not take the trees' weights",
    "fixed by draft #1450, stacked on #1447, which reads a member through MEMBER_KINDS",
    CalibrationRefused,
)

_GUARANTEE_FIX = "fixed by draft #1451, stacked on #1447, which adds both kinds to FINAL_KINDS"

GUARANTEE_GAPS: dict[str, pytest.MarkDecorator] = {
    "reranker_over_sources": gap(
        "guarantee-over-the-trees",
        "apply_coverage_guarantee reads the fit whose thresholds it completes a set at through "
        "FINAL_KINDS, the calibrated maximum only, which does not take the trees' weights",
        _GUARANTEE_FIX,
        CalibrationRefused,
    ),
    "stratum_mixture": gap(
        "guarantee-over-the-mixture",
        "apply_coverage_guarantee reads the fit whose thresholds it completes a set at through "
        "FINAL_KINDS, the calibrated maximum only, which does not take the mixture's weights",
        _GUARANTEE_FIX,
        CalibrationRefused,
    ),
}


def test_the_compositions_are_read_from_the_ladders_fitted_rungs() -> None:
    # An anchor for the readings: the fitted rungs the ladder declares are found here.
    assert rung_kinds()["stratum_mixture"] == "stratum_mixture_weights"
    assert "reranker_over_sources" in MIXTURE_MEMBER_RUNGS
    assert GUARANTEED_RUNGS == ["calibrated_maximum", "reranker_over_sources", "stratum_mixture"]
    assert {"reranker_objective", IDENTITY_CHOICE} <= set(FITTED_CHOICES)


@pytest.mark.parametrize(
    "rung", params(MIXTURE_MEMBER_RUNGS, {"reranker_over_sources": TREES_NOT_A_MEMBER})
)
def test_the_mixture_takes_a_member_from_every_earlier_rung_that_declares_thresholds(
    rung: str,
) -> None:
    weights = weights_of(rung_kinds()[rung])
    member = SimpleNamespace(
        label=rung, out_of_fold_weights_id=str(weights.id), label_in_weights=rung
    )
    payload = SimpleNamespace(members=[member], fitting_windows=[])
    with pytest.raises(BytesReached):
        member_levels(Rows(weights), Store(), payload, None)  # type: ignore[arg-type]


@pytest.mark.parametrize("rung", params(GUARANTEED_RUNGS, GUARANTEE_GAPS))
def test_the_guarantee_completes_a_set_of_every_rung_that_declares_its_cost(rung: str) -> None:
    weights = weights_of(rung_kinds()[rung])
    payload = SimpleNamespace(declared_threshold_id=str(weights.id))
    opened = (None, None, Store())
    apply = ApplyCoverageGuaranteeOperation()._apply
    with pytest.raises(BytesReached):
        apply(Rows(weights), payload, opened, {})  # type: ignore[arg-type]


@pytest.mark.parametrize("choice", sorted(FITTED_CHOICES))
def test_a_pick_reads_the_image_of_every_candidate_of_a_choice(choice: str) -> None:
    weights = weights_of(candidate_kind(choice))
    candidate = SimpleNamespace(label=choice, weights_id=str(weights.id), label_in_weights=None)
    with pytest.raises(BytesReached):
        candidate_image(Rows(weights), Store(), candidate)  # type: ignore[arg-type]


def test_the_identity_choice_reads_rung_eights_maxima_and_their_calibrations() -> None:
    # The pick reads a calibration-identity candidate twice: its image (above), and the
    # identity its maximum's sub-sources were calibrated under, which identity_image reads
    # from the maximum's document and each sub-source's regime calibration.
    lower, lower_blob = stored_fit(
        rung_kinds()[CHOICE_RUNGS[IDENTITY_CHOICE]], {"recipe": {"identity": "sequence"}}
    )
    sub_sources = {"source": {"out_of_fold_weights_id": str(lower.id)}}
    maximum, maximum_blob = stored_fit(
        candidate_kind(IDENTITY_CHOICE), {"recipe": {"sub_sources": sub_sources}}
    )
    candidate = SimpleNamespace(label="one", weights_id=str(maximum.id), label_in_weights=None)
    held = Store((lower, lower_blob), (maximum, maximum_blob))
    image = identity_image(Rows(lower, maximum), held, candidate)  # type: ignore[arg-type]
    assert image["identity"] == "sequence"
    assert image["sub_sources"]["source"]["weights_id"] == str(lower.id)


# ---------------------------------------------------------------------------
# A fitted method's code
# ---------------------------------------------------------------------------


@gap(
    "ranker-container-code-collides",
    "the own-annotation ranker's image-run method has one fixed code "
    "(own_annotation_ranker.CODE) and the runtime declares no method named by a fit, so a "
    "second fit of the ranker, which every stage fits again, is refused at a cut where the "
    "first one's method stands",
    "fixed by draft #1449",
    BundleRefused,
)
def test_two_fits_of_the_own_annotation_ranker_apply_under_two_image_run_methods() -> None:
    fits = [records.method_code(ranker.APPLIED_KIND, digest) for digest in ("0" * 64, "1" * 64)]
    declared = [methods.declaration(f"{fit}-container") for fit in fits]
    assert [found.code for found in declared] == [f"{fit}-container" for fit in fits]
    assert {found.applies_weights for found in declared} == {ranker.APPLIED_KIND}
