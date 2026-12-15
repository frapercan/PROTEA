"""A short name holds every name the platform derives (ADR-D58, decision 2, and its note of 2026-11-30).

ADR-D58's limit, :data:`protea.core.contracts.short_name.SHORT_NAME_MAX`, is the longest
short name the platform derives, and no more (the author, 2026-11-30: "lo justo"). The
tests below derive every short name a loader or a method writes, each family at the
widest input it can take, and fail when one would not fit; and they hold every place that
reads the limit to the one constant.

The widest input of each family:

* a cut of three digits, as every cut a photo has, the mark (227) among them;
* every own annotations channel set, on either frame;
* every count map variant over the two lexicons the store keeps (ADR-D63); a lexicon's
  name is data, so a longer one is refused before a run (``refuse_a_name_too_long``);
* every homology transfer rule and variant, its hit cap at 299, the most a payload
  admits;
* every term frequency variant, and every image-run code the method runtime declares,
  a fit of the own-annotation ranker's among them;
* every co-annotation join and population, at the widest shrinkage a payload admits;
* a fitted calibration of the widest weights kind the column holds;
* the loaders' names, a photo's, its channel table's, its homology tables', a window's
  placement and the banks', whose loaders cut a longer name to the limit.
"""

from __future__ import annotations

import itertools
import typing
import uuid
from collections.abc import Iterator
from datetime import date
from types import SimpleNamespace

from pydantic import ValidationError
from sqlalchemy import CheckConstraint

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core.contracts.method import Family, InstanceCut, MethodSpec, Pin
from protea.core.contracts.short_name import SHORT_NAME_CHECK, SHORT_NAME_MAX
from protea.core.cut_photo.channels import channel_table_descriptors
from protea.core.families import FAMILIES
from protea.core.marks import MARK_RELEASE
from protea.core.method_runtime import own_annotation_ranker as ranker
from protea.core.method_runtime.methods import DECLARED, declaration
from protea.core.operations import _calibration_records as calibration
from protea.core.operations import (
    load_cut_photo,
    load_embedding_bank,
    load_homology_self_scores,
    load_homology_table,
    load_lexicon_bank,
    load_segment_families,
    place_window_targets,
)
from protea.core.operations import run_co_annotation as co_annotation
from protea.core.operations import run_count_map as count_map
from protea.core.operations import run_homology_transfer as homology
from protea.core.operations import run_own_annotations as own
from protea.core.operations import run_term_frequency as frequency
from protea.core.segment_families.build import SCOPES
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.method.method import Method, method_short_name

#: A cut of three digits, as every cut a photo has: the mark, the latest.
CUT = MARK_RELEASE
WINDOW = "4228a366-3dc4-4c30-b4a4-287482a59edf"
#: The truth profile of a window of the own-graph frame, whose methods take a code of
#: their own.
OWN_GRAPH = "own_graph"
#: The two lexicons the store keeps (ADR-D63).
LEXICONS = ("lexico-93k", "lexico-final")


# ------------------------------------------------------------------ the methods' codes


def _own_annotations() -> Iterator[str]:
    """Every channel set (unset is every own channel), on either frame."""
    sets: list[tuple[str, ...] | None] = [None]
    for size in range(1, len(own.OWN_CHANNELS)):
        sets += itertools.combinations(own.OWN_CHANNELS, size)
    for channels, own_graph in itertools.product(sets, (False, True)):
        yield own.method_code(own_graph, channels)


def _count_maps() -> Iterator[str]:
    """Every units, depth and exclusion, over either frame and each lexicon the store keeps."""
    readings = [("themes", None), *(("families", scope) for scope in ("strict", "permissive"))]
    for (units, scope), top, exclusion in itertools.product(
        readings, (100, None), ("sequence", "accession")
    ):
        payload = count_map.RunCountMapPayload(
            evaluation_set_id=WINDOW,
            lexicon_bank_id=WINDOW,
            units=units,  # type: ignore[arg-type]
            segment_families_id=None if scope is None else WINDOW,
            scope=scope,  # type: ignore[arg-type]
            top=top,
            exclusion=exclusion,  # type: ignore[arg-type]
        )
        for lexicon, profile in itertools.product(LEXICONS, (None, OWN_GRAPH)):
            sources = count_map.Sources(
                eset=SimpleNamespace(truth_profile=profile),  # type: ignore[arg-type]
                photo=SimpleNamespace(cut_release=CUT),  # type: ignore[arg-type]
                bank=SimpleNamespace(),  # type: ignore[arg-type]
                lexicon=SimpleNamespace(name=lexicon),  # type: ignore[arg-type]
                families=None if scope is None else SimpleNamespace(),  # type: ignore[arg-type]
                scope=scope,
            )
            count_map.refuse_a_name_too_long(sources, payload)
            yield count_map.method_code(sources, payload)


def _homology_transfers() -> Iterator[str]:
    """Every rule and every variant a payload admits, the hit cap at its widest."""
    for rule, identity, denominator, multiplicity, hit_cap in itertools.product(
        typing.get_args(homology.Rule),
        (None, *typing.get_args(homology.Identity)),
        (None, *typing.get_args(homology.Denominator)),
        typing.get_args(homology.Multiplicity),
        (None, 299),
    ):
        try:
            payload = homology.RunHomologyTransferPayload.model_validate(
                {
                    "evaluation_set_id": WINDOW,
                    "rule": rule,
                    "identity": identity,
                    "denominator": denominator,
                    "multiplicity": multiplicity,
                    "hit_cap": hit_cap,
                }
            )
        except ValidationError:
            continue
        yield homology.method_code(payload)


def _term_frequencies() -> Iterator[str]:
    """Every population and variant a payload admits."""
    for population, variant in itertools.product(
        typing.get_args(frequency.Population), typing.get_args(frequency.Variant)
    ):
        try:
            payload = frequency.RunTermFrequencyPayload.model_validate(
                {"evaluation_set_id": WINDOW, "population": population, "variant": variant}
            )
        except ValidationError:
            continue
        yield frequency.method_code(payload)


def _co_annotations() -> Iterator[str]:
    """Every join and population, at the widest shrinkage a payload admits: nine characters,
    spelled ``123456789``."""
    for join, population in itertools.product(
        typing.get_args(co_annotation.Join), typing.get_args(frequency.Population)
    ):
        payload = co_annotation.RunCoAnnotationPayload.model_validate(
            {
                "evaluation_set_id": WINDOW,
                "population": population,
                "join": join,
                "shrinkage": 123456789.0,
            }
        )
        yield co_annotation.method_code(payload)


def _calibrations() -> Iterator[str]:
    """A fitted calibration's code: its weights kind, as wide as the column holds, and a digest."""
    yield calibration.method_code("k" * ModelWeights.__table__.c.kind.type.length, "0" * 64)


def _image_runs() -> Iterator[str]:
    """Every code the runtime declares one by one, and a fit of the own-annotation ranker's,
    which it declares by the form of its code."""
    yield from sorted(DECLARED)
    yield declaration(f"{calibration.method_code(ranker.APPLIED_KIND, '0' * 64)}-container").code


#: Every method code the platform derives, by the family of methods that derives it.
METHOD_CODES: dict[str, list[str]] = {
    "own annotations": list(_own_annotations()),
    "count map": list(_count_maps()),
    "homology transfer": list(_homology_transfers()),
    "term frequency": list(_term_frequencies()),
    "co-annotation": list(_co_annotations()),
    "image run": list(_image_runs()),
    "calibration": list(_calibrations()),
}


def _method_short_name(code: str) -> str:
    """The short name the method row of ``code`` at the cut gets (``Method.from_spec``)."""
    spec = MethodSpec(
        family=Family.EXPLAINABLE_UNITS,
        code=code,
        instance=InstanceCut(CUT, uuid.UUID(int=CUT)),
        recipe={},
        pins=(Pin("photo", "a" * 64),),
        runtime="native",
        explains=False,
    )
    return method_short_name(spec)


# ------------------------------------------------------------------ the loaders' names


def _loader_names() -> dict[str, str]:
    """The short name each loader derives, from the widest manifest its family can have."""
    mmseqs = {"version": "18.8cc5c"}
    photo = SimpleNamespace(
        cut=CUT,
        uniref_release="2022_03",
        cut_date=date(2025, 1, 15),
        snapshot=SimpleNamespace(obo_version="releases/2025-01-15"),
        release=SimpleNamespace(release="2025_01"),
    )
    members = {"members": 1, "superset": 1, "by_truth": 1, "by_curated_only": 0}
    # Seven cuts, the most a bank has held, and the longest model name of the stage-1
    # configurations (ADR-D48).
    cuts = [{"cut_release": c} for c in (160, 177, 194, 205, 211, 220, CUT)]
    bank = {
        "recipe": {
            "model_name": "Rostlab/prot_t5_xl_half_uniref50-enc",
            "model_backend": "t5",
            "layer_indices": [0],
            "layer_agg": "mean",
            "pooling": "mean",
            "normalize": True,
            "max_length": 1022,
        },
        "photos": cuts,
        "sequences": 1,
        "dim": 1024,
        "card": "a card",
        "software": {"protea-backends_commit": "0" * 40},
        "token_budgets": [65536],
        "model_revision": "0" * 40,
    }
    lexicon = {
        "name": "lexico-final",
        "photos": cuts,
        "sequences": 1,
        "parity": {"cut": {"labels": 1, "proteins": 1}},
        "passes": {"cut": {"card": "a card"}},
    }
    families = {
        "lexicon": {"name": "lexico-final"},
        "cut_release": CUT,
        "counts": {
            "prepare": {"donor_sequences": 1, "target_sequences": 1},
            "families": {s: {"families": 1, "families_of_two_or_more": 1} for s in SCOPES},
        },
        "mmseqs": mmseqs,
    }
    homology_table = {
        "cut_release": CUT,
        "counts": {
            "prepare": {"queries": 1, "bank": 1},
            "search": {"hits": 1, "queries_with_hits": 1, "self_hits_dropped": 0},
        },
        "mmseqs": mmseqs,
    }
    self_scores = {"cut_release": CUT, "queries": 1, "queries_without_self_score": 0}
    window = SimpleNamespace(id=uuid.UUID(WINDOW))
    return {
        "photo": load_cut_photo.photo_descriptors(
            photo,  # type: ignore[arg-type]
            {"members": members, "rows": {}},
            "2025-01-15",
        )["short_name"],
        "evidence channel table": channel_table_descriptors("0" * 64)["short_name"],
        "homology table": load_homology_table.descriptors(homology_table)[0],
        "homology self scores": load_homology_self_scores.descriptors(
            {**self_scores, "mmseqs": mmseqs}
        )[0],
        "window placement": place_window_targets.descriptors(
            window,  # type: ignore[arg-type]
            SimpleNamespace(cut_release=CUT),  # type: ignore[arg-type]
            "230",
            [],
        )[0],
        "embedding bank": load_embedding_bank.descriptors(bank)[0],
        "lexicon bank": load_lexicon_bank.descriptors(lexicon)[0],
        "segment families": load_segment_families.descriptors(families)[0],
    }


# ------------------------------------------------------------------------------ tests


def test_every_method_the_platform_derives_has_a_short_name_that_fits() -> None:
    for family, codes in METHOD_CODES.items():
        assert codes, family
        for code in codes:
            name = _method_short_name(code)
            assert name == f"{code}-{CUT}"
            assert len(name) <= SHORT_NAME_MAX, f"{family}: {name} ({len(name)})"


def test_every_loader_derives_a_short_name_that_fits() -> None:
    for entity, name in _loader_names().items():
        assert 0 < len(name) <= SHORT_NAME_MAX, f"{entity}: {name} ({len(name)})"
    for entry in FAMILIES.values():
        assert len(entry.short_name) <= SHORT_NAME_MAX


def test_a_bank_named_past_the_limit_is_cut_to_it() -> None:
    """A bank's name carries its model's or its lexicon's name, which are data: the loaders
    cut a longer name to the limit rather than refuse the bank."""
    long_name = "a-lexicon-whose-name-alone-is-longer-than-any-short-name-the-platform-holds"
    lexicon = {
        "name": long_name,
        "photos": [{"cut_release": CUT}],
        "sequences": 1,
        "parity": {"cut": {}},
        "passes": {"cut": {"card": "a card"}},
    }
    assert len(load_lexicon_bank.descriptors(lexicon)[0]) == SHORT_NAME_MAX


def test_the_limit_is_the_longest_name_the_platform_derives() -> None:
    """The limit is the longest name the platform derives, and no more (the author,
    2026-11-30: "lo justo"): the own annotations method of four channels on a window of
    the own-graph frame, at a cut of three digits (ADR-D58's note of 2026-11-30)."""
    names = [_method_short_name(code) for codes in METHOD_CODES.values() for code in codes]
    names += list(_loader_names().values())
    longest = [name for name in names if len(name) == max(map(len, names))]
    assert longest == [
        "own-annotations-phylogenetic-orthology-reviewed-field-signature-own-graph-227"
    ]
    assert len(longest[0]) == SHORT_NAME_MAX


def test_every_short_name_column_and_its_check_read_the_limit() -> None:
    """Every ``short_name`` column, and ``method.code`` (a method's short name less its cut),
    is as wide as the limit; every check that closes a short name's length is the one text."""
    widths = {
        (table.name, column.name): column.type.length
        for table in Base.metadata.sorted_tables
        for column in table.columns
        if column.name == "short_name"
    }
    # The nine the widening gave the limit, and the four sets created at it since:
    # knowledge_presence_set and the three of ADR-D75.
    assert len(widths) == 13
    widths[("method", "code")] = Method.__table__.c.code.type.length
    assert set(widths.values()) == {SHORT_NAME_MAX}, widths
    checks = {
        constraint.name: str(constraint.sqltext)
        for table in Base.metadata.sorted_tables
        for constraint in table.constraints
        if isinstance(constraint, CheckConstraint)
        and "length(short_name) <=" in str(constraint.sqltext)
    }
    assert len(checks) == 12
    assert set(checks.values()) == {SHORT_NAME_CHECK}
    assert SHORT_NAME_CHECK.endswith(f"length(short_name) <= {SHORT_NAME_MAX}")
