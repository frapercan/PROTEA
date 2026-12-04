"""The method interface: one runtime image per revision, three verbs, bundles by sha256.

ADR-D70. A method is fitted natively (a platform operation or a cluster file stage)
and applied by the runtime image of the revision the platform runs,
``protea-method-runtime:<revision>``, through three verbs:

- ``describe``: what the runtime declares for a method (:mod:`.methods`), and a
  bundle's identity once it is verified;
- ``build``: packages the inputs an inputs manifest lists into a bundle with its
  ``MANIFEST.json``, its ``SHA256SUMS`` and its root sha256 (:mod:`.bundle`); it never
  fits;
- ``predict``: runs a method from its verified bundle on a query FASTA and writes the
  platform form, a TSV and the record of the run (:mod:`.verbs`). Each declared
  method's predict path reads its bundle and calls the one apply its native operation
  calls: :mod:`.term_frequency` (rung 0), :mod:`.own_annotations` (rung 1),
  :mod:`.homology_transfer` (rungs 2a and 2b), :mod:`.count_map` (rung 12a) and
  :mod:`.segment_encoder` (rung 12b, whose search and transfer are protea-method's) and
  :mod:`.regime_calibration` (rung 7: one source of a fit, the maps and the restoration
  its native apply calls); and :mod:`.own_annotation_ranker` (rung 9) the apply its
  native fit calls for its out-of-fold scores.

``check_method_parity`` (:mod:`.parity`) holds a method's image-run set equal to the
native set it reproduces, row by row in the contract's spelling, before any reading
goes through the image; the platform's ``run_method`` runs the image's ``predict`` from
a method's pinned bundle.

The platform's ``build_method_bundle`` calls the same build as the image's ``build``
verb and stores each bundle in its compartment, ``methods/<family>/<code>/bundle/<bundle
sha256>/``, registered as ``model_weights`` of kind ``method_bundle`` and pinned by the
method with the role ``bundle``.

This package imports nothing from the platform's database side, so the image holds it
and nothing that needs a database: the closure of ``python -m
protea.core.method_runtime`` is the standard library, pyarrow (which the image installs,
for the bundles' parquet files), numpy and scipy (for the count map's reading and a regime
calibration's maps), LightGBM (for rung 9's booster), the two helpers it shares with the
cluster's file stages (``protea.core.file_stage``, ``protea.core.code_revision``), the
homology transfer's pure core (``protea.core.homology.transfer``), the count map's reading
(``protea.core.count_map.reading``), the joins that refuse a repeated key
(``protea.core.row_alignment``), the own-annotation ranker's apply with the hierarchy
restoration it calls (``protea.core.own_annotation_ranker.apply``,
``protea.core.hierarchy_restoration``), and the regime calibration's maps with the
stratum keys they read (``protea.core.calibration``, ``protea.core.domain``,
``protea.core.strata``). The documentation of the contract is
``docs/source/architecture/method-interface.rst``.
"""

from protea.core.method_runtime.bundle import (
    BundleInput,
    InputsManifest,
    VerifiedBundle,
    build_bundle,
    compartment,
    manifest_lines,
    verify_bundle,
    write_inputs_manifest,
)
from protea.core.method_runtime.contract import (
    CONTRACT_VERSION,
    PREDICTION_COLUMNS,
    BundleRefused,
    revision_seal,
    score_text,
)
from protea.core.method_runtime.methods import DECLARED, MethodDeclaration, declaration
from protea.core.method_runtime.parity import (
    ParityReport,
    ParitySide,
    check_method_parity,
)

__all__ = [
    "CONTRACT_VERSION",
    "DECLARED",
    "PREDICTION_COLUMNS",
    "BundleInput",
    "BundleRefused",
    "InputsManifest",
    "MethodDeclaration",
    "ParityReport",
    "ParitySide",
    "VerifiedBundle",
    "build_bundle",
    "check_method_parity",
    "compartment",
    "declaration",
    "manifest_lines",
    "revision_seal",
    "score_text",
    "verify_bundle",
    "write_inputs_manifest",
]
