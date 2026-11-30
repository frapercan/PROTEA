"""What every verb of the method interface shares: its version, its refusal and the revision seal.

The interface (ADR-D70) is one runtime image per PROTEA revision with three verbs,
``describe``, ``build`` and ``predict``, and bundles registered by sha256. A bundle
names the version of the contract it was built under, and an image reads only
bundles of its own version: a change to what a bundle holds or how its root is
computed is a new version, never an edit of the old one.

Standard library only, so the image needs nothing of the platform's database side.
"""

from __future__ import annotations

from typing import Any

from protea.core.code_revision import code_revision, dependency_revisions

#: The version of the interface's documents: the inputs manifest, the bundle's
#: ``MANIFEST.json``, the ``describe`` document and the record ``predict`` writes.
CONTRACT_VERSION = 1

#: The columns of the prediction file of the platform form, in order, under a header
#: line: what ``ingest_method_predictions`` reads.
PREDICTION_COLUMNS: tuple[str, ...] = ("protein", "go_id", "aspect", "score")

#: How many significant digits a score keeps in the prediction file of the platform form.
SCORE_SIGNIFICANT_DIGITS = 9


def score_text(value: float) -> str:
    """A score as the prediction file writes it: nine significant digits, ``'%.9g'``.

    ``predict`` writes every score this way, and ``check_method_parity`` compares two
    sets in this spelling: written and read back, a score keeps it, since a double holds
    fifteen significant digits.
    """
    return f"{float(value):.{SCORE_SIGNIFICANT_DIGITS}g}"


#: The packages whose versions a bundle's ``MANIFEST.json`` records, when installed.
RUNTIME_PACKAGES: tuple[str, ...] = (
    "protea-method",
    "protea-contracts",
    "numpy",
    "pyarrow",
    "torch",
)


class BundleRefused(ValueError):
    """A bundle, its inputs or a call the interface will not take, with the reason."""


def revision_seal() -> dict[str, Any]:
    """The revision seal of ADR-D60, decision 4: the code this process loaded, and its siblings.

    ``code_revision`` is the revision stamped when the process imported its code (the
    image declares it through ``PROTEA_CODE_REVISION``, since it holds no ``.git``),
    and ``sibling_revisions`` the commit of every sibling package installed from git.
    The tree of the code revision is ``git rev-parse <revision>^{tree}``, which the
    image's build records beside its digest.
    """
    return {"code_revision": code_revision(), "sibling_revisions": dependency_revisions()}


__all__ = [
    "CONTRACT_VERSION",
    "PREDICTION_COLUMNS",
    "RUNTIME_PACKAGES",
    "SCORE_SIGNIFICANT_DIGITS",
    "BundleRefused",
    "revision_seal",
    "score_text",
]
