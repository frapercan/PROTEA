"""Per-band canonical (ontology snapshot, IA) registry.

A *band* is a GOA evaluation window (e.g. ``v226`` = the historical
benchmark cut, ``v227`` = the deployed LAFA window). Every band binds a
single canonical pair:

* an ``OntologySnapshot`` (identified by its ``obo_version``) that governs
  True-Path propagation, the term universe / terms-of-interest, and orphan
  handling, and
* an Information Accretion (IA) artifact computed from that same snapshot plus
  the band's t0 corpus. A table this platform computed is identified by the
  sha256 of its content (``InformationAccretionSet.content_sha256``); a
  supplied table, by its file name, and the bytes behind a pinned name by
  their sha256 (``protea.core.supplied_ia_tables``).

These are DERIVED, pinned values: a cell never free-floats its snapshot or
its IA. Mixing a snapshot or IA from one band into a cell declared for
another band inflates a phantom PROTEA-vs-LAFA gap (the train/eval snapshot
drift documented in ``docs/EVAL_LAFA_PARITY.md`` and
``docs/IA_PROVENANCE_v227.md``), so this registry both *resolves* the
canonical pair and *guards* against cross-band contamination at runtime and
in CI.

Resolution is deterministic: the IA comes from the snapshot ``ia_url`` or an
explicit payload ``ia_file``, and the resolver never silently accepts the
uniform IC=1 fallback for a band-declared cell. This complements the #599
``resolve_ia_file`` resolver by binding the propagation / term-universe /
orphan ontology (the snapshot) to the band as well, not just the IA.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from datetime import date

from protea.core.marks import MARK_RELEASE

__all__ = [
    "BANDS",
    "Band",
    "BandMismatchError",
    "CutoffViolationError",
    "assert_band_consistency",
    "assert_release_not_after_cutoff",
    "band_for_ia_sha256",
    "band_for_ia_token",
    "band_for_obo_version",
    "cutoff_violations_for_cell",
    "ia_token",
    "manifest_cutoff_violations",
    "obo_release_date",
    "resolve_band",
]


class BandMismatchError(ValueError):
    """A cell's snapshot or IA artifact belongs to a band other than the
    one it declares (the phantom-gap guard fired)."""


class CutoffViolationError(ValueError):
    """An artifact references a data release dated *after* the declared
    training cutoff for its cell (the no-future-data rule fired).

    This is the temporal counterpart of :class:`BandMismatchError`: the
    band guard checks set *membership* (is this OBO/IA canonical for the
    band), while the cutoff guard checks the *ordering* (is the release
    date <= the band's t0). The concrete error it exists to catch:
    scoring the v227 band against ontology ``releases/2026-01-23`` when
    v227's congruent (and LAFA's) OBO is ``releases/2025-07-22`` and its
    t0 is ``2025-09-04`` (a release ~4 months in the future of the cut).
    """


#: A band named for the release its window opens at, ``v<release>``.
_BAND_T0 = re.compile(r"v(\d+)")


@dataclass(frozen=True)
class Band:
    """Canonical (ontology snapshot, IA) binding for one evaluation window.

    ``obo_versions`` is the closed set of ``OntologySnapshot.obo_version``
    values that legitimately back this band (the snapshot governs
    propagation / term universe / orphans). The IA tables that legitimately
    weight it are named three ways, each a closed set of derived constants and
    never a free payload value:

    * ``ia_sha256s``: a table this platform computed, by the content sha256 its
      ``InformationAccretionSet`` row records. The digest is the identity
      because the row id is a uuid4 minted by the database that computed it:
      the same table rebuilt in another universe gets another id and the same
      digest.
    * ``ia_tokens``: a table supplied from outside (LAFA's own, the historical
      benchmark's), by its file name, case-insensitive.
    * ``legacy_ia_set_ids``: the production rows a band pinned by set id
      before the digest was the identity. Kept so the evaluations that pinned
      them still resolve to their band; nothing new is ever added here.
    """

    name: str
    obo_versions: frozenset[str] = field(default_factory=frozenset)
    ia_tokens: frozenset[str] = field(default_factory=frozenset)
    description: str = ""
    #: GOA t0 date for this band: the training cutoff. No artifact bound
    #: to a cell in this band may reference a data release dated after
    #: this (the no-future-data rule). ``None`` means the band does not
    #: yet declare a cutoff and the temporal guard is skipped for it.
    t0_cutoff: date | None = None
    ia_sha256s: frozenset[str] = field(default_factory=frozenset)
    legacy_ia_set_ids: frozenset[str] = field(default_factory=frozenset)

    def __post_init__(self) -> None:
        """Refuse a band whose window opens after the mark.

        A band named ``v<release>`` opens its window at that release. One that
        opens after the mark would score a window the universe may not read,
        so it cannot be registered at all (ADR-D60). A name with no release in
        it is not checked here.
        """
        named = _BAND_T0.fullmatch(self.name)
        if named is not None and int(named.group(1)) > MARK_RELEASE:
            raise ValueError(
                f"band {self.name!r} opens after the mark {MARK_RELEASE}; no band may "
                "score a window the universe is not allowed to read"
            )

    def accepts_obo_version(self, obo_version: str | None) -> bool:
        return obo_version is not None and obo_version in self.obo_versions

    def accepts_ia_token(self, token: str | None) -> bool:
        """A supplied table by its file name, or a legacy row by its set id."""
        if token is None:
            return False
        key = token.lower()
        return key in {t.lower() for t in self.ia_tokens} or key in self.legacy_ia_set_ids

    def accepts_ia_sha256(self, sha256: str | None) -> bool:
        """A table this platform computed, by the content sha256 its row records."""
        return sha256 is not None and sha256.lower() in self.ia_sha256s

    def ia_identities(self) -> list[str]:
        """Every IA identity the band accepts, for a refusal to list."""
        return sorted(self.ia_sha256s | self.ia_tokens | self.legacy_ia_set_ids)


# Canonical per-band bindings. The ontology per band is the GO OBO release
# current at that band's GOA t0 date (congruence rule), verified against EBI
# FTP publication dates and the GO release archive:
#   * v226 (t0 = goa 226, 2025-05-03): latest GO release on/before that date is
#     releases/2025-03-16 (April 2025 has no GO release; the next is March). IA
#     = IA_cafa6.tsv (the historical benchmark IA, snapshot 35c3ad67 ia_url),
#     supplied by the operator and pinned by sha256 in supplied_ia_tables.
#   * v227 (t0 = goa 227, 2025-09-04): ontology = releases/2025-07-22, the exact
#     data-version in LAFA's own lafa_t0_Sep_2025/go-basic.obo. IA =
#     lafa_t0_Sep_2025/IA.tsv (39906 terms), the exact table the deployed LAFA
#     endpoint scored against (docs/IA_PROVENANCE_v227.md). The generic
#     IA_cafa6.tsv is a DIFFERENT corpus and is rejected for v227.
##   * v211 (t0 = goa 211, 2022-09-16): latest GO release on/before that date is
#     releases/2022-07-01, which is the snapshot annotation set 42dd5f0e is
#     already bound to. IA = the table over that snapshot and that corpus
#     (80bbc9e4, 43558 terms, lafa regime). This is the LONG VALIDATION window,
#     211 -> 227: it ends ON the board mark, so split_registry lets it inform a
#     decision without a waiver, which is what makes it the window where
#     selection is allowed to happen.
#
# PROTEA had only ingested releases/2024-03-28 and releases/2026-01-23, so the
# pre-registry v226/v227/v230 eval_sets all shared releases/2026-01-23 (a
# ~6-months-too-late ontology); that snapshot-sharing IS the phantom-gap bug.
# Each band now pins its own congruent OBO. obo_versions is a closed set (not a
# single value) so an interim ontology refresh inside one GOA window does not
# force a new band. New bands (CAFA7, ...) add a row here; nothing else changes.
#
# NO TABLE IS PINNED BY CONTENT YET. The two tables this platform computed for
# v211 and v227 were pinned by the uuid4 of their production rows, which names
# a row of one database and nothing in another; they stay as legacy set ids so
# the evaluations that pinned them keep resolving. A table enters ia_sha256s
# with the digest its own row records: the production rows' digests read from
# that database, or the rebuilt universe's tables once
# compute_information_accretion has run there (ADR-D60).
BANDS: dict[str, Band] = {
    "v226": Band(
        name="v226",
        obo_versions=frozenset({"releases/2025-03-16"}),
        ia_tokens=frozenset({"IA_cafa6.tsv"}),
        t0_cutoff=date(2025, 5, 3),
        description=(
            "Historical benchmark cut (GOA v226, t0 2025-05-03). Congruent GO "
            "ontology = releases/2025-03-16 (latest release on/before t0). IA = "
            "the generic IA_cafa6.tsv. Superseded by v227 for LAFA-comparable "
            "numbers; kept for history."
        ),
    ),
    "v211": Band(
        name="v211",
        obo_versions=frozenset({"releases/2022-07-01"}),
        t0_cutoff=date(2022, 9, 16),
        legacy_ia_set_ids=frozenset({"80bbc9e4-c037-4416-a06e-4982eba58008"}),
        description=(
            "Long validation window (GOA v211 to v227, t0 2022-09-16). Congruent "
            "GO ontology = releases/2022-07-01, the latest release on or before "
            "t0 and the snapshot the v211 annotation set already carries. IA = "
            "the table over that snapshot and that corpus (43558 terms, lafa "
            "regime). This window ENDS ON the board mark, so it may inform a "
            "decision without the holdout waiver: it is where selection belongs, "
            "and the only window in the registry where that is true. It also "
            "covers 1084 days against v227's 181, which is why it has samples in "
            "nearly every identity and length band and the test window does not."
        ),
    ),
    "v227": Band(
        name="v227",
        obo_versions=frozenset({"releases/2025-07-22"}),
        ia_tokens=frozenset(
            {
                "IA.tsv",  # LAFA's own lafa_t0_Sep_2025/IA.tsv, supplied
                "IA-swissprot-exp-v227.txt",  # the lab recompute, r=0.98
            }
        ),
        t0_cutoff=date(2025, 9, 4),
        # Ours, 39906 terms, pinned by its production row before the digest.
        legacy_ia_set_ids=frozenset({"1aaff913-46b6-4c44-b7f7-13de0e4676c5"}),
        description=(
            "Deployed LAFA window (GOA v227 to v230, t0 2025-09-04). Congruent "
            "GO ontology = releases/2025-07-22 (the data-version in LAFA's own "
            "lafa_t0_Sep_2025/go-basic.obo). Canonical IA = "
            "lafa_t0_Sep_2025/IA.tsv (39906 terms, the on-record LAFA table); "
            "the lab recompute IA-swissprot-exp-v227.txt (r=0.98) is accepted "
            "as a faithful reconstruction. The generic IA_cafa6.tsv is rejected."
        ),
    ),
}


#: A platform-produced IA artifact, whose key ``compute_information_accretion``
#: builds as ``information_accretion/<ia_set_id>/IA.tsv``. The basename is the
#: same for every one of them, so the SET ID is what identifies it.
_PLATFORM_IA_KEY = re.compile(
    r"(?:^|/)information_accretion/"
    r"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})/[^/]+$",
    re.IGNORECASE,
)


def ia_token(ia_ref: str | None) -> str | None:
    """Stable IA-artifact token from a path or URL.

    For an IA this platform produced, the token is its **set id**. For anything
    else it is the basename (``IA_cafa6.tsv``, LAFA's own ``IA.tsv``, ...), which
    is how bands identify a supplied table without pinning a host-specific
    absolute path. Query strings and fragments are stripped; ``None`` for a
    missing ref.

    WHY THE BASENAME IS NOT ENOUGH, and it was not a theoretical gap.
    ``compute_information_accretion`` names every artifact it writes ``IA.tsv``
    (``ia_key_for``), so all 17 IA sets on this server share that basename while
    differing in all three axes that define an IA table: the ontology snapshot,
    the annotation corpus and the evidence regime. With the basename as the
    token, any of them satisfied any band that accepts ``IA.tsv``.

    MEASURED on 2026-10-27 against the registry as it then stood: a cell
    declaring ``v227`` -- the LAFA-comparable band -- and handed the IA computed
    over the **2022** snapshot and the **2022** corpus
    (``information_accretion/80bbc9e4-.../IA.tsv``, 43558 terms) was ACCEPTED,
    because its basename is ``IA.tsv`` and v227 accepts ``IA.tsv`` for LAFA's own
    file. The obo_version check could not catch it: the snapshot and the IA are
    separate fields, and the snapshot was the right one. So the guard whose
    docstring says it rejects "a cell whose snapshot or IA come from a foreign
    band" rejected the snapshot and admitted the IA.

    The set id closed it inside one database, where it is minted per
    ``(ontology_snapshot_id, annotation_set_id, evidence_regime)``, the table's
    own unique constraint. It names nothing in another database, so a band now
    pins a computed table by its content sha256 (``Band.ia_sha256s``), which the
    caller reads from the row; the set id returned here still resolves the rows
    pinned before (``Band.legacy_ia_set_ids``).
    """
    if not ia_ref:
        return None
    cleaned = re.split(r"[?#]", ia_ref, maxsplit=1)[0].rstrip("/")
    platform = _PLATFORM_IA_KEY.search(cleaned)
    if platform:
        return platform.group(1).lower()
    base = os.path.basename(cleaned)
    return base or None


def resolve_band(cutoff: str) -> Band:
    """Resolve a declared band/cutoff string to its canonical ``Band``.

    Accepts the band name directly (``"v226"``) or a ``vNNN``-bearing token
    (``"bench-v1-K5-v226-lineage-prostt5"``) and extracts the band. Raises
    ``BandMismatchError`` for an unknown band so a typo never silently picks a
    wrong (or no) binding.
    """
    if cutoff in BANDS:
        return BANDS[cutoff]
    for token in re.findall(r"v\d+", cutoff or ""):
        if token in BANDS:
            return BANDS[token]
    known = ", ".join(sorted(BANDS))
    raise BandMismatchError(
        f"Unknown band/cutoff {cutoff!r}; registered bands are: {known}. "
        "Add a Band row to protea.core.band_registry.BANDS to register it."
    )


def band_for_obo_version(obo_version: str | None) -> str | None:
    """Reverse lookup: the band name whose canonical snapshot universe
    contains ``obo_version``, or ``None`` if no band claims it."""
    for band in BANDS.values():
        if band.accepts_obo_version(obo_version):
            return band.name
    return None


def band_for_ia_token(token: str | None) -> str | None:
    """Reverse lookup: the band name whose canonical IA tokens or legacy set
    ids contain ``token``, or ``None`` if no band claims it."""
    for band in BANDS.values():
        if band.accepts_ia_token(token):
            return band.name
    return None


def band_for_ia_sha256(sha256: str | None) -> str | None:
    """Reverse lookup: the band name that pins a computed IA table with this
    content sha256, or ``None`` if no band claims it."""
    for band in BANDS.values():
        if band.accepts_ia_sha256(sha256):
            return band.name
    return None


def _ia_owners(token: str | None, sha256: str | None) -> set[str]:
    """The bands that claim an IA table by any of the identities it was given."""
    owners = {band_for_ia_token(token), band_for_ia_sha256(sha256)}
    return {owner for owner in owners if owner is not None}


def assert_band_consistency(
    declared_band: str,
    *,
    obo_version: str | None,
    ia_ref: str | None,
    ia_sha256: str | None = None,
) -> Band:
    """Reject a cell whose snapshot or IA come from a foreign band.

    ``declared_band`` is the band/cutoff the cell declares. ``obo_version`` is
    the resolved pivot ``OntologySnapshot.obo_version`` (governs propagation /
    term universe / orphans). ``ia_ref`` is the resolved IA path or URL, and
    ``ia_sha256`` the content sha256 of a table this platform computed, read
    from its ``InformationAccretionSet`` row.

    Raises ``BandMismatchError`` when:

    * the declared band is unknown,
    * the snapshot ``obo_version`` is not in the declared band's universe,
    * the IA is missing (would fall back to uniform IC=1, never allowed for a
      band-declared cell), or
    * no identity of the IA is the declared band's, or one is another band's.

    Returns the resolved ``Band`` on success. This is the single guard called
    both at runtime (in ``evaluate_prediction_set``) and in CI.
    """
    band = resolve_band(declared_band)

    if not band.accepts_obo_version(obo_version):
        other = band_for_obo_version(obo_version)
        suffix = f" (it belongs to band {other!r})" if other else ""
        raise BandMismatchError(
            f"Phantom-gap guard: cell declares band {band.name!r} but its "
            f"pivot ontology snapshot obo_version {obo_version!r} is not "
            f"canonical for that band{suffix}. The snapshot governs "
            f"propagation, term universe and orphans; a cross-band snapshot "
            f"inflates a fake PROTEA-vs-LAFA gap. Canonical obo_versions for "
            f"{band.name!r}: {sorted(band.obo_versions)}."
        )
    _refuse_a_foreign_ia(band, ia_token(ia_ref), ia_sha256)
    return band


def _refuse_a_foreign_ia(band: Band, token: str | None, sha256: str | None) -> None:
    """The IA half of :func:`assert_band_consistency`.

    A table is the band's when the band claims it by at least one identity (its
    content sha256, its file name or a legacy set id) and no other band claims
    it by any. A computed table no band claims is refused, never assumed: its
    digest is registered first.
    """
    if token is None and sha256 is None:
        raise BandMismatchError(
            f"Phantom-gap guard: cell declares band {band.name!r} but no IA "
            f"artifact resolved (snapshot ia_url and payload ia_file are both "
            f"unset). A band-declared cell must never fall back to uniform "
            f"IC=1. Pin the canonical IA for {band.name!r}: "
            f"{band.ia_identities()}."
        )
    owners = _ia_owners(token, sha256)
    if owners == {band.name}:
        return
    others = sorted(owners - {band.name})
    suffix = f" (it belongs to band {others[0]!r})" if len(others) == 1 else ""
    if len(others) > 1:
        suffix = f" (it belongs to bands {others})"
    shown = " with sha256 ".join(part for part in (token, sha256) if part)
    raise BandMismatchError(
        f"Phantom-gap guard: cell declares band {band.name!r} but its IA "
        f"artifact {shown!r} is not canonical for that band{suffix}. A "
        f"cross-band IA reweights the metric against a foreign corpus and "
        f"inflates a fake PROTEA-vs-LAFA gap. Canonical IA identities for "
        f"{band.name!r}: {band.ia_identities()}."
    )


# A GO OBO release version is self-dating: ``releases/YYYY-MM-DD`` (the GO
# release archive convention). The date in the token IS the release date, so
# a date-bearing artifact reference can be ordered against a band's t0 cutoff
# with no DB lookup -- which is what makes the cutoff guard a pure CI check.
_OBO_RELEASE_DATE_RE = re.compile(r"(\d{4})-(\d{2})-(\d{2})")


def obo_release_date(obo_ref: str | None) -> date | None:
    """Parse the release date embedded in a GO OBO release reference.

    Accepts ``releases/2025-07-22``, a full URL ending in that token, or a
    bare ``2025-07-22``. Returns ``None`` when no ``YYYY-MM-DD`` date is
    present (e.g. a ``go-basic`` snapshot named without a date), in which
    case the temporal guard cannot order it and defers to the band guard.
    """
    if not obo_ref:
        return None
    match = _OBO_RELEASE_DATE_RE.search(obo_ref)
    if match is None:
        return None
    try:
        return date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
    except ValueError:
        return None


def assert_release_not_after_cutoff(
    declared_band: str,
    *,
    artifact: str,
    release_ref: str | None,
) -> None:
    """Reject an artifact that references a release dated after the band's t0.

    ``declared_band`` is the band/cutoff the cell declares. ``artifact`` is a
    human label for the offending artifact (``"ontology snapshot"``,
    ``"IA"``, ...). ``release_ref`` is a date-bearing reference (an OBO
    ``releases/YYYY-MM-DD`` token, an IA path/URL carrying a date, ...).

    Raises :class:`CutoffViolationError` when the parsed release date is
    strictly after the band's ``t0_cutoff``. A reference with no parseable
    date, or a band with no declared cutoff, is a no-op here: the band guard
    (:func:`assert_band_consistency`) covers set membership for those.
    """
    band = resolve_band(declared_band)
    if band.t0_cutoff is None:
        return
    released = obo_release_date(release_ref)
    if released is None:
        return
    if released > band.t0_cutoff:
        raise CutoffViolationError(
            f"No-future-data guard: cell declares band {band.name!r} (training "
            f"cutoff t0 = {band.t0_cutoff.isoformat()}) but its {artifact} "
            f"references release {released.isoformat()} ({release_ref!r}), which "
            f"is AFTER the cutoff. An artifact built at the cutoff must not "
            f"reference data from the future of the band. Pin the congruent "
            f"release for {band.name!r}: {sorted(band.obo_versions)}."
        )


def cutoff_violations_for_cell(
    declared_band: str,
    *,
    obo_version: str | None = None,
    ia_ref: str | None = None,
    extra_refs: dict[str, str] | None = None,
) -> list[str]:
    """Collect every no-future-data violation for one cell, as messages.

    Checks the pivot ontology snapshot, the IA artifact, and any
    ``extra_refs`` (``{label: release_ref}``, e.g. a KNN-corpus or
    label-snapshot release token) against the band's t0 cutoff. Returns the
    list of violation messages (empty when the cell is clean). Aggregating
    instead of raising lets the CI guard report all offenders for a cell in
    one pass; runtime callers use :func:`assert_release_not_after_cutoff`.
    """
    checks: list[tuple[str, str | None]] = [
        ("ontology snapshot", obo_version),
        ("IA", ia_ref),
    ]
    if extra_refs:
        checks.extend(extra_refs.items())
    violations: list[str] = []
    for artifact, ref in checks:
        try:
            assert_release_not_after_cutoff(
                declared_band, artifact=artifact, release_ref=ref
            )
        except CutoffViolationError as exc:
            violations.append(str(exc))
    return violations


#: Manifest keys whose values are date-bearing release references the
#: no-future-data rule must order against the band cutoff. Each maps to a
#: human label for the offending artifact. ``scripts/export_lafa_bundle.py``
#: records these on every bundle it emits so the bundle is self-verifying.
_MANIFEST_RELEASE_KEYS: dict[str, str] = {
    "obo_version": "ontology snapshot",
    "ia_ref": "IA",
    "knn_corpus_release": "KNN candidate corpus",
    "label_release": "labels",
}


def manifest_cutoff_violations(manifest: dict[str, object]) -> list[str]:
    """Collect every no-future-data violation declared by a bundle manifest.

    A bundle manifest produced by the single-``cutoff`` inference path
    (``scripts/export_lafa_bundle.py``) records the band it was cut for
    (``cutoff`` or, for legacy bundles, ``cutoff_version``) plus the
    date-bearing release reference of each artifact it froze
    (``obo_version`` and any of :data:`_MANIFEST_RELEASE_KEYS`). This walks
    those references and orders each against the band's ``t0_cutoff`` via
    :func:`assert_release_not_after_cutoff`, so the cutoff CI guard can
    verify an *emitted* bundle, not just the registry.

    Returns the list of violation messages (empty when the bundle is clean
    or declares no recognised band). A manifest with no resolvable band is a
    no-op here: bundles predating the registry are not retro-validated.
    """
    declared = manifest.get("cutoff") or manifest.get("cutoff_version")
    if not isinstance(declared, str):
        return []
    try:
        resolve_band(declared)
    except BandMismatchError:
        # An unknown band (e.g. a legacy free-text cutoff_version) cannot be
        # ordered; the band guard owns set-membership for those.
        return []
    extra_refs: dict[str, str] = {}
    obo_version: str | None = None
    ia_ref: str | None = None
    for key, label in _MANIFEST_RELEASE_KEYS.items():
        value = manifest.get(key)
        if not isinstance(value, str) or not value:
            continue
        if key == "obo_version":
            obo_version = value
        elif key == "ia_ref":
            ia_ref = value
        else:
            extra_refs[label] = value
    return cutoff_violations_for_cell(
        declared,
        obo_version=obo_version,
        ia_ref=ia_ref,
        extra_refs=extra_refs or None,
    )
