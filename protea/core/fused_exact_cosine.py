"""The fused exact cosine: one configuration whose search adds its components' exact cosines by weight (ADR-D73).

A configuration that stores no vector of its own. Its declaration names its components, each
with a positive weight, the weights summing to one, and its search ranks every donor by
``sum_i w_i * cosine_i``, each component's exact cosine computed as that component's own exact
search computes it (``protea_method.fused_cosine``):

- ``dense``: a configuration whose vectors are stored dense (``halfvec``), compared by the
  cosine of the stored vectors (``DenseCosine``); Ankh base untruncated, the carried encoder,
  the residue-triple fingerprint;
- ``stored-sparse``: a configuration whose vectors are stored sparse (``vector_storage``
  ``sparse``, ADR-D72), compared by their plain cosine (``SparseCosine``); the lexicon theme
  mass;
- ``standardised-residue-words``: the standardised residue words (ADR-D71), counted from the
  sequences and compared by the cosine of their standardised frequencies
  (``StandardisedSparseCosine``).

The author chose it on 2026-12-05 ("Suma de cosenos exactos"): no single dense vector can hold
an exact sparse part, so the fusion is a sum of exact cosines rather than one concatenated bank
(:mod:`protea.core.weighted_cosine_fusion`, which stays for dense parts).

THE WORDS ARE NAMED BY KIND, NOT BY PHOTO. A words configuration is one per photo: each window
is standardised on its own t0 photo. The declaration names the words by what they are (the
alphabet, the word length and the offset) and the search resolves the words configuration of
the run's photo, so one fused configuration is one method on every window, as Ankh base is one
configuration on every window. Its weights are picked once on the three fitting windows, and
the pick, the reading at 211->227 and any later window name the same configuration; the
receipt of each run names the words configuration it resolved. Naming the photo's words
configuration instead would make one configuration per photo for the same weights, so the pick
would have to write three of them and the reading a fourth.

ONE CONFIGURATION PER DECLARATION. The configuration's ``model_name`` is
``fused-exact-cosine/<sha256 of its declaration>`` (:func:`declaration`: the components in a
canonical order, each with its weight, and where the weights came from, as canonical JSON and a
newline). The declaration lives in the artifact store under its sha256
(:func:`declaration_key`), written by :func:`write_declaration`, and :func:`resolve` reads it
and refuses one that is missing, does not hash to its name or is not canonical. Its backend,
``fused-exact-cosine``, is a producer tag in ``VALID_BACKENDS`` that only these configurations
carry. It is not in the leakage guard's ``FITTED_BACKENDS``: nothing inside the configuration is
fitted on labels. The weights, though, may be picked by F on fitting windows, which reads those
windows' labels; the declaration says so (``weights_pick``: the pick's record and the last
release whose labels it read), and the guard holds such a configuration to frames that start at
or after that release (:func:`weights_release`, read by
``protea.core._evaluation_leakage``). The recipe's layer and pooling fields describe no model.

WHAT A DECLARATION REFUSES (:func:`declaration`): no component; a kind outside the three; a
weight that is not a positive finite number; weights whose sum lies farther than
:data:`WEIGHT_TOLERANCE` from one (protea-method's tolerance: the weights are used as given,
never rescaled, so they must be declared normalised); a configuration named twice; more than one
words component; words of another alphabet, length or offset than the platform's. What needs the
store's tables (a component that is itself fused, a fitted component, a component of another
storage than its kind or embedded in chunks, words of another photo than the run's cut, a
component whose admitted donors are not exactly the donors of the pool the search reads, both
ways, and pools that would not fit the batch worker) is refused by the predict path before a set
exists (``predict_go_terms._fused_cosine``).

THE DESCRIPTION NAMES EACH STORED COMPONENT by its configuration id and the ``model_name`` the
platform's database holds for it (:func:`stored_names`), which the command line reads before it
writes the declaration. A component whose configuration the database does not hold has no name
to give, and only that one is described as unnamed.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import sys
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from protea.core.embedding_identity import derive_embedding_config_id
from protea.core.residue_word_fingerprint import ALPHABET
from protea.core.residue_word_statistics import (
    STANDARD_DEVIATION_OFFSET,
    WordStatisticsRefused,
    canonical_json,
    checked_sha256,
)
from protea.core.standardised_residue_words import BACKEND as WORDS_BACKEND
from protea.core.standardised_residue_words import WORD_LENGTH

__all__ = [
    "BACKEND",
    "COMPONENT_KEYS",
    "COMPONENT_KINDS",
    "DECLARATION_FOLDER",
    "DECLARATION_KEYS",
    "DENSE",
    "STORED_SPARSE",
    "WEIGHTS_PICK_KEYS",
    "WEIGHT_TOLERANCE",
    "WORDS",
    "FusedDeclarationRefused",
    "component",
    "configuration",
    "configuration_id",
    "configuration_recipe",
    "declaration",
    "declaration_key",
    "declaration_sha256",
    "main",
    "model_name",
    "read_declaration",
    "resolve",
    "stored_names",
    "weights_release",
    "write_declaration",
]

#: The producer tag of these configurations, in ``VALID_BACKENDS``.
BACKEND = "fused-exact-cosine"
#: The store's folder of declarations, one folder per sha256.
DECLARATION_FOLDER = BACKEND
#: The three kinds of component, each an exact cosine of protea-method's ``fused_cosine``.
DENSE = "dense"
STORED_SPARSE = "stored-sparse"
WORDS = WORDS_BACKEND
COMPONENT_KINDS = (DENSE, STORED_SPARSE, WORDS)
#: The keys of a declaration, of each kind of component and of a weight pick.
DECLARATION_KEYS = ("components", "weights_pick")
COMPONENT_KEYS: Mapping[str, tuple[str, ...]] = {
    DENSE: ("kind", "embedding_config_id", "weight"),
    STORED_SPARSE: ("kind", "embedding_config_id", "weight"),
    WORDS: ("kind", "alphabet", "word_length", "standard_deviation_offset", "weight"),
}
WEIGHTS_PICK_KEYS = ("record_sha256", "last_release_read")
#: How far the weights' sum may lie from one: protea-method's ``fused_cosine.WEIGHT_TOLERANCE``,
#: which refuses the same sums at the search.
WEIGHT_TOLERANCE = 1e-9


class FusedDeclarationRefused(ValueError):
    """A declaration that cannot name a fused exact cosine; nothing is written past the refusal."""


def component(kind: str, weight: float, embedding_config_id: Any = None) -> dict[str, Any]:
    """One component as the declaration holds it: a stored configuration by id, the words by kind."""
    if kind not in COMPONENT_KINDS:
        raise FusedDeclarationRefused(
            f"a component's kind is one of {list(COMPONENT_KINDS)}, got {kind!r}"
        )
    if kind == WORDS:
        if embedding_config_id is not None:
            raise FusedDeclarationRefused(
                "the words are named by kind, not by configuration: the search resolves the "
                "words configuration of the run's photo"
            )
        return {
            "kind": WORDS,
            "alphabet": ALPHABET,
            "word_length": WORD_LENGTH,
            "standard_deviation_offset": STANDARD_DEVIATION_OFFSET,
            "weight": _checked_weight(weight),
        }
    try:
        config_id = str(uuid.UUID(str(embedding_config_id)))
    except ValueError as wrong:
        raise FusedDeclarationRefused(
            f"a {kind} component names its configuration by id, got {embedding_config_id!r}"
        ) from wrong
    return {"kind": kind, "embedding_config_id": config_id, "weight": _checked_weight(weight)}


def _checked_weight(weight: Any) -> float:
    if isinstance(weight, bool) or not isinstance(weight, int | float):
        raise FusedDeclarationRefused(f"a weight is a number, got {weight!r}")
    value = float(weight)
    if not math.isfinite(value) or value <= 0.0:
        raise FusedDeclarationRefused(f"a weight is positive and finite, got {weight!r}")
    return value


def _canonical_component(given: Mapping[str, Any]) -> dict[str, Any]:
    """``given`` rebuilt from its kind, refused unless it holds exactly its kind's keys and values."""
    kind = given.get("kind")
    if kind not in COMPONENT_KINDS:
        raise FusedDeclarationRefused(
            f"a component's kind is one of {list(COMPONENT_KINDS)}, got {kind!r}"
        )
    if set(given) != set(COMPONENT_KEYS[kind]):
        raise FusedDeclarationRefused(
            f"a {kind} component holds the keys {sorted(COMPONENT_KEYS[kind])}, got {sorted(given)}"
        )
    built = component(kind, given["weight"], given.get("embedding_config_id"))
    if kind == WORDS:
        stated = (given["alphabet"], given["word_length"], given["standard_deviation_offset"])
        platform = (ALPHABET, WORD_LENGTH, STANDARD_DEVIATION_OFFSET)
        if stated != platform:
            raise FusedDeclarationRefused(
                f"the words component states (alphabet, word length, offset) {stated}, and the "
                f"platform's standardised residue words are {platform}"
            )
    return built


def _order(part: Mapping[str, Any]) -> tuple[str, str]:
    return str(part["kind"]), str(part.get("embedding_config_id", ""))


def _checked_pick(pick: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if pick is None:
        return None
    if set(pick) != set(WEIGHTS_PICK_KEYS):
        raise FusedDeclarationRefused(
            f"a weight pick holds the keys {sorted(WEIGHTS_PICK_KEYS)}, got {sorted(pick)}"
        )
    release = pick["last_release_read"]
    if isinstance(release, bool) or not isinstance(release, int) or release <= 0:
        raise FusedDeclarationRefused(
            f"a weight pick's last_release_read is a release ordinal, got {release!r}"
        )
    try:
        record = checked_sha256(pick["record_sha256"], "a weight pick's record")
    except WordStatisticsRefused as wrong:
        raise FusedDeclarationRefused(str(wrong)) from wrong
    return {"record_sha256": record, "last_release_read": release}


def declaration(
    components: Sequence[Mapping[str, Any]], weights_pick: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """What one configuration declares: its components in canonical order, and its weights' pick.

    The order is by kind, then by configuration id, so the same components in any order give
    the same declaration, and the fused sum adds them in that order. ``weights_pick`` is None
    for weights declared by hand, which read no label, or the pick's record and the last release
    whose labels the pick read (:func:`weights_release`).
    """
    if not components:
        raise FusedDeclarationRefused("a fused exact cosine needs at least one component")
    parts = sorted((_canonical_component(given) for given in components), key=_order)
    named = [part["embedding_config_id"] for part in parts if part["kind"] != WORDS]
    if len(named) != len(set(named)):
        raise FusedDeclarationRefused(
            f"a configuration is named twice among the components {sorted(named)}"
        )
    if sum(part["kind"] == WORDS for part in parts) > 1:
        raise FusedDeclarationRefused("the words are one component at most")
    total = math.fsum(part["weight"] for part in parts)
    if abs(total - 1.0) > WEIGHT_TOLERANCE:
        raise FusedDeclarationRefused(
            f"the weights {[part['weight'] for part in parts]} sum to {total!r}, not to 1 within "
            f"{WEIGHT_TOLERANCE:g}: they are used as given and never rescaled"
        )
    return {"components": parts, "weights_pick": _checked_pick(weights_pick)}


def declaration_sha256(declared: Mapping[str, Any]) -> str:
    """The sha256 of a declaration as canonical JSON and a newline: what names the configuration."""
    return hashlib.sha256(canonical_json(declared)).hexdigest()


def _checked_digest(digest: str) -> str:
    try:
        return checked_sha256(digest, "a declaration of a fused exact cosine")
    except WordStatisticsRefused as wrong:
        raise FusedDeclarationRefused(str(wrong)) from wrong


def declaration_key(digest: str) -> str:
    """Where the declaration named ``digest`` lives in the store: the one spelling."""
    return f"{DECLARATION_FOLDER}/{_checked_digest(digest)}/declaration.json"


def model_name(digest: str) -> str:
    """The configuration's ``model_name``: the tag and the sha256 of its declaration."""
    return f"{BACKEND}/{_checked_digest(digest)}"


def configuration_recipe(digest: str) -> dict[str, Any]:
    """The identity fields of the configuration of one declaration, every one stated."""
    return {
        "model_name": model_name(digest),
        "model_backend": BACKEND,
        "layer_indices": [0],
        "layer_agg": "none",
        "pooling": "mean",
        "normalize_residues": False,
        "normalize": False,
        "embedding_scale": 1.0,
        "max_length": None,
        "use_chunking": False,
        "chunk_size": 512,
        "chunk_overlap": 0,
    }


def configuration_id(digest: str) -> uuid.UUID:
    """The content-derived id the platform gives the configuration of one declaration."""
    return derive_embedding_config_id(configuration_recipe(digest))


def _part_phrase(part: Mapping[str, Any], names: Mapping[str, str]) -> str:
    if part["kind"] == WORDS:
        what = f"the standardised residue words of {part['word_length']} of the run's photo"
    else:
        config_id = part["embedding_config_id"]
        what = f"{part['kind']} configuration {config_id} ({names.get(config_id, 'unnamed')})"
    return f"{part['weight']!r} x {what}"


def stored_names(session: Any, declared: Mapping[str, Any]) -> dict[str, str]:
    """Each stored component's configuration id and the ``model_name`` the database holds for it.

    By primary key, one query for every stored component; the words component names no
    configuration and is not read. A configuration the database does not hold is left out, so
    :func:`configuration` describes that component, and only that one, as unnamed.
    """
    from sqlalchemy import column, select, table

    ids = sorted(
        {part["embedding_config_id"] for part in declared["components"] if part["kind"] != WORDS}
    )
    if not ids:
        return {}
    configs = table("embedding_config", column("id"), column("model_name"))
    found = session.execute(
        select(configs.c.id, configs.c.model_name).where(
            configs.c.id.in_([uuid.UUID(config_id) for config_id in ids])
        )
    )
    return {str(config_id): str(name) for config_id, name in found}


def configuration(declared: Mapping[str, Any], names: Mapping[str, str]) -> dict[str, Any]:
    """The body of ``POST /embeddings/configs`` that registers one declaration.

    ``names`` maps each stored component's configuration id to its ``model_name``
    (:func:`stored_names`), for the description; a component it does not name is described as
    unnamed. Not fitted on annotations, so the body declares no training release and the kind
    ``pretrained``; its lineage is its own.
    """
    digest = declaration_sha256(declared)
    parts = declared["components"]
    pick = declared["weights_pick"]
    weights = (
        "declared by hand, reading no label"
        if pick is None
        else (
            f"picked by F on fitting windows whose labels run to release "
            f"{pick['last_release_read']} (pick record sha256 {pick['record_sha256']})"
        )
    )
    return {
        **configuration_recipe(digest),
        "kind": "pretrained",
        "family": BACKEND,
        "display_name": f"fused exact cosine of {len(parts)} components ({digest[:8]})",
        "description": (
            "A fused exact cosine, label-free inside: each donor is ranked by the weighted sum "
            "of its components' exact cosines, "
            + "; ".join(_part_phrase(part, names) for part in parts)
            + f". The weights were {weights}. Nothing is stored per protein: the search reads "
            f"each component's own rows (declaration sha256 {digest})."
        ),
    }


def write_declaration(store: Any, declared: Mapping[str, Any]) -> str:
    """Put a declaration in the store under its sha256, refused unless it is canonical; its sha256."""
    canonical = declaration(declared["components"], declared["weights_pick"])
    if canonical_json(canonical) != canonical_json(declared):
        raise FusedDeclarationRefused("the declaration is not in its canonical form")
    digest = declaration_sha256(canonical)
    store.put(declaration_key(digest), canonical_json(canonical))
    return digest


def read_declaration(store: Any, digest: str) -> dict[str, Any]:
    """The declaration named ``digest``, from the store, refused unless it hashes to its name and is canonical."""
    key = declaration_key(digest)
    if not store.exists(key):
        raise FusedDeclarationRefused(
            f"the store holds no declaration of a fused exact cosine {digest} "
            "(write_declaration writes it, python -m protea.core.fused_exact_cosine among others)"
        )
    blob = store.get(key)
    if hashlib.sha256(blob).hexdigest() != digest:
        raise FusedDeclarationRefused(
            f"the declaration of a fused exact cosine {digest} does not hash to its name"
        )
    # The bytes, not the parsed values: two spellings of one declaration (key order, spacing,
    # 1 against 1.0) parse to equal dicts and hash to two names, two configuration ids.
    declared: dict[str, Any] = json.loads(blob)
    if (
        not isinstance(declared, dict)
        or set(declared) != set(DECLARATION_KEYS)
        or canonical_json(declaration(declared["components"], declared["weights_pick"])) != blob
    ):
        raise FusedDeclarationRefused(
            f"the declaration of a fused exact cosine {digest} is not in its canonical form"
        )
    return declared


def resolve(store: Any, name: str) -> tuple[str, dict[str, Any]]:
    """The sha256 and the declaration a configuration's ``model_name`` names, verified."""
    tag, _, digest = str(name).partition("/")
    if tag != BACKEND:
        raise FusedDeclarationRefused(f"{name!r} is not a configuration of {BACKEND}")
    digest = _checked_digest(digest)
    return digest, read_declaration(store, digest)


def weights_release(declared: Mapping[str, Any]) -> int | None:
    """The last release whose labels the weights' pick read, or None for weights declared by hand."""
    pick = declared["weights_pick"]
    return None if pick is None else int(pick["last_release_read"])


def _store() -> Any:
    from protea.infrastructure.settings import load_settings
    from protea.infrastructure.storage import get_artifact_store

    return get_artifact_store(load_settings(Path(__file__).resolve().parents[2]))


def _database() -> Any:
    """A session on the platform's database, the one the settings name beside the store."""
    from protea.infrastructure.session import build_session_factory
    from protea.infrastructure.settings import load_settings

    settings = load_settings(Path(__file__).resolve().parents[2])
    return build_session_factory(settings.db_url)()


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m protea.core.fused_exact_cosine",
        description=(
            "Write a fused exact cosine's declaration to the artifact store and print the body "
            "of POST /embeddings/configs that registers it, its description naming each stored "
            "component by the model_name the platform's database holds."
        ),
    )
    parser.add_argument(
        "--component",
        action="append",
        required=True,
        metavar="KIND=WEIGHT[@CONFIG]",
        help=(
            f"a component: {DENSE}=0.5@<config id>, {STORED_SPARSE}=0.2@<config id> or "
            f"{WORDS}=0.3; repeated, the weights summing to one"
        ),
    )
    parser.add_argument("--pick-record-sha256", help="the weight pick's record, by sha256")
    parser.add_argument(
        "--last-release-read", type=int, help="the last release whose labels the pick read"
    )
    return parser


def _parsed_component(text: str) -> dict[str, Any]:
    kind, _, rest = text.partition("=")
    weight, _, config_id = rest.partition("@")
    try:
        value = float(weight)
    except ValueError as wrong:
        raise FusedDeclarationRefused(f"{text!r}: the weight is not a number") from wrong
    return component(kind, value, config_id or None)


def main(argv: Sequence[str] | None = None) -> int:
    """Write a declaration to the store and print its configuration's body; 2 on a refusal.

    The stored components' names are read from the database before anything is written.
    """
    args = _parser().parse_args(argv)
    try:
        pick = None
        if args.pick_record_sha256 is not None or args.last_release_read is not None:
            pick = {
                "record_sha256": args.pick_record_sha256,
                "last_release_read": args.last_release_read,
            }
        declared = declaration([_parsed_component(text) for text in args.component], pick)
        with _database() as session:
            names = stored_names(session, declared)
        digest = write_declaration(_store(), declared)
    except FusedDeclarationRefused as refused:
        print(f"refused: {refused}", file=sys.stderr)
        return 2
    body = configuration(declared, names)
    print(json.dumps({"declaration_sha256": digest, "configuration": body}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
