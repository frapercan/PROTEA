"""Load the embedding bank of a set of photos computed away from the server (ADR-D62).

The cluster half is :mod:`protea.core.embedding_bank.build`. This operation refuses
before writing anything unless:

- ``bank-<config>.json`` hashes to the sha256 the payload names, is ``complete``
  and names the payload's configuration, whose recipe derives its id and is the
  stored configuration's recipe, field for field;
- a weighted cosine fusion's bank names its parts, and none of their backends is
  one the leakage guard counts as fitted (``FITTED_BACKENDS``), which the fusion
  also refused when it was written: the guard reads only the fused backend;
- every photo it names is a loaded photo, found by its manifest's sha256, of the
  same cut and kind;
- the manifest's ``vector_storage`` (``dense`` when a manifest names none) is the
  configuration's (ADR-D72);
- every shard still hashes to what the manifest recorded and holds the rows it
  counted, each a vector of the manifest's width (a dense bank), or a list of
  int32 indices and one of float32 values (a sparse bank);
- the bank's md5s are unique, each is a ``sequence`` row, and together they are
  exactly the md5s of the members of those photos.

Then it puts the manifest in the artifact store, writes the ``embedding_bank`` row
and loads the shards, one transaction each: a binary COPY into a temporary table,
then an INSERT into ``sequence_embedding`` that names the bank and keeps (and
counts) a row that is already there. A dense bank's rows go into ``embedding``, a
sparse bank's into ``sparse_embedding``, each vector's indices as the shard holds
them (the binary form counts from zero, as the shard does, where the text form
counts from one) and its values in single precision, bit for bit. A rerun of the
same manifest resumes at the first shard not loaded; a loaded bank is a no-op.
"""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import field_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core import (
    lexicon_theme_mass,
    own_encoder,
    residue_word_fingerprint,
    weighted_cosine_fusion,
)
from protea.core._evaluation_leakage import FITTED_BACKENDS
from protea.core.code_revision import code_revision
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.contracts.short_name import SHORT_NAME_MAX
from protea.core.embedding_bank.vector_storage import vector_storage_of
from protea.core.embedding_identity import derive_embedding_config_id, recipe_of
from protea.core.operations._bank_population import population_gaps
from protea.core.source_guards import SourceGuardError
from protea.core.utils import contract_payload, job_id_from_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.embedding.embedding_bank import EmbeddingBank
from protea.infrastructure.orm.models.embedding.embedding_config import (
    LEXICON_THEME_MASS_BACKEND,
    OWN_ENCODER_BACKEND,
    RESIDUE_WORD_FINGERPRINT_BACKEND,
    SPARSE_STORAGE,
    STANDARD_MAX_LENGTH,
    WEIGHTED_COSINE_FUSION_BACKEND,
    EmbeddingConfig,
)
from protea.infrastructure.settings import load_settings
from protea.infrastructure.storage import get_artifact_store

#: Rows read from a shard at a time, so a worker capped at two gigabytes never
#: holds a whole shard of the widest model (some 150,000 rows of 2,560 halves).
BATCH_ROWS = 10_000


class EmbeddingBankRefused(SourceGuardError):
    """An embedding bank the loader will not write, with the reason."""


class LoadEmbeddingBankPayload(ProteaPayload, frozen=True):
    """Where the bank's files are, which configuration and what its manifest hashes to."""

    bank_dir: str
    embedding_config_id: str
    manifest_sha256: str

    @field_validator("embedding_config_id", mode="before")
    @classmethod
    def config_must_be_a_uuid(cls, v: Any) -> str:
        return str(uuid.UUID(str(v)))

    @property
    def config_id(self) -> uuid.UUID:
        return uuid.UUID(self.embedding_config_id)

    @field_validator("manifest_sha256", mode="before")
    @classmethod
    def digest_must_be_hex64(cls, v: Any) -> str:
        text = str(v).strip().lower()
        if len(text) != 64 or any(c not in "0123456789abcdef" for c in text):
            raise ValueError("manifest_sha256 must be 64 hexadecimal characters")
        return text


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 22), b""):
            digest.update(block)
    return digest.hexdigest()


def manifest_path(bank_dir: Path, config_id: uuid.UUID) -> Path:
    """Where the builder writes a configuration's manifest: the one spelling."""
    return bank_dir / f"bank-{config_id}.json"


def shard_path(bank_dir: Path, config_id: uuid.UUID, shard: int) -> Path:
    """Where the builder writes a configuration's shard: the one spelling."""
    return bank_dir / "vectors" / str(config_id) / f"shard-{shard:05d}.parquet"


def read_bank_manifest(
    bank_dir: Path, config_id: uuid.UUID, expected_sha256: str
) -> dict[str, Any]:
    """The verified manifest, refused unless it hashes as named, is complete and is this config's."""
    path = manifest_path(bank_dir, config_id)
    if not path.is_file():
        raise EmbeddingBankRefused(f"{path} does not exist")
    got = _file_sha256(path)
    if got != expected_sha256:
        raise EmbeddingBankRefused(f"{path.name} hashes to {got}, not to {expected_sha256}")
    manifest: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    if manifest.get("status") != "complete":
        raise EmbeddingBankRefused(
            f"the bank's status is {manifest.get('status')!r}: only a complete bank loads"
        )
    if manifest.get("config_id") != str(config_id):
        raise EmbeddingBankRefused(
            f"the manifest is the bank of {manifest.get('config_id')}, not of {config_id}"
        )
    for key in ("model_revision", "software", "card"):
        if not manifest.get(key):
            raise EmbeddingBankRefused(f"the manifest does not name its {key}")
    check_fusion_parts(manifest)
    return manifest


def check_fusion_parts(manifest: dict[str, Any]) -> None:
    """A weighted cosine fusion's bank, refused unless it names its parts and none is fitted.

    The leakage guard reads only the fused configuration's backend, which fits nothing, so
    the fusion refuses a fitted part when it writes the bank
    (:func:`protea.core.weighted_cosine_fusion.part_manifests`); the loader refuses it again
    from the manifest's block. Any other bank passes.
    """
    if (manifest.get("recipe") or {}).get("model_backend") != WEIGHTED_COSINE_FUSION_BACKEND:
        return
    parts = (manifest.get(weighted_cosine_fusion.BLOCK) or {}).get("parts") or []
    if len(parts) < 2 or any(not part.get("model_backend") for part in parts):
        raise EmbeddingBankRefused("the fusion's manifest does not name its parts' backends")
    fitted = [p["embedding_config_id"] for p in parts if p["model_backend"] in FITTED_BACKENDS]
    if fitted:
        raise EmbeddingBankRefused(f"the fusion's parts {fitted} are fitted: a fusion fits nothing")


def checked_config(session: Session, manifest: dict[str, Any]) -> EmbeddingConfig:
    """The stored configuration, refused unless the manifest's recipe is it, field for field,
    and its vectors are stored where the bank's go."""
    recipe = manifest["recipe"]
    derived = derive_embedding_config_id(recipe)
    if str(derived) != manifest["config_id"]:
        raise EmbeddingBankRefused(f"the manifest's recipe derives {derived}")
    config = session.get(EmbeddingConfig, derived)
    if config is None:
        raise EmbeddingBankRefused(f"no stored embedding configuration {derived}")
    stored = json.loads(json.dumps(recipe_of(config), default=str))
    if stored != json.loads(json.dumps(recipe, default=str)):
        raise EmbeddingBankRefused(f"configuration {derived} is not the recipe the bank used")
    if config.vector_storage != vector_storage_of(manifest):
        raise EmbeddingBankRefused(
            f"configuration {derived} stores its vectors {config.vector_storage}, and the bank's "
            f"are {vector_storage_of(manifest)}"
        )
    return config


def photos_of(session: Session, manifest: dict[str, Any]) -> list[CutPhoto]:
    """The loaded photos the bank covers, each by its manifest's sha256, cut and kind."""
    photos = []
    for named in manifest["photos"]:
        photo = session.execute(
            select(CutPhoto).where(CutPhoto.manifest_sha256 == named["manifest_sha256"])
        ).scalar_one_or_none()
        if photo is None:
            raise EmbeddingBankRefused(
                f"no loaded photo has manifest {named['manifest_sha256']}: load the photo first"
            )
        if photo.cut_release != int(named["cut_release"]) or photo.kind != named["kind"]:
            raise EmbeddingBankRefused(
                f"the photo with that manifest is cut {photo.cut_release} ({photo.kind}), not "
                f"cut {named['cut_release']} ({named['kind']})"
            )
        photos.append(photo)
    return photos


#: The columns of a sparse bank's shard besides ``md5``: each row's indices and values.
SPARSE_COLUMNS = {"themes": pa.list_(pa.int32()), "shares": pa.list_(pa.float32())}


def _width_problem(handle: pq.ParquetFile, manifest: dict[str, Any]) -> str | None:
    """Why a shard's vectors are not the manifest's, or None: dense ones of its width, or
    sparse ones of int32 indices and float32 values."""
    schema = handle.schema_arrow
    if vector_storage_of(manifest) == SPARSE_STORAGE:
        found = {name: schema.field(name).type for name in schema.names if name in SPARSE_COLUMNS}
        if found != SPARSE_COLUMNS or int(manifest["dim"]) < 1:
            return f"columns {found} of a sparse bank of {manifest['dim']} dimensions"
        return None
    if "vector" not in schema.names:
        return f"columns {schema.names} of a dense bank"
    width = schema.field("vector").type.list_size
    return None if width == int(manifest["dim"]) else f"vectors of {width} dimensions"


def _null_in_a_sparse_shard(handle: pq.ParquetFile) -> str | None:
    """Where a sparse shard holds a null, or None: a row whose themes or shares are null, or a
    null among a row's entries. Neither has a value the binary copy could send: a null list
    has no length to pair, and a null entry fails the copy's conversion."""
    for batch in handle.iter_batches(batch_size=BATCH_ROWS, columns=list(SPARSE_COLUMNS)):
        for name in SPARSE_COLUMNS:
            column = batch.column(name)
            if column.null_count:
                return f"a row whose {name} are null"
            if column.flatten().null_count:
                return f"a null among a row's {name}"
    return None


def check_shards(bank_dir: Path, manifest: dict[str, Any]) -> None:
    """Every shard hashes as recorded and holds its rows, its vectors the manifest's kind and
    width; a sparse shard, no null among its themes and shares."""
    config_id = uuid.UUID(manifest["config_id"])
    sparse = vector_storage_of(manifest) == SPARSE_STORAGE
    total = 0
    for shard in manifest["shards"]:
        path = shard_path(bank_dir, config_id, int(shard["shard"]))
        if not path.is_file() or _file_sha256(path) != shard["sha256"]:
            raise EmbeddingBankRefused(f"{path.name} is missing or does not hash as recorded")
        handle = pq.ParquetFile(path)
        problem = _width_problem(handle, manifest)
        if handle.metadata.num_rows != int(shard["rows"]) or problem is not None:
            raise EmbeddingBankRefused(
                f"{path.name} holds {handle.metadata.num_rows} rows ({problem or 'as recorded'}), "
                f"the manifest {shard['rows']} of {manifest['dim']} dimensions "
                f"({vector_storage_of(manifest)})"
            )
        null = _null_in_a_sparse_shard(handle) if sparse else None
        if null is not None:
            raise EmbeddingBankRefused(
                f"{path.name} holds {null}: a sparse row holds its themes and shares, no null"
            )
        total += int(shard["rows"])
    if total != int(manifest["sequences"]):
        raise EmbeddingBankRefused(f"the shards hold {total} rows for {manifest['sequences']}")


def _raw(session: Session) -> Any:
    return session.connection().connection.driver_connection


def check_population(
    session: Session, bank_dir: Path, manifest: dict[str, Any], photos: list[CutPhoto]
) -> None:
    """The bank's md5s are unique, each a sequence, and exactly the photos' member md5s."""
    config_id = uuid.UUID(manifest["config_id"])
    paths = [shard_path(bank_dir, config_id, int(s["shard"])) for s in manifest["shards"]]
    gaps = population_gaps(session, paths, [photo.id for photo in photos])
    if gaps.get("duplicates"):
        raise EmbeddingBankRefused("a sequence md5 appears twice in the bank")
    if gaps:
        raise EmbeddingBankRefused(f"the bank is not the photos' members: {gaps}")


def bank_key_for(config_id: uuid.UUID, manifest_sha256: str) -> str:
    """Where a bank's manifest lives in the artifact store: the one spelling."""
    return f"embedding-banks/{config_id}/{manifest_sha256}/bank.json"


def store_manifest(bank_dir: Path, config_id: uuid.UUID, manifest_sha256: str) -> str:
    """Put the verified manifest in the artifact store; return its URI."""
    project_root = Path(__file__).resolve().parents[3]
    store = get_artifact_store(load_settings(project_root))
    key = bank_key_for(config_id, manifest_sha256)
    return str(store.put(key, manifest_path(bank_dir, config_id)))


def _model_slug(model: str) -> str:
    """The model's part of a bank's short name.

    A hub name gives its last part (``ElnaggarLab/ankh-base`` gives ``ankh-base``).
    A model named by the digest of its weights (``jepa-segments/<sha256>``, the own
    encoder) gives its name and the digest's first twelve characters, so two
    encoders' banks get two names.
    """
    head, _, tail = model.rpartition("/")
    base = f"{head}-{tail[:12]}" if head and re.fullmatch(r"[0-9a-f]{64}", tail) else tail
    return re.sub(r"-+", "-", re.sub(r"[^a-z0-9]", "-", base.lower())).strip("-")


def _own_encoder_description(manifest: dict[str, Any], cuts: list[int]) -> str:
    """The long descriptor of the own segment encoder's bank (``protea.core.own_encoder``).

    A bank whose block says how its vectors were read (``reading``) and that they were not
    centred (``centred``) is described in those words; an earlier bank by its first
    ``max_segments`` segments.
    """
    own = manifest["own_encoder"]
    lexicon = own["lexicon"]
    first = f"the target encoder's mean over a protein's first {own['max_segments']} segments"
    reading = own.get("reading", first)
    stored = "neither centred nor normalised" if own.get("centred") is False else "not normalised"
    return (
        f"The embedding bank of the own segment encoder {own['name']} (method family "
        f"{own['family']}, label-free, weights sha256 {str(manifest['model_revision'])[:12]}) "
        f"over the {manifest['sequences']:,} unique member sequences of the photos of cuts "
        f"{', '.join(map(str, cuts))} (ADR-D62): {reading} of the lexicon {lexicon['name']}'s "
        f"cut (bank manifest {str(lexicon['bank_manifest_sha256'])[:12]}), {manifest['dim']} "
        f"dimensions stored as halfvec, {stored}. The encoder was "
        f"{own_encoder.training_phrase(own)}; computed on {manifest['card']}."
    )


def _fingerprint_description(manifest: dict[str, Any], cuts: list[int]) -> str:
    """The long descriptor of the residue word fingerprint's bank (its manifest's block)."""
    block = manifest[residue_word_fingerprint.BLOCK]
    zero = f"{block['without_words']:,} sequences without any word"
    if block.get("folded_to_zero"):
        zero += f" and {block['folded_to_zero']:,} whose words cancel in the folding"
    return (
        f"The embedding bank of the residue word fingerprint (label-free and free of any "
        f"model, folding table sha256 {str(manifest['model_revision'])[:12]}) over the "
        f"{manifest['sequences']:,} unique member sequences of the photos of cuts "
        f"{', '.join(map(str, cuts))} (ADR-D62): the counts of each protein's words of "
        f"{block['word_length']} consecutive residues of the {len(block['alphabet'])} standard "
        f"amino acids, folded into {block['width']:,} dimensions by signed feature hashing "
        f"(seed {block['seed']}) and scaled to unit length, stored as halfvec; {zero} have a "
        f"zero vector. Computed on {manifest['card']}."
    )


def _fusion_description(manifest: dict[str, Any], cuts: list[int]) -> str:
    """The long descriptor of a weighted cosine fusion's bank (its manifest's block)."""
    block = manifest[weighted_cosine_fusion.BLOCK]
    parts = "; ".join(
        f"{p['model_name']} ({p['dim']} dimensions, bank manifest "
        f"{str(p['bank_manifest_sha256'])[:12]}) at share {p['share']:g}"
        for p in block["parts"]
    )
    return (
        f"The embedding bank of a weighted cosine fusion (declaration sha256 "
        f"{str(block['declaration_sha256'])[:12]}) over the {manifest['sequences']:,} unique "
        f"member sequences of the photos of cuts {', '.join(map(str, cuts))} (ADR-D62): each "
        f"part's vector at unit length, scaled by the square root of its share and joined, so "
        f"the cosine is the shares' weighted sum of the parts' cosines: {parts}. "
        f"{manifest['dim']:,} dimensions stored as halfvec; {block['rows_with_a_zero_part']:,} "
        f"rows have a zero part. Computed on {manifest['card']}."
    )


def _theme_mass_description(manifest: dict[str, Any], cuts: list[int]) -> str:
    """The long descriptor of the lexicon theme mass's bank (its manifest's block)."""
    block = manifest[lexicon_theme_mass.BLOCK]
    return (
        f"The embedding bank of the lexicon theme mass (label-free, lexicon {block['lexicon']} "
        f"with sha256 {str(block['lexicon_sha256'])[:12]}, declaration sha256 "
        f"{str(manifest['model_revision'])[:12]}) over the {manifest['sequences']:,} unique "
        f"member sequences of the photos of cuts {', '.join(map(str, cuts))} (ADR-D62): each "
        f"protein's share of its length that each of the lexicon's {block['theme_count']:,} themes "
        f"explains, from the lexicon bank's mass pass (manifest "
        f"{str(block['lexicon_bank_manifest_sha256'])[:12]}), stored sparse as sparsevec "
        f"(ADR-D72), {block['themes_held']:,} themes held in all and at most "
        f"{block['most_themes_held']:,} by one protein; {block['without_mass']:,} sequences "
        f"without mass have a vector with no entry. Computed on {manifest['card']}."
    )


#: The long descriptor of each producer whose bank's block describes it.
_PRODUCER_DESCRIPTIONS = {
    OWN_ENCODER_BACKEND: _own_encoder_description,
    RESIDUE_WORD_FINGERPRINT_BACKEND: _fingerprint_description,
    WEIGHTED_COSINE_FUSION_BACKEND: _fusion_description,
    LEXICON_THEME_MASS_BACKEND: _theme_mass_description,
}


def _cut_part(recipe: dict[str, Any]) -> str:
    """The part of a protein language model's bank name that says how its sequences were cut.

    Empty for the standard recipe's cut (:data:`STANDARD_MAX_LENGTH`, also what an omitted
    ``max_length`` means), so every bank of the standard cut keeps the name it has;
    ``-full-length`` for a recipe that cuts nothing; ``-max-length-<n>`` for any other cut.
    Two configurations of one model that differ in their cut, over the same photos, therefore
    get two names, and the second bank is not refused as the first's namesake.
    """
    max_length = recipe.get("max_length", STANDARD_MAX_LENGTH)
    if max_length == STANDARD_MAX_LENGTH:
        return ""
    return "-full-length" if max_length is None else f"-max-length-{int(max_length)}"


def descriptors(manifest: dict[str, Any]) -> tuple[str, str]:
    """ADR-D58's short and long descriptors, derived from the manifest, never typed.

    A producer's bank (own encoder, residue word fingerprint, weighted cosine fusion, lexicon
    theme mass) is named by its model, whose name carries the digest that tells two of them
    apart; a protein language model's bank is named by its model and, when its configuration
    does not cut at the standard length, by its cut (:func:`_cut_part`).
    """
    recipe = manifest["recipe"]
    model = str(recipe["model_name"])
    producer = _PRODUCER_DESCRIPTIONS.get(str(recipe.get("model_backend")))
    slug = _model_slug(model) + ("" if producer is not None else _cut_part(recipe))
    cuts = sorted(int(p["cut_release"]) for p in manifest["photos"])
    short = f"bank-{slug}-cuts-{'-'.join(map(str, cuts))}"
    if len(short) > SHORT_NAME_MAX:
        short = f"bank-{slug}-cuts-{cuts[0]}-to-{cuts[-1]}"[:SHORT_NAME_MAX]
    if producer is not None:
        return short, producer(manifest, cuts)
    software = manifest["software"]
    backends = str(software.get("protea-backends_commit") or software.get("protea-backends"))
    layers = ", ".join(map(str, recipe["layer_indices"]))
    norm = "L2-normalised" if recipe["normalize"] else "not normalised"
    max_length = recipe.get("max_length", STANDARD_MAX_LENGTH)
    cut = "no truncation" if max_length is None else f"max_length {max_length}"
    return short, (
        f"The embedding bank of {model} over the {manifest['sequences']:,} unique member "
        f"sequences of the photos of cuts {', '.join(map(str, cuts))} (ADR-D62): layers "
        f"[{layers}] counted from the last, {recipe['layer_agg']} over layers, "
        f"{recipe['pooling']} pooling, {norm}, {cut}; "
        f"{manifest['dim']} dimensions stored as halfvec. Computed on {manifest['card']} "
        f"with the padded pass of protea-backends {backends[:12]} (token budgets "
        f"{manifest['token_budgets']}), weights at {str(manifest['model_revision'])[:12]}."
    )


_STAGE = (
    "CREATE TEMP TABLE bank_stage (md5 varchar(32) NOT NULL, embedding halfvec NOT NULL) "
    "ON COMMIT DROP"
)
_INSERT = (
    "INSERT INTO sequence_embedding (sequence_id, embedding_config_id, chunk_index_s, "
    "chunk_index_e, embedding, embedding_dim, embedding_bank_id, created_at) "
    "SELECT s.id, %(config)s, 0, NULL, b.embedding, %(dim)s, %(bank)s, now() "
    "FROM bank_stage b JOIN sequence s ON s.sequence_hash = b.md5 "
    "ON CONFLICT (sequence_id, embedding_config_id, chunk_index_s) DO NOTHING"
)


_SPARSE_STAGE = (
    "CREATE TEMP TABLE bank_stage (md5 varchar(32) NOT NULL, sparse_embedding sparsevec NOT NULL) "
    "ON COMMIT DROP"
)
_SPARSE_INSERT = (
    "INSERT INTO sequence_embedding (sequence_id, embedding_config_id, chunk_index_s, "
    "chunk_index_e, sparse_embedding, embedding_dim, embedding_bank_id, created_at) "
    "SELECT s.id, %(config)s, 0, NULL, b.sparse_embedding, %(dim)s, %(bank)s, now() "
    "FROM bank_stage b JOIN sequence s ON s.sequence_hash = b.md5 "
    "ON CONFLICT (sequence_id, embedding_config_id, chunk_index_s) DO NOTHING"
)


def sparse_vector(dim: int, indices: np.ndarray, values: np.ndarray) -> Any:
    """A ``SparseVector`` of exactly these entries, in this order: its binary form, read back.

    Built from the binary form rather than from a dict, which would sort the entries and
    drop a repeated index and a zero without a word: the server's ``sparsevec`` input
    refuses those (an index out of range or not ascending, a zero, a value that is not
    finite), so a shard that holds one fails its load, naming it, and is never loaded
    otherwise than it was written.
    """
    from pgvector import SparseVector

    head = np.array([dim, len(indices), 0], dtype=">i4").tobytes()
    body = indices.astype(">i4").tobytes() + values.astype(">f4").tobytes()
    return SparseVector.from_binary(head + body)


def _sparse_rows(path: Path, dim: int) -> Any:
    """A sparse shard's ``(md5, SparseVector)`` rows, each vector's indices and values as the shard holds them."""
    import pyarrow.compute as pc

    columns = ["md5", *SPARSE_COLUMNS]
    for batch in pq.ParquetFile(path).iter_batches(batch_size=BATCH_ROWS, columns=columns):
        themes, shares = (batch.column(name) for name in SPARSE_COLUMNS)
        lengths = pc.list_value_length(themes).to_numpy(zero_copy_only=False)
        if not np.array_equal(lengths, pc.list_value_length(shares).to_numpy(zero_copy_only=False)):
            raise EmbeddingBankRefused(
                f"{path.name} holds a row of indices and values of two lengths"
            )
        held = themes.flatten().to_numpy()
        values = shares.flatten().to_numpy()
        bounds = np.concatenate(([0], np.cumsum(lengths, dtype=np.int64)))
        for row, md5 in enumerate(batch.column("md5").to_pylist()):
            entries = slice(int(bounds[row]), int(bounds[row + 1]))
            yield md5, sparse_vector(dim, held[entries], values[entries])


def load_sparse_shard(
    session: Session, path: Path, bank: EmbeddingBank, rows: int
) -> tuple[int, int]:
    """One sparse shard into ``sparse_embedding``, as :func:`load_shard` loads a dense one."""
    from pgvector.psycopg import register_vector

    params = {"config": bank.embedding_config_id, "dim": bank.dim, "bank": bank.id}
    raw = _raw(session)
    register_vector(raw)
    with raw.cursor() as cur:
        cur.execute(_SPARSE_STAGE)
        copied = "COPY bank_stage (md5, sparse_embedding) FROM STDIN (FORMAT BINARY)"
        with cur.copy(copied) as copy:
            copy.set_types(["varchar", "sparsevec"])
            for row in _sparse_rows(path, params["dim"]):
                copy.write_row(row)
        cur.execute(_SPARSE_INSERT, params)
        inserted = int(cur.rowcount)
    return inserted, rows - inserted


def load_shard(session: Session, path: Path, bank: EmbeddingBank, rows: int) -> tuple[int, int]:
    """One shard into ``sequence_embedding``: (rows inserted, rows already there).

    The bank's fields are read BEFORE the copy starts. After a commit the ORM
    reloads an expired field with a query on this same connection, and a query
    issued while the connection is copying waits for the copy, which waits for
    rows that never come: the shard hangs.
    """
    from pgvector import HalfVector
    from pgvector.psycopg import register_vector

    params = {"config": bank.embedding_config_id, "dim": bank.dim, "bank": bank.id}
    raw = _raw(session)
    register_vector(raw)
    with raw.cursor() as cur:
        cur.execute(_STAGE)
        with cur.copy("COPY bank_stage (md5, embedding) FROM STDIN (FORMAT BINARY)") as copy:
            copy.set_types(["varchar", "halfvec"])
            for batch in pq.ParquetFile(path).iter_batches(batch_size=BATCH_ROWS):
                md5s = batch.column("md5").to_pylist()
                flat = batch.column("vector").flatten().to_numpy(zero_copy_only=False)
                vectors = flat.reshape(len(md5s), params["dim"])
                for md5, vector in zip(md5s, vectors, strict=True):
                    copy.write_row((md5, HalfVector(vector)))
        cur.execute(_INSERT, params)
        inserted = int(cur.rowcount)
    return inserted, rows - inserted


def _new_bank(
    manifest: dict[str, Any], manifest_sha256: str, uri: str, payload: dict[str, Any]
) -> EmbeddingBank:
    short_name, description = descriptors(manifest)
    return EmbeddingBank(
        embedding_config_id=uuid.UUID(manifest["config_id"]),
        photos=[
            {k: p[k] for k in ("cut_release", "kind", "manifest_sha256")}
            for p in manifest["photos"]
        ],
        sequences=int(manifest["sequences"]),
        residues=int(manifest["residues"]),
        dim=int(manifest["dim"]),
        shards=len(manifest["shards"]),
        shards_loaded=0,
        rows_inserted=0,
        rows_present=0,
        sequences_sha256=str(manifest["sequences_parquet_sha256"]),
        model_revision=str(manifest["model_revision"]),
        software=dict(manifest["software"]),
        card=str(manifest["card"]),
        token_budgets=list(manifest["token_budgets"]),
        manifest=manifest,
        manifest_uri=uri,
        manifest_sha256=manifest_sha256,
        status="loading",
        short_name=short_name,
        description=description,
        code_revision=code_revision(),
        builder_revision=manifest.get("revision"),
        job_id=job_id_from_payload(payload),
    )


class LoadEmbeddingBankOperation:
    """Write one verified embedding bank of a set of photos (ADR-D62)."""

    name = "load_embedding_bank"
    description = (
        "Verify the embedding bank of a set of photos computed away from the server (its "
        "manifest, its configuration, its photos, its shards, its population) and load it "
        "into sequence_embedding, shard by shard (ADR-D62)."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        digest = str(payload.get("manifest_sha256", ""))[:12]
        return f"bank {digest} <- {payload.get('bank_dir', '')}" if digest else ""

    def _verified_or_resumed(
        self, session: Session, p: LoadEmbeddingBankPayload, payload: dict[str, Any]
    ) -> tuple[EmbeddingBank, dict[str, Any]]:
        bank_dir = Path(p.bank_dir)
        manifest = read_bank_manifest(bank_dir, p.config_id, p.manifest_sha256)
        existing = session.execute(
            select(EmbeddingBank).where(
                EmbeddingBank.embedding_config_id == p.config_id,
                EmbeddingBank.manifest_sha256 == p.manifest_sha256,
            )
        ).scalar_one_or_none()
        if existing is not None and existing.status == "loaded":
            return existing, manifest
        checked_config(session, manifest)
        photos = photos_of(session, manifest)
        check_shards(bank_dir, manifest)
        if existing is not None:
            return existing, manifest
        check_population(session, bank_dir, manifest, photos)
        short_name, _ = descriptors(manifest)
        holder = session.execute(
            select(EmbeddingBank.embedding_config_id).where(EmbeddingBank.short_name == short_name)
        ).scalar_one_or_none()
        if holder is not None:
            raise EmbeddingBankRefused(
                f"another bank is already called {short_name}: the bank of configuration "
                f"{holder}, which the name does not tell apart from {p.config_id}"
            )
        uri = store_manifest(bank_dir, p.config_id, p.manifest_sha256)
        bank = _new_bank(manifest, p.manifest_sha256, uri, payload)
        session.add(bank)
        session.commit()
        return bank, manifest

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = LoadEmbeddingBankPayload.model_validate(contract_payload(payload))
        bank, manifest = self._verified_or_resumed(session, p, payload)
        if bank.status == "loaded":
            emit("load_embedding_bank.already_loaded", None, {"bank": bank.short_name}, "info")
            return OperationResult(result={"bank_id": str(bank.id), "skipped": True})
        sparse = vector_storage_of(manifest) == SPARSE_STORAGE
        load = load_sparse_shard if sparse else load_shard
        for shard in manifest["shards"][bank.shards_loaded :]:
            path = shard_path(Path(p.bank_dir), p.config_id, int(shard["shard"]))
            inserted, present = load(session, path, bank, int(shard["rows"]))
            bank.shards_loaded += 1
            bank.rows_inserted += inserted
            bank.rows_present += present
            session.commit()
            emit(
                "load_embedding_bank.shard",
                None,
                {"shard": shard["shard"], "inserted": inserted, "present": present},
                "info",
            )
        bank.status = "loaded"
        bank.loaded_at = datetime.now(UTC)
        session.flush()
        result = {
            "bank_id": str(bank.id),
            "short_name": bank.short_name,
            "sequences": bank.sequences,
            "rows_inserted": bank.rows_inserted,
            "rows_present": bank.rows_present,
            "manifest_uri": bank.manifest_uri,
        }
        emit("load_embedding_bank.done", None, result, "info")
        return OperationResult(result=result)


__all__ = [
    "EmbeddingBankRefused",
    "LoadEmbeddingBankOperation",
    "LoadEmbeddingBankPayload",
]
