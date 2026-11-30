"""On Postgres: the donor set and the evidence channels restrict the pool as they say.

The unit tests read the predicates off the compiled query. Here they run on the
schema the store has, over a photo built through the ORM whose members each
carry rows of one channel: a NOT-only donor, a donor whose only row is ``ND``,
and the two field translations a code and a reference cannot tell apart, the
keyword mapping on a reviewed entry (``reviewed_field_electronic``) and on an
unreviewed one (``signature_electronic``). The channel of a row is stored when
its photo loads (``_evidence_channel_store.store_channels``, which these photos
call as the load does), and every stored channel is held to ``evidence_channel_of``
evaluated with the photo's own table and the member's review status at the cut.
A set whose rows do not all carry theirs yet (half of them, here) computes them as
it reads them, and admits the same rows.

The parity the mirror arm relies on is pinned here: a pool admitted through
every channel but ``no_data`` is the pool admitted through every evidence code
but ``ND``, and so are the rows the aspect build and the donation loader read.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import Any
from unittest.mock import patch

import numpy as np
import pytest
from protea_contracts import PredictGOTermsBatchPayload
from protea_contracts.payloads import DonorPolicy
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import Session, aliased

from protea.core import disk_cache
from protea.core.cut_photo.channels import (
    ANY_REFERENCE,
    CHANNELS,
    CURATED_CODES,
    ELECTRONIC_REFERENCES,
    PHYLOGENETIC_CODES,
    channel_rows,
)
from protea.core.cut_photo.formats import TRUTH_CODES
from protea.core.operations import _donor_admission as admission
from protea.core.operations import declare_photo_member_set as member_set_operation
from protea.core.operations._donor_admission import (
    WHOLE_SET_WORK_MEM,
    ChannelSource,
    admit_channels,
    channel_source,
    read_channels_by_reference,
)
from protea.core.operations._evidence_channel_store import store_channels
from protea.core.operations._homology_transfer_inputs import donor_rows, donors_by_md5
from protea.core.operations.declare_photo_member_set import DeclarePhotoMemberSetOperation
from protea.core.operations.predict_go_terms import _aspect_rows as aspect_rows
from protea.core.operations.predict_go_terms import _batch_op_reference as refmod
from protea.core.operations.predict_go_terms._batch_op import PredictGOTermsBatchOperation
from protea.core.operations.predict_go_terms._batch_op_reference import (
    _PoolRequest,
    _ReferenceMixin,
)
from protea.core.operations.predict_go_terms._common import (
    _UNIFIED_REF_KEY,
    AspectSeparatedKnnContext,
    PredictGOTermsPayload,
    _UnifiedPredictContext,
)
from protea.core.operations.predict_go_terms._coordinator import (
    _refuse_donors_the_cut_does_not_declare,
)
from protea.core.operations.predict_go_terms._post_knn_pipeline import apply_self_prior
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto, CutPhotoMember
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
from protea.infrastructure.orm.models.protein.protein import Protein
from protea.infrastructure.session import build_session_factory
from tests.helpers.cut_photos import make_job, make_photo, member, sequence_ids

#: Member, its admission flags (``t`` truth, ``s`` superset, ``c`` curated, ``n``
#: neighbour) and its rows: (evidence code, reference, qualifier, aspect).
MEMBERS: dict[str, tuple[str, list[tuple[str, str | None, str | None, str]]]] = {
    "T1": ("ts", [("EXP", "PMID:1", None, "P")]),
    "T2": ("t", [("IDA", "PMID:2", "enables", "F"), ("IMP", "PMID:3", "NOT|enables", "P")]),
    "N1": ("t", [("EXP", "PMID:4", "NOT|enables", "F")]),
    "C1": ("c", [("ISS", "GO_REF:0000024", None, "F")]),
    "B1": ("n", [("IBA", "GO_REF:0000033", None, "C")]),
    "O1": ("n", [("IEA", "GO_REF:0000107", None, "P")]),
    "K1": ("s", [("IEA", "GO_REF:0000043", None, "C")]),
    "K2": ("n", [("IEA", "GO_REF:0000043", None, "C")]),
    "S1": ("n", [("IEA", "GO_REF:0000002", None, "F")]),
    "D1": ("n", [("ND", "GO_REF:0000015", None, "P")]),
}
TERMS = {"P": "GO:0008150", "F": "GO:0003674", "C": "GO:0005575"}
RECIPE = ["truth", "curated", "phylogenetic", "orthology_electronic", "reviewed_field_electronic"]
#: Every code the channel table lists but ND: what the mirror arm's code list says.
EVERY_CODE_BUT_ND = sorted(TRUTH_CODES | CURATED_CODES | PHYLOGENETIC_CODES | {"IEA"})


@pytest.fixture()
def pg(postgres_url: str) -> Iterator[Session]:
    """A session built as the fleet builds one, on a schema made for this test."""
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    engine.dispose()
    factory = build_session_factory(postgres_url)
    with factory() as session:
        yield session
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    engine.dispose()


def _photo(
    session: Session, cut: int = 211, members_and_rows: dict[str, Any] = MEMBERS
) -> tuple[CutPhoto, uuid.UUID]:
    """The photo, every member with a vector of one configuration and its rows.

    A row is (code, reference, qualifier, aspect), with a with/from as a fifth
    field when it has one.
    """
    members = [
        member(accession, flags, residues=f"MK{index:03d}")
        for index, (accession, (flags, _rows)) in enumerate(members_and_rows.items())
    ]
    photo = make_photo(session, members, cut=cut)
    config = EmbeddingConfig(model_name=f"test-{cut}", layer_indices=[])
    session.add(config)
    terms = {
        aspect: GOTerm(go_id=go_id, aspect=aspect, ontology_snapshot_id=photo.ontology_snapshot_id)
        for aspect, go_id in TERMS.items()
    }
    session.add_all(terms.values())
    session.flush()
    sequences = sequence_ids(session, photo)
    for index, (accession, (_flags, rows)) in enumerate(members_and_rows.items()):
        if session.get(Protein, accession) is None:
            session.add(Protein(accession=accession, canonical_accession=accession))
        session.add(
            SequenceEmbedding(
                sequence_id=sequences[accession],
                embedding_config_id=config.id,
                embedding=[1.0, float(index), 0.5],
                embedding_dim=3,
            )
        )
        session.add_all(
            ProteinGOAnnotation(
                annotation_set_id=photo.annotation_set_id,
                protein_accession=accession,
                go_term_id=terms[row[3]].id,
                evidence_code=row[0],
                db_reference=row[1],
                qualifier=row[2],
                with_from=row[4] if len(row) > 4 else None,
            )
            for row in rows
        )
    session.flush()
    store_channels(session, photo.id)
    return photo, config.id


def _pool(session: Session, photo: CutPhoto, config: uuid.UUID, **policy: Any) -> set[str]:
    request = _PoolRequest(config, photo.annotation_set_id, DonorPolicy(**policy))
    return {row[0] for row in _ReferenceMixin()._reference_pool_query(session, request).all()}


def _donations(session: Session, photo: CutPhoto, **policy: Any) -> set[tuple[str, str]]:
    rows = PredictGOTermsBatchOperation()._fetch_annotation_chunk(
        session, photo.annotation_set_id, sorted(MEMBERS), None, DonorPolicy(**policy)
    )
    return {(accession, code) for accession, _term, _qualifier, code in rows}


def _aspect_rows(session: Session, photo: CutPhoto, **policy: Any) -> dict[str, set[str]]:
    accessions, _go_maps = PredictGOTermsBatchOperation._collect_aspect_annotations(
        session, ["P", "F", "C"], photo.annotation_set_id, DonorPolicy(**policy)
    )
    return accessions


def test_a_donor_is_admitted_only_through_a_positive_row(pg: Session) -> None:
    photo, config = _photo(pg)

    pool = _pool(pg, photo, config)

    assert "N1" not in pool, "its only row is a NOT row: it donates nothing"
    assert pool == set(MEMBERS) - {"N1"}
    assert "N1" not in {acc for acc, _code in _donations(pg, photo)}
    assert all("N1" not in members for members in _aspect_rows(pg, photo).values())


def test_every_channel_but_no_data_is_every_code_but_nd(pg: Session) -> None:
    photo, config = _photo(pg)
    six = [channel for channel in CHANNELS if channel != "no_data"]

    by_channels = _pool(pg, photo, config, evidence_channels=six)
    by_codes = _pool(pg, photo, config, evidence_codes=EVERY_CODE_BUT_ND)

    assert by_channels == by_codes == set(MEMBERS) - {"N1", "D1"}
    assert _donations(pg, photo, evidence_channels=six) == _donations(
        pg, photo, evidence_codes=EVERY_CODE_BUT_ND
    )
    assert _aspect_rows(pg, photo, evidence_channels=six) == _aspect_rows(
        pg, photo, evidence_codes=EVERY_CODE_BUT_ND
    )


def test_a_field_translation_is_the_curators_only_on_a_reviewed_entry(pg: Session) -> None:
    """One code and one reference, two channels: the member's review status at the cut decides."""
    photo, config = _photo(pg)

    recipe = _pool(pg, photo, config, evidence_channels=RECIPE)

    assert "K1" in recipe, "a keyword mapping on a reviewed entry is the curator's"
    assert "K2" not in recipe, "the same mapping on an unreviewed entry is a rule's"
    assert "S1" not in recipe, "signatures are the mirror arm's, never the recipe's"
    assert recipe == {"T1", "T2", "C1", "B1", "O1", "K1"}
    mirror = _pool(pg, photo, config, evidence_channels=[*RECIPE, "signature_electronic"])
    assert mirror - recipe == {"K2", "S1"}


def test_a_channel_admits_its_own_rows_and_donates_them_only(pg: Session) -> None:
    photo, config = _photo(pg)

    assert _pool(pg, photo, config, evidence_channels=["truth"]) == {"T1", "T2"}
    assert _donations(pg, photo, evidence_channels=["truth"]) == {("T1", "EXP"), ("T2", "IDA")}
    assert _aspect_rows(pg, photo, evidence_channels=["truth"]) == {
        "P": {"T1"},
        "F": {"T2"},
        "C": set(),
    }
    assert _donations(pg, photo, evidence_channels=["orthology_electronic"]) == {("O1", "IEA")}


def _declare(session: Session, photo: CutPhoto, monkeypatch: pytest.MonkeyPatch) -> str:
    """A set of the photo's truth members, declared by its own operation."""
    monkeypatch.setattr(member_set_operation, "publish", lambda key, _blob: f"memory://{key}")
    payload = {
        "cut_photo_id": str(photo.id),
        "any_of": ["truth"],
        "output_name": f"donors-level-1-experimental-{photo.cut_release}",
        "_job_id": str(make_job(session, "declare_photo_member_set")),
    }
    result = DeclarePhotoMemberSetOperation().execute(session, payload, emit=lambda *a, **k: None)
    session.flush()
    return str(result.result["query_set_id"])


def test_a_donor_set_keeps_the_members_it_lists(
    pg: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    photo, config = _photo(pg)
    level_one = _declare(pg, photo, monkeypatch)

    pool = _pool(pg, photo, config, donor_set_id=level_one)

    assert pool == {"T1", "T2"}, "the truth members, less the one with NOT rows alone"
    both = _pool(pg, photo, config, donor_set_id=level_one, evidence_channels=["truth"])
    assert both == {"T1", "T2"}
    assert _pool(pg, photo, config, donor_set_id=level_one, evidence_channels=["curated"]) == set()


def test_the_coordinator_takes_the_runs_own_photo_members_only(
    pg: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    photo, config = _photo(pg)
    other_photo, _other_config = _photo(pg, cut=194)
    own = _declare(pg, photo, monkeypatch)
    foreign = _declare(pg, other_photo, monkeypatch)

    def payload(donor_set_id: str) -> PredictGOTermsPayload:
        return PredictGOTermsPayload.model_validate(
            {
                "embedding_config_id": str(config),
                "annotation_set_id": str(photo.annotation_set_id),
                "ontology_snapshot_id": str(photo.ontology_snapshot_id),
                "query_accessions": ["T1"],
                "donor_policy": {"donor_set_id": donor_set_id},
            }
        )

    _refuse_donors_the_cut_does_not_declare(pg, payload(own))
    with pytest.raises(ValueError, match="only a photo_members set of that photo"):
        _refuse_donors_the_cut_does_not_declare(pg, payload(foreign))
    with pytest.raises(ValueError, match="is not a query set"):
        _refuse_donors_the_cut_does_not_declare(pg, payload(str(uuid.uuid4())))


# The four readers admit one policy one way ----------------------------------------


#: The members above, and one whose curated row cites ``GOxREF:0000024``: a reference
#: the ``LIKE`` pattern ``GO_REF%`` matches and the prefix ``GO_REF`` does not start.
EDGE_MEMBERS = {**MEMBERS, "W1": ("c", [("ISS", "GOxREF:0000024", None, "F")])}


def _go_ids(session: Session) -> dict[int, str]:
    return dict(session.execute(select(GOTerm.id, GOTerm.go_id)).all())


def _what_each_reader_admits(
    session: Session, photo: CutPhoto, config: uuid.UUID, policy: DonorPolicy
) -> dict[str, set[tuple[str, str]]]:
    """(donor, GO id) by reader; the pool's donors paired with a placeholder term.

    The donation loader and the aspect build read every member asked of them, and
    the search asks them for the pool's donors only, so they are read on the pool.
    """
    request = _PoolRequest(config, photo.annotation_set_id, policy)
    pool = {row[0] for row in _ReferenceMixin()._reference_pool_query(session, request).all()}
    go_ids = _go_ids(session)
    loader = PredictGOTermsBatchOperation()._fetch_annotation_chunk(
        session, photo.annotation_set_id, sorted(pool), None, policy
    )
    _accessions, go_maps = PredictGOTermsBatchOperation._collect_aspect_annotations(
        session, ["P", "F", "C"], photo.annotation_set_id, policy
    )
    members = select(CutPhotoMember.sequence_md5).where(CutPhotoMember.photo_id == photo.id)
    donors = donors_by_md5(session, photo, session.execute(members).scalars(), policy.donor_set_id)
    positives, _negations = donor_rows(
        session,
        photo,
        {a for found in donors.values() for a in found},
        policy,
        experimental_not_only=False,
    )
    transfer = {(a, go_id) for a, found in positives.items() for go_id in found}
    return {
        "pool": {(a, "*") for a in pool},
        "transfer's donors": {(a, "*") for a, _go_id in transfer},
        "donation loader": {(a, go_ids[term]) for a, term, _q, _code in loader},
        "aspect build": {
            (a, go_ids[row["go_term_id"]])
            for by_donor in go_maps.values()
            for a, found in by_donor.items()
            if a in pool
            for row in found
        },
        "homology transfer": transfer,
    }


@pytest.mark.parametrize(
    "policy",
    [
        {"evidence_channels": RECIPE},
        {"evidence_channels": [*RECIPE, "signature_electronic"]},
        {"evidence_codes": ["IDA", "ISS", "IEA"]},
        {"evidence_codes": []},
        {"exclude_reference_prefixes": ["GO_REF"]},
        {"evidence_codes": ["EXP", "IEA"], "evidence_channels": ["truth", "orthology_electronic"]},
        {"donor_set_id": "level-one"},
        {"donor_set_id": "level-one", "evidence_channels": RECIPE},
    ],
    ids=[
        "recipe channels",
        "recipe and mirror channels",
        "a code list",
        "an empty code list",
        "a prefix with an underscore",
        "codes and channels",
        "a donor set",
        "a donor set and the recipe channels",
    ],
)
def test_the_four_readers_admit_the_same_rows(
    pg: Session, monkeypatch: pytest.MonkeyPatch, policy: dict[str, Any]
) -> None:
    """The pool, the aspect build, the donation loader and the homology transfer agree.

    The edges they once read two ways are here: an empty code list (every code for
    all of them now) and a prefix holding ``_`` (read literally by all of them, so
    ``GOxREF:0000024`` stays under ``GO_REF``).
    """
    photo, config = _photo(pg, members_and_rows=EDGE_MEMBERS)
    if policy.get("donor_set_id") == "level-one":
        policy = {**policy, "donor_set_id": _declare(pg, photo, monkeypatch)}

    admitted = _what_each_reader_admits(pg, photo, config, DonorPolicy(**policy))

    assert admitted["donation loader"], "the comparison is empty"
    assert admitted["donation loader"] == admitted["aspect build"] == admitted["homology transfer"]
    assert admitted["pool"] == admitted["transfer's donors"]
    donors = {a for a, _t in admitted["pool"]}
    if policy == {"evidence_codes": []}:
        assert donors == set(EDGE_MEMBERS) - {"N1"}, "every code admits every positive row"
    if policy == {"exclude_reference_prefixes": ["GO_REF"]}:
        assert donors == {"T1", "T2", "W1"}, "GOxREF:0000024 does not start with GO_REF"
    if "donor_set_id" in policy:
        assert donors <= {"T1", "T2"}


# The channel predicate is the row-by-row function ----------------------------------


#: Every kind of key a row can carry: each code of the table, each electronic
#: reference, an empty GO_REF read through each kind of with/from, a publication on
#: IEA, references and with/froms missing, and keys the table does not list.
_KEYS: list[tuple[str | None, str | None, str | None]] = [
    *((code, "PMID:1", None) for code in sorted(TRUTH_CODES | CURATED_CODES | PHYLOGENETIC_CODES)),
    ("ND", "GO_REF:0000015", None),
    *(("IEA", reference, "X:1") for reference in sorted(ELECTRONIC_REFERENCES)),
    ("IEA", "GO_REF:0000002", None),
    ("IEA", "GO_REF:0000107|PMID:2", "Ensembl:E1"),
    ("IEA", "PMID:3|GO_REF:0000043", None),
    ("IEA", "GO_REF:", "UniProtKB-KW:KW-0001"),
    ("IEA", "GO_REF:", "UniProtKB-SubCell:SL-0001|UniProtKB-SubCell:SL-0002"),
    ("IEA", "GO_REF:", "UniProtKB-KW:KW-0001|UniProtKB-SubCell:SL-0001"),
    ("IEA", "GO_REF:", "InterPro:IPR000001"),
    ("IEA", "GO_REF:", None),
    ("IEA", "PMID:4", None),
    ("IEA", None, None),
    ("IEA", "GO_REF:9999999", None),
    ("XYZ", "PMID:5", None),
    (None, "PMID:6", None),
]


def _every_key_on_both_entries(session: Session) -> tuple[CutPhoto, ChannelSource]:
    """A reviewed and an unreviewed member, each with one row of every key, one term a row."""
    photo = make_photo(session, [member("R1", "s"), member("U1", "n")])
    terms = [
        GOTerm(go_id=f"GO:9{i:06d}", aspect="F", ontology_snapshot_id=photo.ontology_snapshot_id)
        for i in range(len(_KEYS))
    ]
    session.add_all(terms)
    session.flush()
    for accession in ("R1", "U1"):
        if session.get(Protein, accession) is None:
            session.add(Protein(accession=accession, canonical_accession=accession))
        session.add_all(
            ProteinGOAnnotation(
                annotation_set_id=photo.annotation_set_id,
                protein_accession=accession,
                go_term_id=term.id,
                evidence_code=code,
                db_reference=reference,
                with_from=with_from,
            )
            for term, (code, reference, with_from) in zip(terms, _KEYS, strict=True)
        )
    session.flush()
    store_channels(session, photo.id)
    source = channel_source(session, photo.annotation_set_id)
    assert source is not None
    return photo, source


def _rows_of(session: Session, photo: CutPhoto) -> Any:
    return session.query(ProteinGOAnnotation.id).filter(
        ProteinGOAnnotation.annotation_set_id == photo.annotation_set_id
    )


def _row_by_row(
    session: Session, photo: CutPhoto, source: ChannelSource, channels: list[str]
) -> set[int]:
    """The predicate as it was: ``evidence_channel_of`` on every row and the member's state."""
    held = aliased(CutPhotoMember)
    channel = func.evidence_channel_of(
        source.table_sha256,
        ProteinGOAnnotation.evidence_code,
        ProteinGOAnnotation.db_reference,
        ProteinGOAnnotation.with_from,
        held.superset,
    )
    rows = _rows_of(session, photo).join(
        held,
        (held.photo_id == source.photo_id)
        & (held.accession == ProteinGOAnnotation.protein_accession),
    )
    return {row_id for (row_id,) in rows.filter(channel.in_(channels))}


#: The ways a source reads its channels: stored, or computed as read with the keys
#: inline, skipped where no reference reaches the list, or written for a whole set.
_WAYS = ["stored", "keys inline", "keys only if a reference reaches", "keys written"]


@pytest.mark.parametrize("way", _WAYS)
@pytest.mark.parametrize(
    "channels",
    [
        *([channel] for channel in CHANNELS),
        ["truth", "curated", "phylogenetic"],
        RECIPE,
        [*RECIPE, "signature_electronic"],
        list(CHANNELS),
    ],
    ids=[*CHANNELS, "truth curated phylogenetic", "recipe", "recipe and mirror", "every channel"],
)
def test_the_channel_predicate_is_the_row_by_row_function(
    pg: Session, channels: list[str], way: str
) -> None:
    """Stored or computed, the rows admitted are the ones the function admits row by row.

    The function with the member's review state is the admission as it was read
    before the column existed. A set whose rows all carry their channel reads it;
    one that does not computes it, with the keys skipped where no reference reaches
    the list and written once for a whole set.
    """
    photo, stored = _every_key_on_both_entries(pg)
    assert stored.channels_stored, "the photo's load stores its channels"
    source = ChannelSource(stored.photo_id, stored.table_sha256)
    if way == "stored":
        source = stored
    elif way != "keys inline":
        by_reference = read_channels_by_reference(pg, source.table_sha256)
        source = source._replace(channels_by_reference=by_reference)

    admitted_rows = admit_channels(
        _rows_of(pg, photo), channels, source, whole_set=way in ("stored", "keys written")
    )
    admitted = {row_id for (row_id,) in admitted_rows}

    assert admitted, "every channel holds a key of the rows"
    assert admitted == _row_by_row(pg, photo, source, channels)
    compiled = str(admitted_rows.statement)
    if way == "stored":
        assert "electronic_keys" not in compiled and "evidence_channel_of" not in compiled
    elif way == "keys inline" or set(channels) & {
        "orthology_electronic",
        "reviewed_field_electronic",
        "signature_electronic",
    }:
        assert "electronic_keys" in compiled, "a reference can reach a listed channel"
    else:
        assert "electronic_keys" not in compiled, "no reference reaches a listed channel"


def test_the_table_reads_three_channels_by_reference_as_the_code_declares_them(
    pg: Session,
) -> None:
    _photo_row, source = _every_key_on_both_entries(pg)
    declared = {
        row.channel
        for row in channel_rows()
        if row.evidence_code == "IEA" and row.reference_class != ANY_REFERENCE
    }

    by_reference = read_channels_by_reference(pg, source.table_sha256)

    assert by_reference == declared
    assert by_reference == {
        "orthology_electronic",
        "reviewed_field_electronic",
        "signature_electronic",
    }
    assert read_channels_by_reference(pg, "0" * 64) == frozenset(), "a table it does not hold"


def _stored_and_computed(session: Session, photo: CutPhoto) -> list[tuple[Any, ...]]:
    """(accession, code, stored channel, the function's channel with the member's state)."""
    return [
        tuple(row)
        for row in session.execute(
            text(
                "SELECT a.protein_accession, a.evidence_code, a.evidence_channel, "
                "CASE WHEN m.accession IS NOT NULL THEN evidence_channel_of("
                "p.channel_table_sha256, a.evidence_code, a.db_reference, a.with_from, "
                "m.superset) END "
                "FROM protein_go_annotation a JOIN cut_photo p "
                "ON p.annotation_set_id = a.annotation_set_id "
                "LEFT JOIN cut_photo_member m "
                "ON m.photo_id = p.id AND m.accession = a.protein_accession "
                "WHERE p.id = :photo ORDER BY a.id"
            ),
            {"photo": photo.id},
        )
    ]


def _add_row(
    session: Session, photo: CutPhoto, accession: str, code: str, reference: str, go_id: str
) -> None:
    if session.get(Protein, accession) is None:
        session.add(Protein(accession=accession, canonical_accession=accession))
    term = GOTerm(go_id=go_id, aspect="F", ontology_snapshot_id=photo.ontology_snapshot_id)
    session.add(term)
    session.flush()
    session.add(
        ProteinGOAnnotation(
            annotation_set_id=photo.annotation_set_id,
            protein_accession=accession,
            go_term_id=term.id,
            evidence_code=code,
            db_reference=reference,
        )
    )
    session.flush()


def test_every_row_carries_the_channel_the_function_gives_it(pg: Session) -> None:
    """On both review states, every kind of key, and a protein that is no member."""
    photo, _source = _every_key_on_both_entries(pg)
    _add_row(pg, photo, "X1", "EXP", "PMID:7", "GO:7000001")
    store_channels(pg, photo.id)

    rows = _stored_and_computed(pg, photo)

    assert len(rows) == 2 * len(_KEYS) + 1
    assert all(stored == computed for _a, _code, stored, computed in rows)
    assert {stored for a, _code, stored, _computed in rows if a == "X1"} == {None}
    stored = {stored for _a, _code, stored, _computed in rows}
    assert stored - {None} == set(CHANNELS), "every channel is carried by a key of the rows"


def test_storing_again_changes_nothing_and_a_row_added_later_takes_its_channel(
    pg: Session,
) -> None:
    """What a GOA load into a photo's set relies on: the statements are idempotent."""
    photo, _source = _every_key_on_both_entries(pg)
    before = _stored_and_computed(pg, photo)

    assert store_channels(pg, photo.id) == 0
    assert _stored_and_computed(pg, photo) == before
    _add_row(pg, photo, "R1", "IEA", "GO_REF:0000107", "GO:7000002")
    assert store_channels(pg, photo.id) == 1
    after = _stored_and_computed(pg, photo)
    assert after[:-1] == before, "the rows that carried their channel are not written"
    assert after[-1] == ("R1", "IEA", "orthology_electronic", "orthology_electronic")


def test_a_missing_reference_or_with_from_reads_as_an_empty_one(pg: Session) -> None:
    """Why an electronic key may hold a missing field as the empty string."""
    _photo_row, source = _every_key_on_both_entries(pg)
    differ = pg.execute(
        text(
            "SELECT count(*) FROM unnest(CAST(:references AS text[])) AS r(reference), "
            "unnest(CAST(:with_froms AS text[])) AS w(with_from), (VALUES (true), (false)) "
            "AS v(reviewed) WHERE evidence_channel_of(:t, 'IEA', r.reference, w.with_from, "
            "v.reviewed) IS DISTINCT FROM evidence_channel_of(:t, 'IEA', "
            "coalesce(r.reference, ''), coalesce(w.with_from, ''), v.reviewed)"
        ),
        {
            "t": source.table_sha256,
            "references": [*sorted(ELECTRONIC_REFERENCES), "GO_REF:", "PMID:1", None],
            "with_froms": ["UniProtKB-KW:KW-0001", "UniProtKB-SubCell:SL-0001", "", None],
        },
    ).scalar_one()
    assert differ == 0


# The pool's donors written once a build ---------------------------------------------


@pytest.mark.parametrize(
    "policy",
    [{}, {"evidence_channels": RECIPE}, {"evidence_codes": ["EXP", "IDA", "IEA"]}],
    ids=["permissive", "recipe channels", "a code list"],
)
def test_the_pool_read_through_its_written_donors_is_the_pool(
    pg: Session, policy: dict[str, Any]
) -> None:
    """Counted and streamed from the table written once, the pool is the one the query gives."""
    photo, config = _photo(pg)
    request = _PoolRequest(config, photo.annotation_set_id, DonorPolicy(**policy))
    op = PredictGOTermsBatchOperation()
    inline = op._reference_pool_query(pg, request)
    written = op._reference_pool_query(pg, request, materialise=True)

    assert written.all() == inline.all()
    assert written.count() == inline.count()
    accessions, vectors, _route = op._stream_reference_pool(written)
    expected, expected_vectors, _route = op._stream_reference_pool(inline)
    assert accessions == expected and (vectors == expected_vectors).all()

    pg.commit()
    tables = pg.execute(
        text("SELECT count(*) FROM pg_class WHERE relname LIKE 'admitted_donors_%'")
    ).scalar_one()
    assert tables == 0, "the written donors live as long as the job's transaction"


# The self prior reads the run's channels ----------------------------------------------


@pytest.mark.parametrize(
    ("channels", "marked"),
    [
        (None, {"S1", "K1", "K2"}),
        (RECIPE, {"K1"}),
        ([*RECIPE, "signature_electronic"], {"S1", "K1", "K2"}),
    ],
    ids=["no channels", "recipe channels", "recipe and mirror channels"],
)
def test_the_self_prior_reads_the_querys_own_rows_through_the_runs_channels(
    pg: Session, channels: list[str] | None, marked: set[str]
) -> None:
    """A recipe arm never reads the mirror channel, the query's own rows included (ADR-D67, 2).

    S1's own row is an InterPro2GO signature and K2's a keyword mapping on an
    unreviewed entry, both ``signature_electronic``; K1's is the same mapping on a
    reviewed entry, the curator's (``reviewed_field_electronic``).
    """
    photo, _config = _photo(pg)
    go_ids = _go_ids(pg)
    queries = ["S1", "K1", "K2"]
    own = {"S1": "F", "K1": "C", "K2": "C"}
    candidates = [
        {
            "protein_accession": q,
            "go_term_id": term,
            "go_id": go_ids[term],
            "self_prior_score": 0.0,
        }
        for q in queries
        for term, go_id in go_ids.items()
        if go_id == TERMS[own[q]]
    ]

    apply_self_prior(
        PredictGOTermsBatchOperation(),
        pg,
        photo.annotation_set_id,
        queries,
        candidates,
        channels=channels,
    )

    assert {c["protein_accession"] for c in candidates if c["self_prior_score"] == 1.0} == marked


# A whole set's admission raises work_mem for its transaction ------------------------


def _work_mem(session: Session) -> str:
    return str(session.execute(text("SELECT current_setting('work_mem')")).scalar_one())


def test_a_whole_set_raises_work_mem_for_its_transaction_alone(pg: Session) -> None:
    photo, config = _photo(pg)
    pg.commit()
    before = _work_mem(pg)
    request = _PoolRequest(config, photo.annotation_set_id, DonorPolicy(evidence_channels=RECIPE))

    PredictGOTermsBatchOperation()._reference_pool_query(pg, request, materialise=True)

    assert _work_mem(pg) == WHOLE_SET_WORK_MEM
    pg.commit()
    assert _work_mem(pg) == before, "SET LOCAL: the next transaction has the store's own"


def test_a_set_not_yet_stored_writes_its_electronic_keys_once(pg: Session) -> None:
    """Computed as read until the set carries every channel: the keys of #1342, once."""
    photo, config = _photo(pg)
    pg.execute(
        text("UPDATE cut_photo SET evidence_channels_stored_at = NULL WHERE id = :photo"),
        {"photo": photo.id},
    )
    request = _PoolRequest(config, photo.annotation_set_id, DonorPolicy(evidence_channels=RECIPE))

    PredictGOTermsBatchOperation()._reference_pool_query(pg, request, materialise=True)

    written = pg.execute(
        text("SELECT count(*) FROM pg_class WHERE relname LIKE 'admitted_electronic_keys_%'")
    ).scalar_one()
    assert written == 1, "the admitted electronic keys are written once"


def test_a_whole_set_never_lowers_work_mem(pg: Session) -> None:
    photo, config = _photo(pg)
    pg.execute(text("SET work_mem = '512MB'"))
    request = _PoolRequest(config, photo.annotation_set_id, DonorPolicy(evidence_channels=RECIPE))

    PredictGOTermsBatchOperation()._reference_pool_query(pg, request, materialise=True)

    assert _work_mem(pg) == "512MB"
    pg.execute(text("RESET work_mem"))


# The build as it was and as it is: the same pools, aspects and predictions ------------


#: The edge members, and a reviewed and an unreviewed member carrying a row of every
#: kind of key (``_KEYS``) each, on terms of all three aspects.
_EVERY_KEY_MEMBERS = {**EDGE_MEMBERS, "R1": ("s", []), "U1": ("n", [])}
_ASPECTS = ("P", "F", "C")
#: The cold pools of a cut (stage S5), by their donor policy; the codes are FANTASIA's.
_COLD_POOLS: dict[str, dict[str, Any]] = {
    "every member": {},
    "truth": {"evidence_channels": ["truth"]},
    "curated": {"evidence_channels": ["curated"]},
    "phylogenetic": {"evidence_channels": ["phylogenetic"]},
    "orthology": {"evidence_channels": ["orthology_electronic"]},
    "reviewed field": {"evidence_channels": ["reviewed_field_electronic"]},
    "recipe": {"evidence_channels": RECIPE},
    "mirror": {"evidence_channels": [*RECIPE, "signature_electronic"]},
    "level one, truth": {"donor_set_id": "level-one", "evidence_channels": ["truth"]},
    "level one, recipe": {"donor_set_id": "level-one", "evidence_channels": RECIPE},
    "codes": {"evidence_codes": ["EXP", "IDA", "IPI", "IMP", "IGI", "IEP", "TAS", "IC"]},
    "codes and channels": {
        "evidence_codes": ["EXP", "IEA"],
        "evidence_channels": ["truth", "orthology_electronic"],
    },
    "a prefix and channels": {
        "exclude_reference_prefixes": ["GO_REF"],
        "evidence_channels": RECIPE,
    },
}


def _photo_with_every_key(session: Session, cut: int = 211) -> tuple[CutPhoto, uuid.UUID]:
    photo, config = _photo(session, cut=cut, members_and_rows=_EVERY_KEY_MEMBERS)
    terms = [
        GOTerm(
            go_id=f"GO:8{i:06d}",
            aspect=_ASPECTS[i % 3],
            ontology_snapshot_id=photo.ontology_snapshot_id,
        )
        for i in range(len(_KEYS))
    ]
    session.add_all(terms)
    session.flush()
    session.add_all(
        ProteinGOAnnotation(
            annotation_set_id=photo.annotation_set_id,
            protein_accession=accession,
            go_term_id=term.id,
            evidence_code=code,
            db_reference=reference,
            with_from=with_from,
        )
        for accession in ("R1", "U1")
        for term, (code, reference, with_from) in zip(terms, _KEYS, strict=True)
    )
    session.flush()
    store_channels(session, photo.id)
    return photo, config


def _policy(
    session: Session, photo: CutPhoto, monkeypatch: pytest.MonkeyPatch, named: dict[str, Any]
) -> DonorPolicy:
    if named.get("donor_set_id") == "level-one":
        named = {**named, "donor_set_id": _declare(session, photo, monkeypatch)}
    return DonorPolicy(**named)


def _computed_as_read(
    rows: Any, channels: Any, source: ChannelSource | None, *, whole_set: bool = False
) -> Any:
    """The admission before the column: every row's channel computed as it is read.

    ``evidence_channel_of`` with the photo's table and the member's review state,
    the function the admission was held to before the channel was stored.
    """
    assert source is not None
    held = aliased(CutPhotoMember)
    channel = func.evidence_channel_of(
        source.table_sha256,
        ProteinGOAnnotation.evidence_code,
        ProteinGOAnnotation.db_reference,
        ProteinGOAnnotation.with_from,
        held.superset,
    )
    on_the_member = (held.photo_id == source.photo_id) & (
        held.accession == ProteinGOAnnotation.protein_accession
    )
    return rows.join(held, on_the_member).filter(channel.in_(list(channels)))


def _as_it_was(monkeypatch: pytest.MonkeyPatch) -> None:
    """The build before the stored channel and the one read: each row's channel computed
    as the rows are read, the aspects read alone after the pool, the store's work_mem."""
    monkeypatch.setattr(refmod, "aspects_absent_on_disk", lambda _request: [])
    monkeypatch.setattr(admission, "admit_channels", _computed_as_read)
    monkeypatch.setattr(admission, "raise_work_mem", lambda _session: None)


def _half_stored(session: Session, photo: CutPhoto) -> None:
    """The set as a backfill stopped half way leaves it: the upper half without channels.

    The cursor at the middle key and no completion marker, so every reader computes
    the channels as it reads the rows, the half that carries them included.
    """
    session.flush()
    middle = session.execute(
        text(
            "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY id) FROM protein_go_annotation "
            "WHERE annotation_set_id = :set"
        ),
        {"set": photo.annotation_set_id},
    ).scalar_one()
    session.execute(
        text(
            "UPDATE protein_go_annotation SET evidence_channel = NULL "
            "WHERE annotation_set_id = :set AND id > :middle"
        ),
        {"set": photo.annotation_set_id, "middle": middle},
    )
    session.execute(
        text(
            "UPDATE cut_photo SET evidence_channels_stored_through = :middle, "
            "evidence_channels_stored_at = NULL WHERE id = :photo"
        ),
        {"middle": middle, "photo": photo.id},
    )
    left = session.execute(
        text(
            "SELECT count(*) FILTER (WHERE evidence_channel IS NULL), count(*) "
            "FROM protein_go_annotation WHERE annotation_set_id = :set"
        ),
        {"set": photo.annotation_set_id},
    ).one()
    assert 0 < left[0] < left[1], "half of the set without its channels"
    assert channel_source(session, photo.annotation_set_id).channels_stored is False


def _admissions(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Count the row admissions: each reads ``positive_rows`` once."""
    count = [0]
    real = admission.positive_rows

    def counted() -> Any:
        count[0] += 1
        return real()

    monkeypatch.setattr(admission, "positive_rows", counted)
    return count


def _aspect_build(
    session: Session, request: _PoolRequest, cache: Any, monkeypatch: pytest.MonkeyPatch
) -> dict[str, Any]:
    monkeypatch.setattr(disk_cache, "_DISK_CACHE_DIR", cache)
    op = PredictGOTermsBatchOperation()
    return op._load_reference_data_per_aspect(session, request, lambda *_a, **_k: None)


def _views(ref_data: dict[str, Any]) -> dict[str, Any]:
    """Everything a search reads from the reference data, as comparable values."""
    unified = ref_data[_UNIFIED_REF_KEY]
    out: dict[str, Any] = {
        "pool": list(unified["accessions"]),
        "vectors": np.asarray(unified["embeddings"]).tobytes(),
    }
    for aspect in _ASPECTS:
        view = ref_data[aspect]
        out[aspect] = (
            list(view["accessions"]),
            *(
                [str(x) for x in view[key]]
                for key in ("anno_gtids", "anno_quals", "anno_ecodes", "anno_offsets")
            ),
            view["acc_to_anno_idx"],
        )
    return out


def _queries(session: Session, config: uuid.UUID) -> tuple[list[str], np.ndarray]:
    queries = ["T1", "K2", "R1", "U1"]
    vectors = np.array([[1.0, 0.2, 0.5], [1.0, 7.0, 0.5], [0.3, 1.0, 0.9], [1.0, 11.0, 0.1]])
    unit = vectors / np.linalg.norm(vectors, axis=1, keepdims=True)
    return queries, unit.astype(np.float32)


def _batch(photo: CutPhoto, config: uuid.UUID, policy: DonorPolicy, **over: Any) -> Any:
    return PredictGOTermsBatchPayload.model_validate(
        {
            "embedding_config_id": str(config),
            "annotation_set_id": str(photo.annotation_set_id),
            "ontology_snapshot_id": str(photo.ontology_snapshot_id),
            "prediction_set_id": str(uuid.UUID(int=1)),
            "parent_job_id": str(uuid.UUID(int=2)),
            "query_accessions": ["T1", "K2", "R1", "U1"],
            "search_backend": "numpy",
            "metric": "cosine",
            "compute_alignments": False,
            "compute_taxonomy": False,
            "limit_per_entry": 3,
            "donor_policy": policy.model_dump(),
            **over,
        }
    )


def _identities(accessions: list[str]) -> Any:
    return patch(
        "protea.core.operations.predict_go_terms._aspect_helpers.load_sequence_identities",
        return_value={a: a for a in accessions},
    )


def _aspect_predictions(
    session: Session, photo: CutPhoto, config: uuid.UUID, policy: DonorPolicy, ref: dict[str, Any]
) -> list[dict[str, Any]]:
    queries, vectors = _queries(session, config)
    ctx = AspectSeparatedKnnContext(
        valid_accessions=queries,
        query_embeddings=vectors,
        ref_data_by_aspect=ref,
        annotation_set_id=photo.annotation_set_id,
        prediction_set_id=uuid.UUID(int=1),
        payload=_batch(photo, config, policy, aspect_separated_knn=True),
    )
    with _identities([*_EVERY_KEY_MEMBERS, *queries]):
        predictions, _n, _g, _f, _h = PredictGOTermsBatchOperation()._run_aspect_separated_knn(
            session, ctx
        )
    return sorted(predictions, key=lambda row: sorted((k, str(v)) for k, v in row.items()))


@pytest.mark.parametrize("named", list(_COLD_POOLS.values()), ids=list(_COLD_POOLS))
def test_the_aspect_separated_build_is_the_build_as_it_was(
    pg: Session, tmp_path: Any, monkeypatch: pytest.MonkeyPatch, named: dict[str, Any]
) -> None:
    """One admission instead of two, and the same pool, aspects and predictions.

    The build as it was (``_as_it_was``) admitted the set's rows for the pool, then
    again for the aspects, computing every row's channel as it read it. The build as
    it is admits them once, with the aspects, and reads each row's stored channel on
    a set that carries them all, or computes them on a set filled to the half. Every
    array a search reads, and the predictions, are equal in the three.
    """
    photo, config = _photo_with_every_key(pg)
    policy = _policy(pg, photo, monkeypatch, named)
    request = _PoolRequest(config, photo.annotation_set_id, policy)

    with monkeypatch.context() as was:
        _as_it_was(was)
        before_admissions = _admissions(was)
        before = _aspect_build(pg, request, tmp_path / "before", was)
        before_predictions = _aspect_predictions(pg, photo, config, policy, before)
    with monkeypatch.context() as stored_way:
        after_admissions = _admissions(stored_way)
        after = _aspect_build(pg, request, tmp_path / "after", stored_way)
        after_predictions = _aspect_predictions(pg, photo, config, policy, after)
    _half_stored(pg, photo)
    half = _aspect_build(pg, request, tmp_path / "half", monkeypatch)
    half_predictions = _aspect_predictions(pg, photo, config, policy, half)

    assert before[_UNIFIED_REF_KEY]["accessions"] and before_predictions, "the comparison is empty"
    assert _views(after) == _views(before) == _views(half)
    assert after_predictions == before_predictions == half_predictions
    assert before_admissions[0] == 2, "the pool's admission, then the aspects'"
    assert after_admissions[0] == 1, "one admission feeds the pool and the aspects"


def test_an_aspect_already_on_disk_is_not_read_with_the_pool(
    pg: Session, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A warm build reads only what it lacks: the pool admits its donors as before."""
    photo, config = _photo_with_every_key(pg)
    request = _PoolRequest(config, photo.annotation_set_id, DonorPolicy(evidence_channels=RECIPE))
    first = _aspect_build(pg, request, tmp_path, monkeypatch)
    admissions = _admissions(monkeypatch)
    pooled: list[str] = []
    monkeypatch.setattr(
        aspect_rows.AspectsWithThePool,
        "write_donors",
        lambda *_a, **_k: pooled.append("read") or None,
    )
    disk_cache._disk_cache_paths(*request.cache_key)[0].unlink()

    second = _aspect_build(pg, request, tmp_path, monkeypatch)

    assert pooled == [], "every aspect's index is on disk"
    assert admissions[0] == 1, "the pool's own admission, and no aspect read"
    assert _views(second) == _views(first)


@pytest.mark.parametrize("named", list(_COLD_POOLS.values()), ids=list(_COLD_POOLS))
def test_the_unified_build_and_its_donations_are_as_they_were(
    pg: Session, tmp_path: Any, monkeypatch: pytest.MonkeyPatch, named: dict[str, Any]
) -> None:
    """The unified pool, the donation loader, the homology transfer and the predictions.

    As it was, on a set that carries every channel, and on a set filled to the half.
    """
    photo, config = _photo_with_every_key(pg)
    policy = _policy(pg, photo, monkeypatch, named)
    request = _PoolRequest(config, photo.annotation_set_id, policy)
    op = PredictGOTermsBatchOperation()
    queries, vectors = _queries(pg, config)

    def build(cache: Any, patcher: pytest.MonkeyPatch) -> tuple[Any, ...]:
        patcher.setattr(disk_cache, "_DISK_CACHE_DIR", cache)
        pool = op._load_reference_data(pg, request, lambda *_a, **_k: None)
        loader = op._fetch_annotation_chunk(
            pg, photo.annotation_set_id, sorted(_EVERY_KEY_MEMBERS), None, policy
        )
        positives, _negations = donor_rows(
            pg, photo, set(_EVERY_KEY_MEMBERS), policy, experimental_not_only=False
        )
        ctx = _UnifiedPredictContext(
            p=_batch(photo, config, policy, aspect_separated_knn=False),
            annotation_set_id=photo.annotation_set_id,
            prediction_set_id=uuid.UUID(int=1),
            valid_accessions=queries,
            query_embeddings=vectors,
            ref_data=pool,
        )
        with patch(
            "protea.core.operations.predict_go_terms._unified_path.load_sequence_identities",
            return_value={a: a for a in [*_EVERY_KEY_MEMBERS, *queries]},
        ):
            predictions = op._unified_predict_via_pipeline(pg, ctx).predictions
        return (
            list(pool["accessions"]),
            np.asarray(pool["embeddings"]).tobytes(),
            sorted(loader, key=str),
            positives,
            sorted(predictions, key=lambda row: sorted((k, str(v)) for k, v in row.items())),
        )

    with monkeypatch.context() as was:
        _as_it_was(was)
        before = build(tmp_path / "before", was)
    with monkeypatch.context() as stored_way:
        after = build(tmp_path / "after", stored_way)
    _half_stored(pg, photo)
    pg.expire_all()
    half = build(tmp_path / "half", monkeypatch)

    assert before[0] and before[4], "the comparison is empty"
    assert after == before == half
