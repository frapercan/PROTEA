"""The three sources of the GO term codes, on a thirty-term ontology.

``tests/fixtures/term_codes/thirty_terms.obo`` is a GO-shaped release that touches every
relation the sources read (README beside it). ``laboratory_outputs.npz`` holds what the
laboratory's code (``terms/anc2vec.py`` and ``terms/typed.py`` at ``9977c45``, identical at
``e2ea695``) gives on it in the laboratory's environment: the ontology codes must equal the
port's within 1e-6, and the typed relational profile's must give the same Gram matrix within
1e-5 (its singular vectors' signs are not identified, and differ between scipy releases).
The text form, the reading of names and definitions by the platform's rules, the text cache
and the encoder's pinned files are checked without the encoder.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from pathlib import Path

import numpy as np
import pytest

from protea.core.operations.load_ontology_snapshot import LoadOntologySnapshotOperation
from protea.core.term_codes import typed_relations
from protea.core.term_codes.codes import TermCodesRefused
from protea.core.term_codes.ontology import (
    ANCESTOR_RELATIONS,
    HIERARCHY_RELATIONS,
    OntologyTrainingSettings,
    ontology_graph,
    read_ontology_relations,
    release_date,
    train_ontology_codes,
)
from protea.core.term_codes.text import (
    FIXTURE_TEXTS,
    TEXT_ENCODER,
    TEXT_ENCODER_FILES,
    TextCache,
    _batches,
    refuse_another_encoder,
    snapshot_term_texts,
    term_text,
    text_sha256,
)
from protea.core.term_codes.typed_relations import typed_relation_codes, typed_relation_profile

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "term_codes"
OBO = (FIXTURES / "thirty_terms.obo").read_text(encoding="utf-8")
#: The tolerances the fixtures' README records, measured between the two environments.
ONTOLOGY_TOLERANCE = 1e-6
TYPED_GRAM_TOLERANCE = 1e-5


@pytest.fixture(scope="module")
def laboratory() -> Iterator[dict[str, np.ndarray]]:
    with np.load(FIXTURES / "laboratory_outputs.npz", allow_pickle=False) as stored:
        yield {name: stored[name] for name in stored.files}


@pytest.fixture()
def one_thread() -> Iterator[None]:
    """The laboratory's outputs were computed on one thread; so is the port's check."""
    torch = pytest.importorskip("torch")
    before = torch.get_num_threads()
    torch.set_num_threads(1)
    yield
    torch.set_num_threads(before)


# The release and its closure -----------------------------------------------------------------


def test_the_reader_keeps_the_live_terms_their_aspects_and_every_relation() -> None:
    relations = read_ontology_relations(OBO)
    assert relations.data_version == "releases/2022-07-01"
    assert len(relations.terms) == 31 and len(relations.live_terms) == 30
    assert ("GO:0000199", "P", True) in relations.terms
    assert relations.live_terms == tuple(sorted(relations.live_terms))
    edges = set(relations.edges)
    # a trailing qualifier and comment are dropped; intersection_of lines are not relations
    assert ("GO:0000102", "GO:0000101", "is_a") in edges
    assert ("GO:0000104", "GO:0000101", "regulates") in edges
    assert ("GO:0000111", "GO:0000203", "occurs_in") in edges
    assert ("GO:0000115", "GO:0000303", "has_part") in edges
    assert sum(1 for e in relations.edges if e[0] == "GO:0000104") == 2
    assert release_date(relations.data_version).isoformat() == "2022-07-01"
    with pytest.raises(ValueError, match="releases/YYYY-MM-DD"):
        release_date("2022-07-01")


def test_the_closure_is_reachability_across_aspects_only_where_asked() -> None:
    relations = read_ontology_relations(OBO)
    across = ontology_graph(relations, ANCESTOR_RELATIONS, across_aspects=True)
    inside = ontology_graph(relations, HIERARCHY_RELATIONS, across_aspects=False)
    assert across.go_ids == inside.go_ids == relations.live_terms
    assert across.cycles == (("GO:0000113", "GO:0000114"),)

    def ancestors(graph, go_id: str) -> set[str]:
        row = graph.ancestors[graph.index[go_id]]
        return {graph.go_ids[j] for j in row.indices}

    # occurs_in reaches the nucleus and the components above it, across aspects
    assert {"GO:0000203", "GO:0000202", "GO:0000201", "GO:0005575"} <= ancestors(
        across, "GO:0000111"
    )
    assert ancestors(inside, "GO:0000111") == {"GO:0000111", "GO:0008150"}
    # the two terms of the cycle are each other's ancestors, and their own
    assert {"GO:0000113", "GO:0000114"} <= ancestors(inside, "GO:0000113")
    # an edge to an obsolete term is ignored
    assert "GO:0000199" not in across.index
    # a function part of a process crosses aspects only in the source ontology
    assert "GO:0000101" in ancestors(across, "GO:0000306")
    assert "GO:0000101" not in ancestors(inside, "GO:0000306")


# The laboratory's parity -------------------------------------------------------------------


def test_the_ontology_codes_are_the_laboratorys(
    laboratory: dict[str, np.ndarray], one_thread: None
) -> None:
    relations = read_ontology_relations(OBO)
    graph = ontology_graph(relations, ANCESTOR_RELATIONS, across_aspects=True)
    assert graph.go_ids == tuple(laboratory["go_ids"].tolist())
    training = train_ontology_codes(graph)
    assert training.vectors.shape == (30, 200) and training.vectors.dtype == np.float32
    difference = np.abs(training.vectors.astype(np.float64) - laboratory["ontology"]).max()
    assert difference <= ONTOLOGY_TOLERANCE
    assert len(training.losses) == 100
    assert training.best_loss == min(training.losses)


def test_the_roots_are_never_inputs(one_thread: None) -> None:
    relations = read_ontology_relations(OBO)
    graph = ontology_graph(relations, ANCESTOR_RELATIONS, across_aspects=True)
    first = train_ontology_codes(graph, OntologyTrainingSettings(epochs=1))
    second = train_ontology_codes(graph, OntologyTrainingSettings(epochs=3))
    roots = [graph.index[g] for g in ("GO:0003674", "GO:0005575", "GO:0008150")]
    others = [i for i in range(graph.n) if i not in roots]
    # a root's row keeps its initial value; every other row moves
    assert np.array_equal(first.vectors[roots], second.vectors[roots])
    assert not np.allclose(first.vectors[others], second.vectors[others])


def test_the_typed_relation_profile_is_the_laboratorys(laboratory: dict[str, np.ndarray]) -> None:
    profile = typed_relation_profile(read_ontology_relations(OBO))
    assert profile.blocks[0] == "hierarchy"
    assert {"has_part", "occurs_in^-1", "part_of_cross"} <= set(profile.blocks)
    assert profile.matrix.shape == (30, 30 * len(profile.blocks))
    codes, rank = typed_relation_codes(profile)
    assert codes.shape == (30, 512) and codes.dtype == np.float32 and rank == 29
    assert not codes[:, rank:].any()
    ours = codes.astype(np.float64)
    theirs = laboratory["typed_relation_profile"].astype(np.float64)
    assert np.abs(ours @ ours.T - theirs @ theirs.T).max() <= TYPED_GRAM_TOLERANCE


def test_the_typed_codes_do_not_depend_on_the_signs_the_solver_returns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    profile = typed_relation_profile(read_ontology_relations(OBO))
    codes, rank = typed_relation_codes(profile)
    columns = codes[:, :rank]
    assert np.all(columns[np.argmax(np.abs(columns), axis=0), np.arange(rank)] > 0)
    solver = typed_relations.svds

    def flipped(*args, **kwargs):
        left, values, right = solver(*args, **kwargs)
        signs = np.where(np.arange(left.shape[1]) % 2 == 0, -1.0, 1.0)
        return left * signs, values, right * signs[:, None]

    monkeypatch.setattr(typed_relations, "svds", flipped)
    again, _ = typed_relation_codes(profile)
    assert np.array_equal(codes, again)


# The text ----------------------------------------------------------------------------------


def test_the_text_form_writes_the_namespace_out_and_adds_a_definition_when_there_is_one() -> None:
    assert term_text("P", "cell cycle", None) == "biological process: cell cycle."
    assert (
        term_text("C", "nucleus", "A membrane-bounded organelle.")
        == "cellular component: nucleus. A membrane-bounded organelle."
    )
    assert term_text("F", "binding", "") == "molecular function: binding."


def test_a_terms_text_is_the_one_the_platform_holds_for_it() -> None:
    texts = snapshot_term_texts(OBO)
    platform = {
        t["go_id"]: t
        for t in LoadOntologySnapshotOperation()._parse_terms(OBO)
        if not t["is_obsolete"]
    }
    assert [t.go_id for t in texts] == sorted(platform)
    for text in texts:
        held = platform[text.go_id]
        assert (text.aspect, text.name, text.definition) == (
            held["aspect"],
            held["name"],
            held["definition"],
        )
    by_id = {t.go_id: t for t in texts}
    assert by_id["GO:0000105"].text == "biological process: biological regulation."
    assert by_id["GO:0000305"].text == "molecular function: protein binding. Binding to a protein."


def test_a_live_term_without_a_namespace_of_the_three_is_refused() -> None:
    broken = OBO.replace("namespace: molecular_function\n", "namespace: unknown\n", 1)
    with pytest.raises(ValueError, match="no namespace of the three"):
        snapshot_term_texts(broken)


def test_the_cache_encodes_a_text_once_and_writes_the_same_bytes(tmp_path: Path) -> None:
    cache = TextCache(tmp_path / "text-cache.npz")
    texts = ["molecular function: binding.", "cellular component: nucleus."]
    assert cache.missing(texts + texts[:1]) == sorted(texts, key=text_sha256)
    vectors = np.arange(8, dtype=np.float32).reshape(2, 4)
    cache.add(texts, vectors)
    cache.save()
    first = (tmp_path / "text-cache.npz").read_bytes()
    again = TextCache(tmp_path / "text-cache.npz")
    assert again.missing(texts) == []
    assert np.array_equal(again.vectors_of(texts[::-1]), vectors[::-1])
    again.save()
    assert (tmp_path / "text-cache.npz").read_bytes() == first
    assert hashlib.sha256(texts[0].encode()).hexdigest() == text_sha256(texts[0])


def test_a_cache_of_another_encoder_revision_is_refused(tmp_path: Path) -> None:
    cache = TextCache(tmp_path / "text-cache.npz", revision="a" * 40)
    cache.add(["molecular function: binding."], np.ones((1, 4), dtype=np.float32))
    cache.save()
    with pytest.raises(TermCodesRefused, match=f"holds the vectors of {TEXT_ENCODER}@{'a' * 40}"):
        TextCache(tmp_path / "text-cache.npz")
    assert TextCache(tmp_path / "text-cache.npz", revision="a" * 40).vectors
    with np.load(tmp_path / "text-cache.npz") as stored:
        np.savez(tmp_path / "unrecorded.npz", hashes=stored["hashes"], vectors=stored["vectors"])
    with pytest.raises(TermCodesRefused, match="records no encoder"):
        TextCache(tmp_path / "unrecorded.npz")


def test_the_encoder_is_refused_unless_every_file_hashes_as_pinned(tmp_path: Path) -> None:
    (tmp_path / "config.json").write_text("{}", encoding="utf-8")
    with pytest.raises(TermCodesRefused) as refused:
        refuse_another_encoder(tmp_path)
    assert "pytorch_model.bin (missing)" in str(refused.value)
    assert "config.json (sha256" in str(refused.value)
    assert len(TEXT_ENCODER_FILES) == 11
    assert all(len(digest) == 64 for digest in TEXT_ENCODER_FILES.values())


def test_a_batch_never_pads_past_its_token_bound() -> None:
    lengths = [5, 300, 12, 384, 7, 384, 40]
    batches = _batches(lengths, batch_size=3, max_padded_tokens=800)
    assert sorted(i for batch in batches for i in batch) == list(range(len(lengths)))
    for batch in batches:
        assert len(batch) <= 3
        assert len(batch) * max(lengths[i] for i in batch) <= 800


def test_the_ten_fixture_texts_are_term_texts() -> None:
    assert len(FIXTURE_TEXTS) == len(set(FIXTURE_TEXTS)) == 10
    namespaces = ("biological process: ", "molecular function: ", "cellular component: ")
    assert all(text.startswith(namespaces) for text in FIXTURE_TEXTS)
    assert any(not text.isascii() for text in FIXTURE_TEXTS)
    assert max(len(text.split()) for text in FIXTURE_TEXTS) > 384
