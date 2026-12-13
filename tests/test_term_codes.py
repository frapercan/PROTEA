"""GO term codes per cut: the signal-subspace whitening, the file and the codes on an axis.

ADR-D69, decision 3: each label-free source's codes over a snapshot's live GO terms are
reduced to the directions whose eigenvalue stands above Ledoit and Wolf's target, whitened
with the shrunk eigenvalues and scaled to unit length; a term the source gives no vector
keeps a zero row everywhere. One file per cut and source, read back on any GO-id axis.
"""

from __future__ import annotations

import io
import json
from pathlib import Path

import numpy as np
import pytest

from protea.core.embedding_space.statistics import (
    SpaceStatisticsError,
    parameters_of_rows,
    signal_subspace_dimension,
)
from protea.core.embedding_space.transforms import SpaceParameters
from protea.core.term_codes import (
    TermCodesRefused,
    joined_term_code_matrix,
    raw_term_code_matrix,
    read_term_codes,
    term_code_matrix,
)
from protea.core.term_codes.codes import ARRAYS, build_term_codes, term_codes_bytes
from protea.core.term_codes.whitening import (
    apply_term_code_whitening,
    fit_parity_whitening,
    fit_term_code_whitening,
)


def _rows(seed: int, n: int, eigenvalues: list[float]) -> np.ndarray:
    """``n`` rows whose covariance is about ``diag(eigenvalues)`` in a random basis."""
    rng = np.random.default_rng(seed)
    d = len(eigenvalues)
    basis, _ = np.linalg.qr(rng.standard_normal((d, d)))
    rows = rng.standard_normal((n, d)) * np.sqrt(np.asarray(eigenvalues)) @ basis.T
    return (rows + rng.standard_normal(d)).astype(np.float32)


#: A spectrum with a few dominant directions, a body above the floor and a tail below it.
SPECTRUM = [40.0, 25.0, 12.0, 6.0, 3.0, 2.0, 1.5, 1.0, 0.8, 0.5] + [0.02] * 14


def _identity(source: str = "ontology", cut: int = 211) -> dict[str, object]:
    return {
        "term_code_source": source,
        "cut_release": cut,
        "obo_version": "releases/2022-07-01",
        "archived_obo_sha256": "a" * 64,
        "construction": {"what": "a synthetic source"},
        "code_revision": "0123456789abcdef",
    }


def _go_ids(n: int) -> list[str]:
    return [f"GO:{number:07d}" for number in range(10, 10 + 3 * n, 3)]


def _codes(source: str = "ontology", zero_rows: tuple[int, ...] = (), seed: int = 0):
    vectors = _rows(seed, 600, SPECTRUM)
    vectors[list(zero_rows)] = 0.0
    return build_term_codes(_identity(source), _go_ids(len(vectors)), vectors)


# The shared statistics ---------------------------------------------------------------------


def test_the_parameters_of_rows_are_the_rows_moments() -> None:
    rows = _rows(1, 500, SPECTRUM).astype(np.float64)
    parameters = parameters_of_rows(rows)
    covariance = np.cov(rows, rowvar=False, bias=True)
    assert np.allclose(parameters.mean, rows.mean(axis=0))
    assert np.allclose(parameters.variances, np.diag(covariance))
    assert np.allclose(parameters.eigenvalues, np.sort(np.linalg.eigvalsh(covariance))[::-1])
    assert np.all(np.diff(parameters.eigenvalues) <= 0.0)
    rebuilt = parameters.eigenvectors @ np.diag(parameters.eigenvalues) @ parameters.eigenvectors.T
    assert np.allclose(rebuilt, covariance)


def test_the_shrinkage_of_rows_is_ledoit_and_wolfs() -> None:
    covariance_module = pytest.importorskip("sklearn.covariance")
    rows = _rows(2, 300, SPECTRUM).astype(np.float64)
    _, expected = covariance_module.ledoit_wolf(rows)
    assert parameters_of_rows(rows).shrinkage == pytest.approx(expected, rel=1e-9)


def test_a_covariance_needs_two_rows() -> None:
    with pytest.raises(SpaceStatisticsError, match="at least two rows"):
        parameters_of_rows(np.ones((1, 4)))


def test_the_signal_subspace_keeps_the_eigenvalues_above_the_shrinkage_floor() -> None:
    eigenvalues = np.array([8.0, 4.0, 2.0, 1.0, 0.5, 0.25, 0.125, 0.0625])
    parameters = SpaceParameters(
        mean=np.zeros(8),
        variances=eigenvalues.copy(),
        eigenvalues=eigenvalues,
        eigenvectors=np.eye(8),
        shrinkage=0.2,
        removed_directions=1,
    )
    # m = 1.9921875, so the floor delta* m is 0.3984375: 8, 4, 2, 1 and 0.5 stand above it.
    assert signal_subspace_dimension(parameters) == 5


# The signal-subspace rule ------------------------------------------------------------------


@pytest.mark.parametrize(
    "spectrum",
    [SPECTRUM, [9.0, 1.0] + [0.01] * 6, [5.0] * 3 + [1.0] * 3 + [0.001] * 10, [1.0] * 6],
)
def test_the_kept_dimension_is_d_minus_the_directions_below_the_floor(
    spectrum: list[float],
) -> None:
    rows = _rows(3, 800, spectrum)
    whitening = fit_term_code_whitening(rows)
    parameters = parameters_of_rows(rows.astype(np.float64))
    floor = parameters.shrinkage * parameters.mean_eigenvalue
    below = int((parameters.eigenvalues < floor).sum())
    assert whitening.dimension == len(spectrum) - below
    assert whitening.record["kept_dimension"] == whitening.dimension
    assert whitening.record["shrinkage_floor"] == pytest.approx(floor)


def test_no_kept_direction_stands_far_from_unit_variance_after_whitening() -> None:
    rows = _rows(4, 2000, SPECTRUM)
    whitening = fit_term_code_whitening(rows)
    delta = whitening.record["shrinkage"]
    whitened = (rows.astype(np.float64) - whitening.mean) @ whitening.projection
    variances = whitened.var(axis=0)
    # lambda / ((1 - delta) lambda + delta m) lies in (1 / (2 - delta), 1 / (1 - delta)] above
    # the floor, so every kept direction ends near unit variance.
    assert np.all(variances <= 1.0 / (1.0 - delta) + 1e-9)
    assert np.all(variances > 1.0 / (2.0 - delta) - 1e-9)


def test_the_record_holds_the_shares_and_the_cross_checks() -> None:
    rows = _rows(5, 1000, SPECTRUM)
    record = fit_term_code_whitening(rows).record
    parameters = parameters_of_rows(rows.astype(np.float64))
    eigenvalues, kept = parameters.eigenvalues, record["kept_dimension"]
    delta, m = parameters.shrinkage, parameters.mean_eigenvalue
    whitened = np.clip(eigenvalues, 0, None) / ((1 - delta) * eigenvalues + delta * m)
    assert record["dropped_whitened_variance_share"] == pytest.approx(
        whitened[kept:].sum() / whitened.sum()
    )
    assert record["kept_variance_share"] == pytest.approx(
        eigenvalues[:kept].sum() / eigenvalues.sum()
    )
    assert record["fitted_terms"] == 1000
    assert record["input_dimension"] == len(SPECTRUM)
    assert record["removed_directions"] == parameters.removed_directions
    assert record["participation_ratio"] > 0.0
    assert record["rule"] == "signal_subspace" and record["normalised"] is True


def test_zero_vectors_never_enter_the_fit() -> None:
    rows = _rows(6, 500, SPECTRUM)
    with_zeros = np.vstack([rows[:200], np.zeros((7, len(SPECTRUM)), np.float32), rows[200:]])
    plain, padded = fit_term_code_whitening(rows), fit_term_code_whitening(with_zeros)
    assert np.array_equal(plain.mean, padded.mean)
    assert np.array_equal(plain.projection, padded.projection)
    assert padded.record["fitted_terms"] == 500


def test_a_whitening_needs_two_covered_rows() -> None:
    rows = np.zeros((5, 3), dtype=np.float32)
    rows[0] = 1.0
    with pytest.raises(ValueError, match="at least two rows"):
        fit_term_code_whitening(rows)


# The file ----------------------------------------------------------------------------------


def test_a_file_reads_back_as_written_and_its_bytes_are_its_content() -> None:
    codes = _codes(zero_rows=(4, 77))
    blob = term_codes_bytes(codes)
    assert blob == term_codes_bytes(_codes(zero_rows=(4, 77)))
    read = read_term_codes(blob)
    assert read.go_ids == codes.go_ids
    assert np.array_equal(read.vectors, codes.vectors)
    assert np.array_equal(read.whitening.projection, codes.whitening.projection)
    assert read.document == json.loads(json.dumps(codes.document))
    assert read.source == "ontology" and read.cut_release == 211
    assert read.document["zero_vector_count"] == 2
    assert read.document["live_terms"] == 600


def test_a_file_reads_from_its_path(tmp_path: Path) -> None:
    path = tmp_path / "ontology.npz"
    path.write_bytes(term_codes_bytes(_codes()))
    assert read_term_codes(path).dimension == _codes().dimension


def _without(blob: bytes, name: str) -> bytes:
    with np.load(io.BytesIO(blob), allow_pickle=False) as archive:
        kept = {key: archive[key] for key in archive.files if key != name}
    buffer = io.BytesIO()
    np.savez(buffer, **kept)
    return buffer.getvalue()


def _with_document(blob: bytes, **changes: object) -> bytes:
    with np.load(io.BytesIO(blob), allow_pickle=False) as archive:
        arrays = {key: archive[key] for key in archive.files}
    document = json.loads(arrays["document"].tobytes().decode("utf-8"))
    document.update(changes)
    text = json.dumps(document, sort_keys=True).encode("utf-8")
    arrays["document"] = np.frombuffer(text, dtype=np.uint8)
    buffer = io.BytesIO()
    np.savez(buffer, **arrays)
    return buffer.getvalue()


@pytest.mark.parametrize("name", ARRAYS)
def test_a_file_without_one_of_its_arrays_is_refused(name: str) -> None:
    with pytest.raises(TermCodesRefused):
        read_term_codes(_without(term_codes_bytes(_codes()), name))


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"format_version": 2}, "format 2"),
        ({"zero_vector_count": 5}, "zero vectors"),
        ({"live_terms": 3}, "live terms"),
        ({"term_code_source": "usage"}, "unknown term_code_source"),
        # A key present with a null value names the key but holds nothing: the loader would
        # register a row without a cut or a revision, so the reader refuses it.
        (
            {"cut_release": None, "code_revision": None},
            r"null or mistyped values for \['code_revision', 'cut_release'\]",
        ),
        ({"cut_release": "211", "obo_version": ""}, r"\['cut_release', 'obo_version'\]"),
        ({"construction": None}, r"\['construction'\]"),
    ],
)
def test_a_file_whose_document_disagrees_is_refused(
    changes: dict[str, object], reason: str
) -> None:
    blob = _with_document(term_codes_bytes(_codes(zero_rows=(1,))), **changes)
    with pytest.raises(TermCodesRefused, match=reason):
        read_term_codes(blob)


def test_a_document_lacking_an_identity_key_is_refused() -> None:
    blob = term_codes_bytes(_codes())
    with np.load(io.BytesIO(blob), allow_pickle=False) as archive:
        arrays = {key: archive[key] for key in archive.files}
    document = json.loads(arrays["document"].tobytes().decode("utf-8"))
    del document["obo_version"]
    arrays["document"] = np.frombuffer(json.dumps(document).encode("utf-8"), dtype=np.uint8)
    buffer = io.BytesIO()
    np.savez(buffer, **arrays)
    with pytest.raises(TermCodesRefused, match="lacks"):
        read_term_codes(buffer.getvalue())


def test_something_else_than_a_file_is_refused() -> None:
    with pytest.raises(TermCodesRefused, match="not a term-codes file"):
        read_term_codes(b"not an archive")


def test_the_builder_refuses_an_axis_out_of_order_and_vectors_of_another_type() -> None:
    vectors = _rows(7, 50, SPECTRUM)
    ids = _go_ids(50)
    with pytest.raises(TermCodesRefused, match="strictly ascending"):
        build_term_codes(_identity(), ids[::-1], vectors)
    with pytest.raises(TermCodesRefused, match="float32"):
        build_term_codes(_identity(), ids, vectors.astype(np.float64))
    with pytest.raises(TermCodesRefused, match="one row per GO id"):
        build_term_codes(_identity(), ids[:3], vectors)
    identity = _identity()
    del identity["construction"]
    with pytest.raises(TermCodesRefused, match="lacks"):
        build_term_codes(identity, ids, vectors)


# The codes on an axis ----------------------------------------------------------------------


def test_the_codes_follow_any_order_of_the_axis_with_unit_rows_where_covered() -> None:
    codes = _codes(zero_rows=(0, 9))
    order = np.random.default_rng(8).permutation(len(codes.go_ids))
    axis = [codes.go_ids[i] for i in order]
    matrix = term_code_matrix(codes, axis)
    own = term_code_matrix(codes, codes.go_ids)
    assert np.array_equal(matrix.codes, own.codes[order])
    assert np.array_equal(matrix.covered, own.covered[order])
    assert matrix.dimension == codes.dimension == matrix.codes.shape[1]
    assert matrix.codes.dtype == np.float32
    assert np.allclose(np.linalg.norm(matrix.codes[matrix.covered], axis=1), 1.0, atol=1e-6)
    assert not matrix.codes[~matrix.covered].any()
    assert int((~matrix.covered).sum()) == 2
    assert matrix.sources == ("ontology",) and matrix.outside == 0
    assert matrix.whitening_records == (codes.whitening.record,)


def test_a_code_is_the_whitened_raw_vector_scaled_to_unit_length() -> None:
    codes = _codes()
    row = 17
    expected = (codes.vectors[row].astype(np.float64) - codes.whitening.mean) @ (
        codes.whitening.projection
    )
    expected /= np.linalg.norm(expected)
    assert np.allclose(term_code_matrix(codes, [codes.go_ids[row]]).codes[0], expected, atol=1e-6)


def test_an_id_the_snapshot_does_not_hold_is_refused_unless_allowed() -> None:
    codes = _codes()
    axis = [codes.go_ids[0], "GO:9999999", codes.go_ids[1], "GO:0000001"]
    with pytest.raises(TermCodesRefused, match="2 GO ids of the axis are not live terms"):
        term_code_matrix(codes, axis)
    matrix = term_code_matrix(codes, axis, allow_outside=True)
    assert matrix.outside == 2
    assert matrix.covered.tolist() == [True, False, True, False]
    assert not matrix.codes[[1, 3]].any()


def test_the_raw_matrix_holds_the_raw_vectors() -> None:
    codes = _codes(zero_rows=(2,))
    axis = codes.go_ids[:5]
    raw = raw_term_code_matrix(codes, axis)
    assert np.array_equal(raw.codes, codes.vectors[:5])
    assert raw.dimension == len(SPECTRUM)
    assert raw.covered.tolist() == [True, True, False, True, True]


def test_two_sources_join_side_by_side_at_unit_length() -> None:
    ontology = _codes("ontology", zero_rows=(3,))
    text = _codes("text", zero_rows=(5,), seed=11)
    axis = ontology.go_ids[:8]
    joined = joined_term_code_matrix([text, ontology], axis)
    k = text.dimension
    assert joined.dimension == text.dimension + ontology.dimension
    assert joined.sources == ("text", "ontology")
    assert np.allclose(np.linalg.norm(joined.codes, axis=1), 1.0, atol=1e-6)
    both = [0, 1, 2, 4, 6, 7]
    assert np.allclose(np.linalg.norm(joined.codes[both, :k], axis=1), 2**-0.5, atol=1e-6)
    assert not joined.codes[3, k:].any() and not joined.codes[5, :k].any()
    assert joined.covered.all()


def test_sources_of_two_snapshots_or_one_source_twice_are_not_joined() -> None:
    ontology = _codes("ontology")
    other_cut = build_term_codes(_identity("text", cut=194), ontology.go_ids, ontology.vectors)
    with pytest.raises(TermCodesRefused, match="one cut and snapshot"):
        joined_term_code_matrix([ontology, other_cut], ontology.go_ids)
    with pytest.raises(TermCodesRefused, match="distinct sources"):
        joined_term_code_matrix([ontology, ontology], ontology.go_ids)


# The parity configuration ------------------------------------------------------------------


def _laboratory_prepare_terms(raw: np.ndarray, have: np.ndarray, d_out: int) -> np.ndarray:
    """``run.prepare_terms`` with ``terms/whiten.py`` of the laboratory at ``e2ea695``,
    unweighted and with its defaults (shrinkage 0.1, eps 1e-6), copied as they read."""
    x = np.asarray(raw[have], dtype=np.float64)
    w = np.ones(len(x))
    w = w / w.sum()
    mean = w @ x
    xc = x - mean
    cov = (xc * w[:, None]).T @ xc
    d = cov.shape[0]
    cov = (1 - 0.1) * cov + 0.1 * (np.trace(cov) / d) * np.eye(d)
    vals, vecs = np.linalg.eigh(cov)
    order = np.argsort(vals)[::-1]
    vals, vecs = vals[order], vecs[:, order]
    vals, vecs = vals[:d_out], vecs[:, :d_out]
    proj = (vecs / np.sqrt(vals + 1e-6)).astype(np.float32)
    out = np.zeros((len(raw), proj.shape[1]), dtype=np.float32)
    out[have] = ((raw[have] - mean.astype(np.float32)) @ proj).astype(np.float32)
    return out


@pytest.mark.parametrize("kept", [512, 6])
def test_the_parity_whitening_is_the_laboratorys_bit_for_bit(kept: int) -> None:
    raw = _rows(9, 400, SPECTRUM)
    raw[[5, 6]] = 0.0
    have = np.any(raw != 0, axis=1)
    whitening = fit_parity_whitening(raw, kept_dimension=kept)
    ours = np.zeros((len(raw), whitening.dimension), dtype=np.float32)
    ours[have] = apply_term_code_whitening(whitening, raw[have])
    expected = _laboratory_prepare_terms(raw, have, min(kept, len(SPECTRUM)))
    assert np.array_equal(ours, expected)
    assert whitening.record["rule"] == "parity" and whitening.record["normalised"] is False
    assert whitening.dimension == min(kept, len(SPECTRUM))
