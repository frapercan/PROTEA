"""
Unit tests for LoadGOAAnnotationsOperation.
No DB or network required — everything is mocked.
"""

from __future__ import annotations

import io
import uuid
from unittest.mock import MagicMock, patch

import pytest

from protea.core.contracts.operation import OperationResult
from protea.core.operations.load_goa_annotations import (
    LoadGOAAnnotationsOperation,
    LoadGOAAnnotationsPayload,
    _Rejections,
)

_noop_emit = lambda *_: None  # noqa: E731

_SNAPSHOT_ID = str(uuid.uuid4())
_ANNOTATION_SET_ID = uuid.uuid4()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_emit():
    """Return a recording emit function and its event list."""
    events = []

    def emit(event, message, fields, level):
        events.append({"event": event, "fields": fields, "level": level})

    return emit, events


def _gaf_line(
    accession="P12345",
    go_id="GO:0003674",
    qualifier="enables",
    evidence="IDA",
    db_ref="PMID:1234",
    with_from="",
    date="20240101",
    assigned_by="UniProt",
):
    """Build a valid 15-column GAF line."""
    cols = ["UniProtKB"] + [""] * 14
    cols[1] = accession
    cols[3] = qualifier
    cols[4] = go_id
    cols[5] = db_ref
    cols[6] = evidence
    cols[7] = with_from
    cols[13] = date
    cols[14] = assigned_by
    return "\t".join(cols)


# ---------------------------------------------------------------------------
# Payload validation
# ---------------------------------------------------------------------------


class TestLoadGOAAnnotationsPayload:
    def test_valid(self) -> None:
        p = LoadGOAAnnotationsPayload.model_validate(
            {
                "ontology_snapshot_id": _SNAPSHOT_ID,
                "gaf_url": "https://ftp.ebi.ac.uk/goa_human.gaf.gz",
                "source_version": "2024-03",
            }
        )
        assert p.source_version == "2024-03"
        assert p.page_size == 10000

    def test_missing_required_raises(self) -> None:
        with pytest.raises(ValueError):
            LoadGOAAnnotationsPayload.model_validate(
                {
                    "gaf_url": "https://example.org/goa.gaf.gz",
                    "source_version": "2024-03",
                }
            )

    def test_empty_snapshot_id_raises(self) -> None:
        with pytest.raises(ValueError):
            LoadGOAAnnotationsPayload.model_validate(
                {
                    "ontology_snapshot_id": "  ",
                    "gaf_url": "https://example.org/goa.gaf.gz",
                    "source_version": "2024-03",
                }
            )

    def test_empty_gaf_url_raises(self) -> None:
        with pytest.raises(ValueError):
            LoadGOAAnnotationsPayload(
                ontology_snapshot_id=_SNAPSHOT_ID,
                gaf_url="",
                source_version="v1",
            )

    def test_empty_source_version_raises(self) -> None:
        with pytest.raises(ValueError):
            LoadGOAAnnotationsPayload(
                ontology_snapshot_id=_SNAPSHOT_ID,
                gaf_url="https://example.com/goa.gaf.gz",
                source_version="",
            )

    def test_page_size_must_be_positive(self) -> None:
        with pytest.raises(ValueError):
            LoadGOAAnnotationsPayload(
                ontology_snapshot_id=_SNAPSHOT_ID,
                gaf_url="https://example.com/goa.gaf.gz",
                source_version="v1",
                page_size=0,
            )

    def test_strings_are_stripped(self) -> None:
        p = LoadGOAAnnotationsPayload(
            ontology_snapshot_id=f"  {_SNAPSHOT_ID}  ",
            gaf_url="  https://example.com/goa.gaf.gz  ",
            source_version="  v1  ",
        )
        assert p.ontology_snapshot_id == _SNAPSHOT_ID
        assert p.gaf_url == "https://example.com/goa.gaf.gz"
        assert p.source_version == "v1"

    def test_defaults(self) -> None:
        p = LoadGOAAnnotationsPayload(
            ontology_snapshot_id=_SNAPSHOT_ID,
            gaf_url="https://example.com/goa.gaf.gz",
            source_version="v1",
        )
        assert p.timeout_seconds == 300
        assert p.commit_every_page is True
        assert p.total_limit is None


# ---------------------------------------------------------------------------
# _store_buffer
# ---------------------------------------------------------------------------


class TestStoreBuffer:
    def _op(self) -> LoadGOAAnnotationsOperation:
        return LoadGOAAnnotationsOperation()

    def _make_record(self, accession="P12345", go_id="GO:0003824", evidence="IDA"):
        from protea_contracts import GoaAnnotationRecord

        return GoaAnnotationRecord(
            accession=accession,
            go_id=go_id,
            qualifier="enables",
            evidence_code=evidence,
            db_reference="PMID:1",
            with_from=None,
            assigned_by="UniProt",
            annotation_date="20240101",
        )

    def test_skips_unknown_accession(self) -> None:
        op = self._op()
        session = MagicMock()
        records = [self._make_record(accession="UNKNOWN")]
        inserted, rejected = op._store_buffer(
            session,
            records,
            uuid.UUID(_SNAPSHOT_ID),
            valid_accessions={"P12345"},
            go_term_map={"GO:0003824": 1},
        )
        assert inserted == 0
        assert rejected.total == 1
        assert rejected.not_in_universe == 1, "un accession ajeno NO es perdida nuestra"
        assert rejected.go_term_unknown == 0

    def test_skips_empty_accession(self) -> None:
        op = self._op()
        session = MagicMock()
        records = [self._make_record(accession="  ")]
        inserted, rejected = op._store_buffer(
            session,
            records,
            uuid.UUID(_SNAPSHOT_ID),
            valid_accessions={"P12345"},
            go_term_map={"GO:0003824": 1},
        )
        assert inserted == 0
        assert rejected.total == 1
        assert rejected.not_in_universe == 1

    def test_skips_unknown_go_term(self) -> None:
        op = self._op()
        session = MagicMock()
        records = [self._make_record(go_id="GO:9999999")]
        inserted, rejected = op._store_buffer(
            session,
            records,
            uuid.UUID(_SNAPSHOT_ID),
            valid_accessions={"P12345"},
            go_term_map={"GO:0003824": 1},
        )
        assert inserted == 0
        # EL CUBO QUE IMPORTA: la proteina es nuestra y la fila se cae. Es la
        # unica de las tres razones que significa perdida del superset, y antes
        # iba sumada con las ~270M filas de "esta proteina no es nuestra".
        assert rejected.go_term_unknown == 1
        assert rejected.not_in_universe == 0
        # Y el id perdido queda NOMBRADO, no solo contado, hasta el tope.
        assert rejected.lost_go_ids == {"GO:9999999": 1}

    def test_inserts_valid_records(self) -> None:
        op = self._op()
        session = MagicMock()
        records = [
            self._make_record(accession="P12345", go_id="GO:0003824"),
            self._make_record(accession="Q67890", go_id="GO:0008150", evidence="IEA"),
        ]
        inserted, rejected = op._store_buffer(
            session,
            records,
            uuid.UUID(_SNAPSHOT_ID),
            valid_accessions={"P12345", "Q67890"},
            go_term_map={"GO:0003824": 1, "GO:0008150": 2},
        )
        assert inserted == 2
        assert rejected.total == 0
        session.execute.assert_called()

    def test_deduplicates_within_buffer(self) -> None:
        op = self._op()
        session = MagicMock()
        rec = self._make_record()
        records = [rec.model_copy(), rec.model_copy(), rec.model_copy()]
        inserted, rejected = op._store_buffer(
            session,
            records,
            uuid.UUID(_SNAPSHOT_ID),
            valid_accessions={"P12345"},
            go_term_map={"GO:0003824": 1},
        )
        assert inserted == 1
        assert rejected.total == 2
        assert rejected.duplicate_in_batch == 2, "un repetido dentro del lote es inocuo"
        assert rejected.go_term_unknown == 0

    def test_different_evidence_codes_not_deduplicated(self) -> None:
        op = self._op()
        session = MagicMock()
        records = [
            self._make_record(evidence="IDA"),
            self._make_record(evidence="IEA"),
        ]
        inserted, rejected = op._store_buffer(
            session,
            records,
            uuid.UUID(_SNAPSHOT_ID),
            valid_accessions={"P12345"},
            go_term_map={"GO:0003824": 1},
        )
        assert inserted == 2
        assert rejected.total == 0

    def test_mixed_valid_and_invalid(self) -> None:
        op = self._op()
        session = MagicMock()
        records = [
            self._make_record(accession="P12345"),
            self._make_record(accession="UNKNOWN"),
            self._make_record(accession="Q67890", go_id="GO:0008150"),
            self._make_record(go_id="GO:INVALID"),
        ]
        inserted, rejected = op._store_buffer(
            session,
            records,
            uuid.UUID(_SNAPSHOT_ID),
            valid_accessions={"P12345", "Q67890"},
            go_term_map={"GO:0003824": 1, "GO:0008150": 2},
        )
        assert inserted == 2
        assert rejected.total == 2

    def test_empty_buffer(self) -> None:
        op = self._op()
        session = MagicMock()
        inserted, rejected = op._store_buffer(
            session,
            [],
            uuid.UUID(_SNAPSHOT_ID),
            valid_accessions={"P12345"},
            go_term_map={"GO:0003824": 1},
        )
        assert inserted == 0
        assert rejected.total == 0
        session.execute.assert_not_called()

    def test_empty_evidence_treated_as_none_for_dedup(self) -> None:
        """Empty string evidence_code becomes None; two such records are duplicates."""
        op = self._op()
        session = MagicMock()
        records = [
            self._make_record(evidence=""),
            self._make_record(evidence=""),
        ]
        inserted, rejected = op._store_buffer(
            session,
            records,
            uuid.UUID(_SNAPSHOT_ID),
            valid_accessions={"P12345"},
            go_term_map={"GO:0003824": 1},
        )
        assert inserted == 1
        assert rejected.total == 1


# ---------------------------------------------------------------------------
# _stream_gaf
# ---------------------------------------------------------------------------


class TestStreamGaf:
    def setup_method(self):
        self.op = LoadGOAAnnotationsOperation()

    def _stream_from_text(self, text: str, url="https://example.com/goa.gaf"):
        """Mock requests.get and stream GAF text through _stream_gaf."""
        payload = LoadGOAAnnotationsPayload(
            ontology_snapshot_id=_SNAPSHOT_ID,
            gaf_url=url,
            source_version="v1",
        )
        emit, _ = _make_emit()

        raw = io.BytesIO(text.encode("utf-8"))
        mock_resp = MagicMock()
        mock_resp.raw = raw
        mock_resp.raise_for_status = MagicMock()

        with patch("protea_sources.goa.requests.get", return_value=mock_resp):
            return list(self.op._stream_gaf(payload, emit))

    def test_parses_valid_gaf_line(self):
        line = _gaf_line(accession="P12345", go_id="GO:0003674", evidence="IDA")
        records = self._stream_from_text(line + "\n")
        assert len(records) == 1
        assert records[0].accession == "P12345"
        assert records[0].go_id == "GO:0003674"
        assert records[0].evidence_code == "IDA"

    def test_skips_comment_lines(self):
        text = "!this is a comment\n" + _gaf_line() + "\n"
        records = self._stream_from_text(text)
        assert len(records) == 1

    def test_skips_empty_lines(self):
        text = "\n\n" + _gaf_line() + "\n\n"
        records = self._stream_from_text(text)
        assert len(records) == 1

    def test_skips_short_lines(self):
        text = "col1\tcol2\tcol3\n" + _gaf_line() + "\n"
        records = self._stream_from_text(text)
        assert len(records) == 1

    def test_multiple_records(self):
        lines = [
            _gaf_line(accession="A1"),
            _gaf_line(accession="A2"),
            _gaf_line(accession="A3"),
        ]
        records = self._stream_from_text("\n".join(lines) + "\n")
        assert len(records) == 3
        assert [r.accession for r in records] == ["A1", "A2", "A3"]

    def test_extracts_all_fields(self):
        line = _gaf_line(
            accession="Q99999",
            go_id="GO:0005575",
            qualifier="located_in",
            evidence="IEA",
            db_ref="GO_REF:001",
            with_from="InterPro:IPR000001",
            date="20230615",
            assigned_by="InterPro",
        )
        records = self._stream_from_text(line + "\n")
        r = records[0]
        assert r.accession == "Q99999"
        assert r.go_id == "GO:0005575"
        assert r.qualifier == "located_in"
        assert r.evidence_code == "IEA"
        assert r.db_reference == "GO_REF:001"
        assert r.with_from == "InterPro:IPR000001"
        assert r.annotation_date == "20230615"
        assert r.assigned_by == "InterPro"

    def test_gzip_url_uses_gzip_decompression(self):
        import gzip as gzip_mod

        line = _gaf_line() + "\n"
        compressed = gzip_mod.compress(line.encode("utf-8"))

        payload = LoadGOAAnnotationsPayload(
            ontology_snapshot_id=_SNAPSHOT_ID,
            gaf_url="https://example.com/goa.gaf.gz",
            source_version="v1",
        )
        emit, _ = _make_emit()

        raw = io.BytesIO(compressed)
        mock_resp = MagicMock()
        mock_resp.raw = raw
        mock_resp.raise_for_status = MagicMock()

        with patch("protea_sources.goa.requests.get", return_value=mock_resp):
            records = list(self.op._stream_gaf(payload, emit))
        assert len(records) == 1

    def test_empty_file_returns_no_records(self):
        records = self._stream_from_text("")
        assert records == []

    def test_file_with_only_comments(self):
        text = "!comment1\n!comment2\n"
        records = self._stream_from_text(text)
        assert records == []


# ---------------------------------------------------------------------------
# _load_accessions
# ---------------------------------------------------------------------------


class TestLoadAccessions:
    def setup_method(self):
        self.op = LoadGOAAnnotationsOperation()

    def test_returns_set_of_accessions(self):
        session = MagicMock()
        session.scalars.return_value = iter(["P12345", "Q99999"])
        emit, events = _make_emit()

        result = self.op._load_accessions(session, emit)
        assert result == {"P12345", "Q99999"}
        event_names = [e["event"] for e in events]
        assert "load_goa_annotations.load_accessions_start" in event_names
        assert "load_goa_annotations.load_accessions_done" in event_names

    def test_returns_empty_set(self):
        session = MagicMock()
        session.scalars.return_value = iter([])
        emit, _ = _make_emit()

        result = self.op._load_accessions(session, emit)
        assert result == set()

    def test_emits_count_in_done_event(self):
        session = MagicMock()
        session.scalars.return_value = iter(["A", "B", "C"])
        emit, events = _make_emit()

        self.op._load_accessions(session, emit)
        done = [e for e in events if e["event"] == "load_goa_annotations.load_accessions_done"]
        assert len(done) == 1
        # Named ``accessions``, not ``canonical_accessions``: the gate reads
        # ``protein.accession``, which is the column the foreign key names. The old
        # field name was part of what made the mismatch read as intentional.
        assert done[0]["fields"]["accessions"] == 3
        assert "canonical_accessions" not in done[0]["fields"]


# ---------------------------------------------------------------------------
# _load_go_term_map
# ---------------------------------------------------------------------------


class TestLoadGoTermMap:
    def setup_method(self):
        self.op = LoadGOAAnnotationsOperation()

    def _mock_session(self, rows):
        session = MagicMock()
        query_mock = MagicMock()
        session.query.return_value = query_mock
        query_mock.filter.return_value = query_mock
        query_mock.all.return_value = rows
        return session

    def test_returns_mapping(self):
        session = self._mock_session([("GO:0003674", 1), ("GO:0005575", 2)])
        emit, events = _make_emit()

        result = self.op._load_go_term_map(session, uuid.uuid4(), emit)
        assert result == {"GO:0003674": 1, "GO:0005575": 2}
        event_names = [e["event"] for e in events]
        assert "load_goa_annotations.load_go_terms_start" in event_names
        assert "load_goa_annotations.load_go_terms_done" in event_names

    def test_empty_ontology(self):
        session = self._mock_session([])
        emit, _ = _make_emit()

        result = self.op._load_go_term_map(session, uuid.uuid4(), emit)
        assert result == {}

    def test_emits_count_in_done_event(self):
        session = self._mock_session([("GO:0003674", 1)])
        emit, events = _make_emit()

        self.op._load_go_term_map(session, uuid.uuid4(), emit)
        done = [e for e in events if e["event"] == "load_goa_annotations.load_go_terms_done"]
        assert len(done) == 1
        assert done[0]["fields"]["go_terms"] == 1


# ---------------------------------------------------------------------------
# execute (full integration of all pieces, mocked)
# ---------------------------------------------------------------------------


class TestExecute:
    def setup_method(self):
        self.op = LoadGOAAnnotationsOperation()
        self.snapshot_id = uuid.uuid4()

    @pytest.fixture(autouse=True)
    def _offline_ontology_check(self):
        """``execute`` reads the GAF's ``!go-version`` before touching the DB.

        These tests are offline, so serve a header declaring a build later
        than the snapshot they bind to; the guard itself is pinned in
        ``test_gaf_header_guard.py``.
        """
        with patch(
            "protea.core.operations.load_goa_annotations.fetch_header",
            return_value=(
                "!gaf-version: 2.2\n"
                "!go-version: http://purl.obolibrary.org/obo/go/releases/"
                "2030-01-01/extensions/go-plus.owl\n"
            ),
        ):
            yield

    def _make_session(self, accessions, go_terms):
        session = MagicMock()
        # session.get(OntologySnapshot, id) returns a truthy mock carrying the
        # release the ontology guard compares against.
        session.get.return_value = MagicMock(obo_version="releases/2024-03-28")
        # _load_accessions uses session.scalars
        session.scalars.return_value = iter(accessions)
        # _load_go_term_map uses session.query
        query_mock = MagicMock()
        session.query.return_value = query_mock
        query_mock.filter.return_value = query_mock
        query_mock.all.return_value = list(go_terms.items())
        return session

    def _run(
        self,
        gaf_text,
        accessions,
        go_terms,
        page_size=10000,
        total_limit=None,
        commit_every_page=True,
        store_buffer_side_effect=None,
    ):
        session = self._make_session(accessions, go_terms)
        emit, events = _make_emit()

        ann_set_mock = MagicMock()
        ann_set_mock.id = _ANNOTATION_SET_ID

        payload = {
            "ontology_snapshot_id": str(self.snapshot_id),
            "gaf_url": "https://example.com/goa.gaf",
            "source_version": "v1",
            "page_size": page_size,
            "commit_every_page": commit_every_page,
        }
        if total_limit is not None:
            payload["total_limit"] = total_limit

        raw = io.BytesIO(gaf_text.encode("utf-8"))
        mock_resp = MagicMock()
        mock_resp.raw = raw
        mock_resp.raise_for_status = MagicMock()

        # _store_buffer does a lazy import of pg_insert which needs a real
        # SQLAlchemy Table object. We mock the whole method and count
        # inserted/skipped via the records passed to it, using the real
        # filtering logic from the valid_accessions and go_terms sets.
        real_valid = set(accessions)
        real_go = dict(go_terms)

        def fake_store_buffer(_session, records, _ann_set_id, _valid, _go_map):
            # Mirrors the real method's THREE rejection buckets, not a single
            # count: a double that collapsed them would let the production code
            # stop distinguishing them without any test noticing.
            inserted = 0
            rejected = _Rejections()
            seen = set()
            for rec in records:
                acc = rec.accession.strip()
                if not acc or acc not in real_valid:
                    rejected.not_in_universe += 1
                    continue
                go_id = rec.go_id.strip()
                go_term_id = real_go.get(go_id)
                if go_term_id is None:
                    rejected.go_term_unknown += 1
                    rejected.lost_go_ids[go_id] += 1
                    continue
                ev = rec.evidence_code
                key = (_ann_set_id, acc, go_term_id, ev)
                if key in seen:
                    rejected.duplicate_in_batch += 1
                    continue
                seen.add(key)
                inserted += 1
            return inserted, rejected

        if store_buffer_side_effect is not None:
            fake_store_buffer = store_buffer_side_effect

        with (
            patch(
                "protea_sources.goa.requests.get",
                return_value=mock_resp,
            ),
            patch(
                "protea.core.operations.load_goa_annotations.AnnotationSet",
                return_value=ann_set_mock,
            ),
            # These tests exercise the CREATE path, so they assume no earlier
            # attempt left a set behind. That assumption was implicit while the
            # load always created one; since it now reuses, it has to be said.
            # Stubbing the lookup also keeps `select(AnnotationSet)` away from
            # the MagicMock the line above puts in its place.
            patch(
                "protea.core.operations.load_goa_annotations._existing_annotation_set",
                return_value=None,
            ),
            patch.object(
                self.op,
                "_store_buffer",
                side_effect=fake_store_buffer,
            ),
            # The auto-eval enqueue path has dedicated coverage in
            # ``TestMaybeEnqueueAtomicEval`` below; stubbing it here keeps
            # these GAF-ingest tests independent of the session.query
            # mock state used by ``_load_go_term_map``.
            patch.object(
                self.op,
                "_maybe_enqueue_atomic_eval",
                return_value=None,
            ),
        ):
            result = self.op.execute(session, payload, emit=emit)

        return result, events, session

    def test_basic_execution(self):
        gaf = _gaf_line(accession="P12345", go_id="GO:0003674") + "\n"
        result, events, _ = self._run(
            gaf,
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
        )
        assert isinstance(result, OperationResult)
        assert result.result["annotations_inserted"] == 1
        assert result.result["annotations_skipped"] == 0
        event_names = [e["event"] for e in events]
        assert "load_goa_annotations.start" in event_names
        assert "load_goa_annotations.done" in event_names

    def test_snapshot_not_found_raises(self):
        session = MagicMock()
        session.get.return_value = None
        emit, _ = _make_emit()

        payload = {
            "ontology_snapshot_id": str(self.snapshot_id),
            "gaf_url": "https://example.com/goa.gaf",
            "source_version": "v1",
        }
        with pytest.raises(ValueError, match="not found"):
            self.op.execute(session, payload, emit=emit)

    def test_no_proteins_returns_zero(self):
        gaf = _gaf_line() + "\n"
        result, events, _ = self._run(
            gaf,
            accessions=[],
            go_terms={"GO:0003674": 1},
        )
        assert result.result == {"annotations_inserted": 0}
        event_names = [e["event"] for e in events]
        assert "load_goa_annotations.no_proteins" in event_names

    def test_skips_unmatched_accessions(self):
        gaf = _gaf_line(accession="UNKNOWN") + "\n"
        result, _, _ = self._run(
            gaf,
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
        )
        assert result.result["annotations_inserted"] == 0
        assert result.result["annotations_skipped"] == 1

    def test_skips_unmatched_go_ids(self):
        gaf = _gaf_line(accession="P12345", go_id="GO:UNKNOWN") + "\n"
        result, _, _ = self._run(
            gaf,
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
        )
        assert result.result["annotations_inserted"] == 0
        assert result.result["annotations_skipped"] == 1

    def test_pagination_emits_page_done(self):
        lines = [
            _gaf_line(accession="P12345", go_id="GO:0003674", evidence=f"E{i}") for i in range(5)
        ]
        gaf = "\n".join(lines) + "\n"
        result, events, _ = self._run(
            gaf,
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
            page_size=2,
        )
        page_events = [e for e in events if e["event"] == "load_goa_annotations.page_done"]
        # 5 records, page_size=2 -> 2 full pages emitted (remainder flushed separately)
        assert len(page_events) == 2
        assert result.result["annotations_inserted"] == 5
        assert result.result["pages"] == 3

    def test_commit_every_page(self):
        lines = [
            _gaf_line(accession="P12345", go_id="GO:0003674", evidence=f"E{i}") for i in range(4)
        ]
        gaf = "\n".join(lines) + "\n"
        _, _, session = self._run(
            gaf,
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
            page_size=2,
            commit_every_page=True,
        )
        # 4 records, page_size=2 -> 2 full pages -> 2 commits
        assert session.commit.call_count == 2

    def test_no_commit_when_disabled(self):
        lines = [
            _gaf_line(accession="P12345", go_id="GO:0003674", evidence=f"E{i}") for i in range(4)
        ]
        gaf = "\n".join(lines) + "\n"
        _, _, session = self._run(
            gaf,
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
            page_size=2,
            commit_every_page=False,
        )
        session.commit.assert_not_called()

    def test_total_limit_stops_early(self):
        lines = [
            _gaf_line(accession="P12345", go_id="GO:0003674", evidence=f"E{i}") for i in range(10)
        ]
        gaf = "\n".join(lines) + "\n"
        result, events, _ = self._run(
            gaf,
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
            page_size=3,
            total_limit=3,
        )
        assert result.result["annotations_inserted"] == 3
        event_names = [e["event"] for e in events]
        assert "load_goa_annotations.limit_reached" in event_names

    def test_empty_file(self):
        result, _, _ = self._run(
            "",
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
        )
        assert result.result["annotations_inserted"] == 0
        assert result.result["total_lines_read"] == 0
        assert result.result["pages"] == 0

    def test_result_contains_elapsed_seconds(self):
        gaf = _gaf_line() + "\n"
        result, _, _ = self._run(
            gaf,
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
        )
        assert "elapsed_seconds" in result.result
        assert result.result["elapsed_seconds"] >= 0

    def test_result_contains_annotation_set_id(self):
        gaf = _gaf_line() + "\n"
        result, _, _ = self._run(
            gaf,
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
        )
        assert result.result["annotation_set_id"] == str(_ANNOTATION_SET_ID)

    def test_duplicate_annotations_in_file(self):
        line = _gaf_line(accession="P12345", go_id="GO:0003674", evidence="IDA")
        gaf = (line + "\n") * 5
        result, _, _ = self._run(
            gaf,
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
        )
        assert result.result["annotations_inserted"] == 1
        assert result.result["annotations_skipped"] == 4

    def test_comments_and_short_lines_not_counted(self):
        text = (
            "!GAF header comment\n"
            "!another comment\n"
            "short\tline\n" + _gaf_line(accession="P12345", go_id="GO:0003674") + "\n"
        )
        result, _, _ = self._run(
            text,
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
        )
        # Only valid GAF lines are counted as total_lines_read
        assert result.result["total_lines_read"] == 1
        assert result.result["annotations_inserted"] == 1

    def test_annotation_set_created_event(self):
        gaf = _gaf_line() + "\n"
        _, events, _ = self._run(
            gaf,
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
        )
        event_names = [e["event"] for e in events]
        assert "load_goa_annotations.annotation_set_created" in event_names
        created = [e for e in events if e["event"] == "load_goa_annotations.annotation_set_created"]
        assert created[0]["fields"]["annotation_set_id"] == str(_ANNOTATION_SET_ID)

    def test_page_done_event_fields(self):
        lines = [
            _gaf_line(accession="P12345", go_id="GO:0003674", evidence=f"E{i}") for i in range(3)
        ]
        gaf = "\n".join(lines) + "\n"
        _, events, _ = self._run(
            gaf,
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
            page_size=2,
        )
        page_events = [e for e in events if e["event"] == "load_goa_annotations.page_done"]
        assert len(page_events) == 1
        fields = page_events[0]["fields"]
        assert fields["page"] == 1
        assert fields["total_lines"] == 2
        assert fields["total_inserted"] == 2

    def test_session_flush_called_after_annotation_set_add(self):
        gaf = _gaf_line() + "\n"
        _, _, session = self._run(
            gaf,
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
        )
        session.flush.assert_called()

    def test_multiple_pages_with_remainder(self):
        """7 records with page_size=3 -> 2 full pages + 1 remainder = 3 pages total."""
        lines = [
            _gaf_line(accession="P12345", go_id="GO:0003674", evidence=f"E{i}") for i in range(7)
        ]
        gaf = "\n".join(lines) + "\n"
        result, events, session = self._run(
            gaf,
            accessions=["P12345"],
            go_terms={"GO:0003674": 1},
            page_size=3,
        )
        assert result.result["pages"] == 3
        assert result.result["annotations_inserted"] == 7
        page_events = [e for e in events if e["event"] == "load_goa_annotations.page_done"]
        assert len(page_events) == 2  # only full pages emit page_done


# ---------------------------------------------------------------------------
# _maybe_enqueue_atomic_eval
# ---------------------------------------------------------------------------


class TestExecuteRefusesAMismatchedOntology:
    """The guard must fire before any row is read, written, or downloaded.

    GOA 220 was loaded against an ontology eleven months after the build its
    own header declares. Nothing rejected it, and the mislabel only surfaced
    months later when prediction refused to run.
    """

    def _session(self, obo_version):
        session = MagicMock()
        session.get.return_value = MagicMock(obo_version=obo_version)
        return session

    def _payload(self, **extra):
        return {
            "ontology_snapshot_id": str(uuid.uuid4()),
            "gaf_url": "https://example.invalid/goa_uniprot_all.gaf.220.gz",
            "source_version": "220",
            **extra,
        }

    _HEADER_220 = (
        "!gaf-version: 2.2\n"
        "!go-version: http://purl.obolibrary.org/obo/go/releases/2024-04-13/"
        "extensions/go-plus.owl\n"
    )

    def test_refuses_a_snapshot_later_than_the_declared_build(self):
        session = self._session("releases/2025-03-16")
        with patch(
            "protea.core.operations.load_goa_annotations.fetch_header",
            return_value=self._HEADER_220,
        ):
            with pytest.raises(ValueError, match="which is later"):
                LoadGOAAnnotationsOperation().execute(session, self._payload(), emit=_noop_emit)

    def test_nothing_is_created_when_it_refuses(self):
        """No AnnotationSet, no accession scan, no stream: it fails first."""
        session = self._session("releases/2025-03-16")
        op = LoadGOAAnnotationsOperation()
        with (
            patch(
                "protea.core.operations.load_goa_annotations.fetch_header",
                return_value=self._HEADER_220,
            ),
            patch.object(op, "_stream_gaf") as stream,
        ):
            with pytest.raises(ValueError):
                op.execute(session, self._payload(), emit=_noop_emit)
        session.add.assert_not_called()
        session.scalars.assert_not_called()
        stream.assert_not_called()

    def test_accepts_the_era_correct_snapshot(self):
        """``releases/2024-03-28`` is what GAF 220 should have been bound to."""
        session = self._session("releases/2024-03-28")
        op = LoadGOAAnnotationsOperation()
        with patch(
            "protea.core.operations.load_goa_annotations.fetch_header",
            return_value=self._HEADER_220,
        ):
            checked = op._check_declared_ontology(
                LoadGOAAnnotationsPayload.model_validate(self._payload()),
                session.get.return_value,
                _noop_emit,
            )
        assert checked == {
            "declared": "releases/2024-04-13",
            "bound": "releases/2024-03-28",
        }

    def test_an_unreadable_header_refuses_unless_the_skip_is_declared(self):
        session = self._session("releases/2024-03-28")
        op = LoadGOAAnnotationsOperation()
        with patch(
            "protea.core.operations.load_goa_annotations.fetch_header",
            return_value="",
        ):
            with pytest.raises(ValueError, match="allow_unverified_ontology"):
                op.execute(session, self._payload(), emit=_noop_emit)

            payload = LoadGOAAnnotationsPayload.model_validate(
                self._payload(allow_unverified_ontology=True)
            )
            checked = op._check_declared_ontology(payload, session.get.return_value, _noop_emit)
        assert checked["declared"] is None

    def test_the_check_is_recorded_in_the_emitted_event(self):
        session = self._session("releases/2025-03-16")
        emit, events = _make_emit()
        with patch(
            "protea.core.operations.load_goa_annotations.fetch_header",
            return_value=self._HEADER_220,
        ):
            with pytest.raises(ValueError):
                LoadGOAAnnotationsOperation().execute(session, self._payload(), emit=emit)
        started = [e for e in events if e["event"] == "load_goa_annotations.start"]
        assert len(started) == 1, "the refusal happens after start, before work"


class TestMaybeEnqueueAtomicEval:
    """Covers the automatic generate_evaluation_set enqueue triggered by a
    successful load_goa_annotations run.

    Three scenarios:
      1. No prior GOA AnnotationSet  → skipped, returns None.
      2. Prior version exists, no EvaluationSet yet  → enqueues a child job.
      3. Prior version exists AND the EvaluationSet already exists  → skipped.
    """

    def setup_method(self):
        self.op = LoadGOAAnnotationsOperation()

    def _make_ann_set(self, version: str):
        """Build a MagicMock standing in for an AnnotationSet ORM row."""
        ann = MagicMock()
        ann.id = uuid.uuid4()
        ann.source_version = version
        ann.source = "goa"
        return ann

    def _wire_session(
        self,
        *,
        candidates: list,
        existing_eval_id: uuid.UUID | None,
    ):
        """Return a session mock whose query().filter().all() returns
        ``candidates`` and whose query(EvaluationSet.id).filter(...).first()
        returns ``(existing_eval_id,)`` or ``None``.

        ``session.query`` is side-effected so AnnotationSet and EvaluationSet
        queries route to different mock chains.
        """
        from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
        from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet

        ann_query = MagicMock()
        ann_query.filter.return_value = ann_query
        ann_query.all.return_value = candidates

        eval_query = MagicMock()
        eval_query.filter.return_value = eval_query
        eval_query.first.return_value = (existing_eval_id,) if existing_eval_id else None

        session = MagicMock()

        def _route_query(target):
            if target is AnnotationSet:
                return ann_query
            # Matches both EvaluationSet and EvaluationSet.id — exists check
            # in the operation passes the column.
            if target is EvaluationSet or getattr(target, "class_", None) is EvaluationSet:
                return eval_query
            return eval_query

        session.query.side_effect = _route_query
        return session

    def test_no_prior_goa_version_skipped(self):
        new_set = self._make_ann_set(version="220")
        session = self._wire_session(candidates=[], existing_eval_id=None)
        emit, events = _make_emit()

        result = self.op._maybe_enqueue_atomic_eval(session, new_set, emit)

        assert result is None
        session.add.assert_not_called()
        assert any(
            e["event"] == "load_goa_annotations.auto_eval_skipped"
            and e["fields"].get("reason") == "no_prior_goa_annotation_set"
            for e in events
        )

    def test_prior_version_enqueues_child_job(self):
        prior = self._make_ann_set(version="215")
        new_set = self._make_ann_set(version="220")
        session = self._wire_session(candidates=[prior], existing_eval_id=None)

        child_id = uuid.uuid4()

        def _flush_side_effect():
            # Simulate SQLAlchemy populating Job.id on flush() after add()
            for call in session.add.call_args_list:
                obj = call.args[0]
                # Only set an id on Job rows (Job has queue_name, JobEvent doesn't)
                if hasattr(obj, "queue_name") and getattr(obj, "id", None) is None:
                    obj.id = child_id

        session.flush.side_effect = _flush_side_effect
        emit, events = _make_emit()

        result = self.op._maybe_enqueue_atomic_eval(session, new_set, emit)

        assert result == child_id
        # Two add() calls: the Job and its job.created JobEvent.
        assert session.add.call_count == 2
        enqueued = [e for e in events if e["event"] == "load_goa_annotations.auto_eval_enqueued"]
        assert len(enqueued) == 1
        assert enqueued[0]["fields"]["child_job_id"] == str(child_id)
        assert enqueued[0]["fields"]["old_source_version"] == "215"
        assert enqueued[0]["fields"]["new_source_version"] == "220"

    def test_existing_evaluation_set_skips_enqueue(self):
        prior = self._make_ann_set(version="215")
        new_set = self._make_ann_set(version="220")
        existing_id = uuid.uuid4()
        session = self._wire_session(
            candidates=[prior],
            existing_eval_id=existing_id,
        )
        emit, events = _make_emit()

        result = self.op._maybe_enqueue_atomic_eval(session, new_set, emit)

        assert result is None
        session.add.assert_not_called()
        skipped = [
            e
            for e in events
            if e["event"] == "load_goa_annotations.auto_eval_skipped"
            and e["fields"].get("reason") == "evaluation_set_exists"
        ]
        assert len(skipped) == 1
        assert skipped[0]["fields"]["existing_evaluation_set_id"] == str(existing_id)


class TestTheFrameAgainstThePriorReleaseIsOptIn:
    """A load opens no frame unless its payload asks for one (ADR-D60).

    Every load used to enqueue a ``generate_evaluation_set`` between its release
    and the latest prior one. The universe declares its frames, so the flag
    defaults to off. On, the load does exactly what every load did before: the
    same child job, the same audit row, the same result key and the same
    publication after commit.
    """

    def _session(self, prior):
        """Answer the prior-set lookup with ``prior`` (none when ``None``) and the
        existing-frame lookup with none, and give the child job an id on flush."""
        from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet

        sets = MagicMock()
        sets.filter.return_value = sets
        sets.all.return_value = [] if prior is None else [prior]
        frames = MagicMock()
        frames.filter.return_value = frames
        frames.first.return_value = None
        session = MagicMock()
        session.query.side_effect = lambda target: sets if target is AnnotationSet else frames
        child_id = uuid.uuid4()

        def _flush():
            for call in session.add.call_args_list:
                row = call.args[0]
                if hasattr(row, "queue_name") and getattr(row, "id", None) is None:
                    row.id = child_id

        session.flush.side_effect = _flush
        return session, child_id

    def _execute(self, session, **flag):
        from protea.core.operations._goa_load_report import _GoaPageTotals

        op = LoadGOAAnnotationsOperation()
        new_set = MagicMock(id=uuid.uuid4(), source="goa", source_version="220")
        emit, events = _make_emit()
        payload = {
            "ontology_snapshot_id": _SNAPSHOT_ID,
            "gaf_url": "https://example.invalid/goa_uniprot_all.gaf.220.gz",
            "source_version": "220",
            **flag,
        }
        with (
            patch.object(op, "_check_declared_ontology", return_value={}),
            patch.object(op, "_load_accessions", return_value={"P12345"}),
            patch.object(op, "_load_go_term_map", return_value={"GO:0003674": 1}),
            patch.object(op, "_create_annotation_set", return_value=new_set),
            patch.object(op, "_stream_and_store", return_value=_GoaPageTotals()),
        ):
            result = op.execute(session, payload, emit=emit)
        return result, events, new_set

    def test_the_flag_defaults_to_off(self):
        payload = LoadGOAAnnotationsPayload.model_validate(
            {"ontology_snapshot_id": _SNAPSHOT_ID, "gaf_url": "u", "source_version": "220"}
        )
        assert payload.enqueue_evaluation_set_against_prior is False

    def test_off_opens_no_frame_and_says_so(self):
        prior = MagicMock(id=uuid.uuid4(), source="goa", source_version="215")
        session, _ = self._session(prior)
        result, events, _ = self._execute(session)
        session.add.assert_not_called()
        session.query.assert_not_called()
        assert result.publish_after_commit == []
        assert "auto_eval_job_id" not in result.result
        skipped = [e for e in events if e["event"] == "load_goa_annotations.auto_eval_skipped"]
        assert [e["fields"] for e in skipped] == [{"reason": "not_requested"}]

    def test_on_does_what_every_load_did_before(self):
        prior = MagicMock(id=uuid.uuid4(), source="goa", source_version="215")
        session, child_id = self._session(prior)
        result, events, new_set = self._execute(session, enqueue_evaluation_set_against_prior=True)
        job, audit = (call.args[0] for call in session.add.call_args_list)
        assert job.operation == "generate_evaluation_set"
        assert job.queue_name == "protea.jobs"
        assert job.payload == {
            "old_annotation_set_id": str(prior.id),
            "new_annotation_set_id": str(new_set.id),
        }
        assert audit.event == "job.created"
        assert audit.fields["trigger"] == "load_goa_annotations.auto"
        assert result.result["auto_eval_job_id"] == str(child_id)
        assert result.publish_after_commit == [("protea.jobs", child_id)]
        enqueued = [e for e in events if e["event"] == "load_goa_annotations.auto_eval_enqueued"]
        assert len(enqueued) == 1

    def test_on_still_skips_when_there_is_no_prior_release(self):
        session, _ = self._session(prior=None)
        result, events, _ = self._execute(session, enqueue_evaluation_set_against_prior=True)
        assert result.publish_after_commit == []
        reasons = [
            e["fields"]["reason"]
            for e in events
            if e["event"] == "load_goa_annotations.auto_eval_skipped"
        ]
        assert reasons == ["no_prior_goa_annotation_set"]


class TestALoadIntoAPhotosSetGivesItsRowsTheirChannel:
    """A photo's rows carry their evidence channel, and so do the rows a load adds to its set.

    A GOA load of a cut's release on the photo's graph writes into the set the photo
    loaded (``_existing_annotation_set``); its rows take their channel in the same
    transaction, or a donor policy's channels would never admit them.
    """

    def _execute(self, photo):
        from protea.core.operations import load_goa_annotations as module
        from protea.core.operations._goa_load_report import _GoaPageTotals

        op = LoadGOAAnnotationsOperation()
        new_set = MagicMock(id=uuid.uuid4(), source="goa", source_version="211")
        emit, _events = _make_emit()
        payload = {
            "ontology_snapshot_id": _SNAPSHOT_ID,
            "gaf_url": "https://example.invalid/goa_uniprot_all.gaf.211.gz",
            "source_version": "211",
        }
        stored = MagicMock(return_value=3)
        with (
            patch.object(op, "_check_declared_ontology", return_value={}),
            patch.object(op, "_load_accessions", return_value={"P12345"}),
            patch.object(op, "_load_go_term_map", return_value={"GO:0003674": 1}),
            patch.object(op, "_create_annotation_set", return_value=new_set),
            patch.object(op, "_stream_and_store", return_value=_GoaPageTotals()),
            patch.object(module, "channel_source", return_value=photo) as asked,
            patch.object(module, "store_channels", stored),
        ):
            session = MagicMock()
            result = op.execute(session, payload, emit=emit)
        asked.assert_called_once_with(session, new_set.id)
        return result, stored, session

    def test_the_rows_of_a_photos_set_take_their_channel(self):
        from protea.core.operations._donor_admission import ChannelSource

        photo = ChannelSource(uuid.uuid4(), "c" * 64)
        result, stored, session = self._execute(photo)
        stored.assert_called_once_with(session, photo.photo_id)
        assert result.result["rows_given_a_channel"] == 3

    def test_a_set_no_photo_loaded_has_no_channel_to_give(self):
        result, stored, _session = self._execute(None)
        stored.assert_not_called()
        assert "rows_given_a_channel" not in result.result


# ---------------------------------------------------------------------------
# Operation name
# ---------------------------------------------------------------------------


class TestOperationName:
    def test_name(self):
        assert LoadGOAAnnotationsOperation.name == "load_goa_annotations"


class TestARetryDoesNotForkTheCorpus:
    """A second attempt at the same load writes into the set the first opened.

    WHY THIS TEST EXISTS. The load always inserted a new AnnotationSet, so
    every re-attempt of a partial load created another one for the same
    release. GOA 184 ended with FOUR, holding 36,076 annotations between them
    and none of them complete. The retries were correct -- the stale-job reaper
    re-enqueued a job whose lease had expired, which is what it is for -- and
    the operation turned each correct retry into another fork of the corpus.

    It is not only waste. ``_select_prior_annotation_set`` picks the previous
    corpus by source_version, so with four candidates for one release the
    choice stops being defined, and an ambiguous ``.one_or_none()`` on exactly
    this shape is how the LB.1 incident of 2026-05-12 read from outside.

    Reuse is also what makes the load resumable rather than merely restartable:
    ``uq_pga_set_protein_term_evidence`` includes annotation_set_id, so the same
    set lets ``on_conflict_do_nothing`` skip what the first attempt wrote.
    """

    def test_an_existing_set_for_the_same_release_and_snapshot_is_reused(self):
        from protea.core.operations.load_goa_annotations import LoadGOAAnnotationsOperation

        existing = MagicMock(id=uuid.uuid4(), job_id=uuid.uuid4(), meta={})
        snapshot_id = uuid.uuid4()
        payload = MagicMock(source_version="184", gaf_url="https://example.test/gaf.gz")
        session, emitted = MagicMock(), []

        with patch(
            "protea.core.operations.load_goa_annotations._existing_annotation_set",
            return_value=existing,
        ):
            got = LoadGOAAnnotationsOperation()._create_annotation_set(
                session, payload, snapshot_id, {}, lambda *a, **k: emitted.append(a[0])
            )

        assert got is existing, "a retry forked the corpus instead of resuming it"
        session.add.assert_not_called()
        assert "load_goa_annotations.annotation_set_reused" in emitted

    def test_the_snapshot_is_part_of_the_identity(self):
        """Same release against a DIFFERENT ontology is a different corpus.

        Reuse keyed on source_version alone would silently merge two corpora
        that were resolved under different graphs, which is the defect this
        project already paid for once with GOA 220.
        """
        from protea.core.operations import load_goa_annotations as mod

        session = MagicMock()
        mod._existing_annotation_set(session, "184", uuid.uuid4())
        where = session.scalars.call_args[0][0].whereclause
        rendered = str(where.compile(compile_kwargs={"literal_binds": True}))
        assert "ontology_snapshot_id" in rendered, (
            "the lookup ignores the snapshot, so one release loaded against two "
            "ontologies would collapse into a single set"
        )


class TestAnAnnotationSetThatNamesNoJobIsUnattributable:
    """Every GOA corpus in the database should say which job wrote it.

    WHY THIS TEST EXISTS. On 2026-09-23 all 54 goa annotation sets held
    ``job_id = NULL`` while all 45 evaluation sets held one, because
    ``generate_evaluation_set`` stamps the column and this load never did. A
    set with no job names no worker, no revision and -- since PROTEA#963 --
    no library versions either, so nothing it contains can be attributed.

    WHY A COLUMN IS NOT ENOUGH HERE. Since PROTEA#966 the load resumes into
    the set an earlier attempt opened, and ``on_conflict_do_nothing`` means
    the rows under one id can have been written across several jobs. So
    ``job_id`` names the OPENER and nothing more, and the full chain lives in
    ``meta["job_ids"]``. The distinction is the point: the opener is routinely
    the attempt that failed, and reading its status as the set's status would
    be a new way to be wrong about which release is complete.
    """

    @staticmethod
    def _create(raw_payload, existing=None):
        from protea.core.operations.load_goa_annotations import LoadGOAAnnotationsOperation

        parsed = MagicMock(source_version="184", gaf_url="https://example.test/gaf.gz")
        session, emitted = MagicMock(), []
        with patch(
            "protea.core.operations.load_goa_annotations._existing_annotation_set",
            return_value=existing,
        ):
            got = LoadGOAAnnotationsOperation()._create_annotation_set(
                session,
                parsed,
                uuid.uuid4(),
                raw_payload,
                lambda *a, **k: emitted.append((a[0], a[2])),
            )
        return got, session, emitted

    def test_a_new_set_carries_the_job_that_opened_it(self):
        job_id = uuid.uuid4()

        got, session, emitted = self._create({"_job_id": str(job_id)})

        assert got.job_id == job_id, "the set does not name the job that created it"
        assert got.meta["job_ids"] == [str(job_id)], "the opener did not open the chain"
        created = dict(emitted)["load_goa_annotations.annotation_set_created"]
        assert created["job_id"] == str(job_id)

    def test_a_retry_is_appended_to_the_chain_and_does_not_reassign_the_column(self):
        """The second attempt is recorded without rewriting who opened the set."""
        opener, retry = uuid.uuid4(), uuid.uuid4()
        existing = MagicMock(id=uuid.uuid4(), job_id=opener, meta={"job_ids": [str(opener)]})

        got, _, emitted = self._create({"_job_id": str(retry)}, existing=existing)

        assert got is existing
        assert got.job_id == opener, "the retry overwrote the opener on the column"
        assert got.meta["job_ids"] == [str(opener), str(retry)], (
            "the retrying job is not recoverable from the set it wrote into"
        )
        assert dict(emitted)["load_goa_annotations.annotation_set_reused"]["attempts"] == 2

    def test_the_same_job_retrying_itself_is_not_a_second_attempt(self):
        """A RetryLaterError re-runs the SAME job, so its id is already last.

        Appending it again would report attempts the load never made, which is
        the kind of inflated count that later gets read as evidence of trouble.
        """
        job_id = uuid.uuid4()
        existing = MagicMock(id=uuid.uuid4(), job_id=job_id, meta={"job_ids": [str(job_id)]})

        got, _, _ = self._create({"_job_id": str(job_id)}, existing=existing)

        assert got.meta["job_ids"] == [str(job_id)]

    def test_a_dispatch_with_no_job_still_loads(self):
        """A direct ``op.execute`` in a test carries no ``_job_id``.

        It must leave the column NULL rather than refuse: the operation is
        callable outside a job, and that path is how most of this file runs.
        """
        got, _, _ = self._create({})

        assert got.job_id is None
        assert got.meta["job_ids"] == []


class TestTheThreeRejectionsAreCountedApart:
    """``skipped`` conflated one expected rejection with two that are loss.

    Of GOA 156's 280.9M rows some 270M belong to proteins outside this corpus, so
    a loss of 50,000 of OUR rows inside that number is invisible. This is the same
    defect ``malformed_skipped`` had on the extraction side (ADR-D49), on the other
    end of the pipeline.
    """

    def test_the_sum_still_equals_the_old_single_number(self):
        """``annotations_skipped`` stays as the total, so nothing that already
        reads it breaks."""
        r = _Rejections(not_in_universe=7, go_term_unknown=2, duplicate_in_batch=1)
        assert r.total == 10

    def test_the_lost_go_ids_are_named_not_only_counted(self):
        """A number cannot be audited, a list can: the same argument as
        ``sin_resolver.txt``. Which GO ids were dropped is what says whether the
        ontology pairing is wrong or GOA simply moved a term."""
        r = _Rejections()
        r.go_term_unknown += 1
        r.lost_go_ids["GO:0000040"] += 1
        assert dict(r.lost_go_ids) == {"GO:0000040": 1}

    def test_the_sample_of_names_is_capped_but_the_count_is_not(self):
        """A release paired with the wrong OBO would otherwise put tens of
        thousands of ids into one job event."""
        from protea.core.operations._goa_load_report import (
            _MAX_LOST_GO_IDS,
            _GoaPageTotals,
        )

        totals = _GoaPageTotals()
        for i in range(_MAX_LOST_GO_IDS * 3):
            r = _Rejections()
            r.go_term_unknown += 1
            r.lost_go_ids[f"GO:{i:07d}"] += 1
            totals.absorb(r)
        assert totals.go_term_unknown == _MAX_LOST_GO_IDS * 3, "el recuento NO se acota"
        assert len(totals.lost_go_ids) == _MAX_LOST_GO_IDS, "la muestra de nombres si"

    def test_a_repeated_lost_id_keeps_accumulating_past_the_cap(self):
        """Once an id is in the sample it keeps counting, so the most frequent
        offender does not get frozen at one."""
        from protea.core.operations._goa_load_report import _GoaPageTotals

        totals = _GoaPageTotals()
        for _ in range(5):
            r = _Rejections()
            r.go_term_unknown += 1
            r.lost_go_ids["GO:0000040"] += 1
            totals.absorb(r)
        assert totals.lost_go_ids["GO:0000040"] == 5
