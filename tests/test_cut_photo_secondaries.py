"""The secondary-accession pass (knowledge-state data model, decision 5).

A fixture flat file in an archive shaped as UniProt's ``uniprot_sprot-only``: the pass
writes the (secondary, primary) pairs, each entry's protein existence level and its protein
facts, and the photo's manifest carries the three tables' sha256. An archive without the flat file declares the
fallback, accession chains only, instead of refusing the photo.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import tarfile
from datetime import date
from pathlib import Path

import pytest

from protea.core.cut_photo.build import main, manifest_pass, members_pass, rows_pass
from protea.core.cut_photo.build import sequences_pass as fasta_pass
from protea.core.cut_photo.measure import PassSource, PhotoGuardError
from protea.core.cut_photo.secondaries import (
    FALLBACK,
    FROM_FLAT_FILE,
    PROTEIN_EXISTENCE,
    PROTEIN_FACTS,
    SECONDARIES,
    iter_flat_file_accessions,
    secondaries_pass,
)
from protea.core.swissprot_table import canonical_table

CUT = 211
CUT_DATE = date(2022, 9, 16)
RELEASE = "2022_03"
PUBLISHED = date(2022, 8, 3)
SPROT_URL = (
    "https://ftp.uniprot.org/pub/databases/uniprot/previous_releases/release-2022_03/"
    "knowledgebase/uniprot_sprot-only2022_03.tar.gz"
)
GOA_FILE = {
    "url": "https://ftp.ebi.ac.uk/pub/databases/GO/goa/old/UNIPROT/goa_uniprot_all.gaf.211.gz",
    "sha256": "b" * 64,
}

#: Three entries as a Swiss-Prot flat file writes them: P1 lists two secondaries over two AC
#: lines, P2 lists one, and Q5 (split out of an entry that P2 also came from) lists P2's
#: secondary too; P2 has no PE line.
FLAT_FILE = b"""ID   ONE_HUMAN               Reviewed;         3 AA.
AC   P1; A0B1C2;
AC   D3E4F5;
DT   01-JAN-2000, integrated into UniProtKB/Swiss-Prot.
PE   1: Evidence at protein level;
SQ   SEQUENCE   3 AA;  1 MW;  0 CRC64;
     MKV
//
ID   TWO_HUMAN               Reviewed;         5 AA.
AC   P2; G6H7I8;
SQ   SEQUENCE   5 AA;  1 MW;  0 CRC64;
     MAAGG
//
ID   FIVE_HUMAN              Reviewed;         2 AA.
AC   Q5; G6H7I8;
PE   4: Predicted;
SQ   SEQUENCE   2 AA;  1 MW;  0 CRC64;
     MQ
//
"""
FASTA = b">sp|P1|ONE_HUMAN\nMKV\n>sp|P2|TWO_HUMAN\nMAAGG\n>sp|Q5|FIVE_HUMAN\nMQ\n"


def _archive(tmp_path: Path, members: dict[str, bytes], name: str = "sprot.tar.gz") -> Path:
    """An archive holding each member gzipped, in the order given (the flat file first)."""
    archive = tmp_path / name
    with tarfile.open(archive, "w:gz") as tar:
        for member, content in members.items():
            data = gzip.compress(content)
            info = tarfile.TarInfo(member)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return archive


def _full_archive(tmp_path: Path) -> Path:
    return _archive(tmp_path, {"uniprot_sprot.dat.gz": FLAT_FILE, "uniprot_sprot.fasta.gz": FASTA})


def _source(out: Path) -> PassSource:
    return PassSource(
        release=RELEASE, published=PUBLISHED, cut_release=CUT, cut_date=CUT_DATE, out=out
    )


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class TestTheFlatFile:
    def test_each_entry_gives_its_accessions_primary_first_and_its_level(self) -> None:
        entries = list(iter_flat_file_accessions(io.BytesIO(FLAT_FILE)))
        assert entries == [
            (["P1", "A0B1C2", "D3E4F5"], "1"),
            (["P2", "G6H7I8"], ""),
            (["Q5", "G6H7I8"], "4"),
        ]

    @pytest.mark.parametrize(
        ("text", "said"),
        [
            (b"ID   X\nPE   1: Evidence;\n//\n", "no AC line"),
            (b"ID   X\nAC   P1;\nPE   9: Odd;\n//\n", "a PE line reads"),
            (b"ID   X\nAC   P-1;\n//\n", "is not an accession"),
            (b"ID   X\nAC   P1;\n", "ends inside an entry"),
            # The next entry's accessions would become this one's secondaries.
            (b"ID   X\nAC   P1;\nID   Y\nAC   P2;\n//\n", "an ID line inside an entry"),
        ],
    )
    def test_an_entry_that_does_not_read_is_refused(self, text: bytes, said: str) -> None:
        with pytest.raises(ValueError, match=said):
            list(iter_flat_file_accessions(io.BytesIO(text)))


class TestThePass:
    def test_it_writes_the_pairs_and_the_levels_sorted_with_their_digests(
        self, tmp_path: Path
    ) -> None:
        out = tmp_path / "photo"
        archive = _full_archive(tmp_path)
        record = secondaries_pass(archive, _source(out), source_url=SPROT_URL)
        assert (out / SECONDARIES).read_text().splitlines() == [
            "secondary\tprimary",
            "A0B1C2\tP1",
            "D3E4F5\tP1",
            "G6H7I8\tP2",
            "G6H7I8\tQ5",
        ]
        assert (out / PROTEIN_EXISTENCE).read_text().splitlines() == [
            "accession\texistence",
            "P1\t1",
            "P2\t",
            "Q5\t4",
        ]
        assert record["merge_identity"] == FROM_FLAT_FILE
        assert (record["entries"], record["pairs"], record["secondaries"]) == (3, 4, 3)
        assert record["secondaries_of_several_primaries"] == 1
        assert record["existence_levels"] == {"1": 1, "4": 1, "none": 1}
        assert record["outputs"] == {
            SECONDARIES: _sha256(out / SECONDARIES),
            PROTEIN_EXISTENCE: _sha256(out / PROTEIN_EXISTENCE),
            PROTEIN_FACTS: _sha256(out / PROTEIN_FACTS),
        }
        # The fixture's facts: two existence levels; the flat file's own sha256 is recorded.
        assert record["protein_facts"] == {
            "entries": 3,
            "facts": 2,
            "by_family": {"protein_existence": 2},
        }
        with tarfile.open(archive) as tar:
            member = tar.extractfile("uniprot_sprot.dat.gz")
            assert member is not None
            assert record["flat_file_sha256"] == hashlib.sha256(member.read()).hexdigest()
        assert json.loads((out / "secondaries.json").read_text()) == record

    def test_an_archive_without_the_flat_file_declares_the_fallback(self, tmp_path: Path) -> None:
        out = tmp_path / "photo"
        archive = _archive(tmp_path, {"uniprot_sprot.fasta.gz": FASTA})
        record = secondaries_pass(archive, _source(out), source_url=SPROT_URL)
        assert (record["merge_identity"], record["flat_file"], record["outputs"]) == (
            FALLBACK,
            None,
            {},
        )
        assert not any((out / name).exists() for name in (SECONDARIES, PROTEIN_EXISTENCE))
        assert not (out / PROTEIN_FACTS).exists()
        assert record["archive_sha256"] == _sha256(archive)

    def test_an_archive_that_is_not_the_declared_one_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(PhotoGuardError, match="hashes to"):
            secondaries_pass(
                _full_archive(tmp_path), _source(tmp_path / "photo"), expected_sha256="0" * 64
            )

    def test_a_release_published_after_the_cut_is_refused(self, tmp_path: Path) -> None:
        late = PassSource(
            release="2022_04",
            published=date(2022, 10, 12),
            cut_release=CUT,
            cut_date=CUT_DATE,
            out=tmp_path / "photo",
        )
        with pytest.raises(PhotoGuardError):
            secondaries_pass(_full_archive(tmp_path), late)

    def test_the_command_line_runs_the_pass(self, tmp_path: Path) -> None:
        out = tmp_path / "photo"
        argv = ["secondaries", "--archive", str(_full_archive(tmp_path)), "--release", RELEASE]
        argv += ["--published", PUBLISHED.isoformat(), "--cut-release", str(CUT)]
        argv += ["--cut-date", CUT_DATE.isoformat(), "--out", str(out), "--source-url", SPROT_URL]
        assert main(argv) == 0
        assert json.loads((out / "secondaries.json").read_text())["entries"] == 3


GAF = [
    "!gaf-version: 2.2\n",
    "!date-generated: 2022-09-16 10:43\n",
    "!go-version: http://purl.obolibrary.org/obo/go/releases/2022-09-12/extensions/go-plus.owl\n",
    "\t".join(
        ["UniProtKB", "P1", "", "enables", "GO:0000001", "PMID:1", "IDA", "", "F"]
        + ["", "", "", "taxon:9606", "20220101", "UniProt", "", ""]
    )
    + "\n",
]


def _truth_only_photo(tmp_path: Path, archive: Path) -> Path:
    """A truth-only photo of the fixture's three Swiss-Prot entries, before its manifest."""
    digests = {
        accession: hashlib.md5(sequence.encode(), usedforsecurity=False).hexdigest()
        for accession, sequence in (("P1", "MKV"), ("P2", "MAAGG"), ("Q5", "MQ"))
    }
    blob = canonical_table(digests)
    superset = tmp_path / "superset.tsv"
    superset.write_bytes(blob)
    head: dict[str, object] = {"pass": "superset", "release": RELEASE}
    head |= {"published": PUBLISHED.isoformat(), "cut_release": CUT}
    head |= {"cut_date": CUT_DATE.isoformat()}
    (tmp_path / "superset.json").write_text(
        json.dumps({**head, "sha256": hashlib.sha256(blob).hexdigest()})
    )
    out = tmp_path / "photo"
    goa = PassSource(release=CUT, published=CUT_DATE, cut_release=CUT, cut_date=CUT_DATE, out=out)
    members_pass(
        GAF, superset_table=superset, neighbours_path=None, source=goa, source_file=GOA_FILE
    )
    rows_pass(GAF, members_path=out / "members.parquet", source=goa, source_file=GOA_FILE)
    fasta_pass(archive, _source(out), source_url=SPROT_URL)
    return out


class TestTheManifest:
    def test_the_photo_manifest_carries_the_tables_and_their_sha256(self, tmp_path: Path) -> None:
        archive = _full_archive(tmp_path)
        out = _truth_only_photo(tmp_path, archive)
        secondaries_pass(archive, _source(out), source_url=SPROT_URL)
        manifest = manifest_pass(out, revision="abc")
        assert manifest["status"] == "complete", manifest["refusals"]
        assert manifest["merge_identity"] == FROM_FLAT_FILE
        assert manifest["outputs"][SECONDARIES] == _sha256(out / SECONDARIES)
        assert manifest["outputs"][PROTEIN_EXISTENCE] == _sha256(out / PROTEIN_EXISTENCE)
        assert manifest["outputs"][PROTEIN_FACTS] == _sha256(out / PROTEIN_FACTS)
        assert manifest["counts"]["secondaries"]["pairs"] == 4

    def test_the_fallback_is_declared_in_the_photo_manifest(self, tmp_path: Path) -> None:
        archive = _archive(tmp_path, {"uniprot_sprot.fasta.gz": FASTA})
        out = _truth_only_photo(tmp_path, archive)
        secondaries_pass(archive, _source(out), source_url=SPROT_URL)
        manifest = manifest_pass(out, revision="abc")
        assert (manifest["status"], manifest["merge_identity"]) == ("complete", FALLBACK)
        assert SECONDARIES not in manifest["outputs"]

    def test_a_photo_without_the_pass_says_its_merges_were_not_read(self, tmp_path: Path) -> None:
        out = _truth_only_photo(tmp_path, _full_archive(tmp_path))
        assert manifest_pass(out, revision="abc")["merge_identity"] == "not_read"

    def test_secondaries_of_another_archive_refuse_the_photo(self, tmp_path: Path) -> None:
        out = _truth_only_photo(tmp_path, _full_archive(tmp_path))
        other = _archive(
            tmp_path,
            {"uniprot_sprot.dat.gz": FLAT_FILE.split(b"//\n")[0] + b"//\n"},
            name="other.tar.gz",
        )
        secondaries_pass(other, _source(out), source_url=SPROT_URL)
        manifest = manifest_pass(out, revision="abc")
        assert manifest["status"] == "refused"
        said = " ".join(manifest["refusals"]["source_disagreements"])
        assert "archive_sha256" in said and "the flat file holds 1 entries, the FASTA 3" in said
