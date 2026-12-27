"""A GO archive folder is a path, not a release name.

The monthly folders of the GO archive are stamped with the first of the month and hold the
release of a few days before: ``2016-11-01`` holds ``releases/2016-10-29``, and 57 of the 79
dated folders of the instance-211 series differ from the file inside them. The platform names
an ontology snapshot by that file's own ``data-version``, so the ontology history store's
pairings are read the same way. The store records both: ``folder`` is where the file came
from, ``go_basic_data_version`` and ``data_version`` are what it calls itself.
"""

from __future__ import annotations

from datetime import date
from typing import Any

import pytest

from protea.core.operations.load_ontology_history import (
    DeclaredStoreRefused,
    refuse_another_ontology,
    release_named_date,
)
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot

#: The real pairing that the folder comparison refused: cut 160 of the instance-211 series.
CUT_160 = {
    "folder": date(2016, 11, 1),
    "data_version": "releases/2016-10-29",
    "go_basic_data_version": "releases/2016-10-29",
    "go_obo_sha256": "4d2d8dd2d5b9bb3a8be4cd9a64fbf0ba3c2a5b9b2cd8fd6a0e8e9f3b1c7a5d20",
    "go_basic_sha256": "1d2761644f7ab1f0ad8a5a0f3f0dbb4e6b9b6b5d2a9f0c7e1d4b8a3c6e5f2a71",
}


def _snapshot(version: str, digest: str = "") -> OntologySnapshot:
    return OntologySnapshot(obo_version=version, obo_sha256=digest)


def _release(**overrides: Any) -> dict[str, Any]:
    row = dict(CUT_160)
    row.update(overrides)
    return row


class TestTheNameTheReleaseGivesItself:
    def test_the_data_version_wins_over_the_folder(self) -> None:
        assert release_named_date(_release()) == "2016-10-29"

    def test_the_go_obo_data_version_is_read_when_there_is_no_go_basic(self) -> None:
        row = _release(go_basic_data_version="", go_basic_sha256="")
        assert release_named_date(row) == "2016-10-29"

    def test_a_release_older_than_the_header_is_named_by_its_folder(self) -> None:
        """Pre-2011 files carry a ``date`` header and no ``data-version``."""
        row = _release(data_version="", go_basic_data_version="", go_basic_sha256="")
        assert release_named_date(row) == "2016-11-01"

    def test_a_folder_given_as_text_is_read_too(self) -> None:
        row = _release(data_version="", go_basic_data_version="", folder="2016-11-01")
        assert release_named_date(row) == "2016-11-01"

    def test_a_folder_that_agrees_with_its_file_reads_the_same_either_way(self) -> None:
        row = _release(
            folder=date(2022, 7, 1),
            data_version="releases/2022-07-01",
            go_basic_data_version="releases/2022-07-01",
        )
        assert release_named_date(row) == "2022-07-01"


class TestThePairingOfALoadedPhoto:
    def test_the_photo_of_a_folder_dated_release_is_accepted(self) -> None:
        """What the folder comparison refused: the same release under its own name."""
        refuse_another_ontology(_snapshot("releases/2016-10-29"), _release(), cut=160)

    def test_the_bytes_are_still_checked_once_the_name_agrees(self) -> None:
        with pytest.raises(DeclaredStoreRefused, match="hashes to"):
            refuse_another_ontology(_snapshot("releases/2016-10-29", "0" * 64), _release(), cut=160)

    def test_the_byte_check_passes_on_the_truth_view(self) -> None:
        refuse_another_ontology(
            _snapshot("releases/2016-10-29", CUT_160["go_basic_sha256"]), _release(), cut=160
        )

    def test_another_release_is_still_refused(self) -> None:
        with pytest.raises(DeclaredStoreRefused, match="the store pairs cut 160 with GO"):
            refuse_another_ontology(_snapshot("releases/2017-01-01"), _release(), cut=160)

    def test_the_folder_alone_is_no_longer_taken_as_the_name(self) -> None:
        """A photo named by the folder does not pair a release that calls itself otherwise."""
        with pytest.raises(DeclaredStoreRefused, match="2016-10-29"):
            refuse_another_ontology(_snapshot("releases/2016-11-01"), _release(), cut=160)

    def test_an_ontology_with_no_version_is_refused(self) -> None:
        with pytest.raises(DeclaredStoreRefused):
            refuse_another_ontology(_snapshot(""), _release(), cut=160)

    def test_the_mark_is_named_in_its_own_words(self) -> None:
        with pytest.raises(DeclaredStoreRefused, match="the store pairs its mark with GO"):
            refuse_another_ontology(_snapshot("releases/2017-01-01"), _release())
