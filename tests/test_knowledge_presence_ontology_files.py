"""A GO release read from its obo file, as the cluster reads it."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from protea.core.knowledge_presence.ontology_files import (
    OboRefused,
    data_version,
    read_data_version,
    read_end_ontology,
)
from tests.helpers.presence_photos import obo_text, write_obo


def test_both_header_forms_give_the_release_date(tmp_path: Path) -> None:
    assert data_version(obo_text("2016-10-29").splitlines()) == date(2016, 10, 29)
    assert data_version(obo_text("2013-11-01", bare=True).splitlines()) == date(2013, 11, 1)
    assert read_data_version(write_obo(tmp_path / "go.obo", "2016-10-29")) == date(2016, 10, 29)
    with pytest.raises(OboRefused):
        data_version(["format-version: 1.2", ""])


def test_the_ontology_holds_live_terms_and_their_names(tmp_path: Path) -> None:
    ontology = read_end_ontology(write_obo(tmp_path / "go.obo", "2016-10-29"))
    assert ontology.live["GO:0006412"] == "P"
    assert ontology.live["GO:0005515"] == "F"
    assert "GO:0000001" not in ontology.live
    assert ontology.alt_ids["GO:0006413"] == "GO:0006412"
    assert ontology.replaced_by["GO:0000001"] == "GO:0016787"
    assert set(ontology.parents["GO:0005634"]) == {"GO:0005622"}
    assert set(ontology.parents["GO:0006414"]) == {"GO:0006412"}
