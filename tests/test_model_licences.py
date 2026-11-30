"""The licences that travel with what the platform computes from a model."""

from __future__ import annotations

import pytest

from protea.core.model_licences import MODEL_LICENCES, licence_record


@pytest.mark.parametrize("name", ["ElnaggarLab/ankh-base", "ElnaggarLab/ankh-large"])
def test_ankh_carries_its_non_commercial_share_alike_licence(name: str) -> None:
    record = licence_record(name)
    assert record is not None
    assert record["spdx"] == "CC-BY-NC-SA-4.0"
    assert record["url"] == "https://creativecommons.org/licenses/by-nc-sa/4.0/"
    assert name in record["attribution"] and "arXiv:2301.06568" in record["attribution"]
    assert record["use"].startswith("non-commercial research")


@pytest.mark.parametrize(
    "name", ["facebook/esm2_t33_650M_UR50D", "Rostlab/ProstT5", "esmc_600m", None]
)
def test_a_model_without_such_a_licence_adds_nothing(name: str | None) -> None:
    assert licence_record(name) is None


def test_every_entry_is_written_in_plain_ascii() -> None:
    for licence in MODEL_LICENCES.values():
        for value in licence.record().values():
            assert value.isascii(), value
