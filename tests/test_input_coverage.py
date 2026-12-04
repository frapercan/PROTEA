"""Feature coverage parity: an input covers the read window as it covers the fitting windows.

Each check is shown in both directions and on small samples: presence (partial coverage below the
fitting range, an input that exists only at the read window above it), each category's share, and
a numeric field's distribution against the leave-one-window-out reference, with the point mass of
the copy-token age. The level is the protocol's 5 % split by Bonferroni over the checks the table
defines. Inputs excluded on parity grounds are tabled and never checked. Strata come from the t0
side alone, and the two meta keys an apply writes are classified by the seal. Last, the tables of
the literature ladder's stand-in (route step C1, ``tests/fixtures/input_coverage_stand_in.json``)
give the stand-in's verdicts: its counts, levels, flags with their numbers, and unstable checks.
"""

from __future__ import annotations

import json
import math
import random
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from scipy.stats import ks_2samp

from protea.core import input_coverage as ic
from protea.core import t0_category
from protea.core._own_graph_frame_data import EndOntology
from protea.core.method_seal import EXECUTION_ONLY_FIELDS, METHOD_IDENTITY_FIELDS, method_identity
from tests.test_a_comparison_declares_its_axis import _a_clean_bank_contrast

FITTING = ("160-194", "177-205", "194-211")
READ = "211-227"
FIXTURE = Path(__file__).parent / "fixtures" / "input_coverage_stand_in.json"


def _presence(shares: dict[str, tuple[int, int]], stratum: str = "NK:MFO") -> ic.InputTable:
    """One presence field, ``(present, units)`` per window, in one stratum."""
    table = ic.InputTable("front", unit="target x aspect", fields={"present": ic.FieldRule()})
    for window, (present, units) in shares.items():
        for unit in range(units):
            table.observe(window, stratum, {"present": unit < present})
    return table


def _numeric(samples: dict[str, list[float]], stratum: str = "PK:BPO") -> ic.InputTable:
    table = ic.InputTable(
        "copy_token", unit="token", fields={"age": ic.FieldRule(values="numeric")}
    )
    for window, values in samples.items():
        for value in values:
            table.observe(window, stratum, {"age": value})
    return table


def _check(report: ic.ParityReport, key: str) -> ic.Check:
    return next(check for check in report.checks if check.key == key)


class TestPresence:
    def test_partial_coverage_below_the_fitting_range_is_flagged(self) -> None:
        # Partial coverage: an input on 92.2 % of the read window's units, on every training unit.
        table = _presence({**dict.fromkeys(FITTING, (1000, 1000)), READ: (922, 1000)})
        report = ic.check_parity(table, fitting=FITTING, read=READ)
        check = _check(report, "present|presence|NK:MFO")
        assert check.verdict.flag and check.verdict.numbers["side"] == "below"
        assert check.verdict.numbers["gap"] == pytest.approx(0.078)
        assert "92.20 %" in check.verdict.reason and "below the lowest" in check.verdict.reason
        assert report.flag_keys() == ("front|present|presence|NK:MFO",)
        assert report.pauses

    def test_an_input_only_the_read_window_holds_is_flagged_above(self) -> None:
        # The GAF qualifier's relation: on 0.5 % of the training tokens, on every read one.
        table = _presence({**dict.fromkeys(FITTING, (5, 1000)), READ: (1000, 1000)})
        check = _check(
            ic.check_parity(table, fitting=FITTING, read=READ), "present|presence|NK:MFO"
        )
        assert check.verdict.flag and check.verdict.numbers["side"] == "above"
        assert "above the highest" in check.verdict.reason

    def test_a_share_inside_the_fitting_range_is_never_flagged(self) -> None:
        table = _presence(
            {
                "160-194": (800, 1000),
                "177-205": (900, 1000),
                "194-211": (850, 1000),
                READ: (880, 1000),
            }
        )
        check = _check(
            ic.check_parity(table, fitting=FITTING, read=READ), "present|presence|NK:MFO"
        )
        assert check.verdict.checked and not check.verdict.flag
        assert "side" not in check.verdict.numbers

    def test_small_samples_are_held_to_their_binomial_bound(self) -> None:
        # Four of five against five of five: a gap of 0.2 that five units cannot tell from chance.
        table = _presence({**dict.fromkeys(FITTING, (5, 5)), READ: (4, 5)})
        check = _check(
            ic.check_parity(table, fitting=FITTING, read=READ), "present|presence|NK:MFO"
        )
        assert not check.verdict.flag
        assert check.verdict.numbers["bound"] > check.verdict.numbers["gap"] == pytest.approx(0.2)

    def test_the_bound_is_the_one_the_rule_writes(self) -> None:
        table = _presence(
            {
                "160-194": (900, 1000),
                "177-205": (950, 1000),
                "194-211": (920, 1000),
                READ: (820, 1000),
            }
        )
        report = ic.check_parity(table, fitting=FITTING, read=READ)
        numbers = _check(report, "present|presence|NK:MFO").verdict.numbers
        z = ic.z_for(0.05 / 9)
        assert numbers["nearer_window"] == "160-194"
        assert numbers["bound"] == z * math.sqrt(0.9 * (1 - 0.9) / 1000 + 0.82 * (1 - 0.82) / 1000)

    def test_of_tied_extremes_the_least_precise_window_is_compared(self) -> None:
        # 0.8 at 100 units and at 500: the 100-unit window's bound is the wider, so a flag holds
        # against both.
        table = _presence(
            {"160-194": (400, 500), "177-205": (80, 100), "194-211": (90, 100), READ: (60, 100)}
        )
        numbers = _check(
            ic.check_parity(table, fitting=FITTING, read=READ), "present|presence|NK:MFO"
        ).verdict.numbers
        assert numbers["nearer_window"] == "177-205"


class TestCategories:
    def _evidence(self, shares: dict[str, tuple[int, int]]) -> ic.InputTable:
        table = ic.InputTable(
            "candidate", unit="candidate row", fields={"code": ic.FieldRule(values="categorical")}
        )
        for window, (electronic, units) in shares.items():
            for unit in range(units):
                table.observe(window, "NK:CCO", {"code": "IEA" if unit < electronic else "IBA"})
        return table

    def test_each_category_is_checked_as_presence_is_in_both_directions(self) -> None:
        table = self._evidence(
            {
                "160-194": (626, 1000),
                "177-205": (695, 1000),
                "194-211": (650, 1000),
                READ: (541, 1000),
            }
        )
        report = ic.check_parity(table, fitting=FITTING, read=READ)
        electronic = _check(report, "code|category=IEA|NK:CCO").verdict
        phylogenetic = _check(report, "code|category=IBA|NK:CCO").verdict
        assert electronic.flag and electronic.numbers["side"] == "below"
        assert phylogenetic.flag and phylogenetic.numbers["side"] == "above"
        assert "category 'IEA' held" in electronic.reason

    def test_a_category_share_is_taken_over_the_units_holding_the_field(self) -> None:
        table = ic.InputTable(
            "candidate", unit="candidate row", fields={"code": ic.FieldRule(values="categorical")}
        )
        for window in (*FITTING, READ):
            for unit in range(100):
                # Half the units hold no code: they lower the presence, not the category shares.
                table.observe(window, "NK:CCO", {"code": "IEA" if unit < 50 else None})
        report = ic.check_parity(table, fitting=FITTING, read=READ)
        assert _check(report, "code|category=IEA|NK:CCO").verdict.numbers["p_read"] == 1.0
        assert _check(report, "code|presence|NK:CCO").verdict.numbers["p_read"] == 0.5


class TestNumericValues:
    def test_a_point_mass_where_training_was_spread_is_flagged(self) -> None:
        # The copy-token age: 0 at the read window against 0 to 37 releases in training.
        spread = [float(age) for age in range(38) for _ in range(10)]
        table = _numeric({**dict.fromkeys(FITTING, spread), READ: [0.0] * 380})
        check = _check(ic.check_parity(table, fitting=FITTING, read=READ), "age|numeric|PK:BPO")
        assert check.verdict.flag
        assert check.verdict.numbers["d_read"] == pytest.approx(1 - 10 / 380)
        assert check.verdict.numbers["d_ref"] == 0.0
        assert "farther than the farthest fitting window" in check.verdict.reason

    def test_the_read_window_may_lie_as_far_as_one_fitting_window_lies_from_the_others(
        self,
    ) -> None:
        draw = random.Random(7)
        samples = {
            window: [draw.gauss(shift, 1.0) for _ in range(500)]
            for window, shift in zip((*FITTING, READ), (0.0, 0.3, 0.6, 0.3), strict=True)
        }
        check = _check(
            ic.check_parity(_numeric(samples), fitting=FITTING, read=READ), "age|numeric|PK:BPO"
        )
        numbers = check.verdict.numbers
        assert numbers["d_ref"] > numbers["d_read"]
        assert not check.verdict.flag
        # The fitting windows differ among themselves beyond the bound: a diagnostic, not a flag.
        assert check.verdict.unstable

    def test_a_shift_beyond_the_fitting_windows_own_spread_is_flagged(self) -> None:
        draw = random.Random(11)
        samples = {
            window: [draw.gauss(shift, 1.0) for _ in range(500)]
            for window, shift in zip((*FITTING, READ), (0.0, 0.02, 0.04, 1.0), strict=True)
        }
        check = _check(
            ic.check_parity(_numeric(samples), fitting=FITTING, read=READ), "age|numeric|PK:BPO"
        )
        assert check.verdict.flag and not check.verdict.unstable
        bound = ic.c_for(0.05 / 18) * math.sqrt((500 + 1500) / (500 * 1500))
        assert check.verdict.numbers["bound"] == bound

    def test_the_distance_is_the_two_sample_kolmogorov_smirnov_statistic(self) -> None:
        draw = random.Random(3)
        first = [float(draw.randint(0, 40)) for _ in range(301)]
        second = [float(draw.randint(5, 50)) for _ in range(157)]
        expected = ks_2samp(first, second).statistic
        assert ic.kolmogorov_smirnov_distance(first, second) == pytest.approx(expected, abs=1e-15)
        counted = {value: first.count(value) for value in set(first)}
        assert ic.kolmogorov_smirnov_distance(counted, second) == ic.kolmogorov_smirnov_distance(
            first, second
        )


class TestTheLevel:
    def _table(self) -> ic.InputTable:
        return ic.InputTable(
            "extra",
            unit="candidate row",
            fields={
                "present": ic.FieldRule(),
                "code": ic.FieldRule(values="categorical"),
                "score": ic.FieldRule(values="numeric"),
                "never_filled": ic.FieldRule(values="numeric"),
                "relation": ic.FieldRule(values="categorical", excluded="gaf_qualifier_relation"),
            },
        )

    def test_the_table_sets_the_bonferroni_count(self) -> None:
        table = self._table()
        for window in (*FITTING, READ):
            for code in ("IEA", "IBA", "ISS"):
                table.observe(
                    window,
                    "LK:MFO",
                    {"present": True, "code": code, "score": 0.5, "relation": "enables"},
                )
        # Nine strata each: presence of all four checked fields, three categories, one numeric
        # field holding values; nothing for the field no unit fills; nothing for the exclusion.
        assert ic.check_count(table, (*FITTING, READ)) == 9 * (4 + 3 + 1)
        report = ic.check_parity(table, fitting=FITTING, read=READ)
        assert report.check_count == 72 and report.alpha == 0.05 / 72
        assert report.document()["z"] == ic.z_for(0.05 / 72)
        # A check a stratum cannot run is reported, and counted all the same.
        assert len(report.checks) == 72 and len(report.not_checked) == 64
        assert _check(report, "present|presence|NK:MFO").verdict.reason.startswith("no unit")

    def test_the_family_level_is_the_protocols_five_percent(self) -> None:
        assert ic.FAMILY_ALPHA == 0.05
        assert ic.z_for(0.05) == pytest.approx(1.959963984540054)
        assert ic.c_for(0.05) == pytest.approx(math.sqrt(-math.log(0.025) / 2))


class TestExclusions:
    def test_the_three_exclusions_on_parity_grounds_are_declared(self) -> None:
        assert set(ic.EXCLUDED_ON_PARITY_GROUNDS) == {
            "gaf_qualifier_relation",
            "copy_token_age",
            "history_input",
        }
        for exclusion in ic.EXCLUDED_ON_PARITY_GROUNDS.values():
            assert len(exclusion.reason) > 60

    def test_an_excluded_field_is_tabled_never_checked_never_counted(self) -> None:
        table = ic.InputTable(
            "token",
            unit="token",
            fields={
                "present": ic.FieldRule(),
                "age": ic.FieldRule(values="numeric", excluded="copy_token_age"),
            },
        )
        for window in FITTING:
            for age in range(38):
                table.observe(window, "PK:MFO", {"present": True, "age": age})
        for _ in range(38):
            table.observe(READ, "PK:MFO", {"present": True, "age": 0})
        report = ic.check_parity(table, fitting=FITTING, read=READ)
        assert report.check_count == 9 and not report.flags
        assert {check.field_name for check in report.checks} == {"present"}
        assert report.excluded == {"age": "copy_token_age"}
        assert report.document()["excluded"]["age"]["name"] == "copy_token_age"
        assert table.values("age", READ, "PK:MFO") == {0.0: 38}

    def test_an_exclusion_must_be_a_declared_one(self) -> None:
        with pytest.raises(ValueError, match="not an exclusion on parity grounds"):
            ic.FieldRule(excluded="inconvenient_flag")


class TestTheStrataComeFromTheT0SideAlone:
    def test_a_table_keyed_by_the_t0_category_never_reads_the_truth(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ontology = EndOntology(
            live={"GO:0008150": "P", "GO:0000002": "P", "GO:0003674": "F", "GO:0005575": "C"},
            parents={"GO:0000002": frozenset({"GO:0008150"})},
            alt_ids={},
            replaced_by={},
        )
        monkeypatch.setattr(t0_category, "load_end_ontology", lambda _session, _snap: ontology)
        monkeypatch.setattr(
            t0_category,
            "load_end_rows",
            lambda _session, _set, _experimental, accessions=None: ({"P1": {"GO:0000002"}}, {}),
        )
        # The window holds its t0 side only: reading anything of t1 would raise AttributeError.
        window = SimpleNamespace(
            id="window",
            truth_profile="own_graph",
            old_annotation_set_id="t0-set",
            old_native_snapshot_id="t0-ontology",
            not_codes="experimental",
        )
        categories = t0_category.t0_categories(None, window, ["P1", "P2"])  # type: ignore[arg-type]
        strata = ic.unit_strata(categories.categories)
        assert strata[("P1", "P")] == "PK:BPO" and strata[("P1", "F")] == "LK:MFO"
        assert {strata[("P2", aspect)] for aspect in "PFC"} == {"NK:BPO", "NK:MFO", "NK:CCO"}
        table = ic.InputTable("front", unit="target x aspect", fields={"present": ic.FieldRule()})
        for (_accession, _aspect), stratum in sorted(strata.items()):
            table.observe(READ, stratum, {"present": True})
        assert table.keyed_by == "t0_category" and table.units(READ, "PK:BPO") == 1

    def test_the_strata_are_spelled_as_the_nine_cells(self) -> None:
        assert ic.STRATA[:3] == ("NK:MFO", "NK:BPO", "NK:CCO") and len(ic.STRATA) == 9
        assert ic.stratum_of("LK", "C") == ic.stratum_of("LK", "CCO") == "LK:CCO"

    def test_a_table_keyed_by_the_evaluators_cell_reports_and_never_pauses(self) -> None:
        table = ic.InputTable(
            "front",
            unit="target x aspect",
            fields={"present": ic.FieldRule()},
            keyed_by="evaluator_cell",
        )
        for window in FITTING:
            table.observe(window, "NK:MFO", {"present": True})
        table.observe(READ, "NK:MFO", {"present": None})
        report = ic.check_parity(table, fitting=FITTING, read=READ)
        assert report.flags and not report.pauses
        assert ic.summarise([report])["pausing_inputs"] == []


class TestTheMetaKeys:
    def test_both_keys_an_apply_writes_are_execution(self) -> None:
        for key in ("input_coverage", "input_artifacts"):
            assert key in EXECUTION_ONLY_FIELDS and key not in METHOD_IDENTITY_FIELDS

    def test_a_set_carrying_them_has_the_identity_it_had_without(self) -> None:
        row, _ = _a_clean_bank_contrast()
        meta = ic.input_coverage_meta("store://coverage/window.json", "a" * 64, ["b", "a", "a"])
        assert meta == {
            "uri": "store://coverage/window.json",
            "sha256": "a" * 64,
            "flagged_inputs": ["a", "b"],
        }
        carrying = {
            **row,
            "meta": {
                **row["meta"],
                "input_coverage": meta,
                "input_artifacts": {"neighbours": {"uri": "store://x", "sha256": "b" * 64}},
            },
        }
        assert method_identity(carrying) == method_identity(row)

    def test_the_coverage_key_names_a_table_by_its_digest(self) -> None:
        with pytest.raises(ValueError, match="not a sha256"):
            ic.input_coverage_meta("store://coverage/window.json", "abc", [])
        with pytest.raises(ValueError, match="store uri"):
            ic.input_coverage_meta("", "a" * 64, [])


class TestTheTableAsADocument:
    def _observed(self, order: list[tuple[str, str, dict[str, Any]]]) -> ic.InputTable:
        table = ic.InputTable(
            "placement",
            unit="target x aspect",
            fields={
                "closest_by": ic.FieldRule(presence=False, values="categorical"),
                "identity": ic.FieldRule(presence=False, values="numeric"),
            },
        )
        for window, stratum, values in order:
            table.observe(window, stratum, values)
        return table

    def _observations(self) -> list[tuple[str, str, dict[str, Any]]]:
        draw = random.Random(5)
        return [
            (
                window,
                draw.choice(ic.STRATA),
                {
                    "closest_by": draw.choice(["hit", "none"]),
                    "identity": draw.choice([None, 31.5, 88.0]),
                },
            )
            for window in (*FITTING, READ)
            for _ in range(200)
        ]

    def test_the_same_observations_in_any_order_give_the_same_bytes(self) -> None:
        # Signed zeros among them: 0.0 and -0.0 are one value, whichever a stratum meets first.
        zeros = [(READ, "NK:MFO", {"identity": 0.0}), (READ, "NK:MFO", {"identity": -0.0})]
        observations = [*self._observations(), *zeros]
        shuffled = list(observations)
        random.Random(9).shuffle(shuffled)
        first = self._observed(observations)
        for order in (shuffled, observations[::-1]):
            second = self._observed(order)
            assert ic.document_sha256(first.document()) == ic.document_sha256(second.document())
            one = ic.check_parity(first, fitting=FITTING, read=READ).document()
            other = ic.check_parity(second, fitting=FITTING, read=READ).document()
            assert ic.document_bytes(one) == ic.document_bytes(other)
            assert b"-0.0" not in ic.document_bytes(second.document())

    def test_a_document_reads_back_and_an_apply_window_merges_with_the_fit(self) -> None:
        observations = self._observations()
        table = self._observed(observations)
        again = ic.InputTable.from_document(json.loads(ic.document_bytes(table.document())))
        assert again.document() == table.document()
        # A document that holds -0.0 reads back as the table that holds 0.0, as observed.
        zero = self._observed([(READ, "NK:MFO", {"identity": 0.0})]).document()
        signed = json.loads(json.dumps(zero))
        signed["windows"][READ]["NK:MFO"]["values"]["identity"] = [[-0.0, 1]]
        assert ic.document_bytes(signed) != ic.document_bytes(zero)
        read_back = ic.InputTable.from_document(signed).document()
        assert ic.document_bytes(read_back) == ic.document_bytes(zero)
        fit = self._observed([o for o in observations if o[0] != READ])
        apply = self._observed([o for o in observations if o[0] == READ])
        assert ic.InputTable.merged([fit, apply]).document() == table.document()
        with pytest.raises(ValueError, match="tabled twice"):
            ic.InputTable.merged([fit, fit])

    def test_a_document_whose_counts_disagree_is_refused(self) -> None:
        document = self._observed(self._observations()).document()
        held = document["windows"][READ][next(iter(document["windows"][READ]))]
        held["categories"]["closest_by"]["hit"] = held["categories"]["closest_by"].get("hit", 0) + 1
        with pytest.raises(ValueError, match="counts disagree"):
            ic.InputTable.from_document(document)


class TestRefusals:
    def test_an_observation_of_the_wrong_kind_is_refused(self) -> None:
        table = ic.InputTable(
            "extra",
            unit="candidate row",
            fields={
                "present": ic.FieldRule(),
                "code": ic.FieldRule(values="categorical"),
                "score": ic.FieldRule(values="numeric"),
            },
        )
        for values in ({"score": math.nan}, {"score": math.inf}, {"score": True}):
            with pytest.raises(ValueError, match="finite number"):
                table.observe(READ, "NK:MFO", values)
        with pytest.raises(TypeError, match="categorical"):
            table.observe(READ, "NK:MFO", {"code": 3})
        with pytest.raises(TypeError, match="presence only"):
            table.observe(READ, "NK:MFO", {"present": 1})
        with pytest.raises(ValueError, match="declares no field"):
            table.observe(READ, "NK:MFO", {"unknown": 1.0})
        with pytest.raises(ValueError, match="not a stratum"):
            table.observe(READ, "XK:MFO", {"present": True})
        assert table.windows == ()

    def test_the_windows_of_a_check_are_refused_unless_they_frame_one(self) -> None:
        table = _presence({**dict.fromkeys(FITTING, (1, 1)), READ: (1, 1)})
        with pytest.raises(ValueError, match="two or more distinct fitting windows"):
            ic.check_parity(table, fitting=(*FITTING, READ), read=READ)
        with pytest.raises(ValueError, match="two or more distinct fitting windows"):
            ic.check_parity(table, fitting=FITTING[:1], read=READ)
        with pytest.raises(ValueError, match="holds no unit at"):
            ic.check_parity(table, fitting=FITTING, read="elsewhere")


class TestTheStandIn:
    """The literature ladder's stand-in (route step C1), replayed on the tables it was given."""

    @staticmethod
    def _agree(checks: tuple[ic.Check, ...], expected: dict[str, Any]) -> None:
        flags = {check.key: check.verdict.numbers for check in checks if check.verdict.flag}
        assert set(flags) == set(expected["flags"])
        for key, recorded in expected["flags"].items():
            for name, value in recorded.items():
                mine = flags[key][name]
                assert (round(mine, 6) if isinstance(mine, float) else mine) == value, (key, name)
        assert (
            sorted(check.key for check in checks if check.verdict.unstable) == expected["unstable"]
        )

    def test_whole_tables_give_the_stand_ins_counts_levels_and_flags(self) -> None:
        fixture = json.loads(FIXTURE.read_text())
        for entry in fixture["tables"]:
            table = ic.InputTable.from_document(entry["table"])
            report = ic.check_parity(
                table, fitting=fixture["fitting_windows"], read=fixture["read_window"]
            )
            assert report.check_count == entry["stand_in"]["checks"]
            assert report.alpha == entry["stand_in"]["alpha"]
            self._agree(report.checks, entry["stand_in"])
        own = fixture["tables"][0]
        assert own["table"]["input"] == "own_nonexperimental_annotations"
        assert len(own["stand_in"]["flags"]) == 5

    def test_fields_of_the_contract_features_give_the_stand_ins_flags(self) -> None:
        fixture = json.loads(FIXTURE.read_text())
        for entry in fixture["fields"]:
            table = ic.InputTable.from_document(entry["table"])
            checks = ic.check_field(
                table,
                entry["field"],
                fitting=fixture["fitting_windows"],
                read=fixture["read_window"],
                alpha=entry["stand_in"]["alpha"],
            )
            if entry["strata"]:
                checks = tuple(check for check in checks if check.stratum in entry["strata"])
            self._agree(checks, entry["stand_in"])
        assert [len(entry["stand_in"]["flags"]) for entry in fixture["fields"]] == [25, 2]
