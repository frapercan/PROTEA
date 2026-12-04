"""Feature coverage parity: an input covers the read window as it covers the fitting windows.

ADR-D69 decision 5: before any fit reads an input, the input's coverage at the window the fit is
read on equals its coverage at the windows it is fitted on, in presence and in the distribution of
its values, per t0 category and aspect. This module is the rule. It reads no database and no file:
its callers hand it observations, and it returns tables and verdicts, the same for the same inputs.

**Tables.** An :class:`InputTable` holds one input (a source, a world-model front, a token kind,
an extra, or a field inside one) per window and per stratum (:data:`STRATA`, the t0 category by
aspect): its units (a target in an aspect, a candidate row, a token), each field's presence over
them, each categorical field's categories and each numeric field's values over the units holding
it. The strata come from a window's t0 side alone (:func:`unit_strata` over
:func:`protea.core.t0_category.categories_of`), so a table an apply writes never reads the truth;
a table keyed by the evaluator's cell (:data:`KEYS`) is an evaluation step's and only reports.

**Checks** (:func:`check_parity`), per field and stratum, the read window against the fitting
windows, each flag with its reason:

1. presence, in both directions: a flag when the read share lies outside the fitting windows'
   range by more than ``z * sqrt(p_w (1 - p_w) / n_w + p_r (1 - p_r) / n_r)``, p_w the nearer
   extreme (:func:`share_check`);
2. each category's share among the units holding the field, checked as presence is;
3. numeric values: the Kolmogorov-Smirnov distance from the read window to the pooled fitting
   windows, less the largest distance from one fitting window to the others, against
   ``c * sqrt((n_r + n_pool) / (n_r n_pool))``, ``c = sqrt(-ln(alpha / 2) / 2)``
   (:func:`numeric_check`);
4. the level: 5 % (:data:`FAMILY_ALPHA`) split by Bonferroni over the checks of the table
   (:func:`check_count`); no other tolerance exists.

A check that cannot run is reported with its reason and still counted; fitting windows that differ
among themselves beyond the same bounds are reported as unstable, a diagnostic that flags nothing.
Inputs no fit may read, because they cannot exist alike at every window, are excluded on parity
grounds (:data:`EXCLUDED_ON_PARITY_GROUNDS`): tabled, never checked, never counted. An apply names
its t0-keyed table and the inputs flagged on it in ``prediction_set.meta["input_coverage"]``
(:func:`input_coverage_meta`), an execution key of :mod:`protea.core.method_seal`.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from numbers import Real
from typing import Any

import numpy as np
from scipy.special import ndtri

from protea.core.domain.aspect import Aspect
from protea.core.domain.category import CATEGORY_CODES, Category

#: The protocol's family level, split by Bonferroni over the checks of one table.
FAMILY_ALPHA = 0.05

#: The aspects in the order of the evaluator's nine cells (MFO, BPO, CCO), by GO code.
_CELL_ASPECTS: tuple[str, ...] = ("F", "P", "C")

#: A table's strata: the t0 category by aspect, spelled and ordered as the evaluator's nine cells.
STRATA: tuple[str, ...] = tuple(
    f"{code}:{Aspect.from_code(aspect).three_letter_code}"
    for code in CATEGORY_CODES
    for aspect in _CELL_ASPECTS
)

#: What a table's strata are keyed by: the t0 category (a method's table, whose flags pause the
#: driver) or the evaluator's cell (an evaluation step's table, which only reports).
KEYS: tuple[str, ...] = ("t0_category", "evaluator_cell")

#: The values a field may hold besides its presence.
VALUE_KINDS: tuple[str, ...] = ("categorical", "numeric")

#: Joins the parts of a check's key; refused inside an input's or a field's name.
_KEY_SEPARATOR = "|"

_SHA256 = re.compile(r"[0-9a-f]{64}")


@dataclass(frozen=True)
class ParityExclusion:
    """An input no fit may read: it cannot exist alike at every window, whatever its table says.

    Excluding it silences its checks and nothing else: a fit that declares it must not read it.
    """

    name: str
    what: str
    reason: str

    def document(self) -> dict[str, str]:
        return {"name": self.name, "what": self.what, "reason": self.reason}


GAF_QUALIFIER_RELATION = ParityExclusion(
    name="gaf_qualifier_relation",
    what="the relation a GAF 2.2 qualifier names (enables, involved_in, located_in, part_of, ...)",
    reason=(
        "GOA writes it from release 202 on (GAF 2.2) and the photos of cuts 160, 177 and 194 are "
        "GAF 2.1, so the fitting windows hold it for almost none of their units and the read "
        "window 211->227 for every one"
    ),
)
COPY_TOKEN_AGE = ParityExclusion(
    name="copy_token_age",
    what="the age, in releases, of the annotation a copy token carries",
    reason=(
        "each window censors it at another depth and the GAF 2.2 switch at release 202 breaks "
        "it: the read window held age 0 for every token against 0 to 37 releases in training"
    ),
)
HISTORY_INPUT = ParityExclusion(
    name="history_input",
    what="any input read from a protein's annotations at releases before its window's opening cut",
    reason=(
        "the platform holds the photos of cuts 160, 177, 194, 205, 211 and 227 only, so the "
        "look-back differs at every window: no photo behind 160->194, one behind 177->205, two "
        "behind 194->211 and four behind 211->227"
    ),
)

#: The exclusions on parity grounds, by name (block design 3.3).
EXCLUDED_ON_PARITY_GROUNDS: Mapping[str, ParityExclusion] = {
    exclusion.name: exclusion
    for exclusion in (GAF_QUALIFIER_RELATION, COPY_TOKEN_AGE, HISTORY_INPUT)
}


def stratum_of(category: Category | str, aspect: str) -> str:
    """A unit's stratum (``"NK:MFO"``) from its t0 category (or its code) and its aspect.

    The aspect is a GO code (``P``, ``F``, ``C``) or a three-letter code (``BPO``, ...).
    """
    code = category.code if isinstance(category, Category) else Category.from_code(category).code
    named = Aspect.from_code(aspect) if len(aspect) == 1 else Aspect.from_three_letter_code(aspect)
    return f"{code}:{named.three_letter_code}"


def unit_strata(categories: Mapping[tuple[str, str], Category]) -> dict[tuple[str, str], str]:
    """Each (accession, aspect) unit's stratum, from its t0 category.

    ``categories`` is what :func:`protea.core.t0_category.categories_of` (or ``t0_categories``)
    gives, read from a window's t0 side alone.
    """
    return {unit: stratum_of(category, unit[1]) for unit, category in categories.items()}


@dataclass(frozen=True)
class FieldRule:
    """What a field of an input holds, and so which checks it gets.

    ``presence`` checks its presence share. ``values`` is ``"categorical"`` (each category's share
    is checked) or ``"numeric"`` (its distribution is checked). A field with values and no presence
    check is one whose presence another field states already. ``excluded`` names an exclusion of
    :data:`EXCLUDED_ON_PARITY_GROUNDS`: tabled, never checked or counted, and read by no fit.
    """

    presence: bool = True
    values: str | None = None
    excluded: str | None = None

    def __post_init__(self) -> None:
        if self.values is not None and self.values not in VALUE_KINDS:
            raise ValueError(
                f"a field's values are one of {list(VALUE_KINDS)}, not {self.values!r}"
            )
        if not self.presence and self.values is None:
            raise ValueError("a field holds its presence, its values or both; this one holds none")
        if self.excluded is not None and self.excluded not in EXCLUDED_ON_PARITY_GROUNDS:
            raise ValueError(
                f"{self.excluded!r} is not an exclusion on parity grounds; they are "
                f"{sorted(EXCLUDED_ON_PARITY_GROUNDS)}"
            )

    def document(self) -> dict[str, Any]:
        return {"presence": self.presence, "values": self.values, "excluded": self.excluded}


@dataclass
class _Tally:
    """What one window's units hold in one stratum: their count, each field's presence, values."""

    units: int = 0
    present: Counter[str] = field(default_factory=Counter)
    categories: dict[str, Counter[str]] = field(default_factory=dict)
    values: dict[str, Counter[float]] = field(default_factory=dict)

    def document(self) -> dict[str, Any]:
        return {
            "units": self.units,
            "present": dict(sorted(self.present.items())),
            "categories": {k: dict(sorted(v.items())) for k, v in sorted(self.categories.items())},
            "values": {
                k: [list(pair) for pair in sorted(v.items())]
                for k, v in sorted(self.values.items())
            },
        }

    @classmethod
    def from_document(cls, held: Mapping[str, Any], fields: Mapping[str, FieldRule]) -> _Tally:
        """A tally a :meth:`document` describes, its counts checked against the fields' rules."""
        tally = cls(units=int(held["units"]), present=Counter(held.get("present") or {}))
        tally.categories = {k: Counter(v) for k, v in (held.get("categories") or {}).items()}
        tally.values = {
            k: Counter({float(value) + 0.0: int(count) for value, count in pairs})
            for k, pairs in (held.get("values") or {}).items()
        }
        for name in sorted(set(tally.present) | set(tally.categories) | set(tally.values)):
            rule = fields.get(name)
            categories, values = tally.categories.get(name), tally.values.get(name)
            counted = categories if rule is not None and rule.values == "categorical" else values
            agrees = (
                rule is not None
                and 0 <= tally.present[name] <= tally.units
                and (categories is None or rule.values == "categorical")
                and (values is None or rule.values == "numeric")
                and (rule.values is None or sum((counted or {}).values()) == tally.present[name])
            )
            if not agrees:
                raise ValueError(
                    f"field {name!r} is undeclared, or its counts disagree with its rule"
                )
        return tally


def _held(name: str, rule: FieldRule, value: Any) -> str | float | bool | None:
    """What a unit holds of a field (None when absent); a value of the wrong kind is refused."""
    if value is None:
        return None
    if rule.values is None:
        if isinstance(value, bool | np.bool_):
            return True if value else None
        raise TypeError(
            f"field {name!r} holds its presence only: True, False or None, not {value!r}"
        )
    if rule.values == "categorical":
        if isinstance(value, str):
            return value
        raise TypeError(f"field {name!r} is categorical: a string or None, not {value!r}")
    if isinstance(value, Real) and not isinstance(value, bool | np.bool_):
        if math.isfinite(float(value)):
            return float(value) + 0.0  # -0.0 becomes 0.0: one value, one key, one byte form
    raise ValueError(f"field {name!r} is numeric: a finite number or None, not {value!r}")


def _refuse_name(kind: str, name: str) -> None:
    if not name or _KEY_SEPARATOR in name:
        raise ValueError(f"{kind} name {name!r} is empty or holds {_KEY_SEPARATOR!r}")


def _refuse_stratum(stratum: str) -> None:
    if stratum not in STRATA:
        raise ValueError(f"{stratum!r} is not a stratum; the strata are {list(STRATA)}")


class InputTable:
    """One input's coverage table: per window and stratum, its units, presence and values."""

    def __init__(
        self,
        name: str,
        *,
        unit: str,
        fields: Mapping[str, FieldRule],
        description: str = "",
        keyed_by: str = "t0_category",
    ) -> None:
        _refuse_name("input", name)
        if not fields:
            raise ValueError(f"input {name} declares no field")
        for field_name in fields:
            _refuse_name("field", field_name)
        if keyed_by not in KEYS:
            raise ValueError(f"a table is keyed by one of {list(KEYS)}, not {keyed_by!r}")
        self.name = name
        self.unit = unit
        self.description = description
        self.keyed_by = keyed_by
        self.fields: dict[str, FieldRule] = dict(sorted(fields.items()))
        self._tallies: dict[tuple[str, str], _Tally] = {}

    def observe(self, window: str, stratum: str, values: Mapping[str, Any]) -> None:
        """One unit of ``window`` in ``stratum``, and what each field holds on it.

        A field missing from ``values`` or given as None is absent from the unit, and so is a
        presence-only field given False. A presence-only field holds True, a categorical field a
        string, a numeric field a finite number; anything else is refused.
        """
        if not window:
            raise ValueError("a unit belongs to a named window")
        _refuse_stratum(stratum)
        unknown = sorted(set(values) - set(self.fields))
        if unknown:
            raise ValueError(f"input {self.name} declares no field {unknown}")
        held = {name: _held(name, self.fields[name], value) for name, value in values.items()}
        tally = self._tallies.setdefault((window, stratum), _Tally())
        tally.units += 1
        for name, value in held.items():
            if value is None:
                continue
            tally.present[name] += 1
            kind = self.fields[name].values
            if kind == "categorical":
                tally.categories.setdefault(name, Counter())[str(value)] += 1
            elif kind == "numeric":
                tally.values.setdefault(name, Counter())[float(value)] += 1

    @property
    def windows(self) -> tuple[str, ...]:
        """The windows the table holds a unit of, sorted."""
        return tuple(sorted({window for window, _ in self._tallies}))

    def _tally(self, window: str, stratum: str) -> _Tally:
        return self._tallies.get((window, stratum)) or _Tally()

    def units(self, window: str, stratum: str) -> int:
        return self._tally(window, stratum).units

    def present(self, name: str, window: str, stratum: str) -> int:
        return self._tally(window, stratum).present[name]

    def categories(self, name: str, window: str, stratum: str) -> Counter[str]:
        return Counter(self._tally(window, stratum).categories.get(name) or {})

    def values(self, name: str, window: str, stratum: str) -> Counter[float]:
        return Counter(self._tally(window, stratum).values.get(name) or {})

    def categories_held(self, name: str, windows: Iterable[str]) -> list[str]:
        """Every category of ``name`` some unit of ``windows`` holds, sorted."""
        wanted = set(windows)
        tallies = [tally for (window, _), tally in self._tallies.items() if window in wanted]
        return sorted(
            {category for tally in tallies for category in tally.categories.get(name, {})}
        )

    def holds_values(self, name: str, windows: Iterable[str]) -> bool:
        """Whether some unit of ``windows`` holds a value of the numeric field ``name``."""
        wanted = set(windows)
        return any(t.values.get(name) for (w, _), t in self._tallies.items() if w in wanted)

    def document(self) -> dict[str, Any]:
        """The table as a JSON document: every count and value exact, keys sorted."""
        windows: dict[str, dict[str, Any]] = {}
        for (window, stratum), tally in sorted(self._tallies.items()):
            windows.setdefault(window, {})[stratum] = tally.document()
        return {
            "input": self.name,
            "unit": self.unit,
            "description": self.description,
            "keyed_by": self.keyed_by,
            "fields": {name: rule.document() for name, rule in self.fields.items()},
            "windows": windows,
        }

    @classmethod
    def from_document(cls, document: Mapping[str, Any]) -> InputTable:
        """The table a :meth:`document` describes, every count checked against its declarations."""
        table = cls(
            document["input"],
            unit=document["unit"],
            fields={name: FieldRule(**rule) for name, rule in document["fields"].items()},
            description=document.get("description", ""),
            keyed_by=document.get("keyed_by", "t0_category"),
        )
        for window, strata in document["windows"].items():
            for stratum, held in strata.items():
                _refuse_stratum(stratum)
                table._tallies[(window, stratum)] = _Tally.from_document(held, table.fields)
        return table

    @classmethod
    def merged(cls, tables: Sequence[InputTable]) -> InputTable:
        """One table from tables of one input over different windows (an apply's beside a fit's)."""
        if not tables:
            raise ValueError("nothing to merge")
        first = tables[0]
        out = cls(
            first.name,
            unit=first.unit,
            fields=first.fields,
            description=first.description,
            keyed_by=first.keyed_by,
        )
        for table in tables:
            if (table.name, table.unit, table.keyed_by, table.fields) != (
                first.name,
                first.unit,
                first.keyed_by,
                first.fields,
            ):
                raise ValueError(f"input {table.name} is not tabled as {first.name} is")
            twice = sorted(set(table.windows) & set(out.windows))
            if twice:
                raise ValueError(f"input {table.name} is tabled twice at {twice}")
            out._tallies.update(table._tallies)
        return out


@dataclass(frozen=True)
class Verdict:
    """What one check found: whether it ran, flagged or met unstable fitting windows, and why."""

    checked: bool
    flag: bool = False
    unstable: bool = False
    reason: str = ""
    numbers: Mapping[str, Any] = field(default_factory=dict)


def z_for(alpha: float) -> float:
    """The binomial bound's coefficient at a check's level: ``Phi^-1(1 - alpha / 2)``."""
    return float(ndtri(1 - alpha / 2))


def c_for(alpha: float) -> float:
    """The two-sample Kolmogorov-Smirnov coefficient at a check's level."""
    return math.sqrt(-math.log(alpha / 2) / 2)


def binomial_bound(z: float, fitting: tuple[float, int], read: tuple[float, int]) -> float:
    """The binomial bound ``z * sqrt(p_w (1 - p_w) / n_w + p_r (1 - p_r) / n_r)``."""
    (p_w, n_w), (p_r, n_r) = fitting, read
    return z * math.sqrt(p_w * (1 - p_w) / n_w + p_r * (1 - p_r) / n_r)


def two_sample_bound(c: float, n_first: int, n_second: int) -> float:
    """The two-sample Kolmogorov-Smirnov bound ``c * sqrt((n_1 + n_2) / (n_1 n_2))``."""
    return c * math.sqrt((n_first + n_second) / (n_first * n_second))


def share_check(
    counts: Mapping[str, tuple[int, int]], fitting: Sequence[str], read: str, z: float, what: str
) -> Verdict:
    """A share (a field's presence, or one category's) at ``read`` against the fitting range.

    ``counts`` maps each window to ``(holding, units)``; ``what`` names the share in the reason.
    Of fitting windows tied at the nearer extreme, the one with the fewest units is compared: they
    share ``p_w``, so its bound is the widest and a flag holds against each of them.
    """
    empty = [window for window in (*fitting, read) if counts.get(window, (0, 0))[1] == 0]
    if empty:
        return Verdict(
            checked=False, reason=f"no unit to take the share over at {', '.join(empty)}"
        )
    share = {window: counts[window][0] / counts[window][1] for window in (*fitting, read)}
    units = {window: counts[window][1] for window in (*fitting, read)}
    low, high = min(share[w] for w in fitting), max(share[w] for w in fitting)
    low_window = min((w for w in fitting if share[w] == low), key=units.__getitem__)
    high_window = min((w for w in fitting if share[w] == high), key=units.__getitem__)
    spread_bound = binomial_bound(z, (high, units[high_window]), (low, units[low_window]))
    measured: dict[str, Any] = {
        "p_read": share[read],
        "n_read": units[read],
        "p_fitting": {w: share[w] for w in fitting},
        "n_fitting": {w: units[w] for w in fitting},
        "fitting_spread": high - low,
    }
    unstable = high - low > spread_bound
    p_read = share[read]
    if low <= p_read <= high:
        return Verdict(checked=True, unstable=unstable, numbers=measured)
    side, extreme, nearer = (
        ("below", low, low_window) if p_read < low else ("above", high, high_window)
    )
    bound = binomial_bound(z, (extreme, units[nearer]), (p_read, units[read]))
    gap = abs(p_read - extreme)
    measured.update(side=side, nearer_window=nearer, gap=gap, bound=bound)
    flag = gap > bound
    reason = (
        f"{what} on {100 * p_read:.2f} % of the read window's {units[read]:,} units, {gap:.4f} "
        f"{side} the {'lowest' if side == 'below' else 'highest'} fitting share "
        f"({100 * extreme:.2f} % of {units[nearer]:,} at {nearer}): beyond the binomial bound "
        f"{bound:.4f}"
        if flag
        else ""
    )
    return Verdict(checked=True, flag=flag, unstable=unstable, reason=reason, numbers=measured)


@dataclass(frozen=True)
class _Sample:
    """An empirical distribution: its distinct values, sorted, and how many lie at or below each."""

    values: np.ndarray
    cumulative: np.ndarray

    @classmethod
    def of(cls, sample: Mapping[float, int] | Iterable[float]) -> _Sample:
        counts: Mapping[float, int] = sample if isinstance(sample, Mapping) else Counter(sample)
        ordered = sorted(counts.items())
        values = np.array([value for value, _ in ordered], dtype=np.float64)
        held = np.array([count for _, count in ordered], dtype=np.int64)
        return cls(values=values, cumulative=np.cumsum(held, dtype=np.int64))

    @property
    def size(self) -> int:
        return int(self.cumulative[-1]) if self.cumulative.size else 0

    def distribution(self, grid: np.ndarray) -> np.ndarray:
        """The share of values at or below each point of ``grid``."""
        at = np.searchsorted(self.values, grid, side="right")
        return np.concatenate(([0], self.cumulative))[at] / self.size

    def quantiles(self) -> list[float]:
        """The 10th, 50th and 90th percentiles (numpy's linear rule): a summary, never a check."""
        held = np.diff(np.concatenate(([0], self.cumulative)))
        return [float(q) for q in np.quantile(np.repeat(self.values, held), [0.1, 0.5, 0.9])]


def _pooled(samples: Iterable[Mapping[float, int]]) -> Counter[float]:
    pool: Counter[float] = Counter()
    for sample in samples:
        pool.update(sample)
    return pool


def kolmogorov_smirnov_distance(
    first: Mapping[float, int] | Iterable[float], second: Mapping[float, int] | Iterable[float]
) -> float:
    """The two-sample Kolmogorov-Smirnov distance: the largest gap between the two distributions.

    Each sample is its values, or a mapping of each value to how many times it occurs.
    """
    return _distance(_Sample.of(first), _Sample.of(second))


def _distance(a: _Sample, b: _Sample) -> float:
    if not a.size or not b.size:
        raise ValueError("a Kolmogorov-Smirnov distance needs a value on each side")
    grid = np.union1d(a.values, b.values)
    return float(np.max(np.abs(a.distribution(grid) - b.distribution(grid))))


def numeric_check(
    samples: Mapping[str, Mapping[float, int]], fitting: Sequence[str], read: str, c: float
) -> Verdict:
    """A numeric field's values at ``read`` against the pool of the fitting windows (rule 3).

    ``samples`` maps each window to its values, each with how many units hold it. The read window
    may not lie farther from the pool than one fitting window lies from the others.
    """
    empty = [window for window in (*fitting, read) if not sum((samples.get(window) or {}).values())]
    if empty:
        return Verdict(checked=False, reason=f"no value at {', '.join(empty)}")
    of = {window: _Sample.of(samples[window]) for window in (*fitting, read)}
    pool = _Sample.of(_pooled(samples[window] for window in fitting))
    d_read = _distance(of[read], pool)
    by_window: dict[str, float] = {}
    unstable = False
    for window in fitting:
        others = _Sample.of(_pooled(samples[o] for o in fitting if o != window))
        by_window[window] = _distance(of[window], others)
        unstable |= by_window[window] > two_sample_bound(c, of[window].size, others.size)
    d_ref = max(by_window.values())
    bound = two_sample_bound(c, of[read].size, pool.size)
    excess = d_read - d_ref
    measured = {
        "d_read": d_read,
        "d_ref": d_ref,
        "d_ref_by_window": by_window,
        "excess": excess,
        "bound": bound,
        "n_read": of[read].size,
        "n_pool": pool.size,
        "quantiles_10_50_90": {window: of[window].quantiles() for window in (*fitting, read)},
    }
    flag = excess > bound
    farthest = max(by_window, key=by_window.__getitem__)
    reason = (
        f"the read window's {of[read].size:,} values lie {d_read:.4f} from the pooled fitting "
        f"windows (Kolmogorov-Smirnov), {excess:.4f} farther than the farthest fitting window "
        f"({farthest}, {d_ref:.4f} from the others): beyond the bound {bound:.4f}"
        if flag
        else ""
    )
    return Verdict(checked=True, flag=flag, unstable=unstable, reason=reason, numbers=measured)


@dataclass(frozen=True)
class Check:
    """One check: a field's rule (with its category) in one stratum, and its verdict."""

    field_name: str
    rule: str
    stratum: str
    verdict: Verdict
    category: str | None = None

    @property
    def key(self) -> str:
        """``field|rule|stratum``, a category's share written ``category=<category>``."""
        rule = self.rule if self.category is None else f"{self.rule}={self.category}"
        return _KEY_SEPARATOR.join((self.field_name, rule, self.stratum))

    def document(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "field": self.field_name,
            "rule": self.rule,
            "category": self.category,
            "stratum": self.stratum,
            "checked": self.verdict.checked,
            "flag": self.verdict.flag,
            "unstable": self.verdict.unstable,
            "reason": self.verdict.reason,
            **self.verdict.numbers,
        }


def check_count(table: InputTable, windows: Iterable[str]) -> int:
    """The checks ``table`` defines over ``windows``: the count its level is split by.

    Per field not excluded on parity grounds: one per stratum for its presence, one per stratum
    and category for each category some unit holds, and one per stratum for a numeric field some
    unit holds a value of. A check a stratum cannot run still counts: the table sets the count.
    """
    windows = tuple(windows)
    count = 0
    for name, rule in table.fields.items():
        if rule.excluded is not None:
            continue
        count += len(STRATA) * rule.presence
        if rule.values == "categorical":
            count += len(STRATA) * len(table.categories_held(name, windows))
        elif rule.values == "numeric" and table.holds_values(name, windows):
            count += len(STRATA)
    return count


def check_field(
    table: InputTable, name: str, *, fitting: Sequence[str], read: str, alpha: float
) -> tuple[Check, ...]:
    """Every check of one field at the level ``alpha``: presence, each category, then values."""
    rule, windows = table.fields[name], (*fitting, read)
    z, c = z_for(alpha), c_for(alpha)
    checks: list[Check] = []
    for stratum in STRATA if rule.presence else ():
        counts = {w: (table.present(name, w, stratum), table.units(w, stratum)) for w in windows}
        checks.append(
            Check(name, "presence", stratum, share_check(counts, fitting, read, z, "present"))
        )
    for category in table.categories_held(name, windows) if rule.values == "categorical" else ():
        for stratum in STRATA:
            counts = {
                w: (table.categories(name, w, stratum)[category], table.present(name, w, stratum))
                for w in windows
            }
            verdict = share_check(counts, fitting, read, z, f"category {category!r} held")
            checks.append(Check(name, "category", stratum, verdict, category))
    if rule.values == "numeric" and table.holds_values(name, windows):
        for stratum in STRATA:
            samples = {w: table.values(name, w, stratum) for w in windows}
            checks.append(Check(name, "numeric", stratum, numeric_check(samples, fitting, read, c)))
    return tuple(checks)


@dataclass(frozen=True)
class ParityReport:
    """One input's table checked: the read window against the fitting windows, check by check."""

    input: str
    unit: str
    keyed_by: str
    fitting: tuple[str, ...]
    read: str
    check_count: int
    family_alpha: float
    alpha: float
    checks: tuple[Check, ...]
    excluded: Mapping[str, str]

    @property
    def flags(self) -> tuple[Check, ...]:
        return tuple(check for check in self.checks if check.verdict.flag)

    @property
    def unstable(self) -> tuple[Check, ...]:
        return tuple(check for check in self.checks if check.verdict.unstable)

    @property
    def not_checked(self) -> tuple[Check, ...]:
        return tuple(check for check in self.checks if not check.verdict.checked)

    @property
    def pauses(self) -> bool:
        """Whether a flag pauses the driver: a t0-keyed table's do; a cell-keyed one reports."""
        return self.keyed_by == "t0_category" and bool(self.flags)

    def flag_keys(self) -> tuple[str, ...]:
        """Each flag as ``input|field|rule|stratum``: the key a stage record resolves it by."""
        return tuple(_KEY_SEPARATOR.join((self.input, check.key)) for check in self.flags)

    def document(self) -> dict[str, Any]:
        return {
            "input": self.input,
            "unit": self.unit,
            "keyed_by": self.keyed_by,
            "fitting_windows": list(self.fitting),
            "read_window": self.read,
            "checks": self.check_count,
            "family_alpha": self.family_alpha,
            "alpha": self.alpha,
            "z": z_for(self.alpha),
            "c": c_for(self.alpha),
            "excluded": {
                name: EXCLUDED_ON_PARITY_GROUNDS[exclusion].document()
                for name, exclusion in sorted(self.excluded.items())
            },
            "flags": [check.document() for check in self.flags],
            "unstable": [check.key for check in self.unstable],
            "not_checked": {check.key: check.verdict.reason for check in self.not_checked},
            "results": [check.document() for check in self.checks],
        }


def check_parity(
    table: InputTable,
    *,
    fitting: Sequence[str],
    read: str,
    family_alpha: float = FAMILY_ALPHA,
) -> ParityReport:
    """Check ``table``'s read window against its fitting windows (the module's four rules).

    The read window is not a fitting window, two or more fitting windows are given, and the table
    holds a unit at each: a table covers every unit of its windows, so an input missing from a
    window is observed there as absent from its units, never left out.
    """
    fitting = tuple(fitting)
    if len(fitting) < 2 or len(set(fitting)) != len(fitting) or read in fitting:
        raise ValueError(
            f"a parity check reads one window against two or more distinct fitting windows, not "
            f"{read!r} against {list(fitting)}"
        )
    absent = [window for window in (*fitting, read) if window not in table.windows]
    if absent:
        raise ValueError(f"input {table.name} holds no unit at {absent}")
    count = check_count(table, (*fitting, read))
    alpha = family_alpha / max(count, 1)
    checks = tuple(
        check
        for name, rule in table.fields.items()
        if rule.excluded is None
        for check in check_field(table, name, fitting=fitting, read=read, alpha=alpha)
    )
    return ParityReport(
        input=table.name,
        unit=table.unit,
        keyed_by=table.keyed_by,
        fitting=fitting,
        read=read,
        check_count=count,
        family_alpha=family_alpha,
        alpha=alpha,
        checks=checks,
        excluded={name: rule.excluded for name, rule in table.fields.items() if rule.excluded},
    )


def summarise(reports: Iterable[ParityReport]) -> dict[str, Any]:
    """What a stage's tables found together: checks, flags, flagged inputs and diagnostics."""
    reports = list(reports)
    return {
        "inputs": len(reports),
        "checks": sum(report.check_count for report in reports),
        "flags": sum(len(report.flags) for report in reports),
        "flagged_inputs": sorted({report.input for report in reports if report.flags}),
        "pausing_inputs": sorted({report.input for report in reports if report.pauses}),
        "unstable": sum(len(report.unstable) for report in reports),
        "not_checked": sum(len(report.not_checked) for report in reports),
        "excluded": {report.input: dict(report.excluded) for report in reports if report.excluded},
    }


def document_bytes(document: Mapping[str, Any]) -> bytes:
    """A table's or a report's bytes: canonical JSON (sorted keys, no spaces, ASCII, no NaN)."""
    text = json.dumps(
        document, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    )
    return text.encode()


def document_sha256(document: Mapping[str, Any]) -> str:
    """The sha256 of :func:`document_bytes`: the same table has the same digest wherever written."""
    return hashlib.sha256(document_bytes(document)).hexdigest()


def input_coverage_meta(uri: str, sha256: str, flagged_inputs: Iterable[str]) -> dict[str, Any]:
    """The value of ``prediction_set.meta["input_coverage"]`` an apply writes.

    The apply window's t0-keyed table by its store ``uri`` and ``sha256``, and the inputs the
    parity rule flagged on it, sorted.
    """
    if not uri:
        raise ValueError("the table is named by its store uri")
    if not _SHA256.fullmatch(sha256):
        raise ValueError(f"{sha256!r} is not a sha256")
    return {"uri": uri, "sha256": sha256, "flagged_inputs": sorted(set(flagged_inputs))}
