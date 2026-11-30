"""One panel, end to end: pairing, the two arms, the interval, the verdict.

Nine panels, nine populations. An aspect scores only the proteins that gained in
that aspect, so nothing here ever pools across panels and nothing here reports a
number without the population it was computed over.

This module holds the per-panel driver so that
:mod:`protea.core.operations.compare_paired_panels` can stay the payload, the
provenance gate and the emissions, and so that the arithmetic can be exercised
on a ten-protein panel written by hand without a job, a session or a store.

It also holds :func:`load_side`, which builds a :class:`Side` out of an
artifacts root or the object store, and :func:`resolve_tau_index`, which turns
a declared threshold into a column of that side's grid. Both are constructors
for objects defined here rather than steps of the operation, and neither is a
payload, a provenance gate or an emission, so they sit beside what they build.
"""

from __future__ import annotations

import contextlib
import tempfile
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np

from protea.core.operations import _paired_panels_bootstrap as boot
from protea.core.operations._evaluate_prediction_set_helpers import eval_artifact_key

# The exact-path control. ``_micro`` is the function behind every published
# ``f_micro_w`` cell in this project; the vectorised curve in the bootstrap
# module is a second implementation of the same metric, and two implementations
# of one metric drift. Comparing them at the full sample makes the drift an
# error rather than a discrepancy nobody notices.
from protea.core.operations._evaluate_prediction_set_strata import _micro
from protea.core.operations._paired_panels_artifact import (
    GRID_FILENAME,
    LEGACY_FILENAME,
    NAMESPACE_TO_THREE_LETTER_CODE,
    VARIANT_ESTIMATORS,
    GridMeta,
    PanelComparabilityError,
    SettingGrid,
    ThresholdGridUnavailableError,
    assert_settings_agree,
    load_setting_grid,
    read_grid_metadata,
    require_variant,
    resolve_setting_file,
)
from protea.core.operations._paired_panels_stratum import Restriction

# The verdict and the tally live beside the panel; re-exported, since readers of
# the tally (the graph's edges) import it from here.
from protea.core.operations._paired_panels_verdict import (  # noqa: F401
    TALLY_KEYS,
    tally,
    verdict_for,
)

THREE_LETTER_CODE_TO_NAMESPACE = {code: ns for ns, code in NAMESPACE_TO_THREE_LETTER_CODE.items()}

#: The stored blob rounds to four decimals, so parity against it is checked at
#: half a unit in the last place it holds.
STORED_PARITY_ATOL = 5e-5

#: Two implementations of one metric on bit-identical inputs. Anything above a
#: few units in the last place is a real disagreement.
EXACT_PATH_ATOL = 1e-12

#: Ground-truth mass is compared RELATIVELY. The contract lets one producer
#: store the grid as float32 and another as float64, and at an IA-weighted BPO
#: mass of a few hundred the two differ by more than any absolute 1e-6, so an
#: absolute tolerance would accuse two identical ground truths of being
#: different exclusion sets.
GROUND_TRUTH_RTOL = 1e-6
GROUND_TRUTH_ATOL = 1e-9


@dataclass(frozen=True)
class PanelConfig:
    """Everything the resampler needs that is not the data."""

    alpha: float
    power: float
    n_resamples: int
    seed: int
    min_population: int
    force_percentile: bool
    #: The effect the caller came to detect. Without it a null cannot be read:
    #: see :func:`verdict_for`.
    effect_of_interest: float | None = None
    #: The column the estimator is read at, or ``None`` to re-select the
    #: operating point inside every resample. One field rather than a word
    #: beside an index: the two cannot then disagree, and every consumer of it
    #: below needs the index and not the word.
    tau_index: int | None = None
    #: Each panel's ``(arm, baseline)`` columns when each arm is read at its own
    #: declared threshold, in place of :attr:`tau_index`.
    declared: Mapping[str, tuple[int, int]] | None = None
    #: ``per_panel`` resamples each panel alone; ``simultaneous`` shares one stream.
    family: str = "per_panel"

    @property
    def operating_point(self) -> str:
        """The vocabulary word for what the columns say, never stored twice."""
        if self.tau_index is None and self.declared is None:
            return boot.RESELECTED_PER_RESAMPLE
        return boot.FIXED

    def taus(self, key: str) -> tuple[int | None, int | None]:
        """The columns panel ``key`` is read at, ``(arm, baseline)``."""
        if self.declared is None:
            return self.tau_index, self.tau_index
        if key not in self.declared:
            raise PanelComparabilityError(
                f"panel {key} has artefacts on both sides and no declared threshold on one of "
                "them; a panel is read at the threshold each arm declared for it"
            )
        return self.declared[key]


@dataclass
class Side:
    """One arm: its provenance row, where its bytes are, and its loaded grids."""

    result_id: str
    root: Path
    provenance: dict[str, Any]
    grids: dict[str, SettingGrid]

    def meta(self) -> GridMeta | None:
        for grid in self.grids.values():
            return grid.meta
        return None

    def panel(self, setting: str, namespace: str) -> boot.PanelArrays | None:
        grid = self.grids.get(setting)
        return None if grid is None else grid.panels.get(namespace)

    def stored_cell(self, setting: str, aspect: str) -> dict[str, Any]:
        """The cell the result row published for this panel; empty when it published none."""
        blob = self.provenance.get("results") or {}
        return (blob.get(setting) or {}).get(aspect) or {}

    def stored_metric(self, setting: str, aspect: str) -> float | None:
        """The published value of the estimator this side's grid composes, if any.

        Keyed by the variant read (:data:`VARIANT_ESTIMATORS`). Reading ``f_micro_w``
        for both variants set an unweighted maximum against a weighted cell.
        """
        metric = VARIANT_ESTIMATORS[self.grids[setting].variant]
        value = self.stored_cell(setting, aspect).get(metric)
        return None if value is None else float(value)


def resolve_tau_index(
    sides: tuple[Side, Side], operating_point: str, declared_tau: float | None
) -> int | None:
    """A declared threshold becomes a column here, once, or the run refuses.

    Here and nowhere else, so everything downstream carries the index rather
    than the float and no second site can re-derive it differently.

    One index serves both arms and every setting because ``tau_grid`` is a
    semantic comparability key: by the time this is called the artefact gates
    have already refused two sides, or two settings of one side, that declare
    different grids. Reading the grid off ``sides[0]`` is therefore a choice of
    which copy to read and not a choice of which grid to use.
    """
    if operating_point != boot.FIXED:
        return None
    meta = sides[0].meta()
    if meta is None:  # pragma: no cover - a side with no grid is refused earlier
        raise PanelComparabilityError(
            f"evaluation result {sides[0].result_id} declares no threshold grid, so a fixed "
            f"operating point at tau {declared_tau} cannot be resolved to a column"
        )
    return meta.tau_index(float(declared_tau or 0.0))


def _fetch_from_store(
    store: Any, result_id: str, settings: tuple[str, ...], root: Path
) -> list[str]:
    """Pull each setting's grid file from ``store``, and the legacy one only without it.

    Returns the settings a file was found for, in ``settings``' order. The
    legacy table is fetched so a refusal can read "found the single-threshold
    table" rather than "found nothing", which are different problems with
    different fixes. It is fetched second and only on that path: every
    evaluation result in the store has one, and downloading it beside a grid
    file that supersedes it is a transfer per setting per run to support a
    refusal that cannot be raised.
    """
    found: list[str] = []
    for setting in settings:
        for name in (GRID_FILENAME, LEGACY_FILENAME):
            key = eval_artifact_key(uuid.UUID(result_id), f"{setting}/{name}")
            if not store.exists(key):
                continue
            target = root / setting
            target.mkdir(parents=True, exist_ok=True)
            (target / name).write_bytes(store.get(key))
            found.append(setting)
            break
    return found


def load_side(
    result_id: str,
    local_root: str | None,
    provenance: dict[str, Any],
    stack: contextlib.ExitStack,
    spec: tuple[tuple[str, ...], str],
    *,
    accept_flat_grid: bool = False,
) -> Side:
    """Resolve where one arm's bytes are, then read and gate every setting.

    ``accept_flat_grid`` is passed to :func:`load_setting_grid`. Only
    ``compare_paired_panels`` passes it, and it decides what a flat side is read for.
    """
    settings, variant = spec
    if local_root:
        root = Path(local_root)
        if not root.is_dir():
            raise ThresholdGridUnavailableError(
                f"evaluation result {result_id}: artifacts_root {str(root)!r} is not a "
                "directory. A root that does not exist resolves every setting to an absence "
                "and would return a successful job with nine nulls, which is "
                "indistinguishable from a comparison whose artefacts were never produced."
            )
    else:
        from protea.infrastructure.settings import load_settings
        from protea.infrastructure.storage.factory import get_artifact_store

        root = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="protea_panels_")))
        store = get_artifact_store(load_settings(Path(__file__).resolve().parents[3]))
        _fetch_from_store(store, result_id, settings, root)
    grids: dict[str, SettingGrid] = {}
    for setting in settings:
        path = resolve_setting_file(root, setting, result_id=result_id)
        if path is None:
            continue
        meta = read_grid_metadata(path, setting, result_id=result_id)
        require_variant(meta, variant, result_id=result_id)
        grids[setting] = load_setting_grid(
            path, meta, variant=variant, result_id=result_id, accept_flat_grid=accept_flat_grid
        )
    if not grids:
        raise ThresholdGridUnavailableError(
            f"evaluation result {result_id}: no {GRID_FILENAME} was found for any of the "
            f"requested settings {list(settings)} under "
            f"{str(root) if local_root else 'the artifact store'}. Nothing was read, so every "
            "panel would report a null and the job would succeed: a mis-typed root, an "
            "upload that never happened and a comparison of two real systems would all look "
            "the same in the job list. Refusing and naming the precondition instead."
        )
    assert_settings_agree(result_id, {name: grid.meta for name, grid in grids.items()})
    return Side(result_id, root, provenance, grids)


def population_stats(
    a: boot.PanelArrays, b: boot.PanelArrays, rule: str
) -> dict[str, Any]:
    """What the two arms share, always reported, whatever is decided about it."""
    set_a, set_b = set(a.accessions), set(b.accessions)
    shared = sorted(set_a & set_b)
    union = len(set_a | set_b)
    return {
        "population_rule": rule,
        "n_paired": len(shared),
        "n_only_a": len(set_a - set_b),
        "n_only_b": len(set_b - set_a),
        "jaccard": (len(shared) / union) if union else 1.0,
    }


def population_refusal(
    a: boot.PanelArrays,
    b: boot.PanelArrays,
    stats: dict[str, Any],
    rule: str,
    min_jaccard: float,
) -> tuple[str, str] | None:
    """``(reason, message)`` when this panel's two populations are not one, else None.

    Returned rather than raised. A population shift is a property of ONE panel,
    and raising took the other eight down with it, including panels that were
    perfectly paired; the only remedy was to loosen the global threshold, which
    is worse than degrading the panel that has the problem. The refusal is still
    a refusal: the panel reports no delta, no interval and no verdict, and the
    caller emits it at error level.

    Zero overlap is the loudest case, not the quietest. It was previously the
    single population state that did NOT refuse, landing in an empty panel
    beside a genuinely absent artefact, and it is the strongest possible
    evidence of an identifier-space bug: isoform suffixes on one side, entry
    names against accessions, a version suffix written by one producer.
    """
    set_a, set_b = set(a.accessions), set(b.accessions)
    if rule == "require_identical" and (stats["n_only_a"] or stats["n_only_b"]):
        return (
            "population_not_identical",
            f"population_rule=require_identical: {stats['n_only_a']} proteins only in A and "
            f"{stats['n_only_b']} only in B; examples {sorted(set_a - set_b)[:20]} and "
            f"{sorted(set_b - set_a)[:20]}",
        )
    if not stats["n_paired"]:
        return (
            "population_disjoint",
            f"the two arms share no protein at all on this panel: {a.n} accessions against "
            f"{b.n}, examples {sorted(set_a)[:5]} and {sorted(set_b)[:5]}. Two systems "
            "evaluated on the same frame do not have disjoint populations, so this is an "
            "identifier-space difference (isoform suffixes, entry names against accessions, "
            "a version suffix on one side) and not a result",
        )
    if stats["jaccard"] < min_jaccard:
        return (
            "population_overlap_below_floor",
            f"the two arms share only {stats['jaccard']:.3f} of their proteins on this panel, "
            f"below min_jaccard={min_jaccard}; that is a population difference arriving "
            "dressed as a method difference",
        )
    return None


def align(
    a: boot.PanelArrays, b: boot.PanelArrays
) -> tuple[boot.PanelArrays, boot.PanelArrays]:
    """One protein set for both arms, in one order.

    Union with zeros is not offered. Crediting a system with an empty prediction
    on a protein it was never asked about changes the number that system scores,
    so its own published cell would stop being recoverable from the comparison,
    and a difference in evaluation-set membership would arrive dressed as a
    difference in method.
    """
    shared = sorted(set(a.accessions) & set(b.accessions))
    index_a = {acc: i for i, acc in enumerate(a.accessions)}
    index_b = {acc: i for i, acc in enumerate(b.accessions)}
    order_a = np.array([index_a[acc] for acc in shared], dtype=np.int64)
    order_b = np.array([index_b[acc] for acc in shared], dtype=np.int64)
    return a.take(order_a), b.take(order_b)


def assert_same_ground_truth(a: boot.PanelArrays, b: boot.PanelArrays, panel: str) -> None:
    """``g_i`` is a property of the reference, so the two arms must agree on it.

    Compared relatively rather than absolutely: see :data:`GROUND_TRUTH_RTOL`.
    """
    if a.n and bool(
        np.any(
            np.abs(a.n_gt - b.n_gt)
            > GROUND_TRUTH_ATOL + GROUND_TRUTH_RTOL * np.abs(b.n_gt)
        )
    ):
        raise PanelComparabilityError(
            f"panel {panel}: the two arms carry different ground-truth mass for the same "
            "proteins, so they were scored against different ground truth or different "
            "exclusion sets and are not comparable, whatever their metadata says"
        )


def exact_path_control(arrays: boot.PanelArrays, op: boot.OperatingPoint) -> None:
    cell = _micro(
        float(arrays.tp[:, op.tau_index].sum()),
        float(arrays.pred[:, op.tau_index].sum()),
        float(arrays.n_gt.sum()),
        arrays.n,
    )
    if abs(cell.f_micro_w - op.value) > EXACT_PATH_ATOL:
        raise PanelComparabilityError(
            f"the vectorised panel estimator reads {op.value!r} where _evaluate_prediction_set_strata._micro, "
            f"the function behind every published f_micro_w cell, reads {cell.f_micro_w!r}. "
            "Two implementations of one metric have drifted; refusing rather than reporting "
            "an interval around a number the rest of the platform would not reproduce."
        )


def estimator_parity(
    curve_own: np.ndarray, stored: float | None, metric: str = "f_micro_w"
) -> bool | None:
    """Do these components describe the run that published that cell (``metric``).

    Always against the MAXIMUM over the grid, whatever operating point the
    caller declared for the comparison itself. The stored cell is an Fmax
    number: it was published at the threshold that maximised the panel, so
    under a fixed operating point the reported estimate is a different quantity
    from it by construction and is expected to sit below it. Comparing the two
    would turn this control into a guaranteed refusal of every fixed-tau
    comparison; dropping it instead would retire the guard whose absence let a
    wrong-tau slice sit unnoticed on exactly the runs that declare a tau.
    Recomposing the maximum costs one argmax over a curve already in hand and
    keeps the control answering its own question rather than a new one.

    ``None`` when the result row carries no cell for this panel, which is a
    third state and not a pass: nothing was checked. A flat side's panel that
    predicts anything never reaches it (``_paired_panels_flat`` refuses it).

    ALWAYS OVER THE WHOLE PANEL, never over a stratum. The stored cell was
    published over the whole population, so recomposing a restricted population
    and comparing it against that cell asks whether a part equals the whole, and
    every restricted comparison would refuse -- which is what happened the first
    time a length band was asked for on real data: 0.052507 recomposed against
    0.0433 stored. The control asks whether an artefact recomposes to the number
    published from it. That is a property of the artefact, not of the population
    a later caller chose to look at, so the caller passes the unrestricted arrays
    here while every reported number follows the restriction.
    """
    if stored is None:
        return None
    published = boot.select_operating_point(curve_own)
    if abs(published.value - stored) > STORED_PARITY_ATOL:
        raise PanelComparabilityError(
            f"recomposing the panel from the grid artefact gives {published.value:.6f} at "
            f"its best threshold, where the evaluation result stores {metric} {stored:.4f}. The "
            "components and the published number do not describe the same run; refusing "
            "before any resampling, because this is the guard whose absence let a "
            "wrong-tau slice sit unnoticed."
        )
    return True


def arm_block(
    shared: boot.PanelArrays,
    own: boot.PanelArrays,
    grid: SettingGrid,
    stored: float | None,
    tau_index: int | None,
    parity_from: boot.PanelArrays | None = None,
) -> tuple[boot.OperatingPoint, dict[str, Any]]:
    """One arm's numbers, on the paired population and on its own, from its setting's ``grid``.

    Both are carried because the delta is defined on the intersection while the
    published marginal is over each system's own coverage. Printing only the
    paired estimate would put a number in a table that does not match the one
    already published under the same panel name, which is a plausible number
    over the wrong population.

    ``tau_index`` is the caller's operating point and governs every number
    reported here. It does not govern :func:`estimator_parity`, which explains
    there why it cannot.

    ``parity_from`` is the arm's whole panel under a restriction, and ``None``
    without one; :func:`estimator_parity` says why it cannot be the stratum.
    """
    curve_shared = boot.panel_curve(shared)
    curve_own = boot.panel_curve(own)
    op_shared = boot.operating_point(curve_shared, tau_index)
    op_own = boot.operating_point(curve_own, tau_index)
    exact_path_control(shared, op_shared)
    exact_path_control(own, op_own)
    curve_parity = curve_own if parity_from is None else boot.panel_curve(parity_from)
    parity = estimator_parity(curve_parity, stored, VARIANT_ESTIMATORS[grid.variant])
    scored = int(np.count_nonzero(shared.pred[:, op_shared.tau_index] > 0.0))
    scored_own = int(np.count_nonzero(own.pred[:, op_own.tau_index] > 0.0))
    return op_shared, {
        "estimate": float(op_shared.value),
        "tau": float(grid.meta.tau_grid[op_shared.tau_index]),
        "tau_index": op_shared.tau_index,
        "tau_star_tied": op_shared.tied,
        "n_tau_at_max": op_shared.n_tau_at_max,
        "estimate_own_population": float(op_own.value),
        "tau_own_population": float(grid.meta.tau_grid[op_own.tau_index]),
        "n_own": own.n,
        # The rows of the artefact ARE the proteins cafaeval scored, so the
        # coverage that sits beside every published cell is recoverable here
        # rather than being an unstated part of the frame. It is reported at the
        # selected tau because it moves with tau, which is the property this
        # project has already been burned by.
        "n_scored_at_tau": scored,
        "coverage_at_tau": (scored / shared.n) if shared.n else None,
        "n_scored_own_population": scored_own,
        "coverage_own_population": (scored_own / own.n) if own.n else None,
        "population_shift": float(op_shared.value - op_own.value),
        "stored_metric": stored,
        "estimator_parity_checked": parity,
        "silent": bool(float(shared.pred.sum()) == 0.0),
    }


def empty_panel(stats: dict[str, Any], reason: str, status: str) -> dict[str, Any]:
    """A panel that was not measured is a different fact from one that scored zero.

    Every number is null rather than zero, on purpose: one of the two is a real
    result, and writing zero for the other makes them indistinguishable.
    """
    return {
        **stats,
        "status": status,
        "verdict": "not_computed",
        "reason": reason,
        "message": None,
        "reportable": False,
        "a": None,
        "b": None,
        "delta": None,
        "ci_low": None,
        "ci_high": None,
        "interval_method": None,
        "interval_fallback_reason": None,
        "minimum_detectable_effect": None,
        "effect_of_interest": None,
        "excludes_zero": False,
        "arm_silent": None,
        "resolves": False,
        "underpowered": True,
        "diagnostics": {},
    }


def refused_panel(stats: dict[str, Any], reason: str, message: str) -> dict[str, Any]:
    """A panel whose precondition failed, named, with the other eight left alone.

    Status ``refused`` rather than ``empty``: the artefact was there and was
    read, and what failed is a stated precondition on the two populations. The
    caller emits this at error level, so the run cannot pass for clean.
    """
    return {**empty_panel(stats, reason, "refused"), "message": message}


def _diagnostics(
    draws: boot.Draws,
    interval: boot.Interval,
    mde: boot.DetectableEffect,
    ops: tuple[boot.OperatingPoint, boot.OperatingPoint],
) -> dict[str, Any]:
    return {
        "z0": interval.z0,
        "acceleration": interval.acceleration,
        "bootstrap_sd": float(draws.deltas.std(ddof=1)),
        "bootstrap_skew": boot.skewness(draws.deltas),
        "mde_positive": mde.positive,
        "mde_negative": mde.negative,
        "mde_basis": mde.basis,
        "mde_reason": mde.reason,
        "tau_a_switched_fraction": boot.switched_fraction(draws.a_tau_index, ops[0].tau_index),
        "tau_b_switched_fraction": boot.switched_fraction(draws.b_tau_index, ops[1].tau_index),
        "tau_a_distinct": int(np.unique(draws.a_tau_index).size),
        "tau_b_distinct": int(np.unique(draws.b_tau_index).size),
    }


def resampled_block(
    draws: boot.Draws,
    interval: boot.Interval,
    cfg: PanelConfig,
    ops: tuple[boot.OperatingPoint, boot.OperatingPoint],
) -> dict[str, Any]:
    """What a resampled panel reports: its delta, interval, detectable effect and diagnostics.

    One shape for both families, so a reader of a panel never asks how it was
    resampled; the simultaneous family adds its bounds' Monte Carlo errors.
    """
    delta = float(ops[0].value - ops[1].value)
    mde = boot.minimum_detectable_effect(draws.deltas, delta, interval, power=cfg.power)
    return {
        "delta": delta,
        "ci_low": interval.low,
        "ci_high": interval.high,
        "interval_method": interval.method,
        "interval_fallback_reason": interval.fallback_reason,
        "minimum_detectable_effect": mde.mde,
        "effect_of_interest": cfg.effect_of_interest,
        "excludes_zero": interval.excludes_zero(),
        "diagnostics": _diagnostics(draws, interval, mde, ops),
    }


def resample(
    a: boot.PanelArrays,
    b: boot.PanelArrays,
    cfg: PanelConfig,
    ops: tuple[boot.OperatingPoint, boot.OperatingPoint],
    panel_index: int,
    taus: boot.TauIndex = None,
) -> dict[str, Any]:
    """The bootstrap, the interval and the MDE for one aligned panel, resampled alone.

    The seed is spawned from the panel's canonical index rather than taken in
    sequence, so a run over three panels and a run over nine give the same
    numbers for the panels they share, whatever order they were requested in.
    ``taus`` are the panel's columns (:meth:`PanelConfig.taus`); None reads
    ``cfg.tau_index`` for both arms.
    """
    columns = (cfg.tau_index, cfg.tau_index) if taus is None else taus
    delta = float(ops[0].value - ops[1].value)
    seed = np.random.SeedSequence(cfg.seed, spawn_key=(panel_index,))
    draws = boot.paired_bootstrap(a, b, n_resamples=cfg.n_resamples, seed=seed, tau_index=columns)
    jack = boot.jackknife_deltas(a, b, tau_index=columns)
    interval = boot.build_interval(
        draws.deltas, delta, jack, alpha=cfg.alpha, force_percentile=cfg.force_percentile
    )
    return resampled_block(draws, interval, cfg, ops)


def absent_stats(rule: tuple[str, float]) -> dict[str, Any]:
    return {"population_rule": rule[0], "n_paired": 0, "n_only_a": 0, "n_only_b": 0, "jaccard": 0.0}


def _arms(
    sides: tuple[Side, Side], key: str, aligned: tuple[boot.PanelArrays, boot.PanelArrays],
    raw: tuple[boot.PanelArrays, boot.PanelArrays],
    taus: tuple[int | None, int | None],
    whole: tuple[boot.PanelArrays, boot.PanelArrays] | None = None,
) -> tuple[tuple[boot.OperatingPoint, boot.OperatingPoint], dict[str, Any], dict[str, Any]]:
    """Both arms' blocks. ``whole`` is the unrestricted pair, when there is one.

    It exists only for the parity control, which asks whether an artefact
    recomposes to the cell published from it. Every other number here follows
    the restriction.
    """
    setting, aspect = key.split(":")
    op_a, block_a = arm_block(
        aligned[0],
        raw[0],
        sides[0].grids[setting],
        sides[0].stored_metric(setting, aspect),
        taus[0],
        None if whole is None else whole[0],
    )
    op_b, block_b = arm_block(
        aligned[1],
        raw[1],
        sides[1].grids[setting],
        sides[1].stored_metric(setting, aspect),
        taus[1],
        None if whole is None else whole[1],
    )
    return (op_a, op_b), block_a, block_b


def restrict(arrays: boot.PanelArrays, keep: frozenset[str]) -> boot.PanelArrays:
    """The panel narrowed to the accessions in ``keep``, order preserved.

    Applied BEFORE the population statistics rather than after, so that the
    Jaccard overlap, ``n_paired`` and every refusal downstream all describe the
    restricted population. Restricting afterwards would report a stratum's
    delta beside the whole panel's population counts, and the two would be read
    as one fact.
    """
    order = np.array(
        [i for i, acc in enumerate(arrays.accessions) if acc in keep], dtype=np.int64
    )
    return arrays.take(order)


def _raw_pair(
    sides: tuple[Side, Side],
    key: str,
    narrow: Restriction | None,
) -> tuple[boot.PanelArrays, boot.PanelArrays, tuple[boot.PanelArrays, boot.PanelArrays] | None] | str:
    """Both arms' arrays, narrowed if asked, the whole pair beside them, or WHY there are none.

    The unrestricted pair travels back because the parity control needs it: the
    stored cell was published over the whole population, so a stratum recomposed
    and compared against it asks whether a part equals the whole.

    The two ways of having nothing are returned as different strings rather than
    as one empty result. An artefact that was never written and a stratum that
    holds no protein both leave zero rows to resample, but the first is a run
    that did not happen and the second is a population that does not exist, and
    the actions they call for are not the same.
    """
    setting, aspect = key.split(":")
    namespace = THREE_LETTER_CODE_TO_NAMESPACE[aspect]
    raw_a, raw_b = sides[0].panel(setting, namespace), sides[1].panel(setting, namespace)
    if raw_a is None or raw_b is None:
        return "artefact_absent_for_panel"
    if narrow is None:
        return raw_a, raw_b, None
    kept_a, kept_b = restrict(raw_a, narrow.keep), restrict(raw_b, narrow.keep)
    if not (kept_a.n and kept_b.n):
        return "stratum_empty_for_panel"
    return kept_a, kept_b, (raw_a, raw_b)


def _below_floor(
    stats: dict[str, Any],
    block_a: dict[str, Any],
    block_b: dict[str, Any],
    delta: float,
    arm_silent: str | None,
) -> dict[str, Any]:
    """Computed, and unresolvable -- which is not the same fact as never read.

    A panel with fewer than two paired proteins has a delta and cannot have an
    interval. The verdict says "not resolved" and the tally counts it among the
    panels that could not answer, rather than among the panels that were not
    asked; folding the two together would let a missing artefact hide inside a
    thin stratum.
    """
    return {
        **empty_panel(stats, "population_below_bootstrap_floor", "unresolvable"),
        "verdict": "not_resolved",
        "a": block_a,
        "b": block_b,
        "delta": delta,
        "arm_silent": arm_silent,
    }


@dataclass(frozen=True)
class PreparedPanel:
    """A paired panel with its arms read, before it is resampled."""

    key: str
    stats: dict[str, Any]
    arms: tuple[boot.PanelArrays, boot.PanelArrays]
    ops: tuple[boot.OperatingPoint, boot.OperatingPoint]
    blocks: tuple[dict[str, Any], dict[str, Any]]
    arm_silent: str | None
    taus: tuple[int | None, int | None]


def prepare_panel(
    sides: tuple[Side, Side],
    key: str,
    cfg: PanelConfig,
    rule: tuple[str, float],
    narrow: Restriction | None = None,
) -> PreparedPanel | dict[str, Any]:
    """A panel up to its resample, or its finished answer when it cannot be resampled.

    The finished answers are the refusals to answer: an absent artefact, an
    empty stratum, a refused population, a panel below the bootstrap floor.
    """
    reported = narrow.label if narrow else key
    raw = _raw_pair(sides, key, narrow)
    if isinstance(raw, str):
        return empty_panel({"panel": reported, **absent_stats(rule)}, raw, "empty")
    raw_a, raw_b, whole = raw
    stats = {"panel": reported, **population_stats(raw_a, raw_b, rule[0])}
    refusal = population_refusal(raw_a, raw_b, stats, rule[0], rule[1])
    if refusal is not None:
        return refused_panel(stats, *refusal)
    a, b = align(raw_a, raw_b)
    # Assert the population, never infer it from a count reported elsewhere.
    if not (a.n == b.n == stats["n_paired"]):
        raise PanelComparabilityError(
            f"panel {reported}: declared {stats['n_paired']} paired proteins but the arrays hold "
            f"{a.n} and {b.n}; the number and the population it is over have come apart"
        )
    assert_same_ground_truth(a, b, reported)
    taus = cfg.taus(key)
    ops, block_a, block_b = _arms(sides, key, (a, b), (raw_a, raw_b), taus, whole)
    delta = float(ops[0].value - ops[1].value)
    silent = [n for n, blk in (("A", block_a), ("B", block_b)) if blk["silent"]]
    arm_silent = silent[0] if len(silent) == 1 else None
    if a.n < 2:
        return _below_floor(stats, block_a, block_b, delta, arm_silent)
    return PreparedPanel(reported, stats, (a, b), ops, (block_a, block_b), arm_silent, taus)


def finish_panel(
    prepared: PreparedPanel, cfg: PanelConfig, resampled: dict[str, Any]
) -> dict[str, Any]:
    """A prepared panel with its resample, read into a status and a verdict."""
    panel: dict[str, Any] = {
        **prepared.stats,
        "a": prepared.blocks[0],
        "b": prepared.blocks[1],
        # A system that predicts nothing genuinely scores zero, and the
        # difference against it is a real difference. The arm is named, not
        # dropped and not treated as missing data.
        "arm_silent": prepared.arm_silent,
        "reportable": prepared.arms[0].n >= cfg.min_population,
        "reason": None,
        "message": None,
        **resampled,
    }
    panel["status"], panel["verdict"] = verdict_for(panel)
    panel["resolves"] = panel["verdict"] in ("a_greater", "b_greater")
    panel["underpowered"] = panel["status"] == "underpowered"
    return panel


def panel_result(
    sides: tuple[Side, Side],
    key: str,
    cfg: PanelConfig,
    index: int,
    rule: tuple[str, float],
    narrow: Restriction | None = None,
) -> dict[str, Any]:
    """One panel's whole answer, resampled alone, including the answers that are refusals.

    ``narrow`` restricts the paired population to one stratum and carries the
    name that restriction is reported under. ``None`` is the whole panel.
    """
    prepared = prepare_panel(sides, key, cfg, rule, narrow)
    if isinstance(prepared, dict):
        return prepared
    a, b = prepared.arms
    return finish_panel(prepared, cfg, resample(a, b, cfg, prepared.ops, index, prepared.taus))
