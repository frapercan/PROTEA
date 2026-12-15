"""The masks' calibration of one cut, composed from the laboratory's pieces (``calibrate_v1``).

The pieces are :mod:`protea.core.world_model.examples.calibration`; this is their order, as
the laboratory's ``calibrate_v1`` ran them (``fit/sampler.py``, sf-jepa ``e2ea695``), over the
pseudo-gains of the cut's rebuilt past (``earlier_states.parquet``) instead of the real gains
of an earlier transition:

1. the members' pseudo-gains by kind give the no, limited and partial knowledge shares
   (:func:`~protea.core.world_model.examples.calibration.mask_shares`), and the members with a
   partial-knowledge gain are the gain pool, drawn with the share
   :data:`~protea.core.world_model.examples.calibration.GAIN_MIX`;
2. per aspect, the size rate lambda of the grid whose simulated partial-knowledge target
   sizes are nearest the real ones (Kolmogorov-Smirnov,
   :func:`~protea.core.world_model.examples.calibration.fit_lambda`);
3. an aspect whose best distance is at or above
   :data:`~protea.core.world_model.examples.calibration.LAMBDA_KS_MAX` falls back to the
   empirical hide table when the table's simulated sizes, re-measured the same way, lie
   nearer;
4. the anchors' gap table from the real deepenings;
5. the kind draw compensated for the partial-to-limited relabel is the example builder's own
   (``compensate_relabel``), recorded with its relabel rate.

Nothing here reads a label after the cut: the pseudo-gains are the cut's own state against
its own past. The calibration is the same for every fit of the cut (the inner fits, the fold
models and the full model) and is recorded in the bundle's document.

**A past with removals.** The form ``presence`` of the export reads the past from a real
snapshot about three years before the cut and does not intersect it with the cut's state
(section 9.2 of the knowledge-state data model), so the past may hold pairs the cut lost. A
gain's kind reads that past as it was, as the platform's truth classifies a window's start;
the known part of a partial-knowledge gainer is the past still held at the cut, the part of
the cut's state the gain was added to
(:func:`~protea.core.world_model.examples.calibration.gain_categories`); and the removals are
counted apart in the record (``removals``: pairs and proteins), never calibrated on, under a
rule that names the presence past and its arm (:func:`named_past`). A past inside the cut's
state, as the arm ``held_at_cut`` reads it, has none; the form ``dates``'s record is the one
it always was, with no ``removals``.
"""

from __future__ import annotations

import dataclasses
from typing import Any

import numpy as np

from protea.core.world_model.examples import calibration as pieces
from protea.core.world_model.examples.batches import ExampleBuilder, ExampleConfig, ExampleInputs
from protea.core.world_model.examples.graph import GraphArrays

#: The partial-knowledge masks each lambda's sizes are simulated from.
SIMULATED_MASKS = 100_000


def _builder(
    inputs: ExampleInputs, config: ExampleConfig, cut: int, compensate: bool
) -> ExampleBuilder:
    return ExampleBuilder(
        inputs, dataclasses.replace(config, compensate_relabel=compensate), cut, "fit"
    )


def _aspect(
    gains: pieces.PseudoGains,
    graph: GraphArrays,
    a: int,
    builders: tuple[ExampleBuilder, ExampleBuilder],
    simulated: int,
) -> tuple[float | None, bool, dict[str, Any]]:
    """One aspect's size rate (None without a partial gainer), whether it falls back to the
    hide table, and the record; ``builders`` simulate by lambda and by the table."""
    measuring, tabled = builders
    seed = measuring.config.seed
    real = gains.partial_sizes(a, graph.aspect)
    if not len(real):
        return None, False, {"partial_gainers": 0, "rule": "no partial gainer: the default"}
    curve: dict[float, float] = {}
    best, distance = pieces.fit_lambda(
        lambda x: measuring.simulate_partial_sizes(a, x, simulated, seed), real, curve=curve
    )
    table_distance, use = None, False
    if distance >= pieces.LAMBDA_KS_MAX:
        sizes = tabled.simulate_partial_sizes(a, None, simulated, seed, use_table=True)
        table_distance = pieces.ks_statistic(sizes, real)
        use = table_distance < distance
    return (
        best,
        use,
        {
            "partial_gainers": len(real),
            "distance": distance,
            "curve": {str(k): v for k, v in sorted(curve.items())},
            "table_distance": table_distance,
            "uses_hide_table": use,
        },
    )


def calibrate(
    inputs: ExampleInputs,
    config: ExampleConfig,
    graph: GraphArrays,
    pairs: tuple[tuple[np.ndarray, np.ndarray], tuple[np.ndarray, np.ndarray]],
    cut: int,
    simulated: int = SIMULATED_MASKS,
) -> tuple[ExampleConfig, np.ndarray, dict[str, Any]]:
    """The calibrated example configuration, the gain pool and the record.

    ``inputs`` are the members' (the ``fit`` partition, every member); ``pairs`` the members'
    closed pairs at the cut and in the rebuilt past.
    """
    current, earlier = pairs
    m = inputs.table.m
    gains = pieces.gain_categories(current, earlier, graph, m)
    counts = gains.counts()
    pool = gains.pool()
    shares = pieces.mask_shares([counts])
    mix = pieces.GAIN_MIX if len(pool) else 0.0
    base = dataclasses.replace(config, shares=shares, gain_mix=mix)
    pooled = dataclasses.replace(inputs, gain_pool=pool)
    measuring = _builder(pooled, base, cut, compensate=False)
    tables = [
        pieces.hide_table_probabilities(pieces.hide_table_counts(gains, graph, a)) for a in range(3)
    ]
    with_tables = dataclasses.replace(
        base, hide_table=tuple(tables), hide_table_aspects=(True, True, True)
    )
    tabled = _builder(pooled, with_tables, cut, compensate=False)
    lam, uses_table, aspects = [], [], []
    for a in range(3):
        rate, use, record = _aspect(gains, graph, a, (measuring, tabled), simulated)
        lam.append(float(config.lam[a]) if rate is None else rate)
        uses_table.append(use)
        aspects.append(record | {"lambda": lam[-1]})
    gaps = pieces.anchor_gap_table(pieces.deepening_gaps(gains, graph))
    calibrated = dataclasses.replace(
        base,
        lam=(lam[0], lam[1], lam[2]),
        hide_table=tuple(tables),
        hide_table_aspects=(uses_table[0], uses_table[1], uses_table[2]),
        anchor_gaps=gaps,
    )
    final = _builder(pooled, calibrated, cut, compensate=calibrated.compensate_relabel)
    record = {
        "rule": "calibrate_v1 over the rebuilt past's pseudo-gains",
        "pseudo_gainers": {k: n for k, n in zip(("no", "limited", "partial"), counts, strict=True)},
        "shares": list(shares),
        "gain_pool": len(pool),
        "gain_mix": mix,
        "simulated_masks": int(simulated),
        "lambda_ks_max": pieces.LAMBDA_KS_MAX,
        "aspects": {k: a for k, a in zip(("P", "F", "C"), aspects, strict=True)},
        "anchor_gaps": gaps is not None,
        "relabel_rate": float(final.relabel_rate),
        "draw_shares": [float(x) for x in final.draw_shares.cpu().tolist()],
    }
    return calibrated, pool, record


def named_past(
    record: dict[str, Any],
    past: str,
    pairs: tuple[tuple[np.ndarray, np.ndarray], tuple[np.ndarray, np.ndarray]],
    graph: GraphArrays,
) -> dict[str, Any]:
    """A calibration record over the presence past's arm ``past``: its rule names the past,
    and the earlier pairs the cut no longer holds are counted apart (``removals``)."""
    current, earlier = pairs
    named = dict(record)
    named["rule"] = f"calibrate_v1 over the presence past's real gains ({past})"
    named["removals"] = pieces.removal_counts(current, earlier, graph)
    return named


__all__ = ["SIMULATED_MASKS", "calibrate", "named_past"]
