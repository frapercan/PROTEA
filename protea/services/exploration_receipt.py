"""The receipt of an exploration, computed from rows and never written by hand (ADR-D55).

It is computed while the arms are chosen and again in the report, and what no
row records says ``not recorded`` rather than a guess. This first version has
the four layers that existing rows already answer:

* **method**: whether the two arms differ in exactly the declared axis, by the
  gate ``compare_paired_panels`` applies (:func:`protea.core.method_seal.assert_gate`),
  directly or through the readings the arms are, as the rules' ``method_gate`` says;
* **recipe**: each arm's embedding config, its identity fields compared field
  by field, and whether each id is the one its own recipe derives;
* **frame**: the frame digest of every linked result, and whether they agree;
* **scale**: the cells whose F maximum sits at an edge of the thresholds, from
  the ``maxima`` each result records, and the reading its scores were taken in.
  When the rules declare ``operating_point: fixed`` the comparisons are read at
  declared thresholds, so what blocks is a deciding cell whose declared threshold
  is the grid's first or last element, and the maxima are reported.

Population, coverage and execution need machinery of their own and say
``not recorded`` until it exists.

Every read goes through a primary key or an indexed foreign key, a handful of
rows per exploration.
"""

from __future__ import annotations

import uuid
from collections import defaultdict
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.orm import Session

from protea.core.declared_coverage import listed_outside
from protea.core.embedding_identity import IDENTITY_FIELDS, derive_embedding_config_id
from protea.core.method_seal import CrossedMethodAxes, GateSide, assert_gate, method_identity
from protea.core.operations._paired_panels_bootstrap import FIXED
from protea.core.operations._paired_panels_method import gate_sides
from protea.infrastructure.orm.models.annotation.evaluation_result import EvaluationResult
from protea.infrastructure.orm.models.exploration.exploration import Exploration
from protea.infrastructure.orm.models.exploration.exploration_link import ExplorationLink
from protea.infrastructure.orm.models.job import JobEvent

__all__ = [
    "CONFIG_SQL",
    "NOT_RECORDED",
    "arm_rows",
    "comparisons",
    "compute",
    "declared_at_edge",
    "launch_blockers",
    "method_layer",
    "read_row",
]

NOT_RECORDED = "not recorded"

_PREDICTION_SET_SQL = text("SELECT * FROM prediction_set WHERE id = CAST(:id AS uuid)")
CONFIG_SQL = text("SELECT * FROM embedding_config WHERE id = CAST(:id AS uuid)")
_READING_SQL = text(
    "SELECT COALESCE(payload ->> 'score_reading', 'raw') FROM job WHERE id = CAST(:id AS uuid)"
)


def _arm_sets(session: Session, exploration: Exploration) -> dict[str, list[uuid.UUID]]:
    """The prediction sets linked as arms, by arm name, in the order they were linked."""
    rows = session.execute(
        select(ExplorationLink.arm, ExplorationLink.prediction_set_id)
        .where(
            ExplorationLink.exploration_id == exploration.id,
            ExplorationLink.role == "arm",
            ExplorationLink.prediction_set_id.is_not(None),
        )
        .order_by(ExplorationLink.created_at, ExplorationLink.id)
    ).all()
    arms: dict[str, list[uuid.UUID]] = defaultdict(list)
    for arm, pset in rows:
        arms[arm or str(pset)].append(pset)
    return dict(arms)


def read_row(session: Session, sql: Any, ident: Any) -> dict[str, Any] | None:
    found = session.execute(sql, {"id": str(ident)}).mappings().first()
    return dict(found) if found is not None else None


def method_layer(
    kind: str, axis: list[str], sides: dict[str, GateSide], gate: str = "direct"
) -> dict[str, Any]:
    """Whether two arms differ in exactly the declared axis, held through ``gate``.

    ``one_axis`` is held to the gate ``compare_paired_panels`` applies, the one
    function :func:`protea.core.method_seal.assert_gate`, so an exploration and a
    comparison of one pair cannot disagree: ``direct`` compares the two sets, and
    ``through_reading`` the two readings and then their inputs. It reports
    ``crossed`` when the arms differ in more, or fewer, fields than the axis.
    ``full_method`` and ``instrument`` are not refused: the fields that differ are
    listed, which is what marks a full method as attributable to no component.
    """
    if len(sides) != 2:
        return {
            "status": NOT_RECORDED,
            "detail": f"the seal compares two arms with a prediction set each; {len(sides)} linked",
        }
    (name_a, a), (name_b, b) = sides.items()
    if kind == "one_axis":
        try:
            held = assert_gate(gate, axis, a, b)
        except CrossedMethodAxes as exc:
            return {"status": "crossed", "gate": gate, "axis": axis, "detail": str(exc)}
        return {"status": "one axis", "gate": gate, "axis": list(held)}
    try:
        ids = (method_identity(a.row, name=name_a), method_identity(b.row, name=name_b))
    except CrossedMethodAxes as exc:
        return {"status": "unreadable", "detail": str(exc)}
    return {
        "status": kind.replace("_", " "),
        "differs_in": sorted(k for k in ids[0] if ids[0][k] != ids[1][k]),
    }


def _reproduced(config: dict[str, Any]) -> str:
    """How the config's id is reproduced: by its recipe, by its name, or not at all."""
    from protea.core.operations.register_ingested_method import config_id_for

    live = uuid.UUID(str(config["id"]))
    if derive_embedding_config_id({f: config[f] for f in IDENTITY_FIELDS}) == live:
        return "recipe"
    if (
        config.get("model_backend") == "ingested-method"
        and config_id_for(config["model_name"]) == live
    ):
        return "name"
    return "nothing"


def _recipe_layer(session: Session, sets: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Each arm's embedding config, compared field by field, and whether each id rederives.

    An arm a method produced names no configuration: its recipe is its method row,
    whose id the method layer compares, so the layer says so rather than read a
    configuration that is not there.
    """
    without = sorted(arm for arm, row in sets.items() if row.get("embedding_config_id") is None)
    if without:
        return {
            "status": NOT_RECORDED,
            "detail": (
                f"{', '.join(without)} names no embedding configuration; a method's recipe is "
                "its method row, which the method layer compares by method_id"
            ),
        }
    configs = {
        arm: read_row(session, CONFIG_SQL, row["embedding_config_id"]) for arm, row in sets.items()
    }
    if not configs or any(c is None for c in configs.values()):
        return {"status": NOT_RECORDED}
    recipes: dict[str, dict[str, Any]] = {
        arm: {f: c[f] for f in IDENTITY_FIELDS} for arm, c in configs.items() if c is not None
    }
    arms = {
        arm: {
            "embedding_config_id": str(c["id"]),
            "reproduced_by": _reproduced(c),
            "recipe": recipes[arm],
        }
        for arm, c in configs.items()
        if c is not None
    }
    differs = sorted(f for f in IDENTITY_FIELDS if len({repr(r[f]) for r in recipes.values()}) > 1)
    broken = sorted(arm for arm, a in arms.items() if a["reproduced_by"] == "nothing")
    status = "an id its recipe does not derive" if broken else "reproduced"
    return {"status": status, "differs_in": differs, "arms": arms, "unreproduced": broken}


def _results(session: Session, exploration: Exploration) -> list[EvaluationResult]:
    linked = select(ExplorationLink.evaluation_result_id).where(
        ExplorationLink.exploration_id == exploration.id,
        ExplorationLink.evaluation_result_id.is_not(None),
    )
    return list(
        session.execute(select(EvaluationResult).where(EvaluationResult.id.in_(linked))).scalars()
    )


def _frame_layer(results: list[EvaluationResult]) -> dict[str, Any]:
    if not results:
        return {"status": NOT_RECORDED}
    digests = {str(r.id): r.frame_digest for r in results}
    if any(d is None for d in digests.values()):
        return {"status": "unsealed", "digests": digests}
    status = "one frame" if len(set(digests.values())) == 1 else "crossed"
    return {"status": status, "digests": digests}


def _censored(results: dict[str, Any]) -> list[str]:
    """Every ``setting/namespace/variant`` whose maximum sits at an edge."""
    cells = []
    for setting, namespaces in results.items():
        if not isinstance(namespaces, dict):
            continue
        for ns, metrics in namespaces.items():
            maxima = metrics.get("maxima") if isinstance(metrics, dict) else None
            for variant, at in (maxima or {}).items():
                if isinstance(at, dict) and at.get("edge"):
                    cells.append(f"{setting}/{ns}/{variant} at the {at['edge']}")
    return sorted(cells)


#: What the receipt and the report keep of each panel of a linked comparison: its
#: reading, its interval and detectable effect, under the names the comparison wrote.
_PANEL_KEYS: tuple[str, ...] = (
    "status",
    "verdict",
    "delta",
    "n_paired",
    "ci_low",
    "ci_high",
    "excludes_zero",
    "minimum_detectable_effect",
    "effect_of_interest",
    "reportable",
    "interval_method",
)


def _side(block: Any) -> dict[str, Any] | None:
    """The threshold a panel's side was read at, and its column on the grid."""
    return {k: block.get(k) for k in ("tau", "tau_index")} if isinstance(block, dict) else None


def comparisons(session: Session, exploration: Exploration) -> list[dict[str, Any]]:
    """Each linked comparison job's stored result: what the receipt and the verdict read.

    Its axis, its interval family, its operating point and grid, each side's result
    and the settings its grid was flat in, and per panel its reading, its interval,
    its detectable effect and the threshold each side was read at.
    """
    jobs = session.execute(
        select(ExplorationLink.job_id).where(
            ExplorationLink.exploration_id == exploration.id,
            ExplorationLink.role == "comparison",
            ExplorationLink.job_id.is_not(None),
        )
    ).scalars()
    out = []
    for job_id in jobs:
        fields = session.execute(
            select(JobEvent.fields)
            .where(JobEvent.job_id == job_id, JobEvent.event == "job.succeeded")
            .order_by(JobEvent.id.desc())
            .limit(1)
        ).scalar()
        result = (fields or {}).get("result") or {}
        systems = result.get("systems") or {}
        out.append(
            {
                "job_id": str(job_id),
                "method_axis": result.get("method_axis"),
                "interval_family": result.get("interval_family"),
                "operating_point": result.get("operating_point"),
                "tau_grid": result.get("tau_grid"),
                "systems": {
                    side: {
                        "evaluation_result_id": (systems.get(side) or {}).get(
                            "evaluation_result_id"
                        ),
                        "flat_grid": (systems.get(side) or {}).get("flat_grid"),
                    }
                    for side in ("a", "b")
                },
                "panels": {
                    key: {
                        **{k: panel.get(k) for k in _PANEL_KEYS},
                        "a": _side(panel.get("a")),
                        "b": _side(panel.get("b")),
                    }
                    for key, panel in (result.get("panels") or {}).items()
                },
                "tally": result.get("verdict"),
                # Only when a side declared a coverage: never compared, and not absent.
                **listed_outside(result),
            }
        )
    return out


def declared_at_edge(compared: list[dict[str, Any]], deciding: list[str] | None) -> list[str]:
    """Every deciding cell a side was read at the grid's first or last threshold.

    Under a fixed operating point each side of a panel is read at its own declared
    threshold, so the column it was read at is the declared one: at the first or
    last element of the grid it may be censored, as an oracle maximum at an edge
    is. Every compared panel decides when the rules declare none.
    """
    found = []
    for comparison in compared:
        size = (comparison.get("tau_grid") or {}).get("n_thresholds")
        if not size:
            continue
        edges = {0: "first", int(size) - 1: "last"}
        for key, panel in sorted(comparison["panels"].items()):
            if deciding and key not in deciding:
                continue
            for side, who in (("a", "the arm"), ("b", "the reference")):
                index = (panel.get(side) or {}).get("tau_index")
                if index in edges:
                    found.append(
                        f"{key}: {who}'s declared threshold is the grid's {edges[index]} element"
                    )
    return found


def _flat_settings(compared: list[dict[str, Any]]) -> dict[str, set[str]]:
    """The settings each result's grid was flat in, as the comparisons that read it record."""
    flat: dict[str, set[str]] = defaultdict(set)
    for comparison in compared:
        for side in comparison["systems"].values():
            for setting, is_flat in (side.get("flat_grid") or {}).items():
                if is_flat and side.get("evaluation_result_id"):
                    flat[str(side["evaluation_result_id"])].add(setting)
    return flat


def _scale_layer(
    session: Session, results: list[EvaluationResult], compared: list[dict[str, Any]]
) -> dict[str, Any]:
    """The reading each result's scores were taken in, and its maxima at an edge.

    A result whose grid a comparison read as flat in a setting holds one operating
    point at every threshold: its maximum ties there and sits at the lowest by the
    evaluator's tie rule, which is not a maximum the grid cut short. That setting is
    named in ``flat_grid``, from the comparison's own record.
    """
    if not results:
        return {"status": NOT_RECORDED}
    flat = _flat_settings(compared)
    per_result: dict[str, Any] = {}
    for r in results:
        reading = (
            session.execute(_READING_SQL, {"id": str(r.job_id)}).scalar() if r.job_id else None
        )
        has_maxima = any(
            isinstance(m, dict) and "maxima" in m
            for ns in (r.results or {}).values()
            if isinstance(ns, dict)
            for m in ns.values()
        )
        per_result[str(r.id)] = {
            "score_reading": reading or NOT_RECORDED,
            "censored": _censored(r.results or {}) if has_maxima else NOT_RECORDED,
            "flat_grid": sorted(flat.get(str(r.id), ())),
        }
    readings = {v["score_reading"] for v in per_result.values()}
    status = "one reading" if len(readings) == 1 else "readings differ"
    return {"status": status, "results": per_result}


def _scale_blocks(
    layer: dict[str, Any], rules: dict[str, Any], compared: list[dict[str, Any]]
) -> list[str]:
    """What in the scale forbids a verdict, under the operating point the rules declare.

    At a fixed operating point a deciding cell blocks only when a declared threshold
    is the grid's first or last element; the maxima are reported. And a comparison
    read otherwise is not the reading the rules froze. Under any other operating
    point a maximum at an edge blocks, except a flat grid's tie.
    """
    if rules.get("operating_point") == FIXED:
        blocks = [
            f"comparison {c['job_id']} re-selected its thresholds, and the rules read declared ones"
            for c in compared
            if c.get("operating_point") != FIXED
        ]
        return blocks + [
            f"a declared threshold sits at an edge of the grid: {edge}"
            for edge in declared_at_edge(compared, rules.get("deciding_panels"))
        ]
    for value in layer.get("results", {}).values():
        censored = value["censored"]
        if censored == NOT_RECORDED:
            continue
        if any(not _a_flat_tie(cell, value["flat_grid"]) for cell in censored):
            return ["a maximum sits at an edge of the thresholds"]
    return []


def _a_flat_tie(cell: str, flat: list[str]) -> bool:
    """Whether a ``setting/namespace/variant at the edge`` maximum is a flat grid's tie.

    A flat grid ties at every threshold, so its maximum sits at the lowest: a tie
    is the bottom edge of a setting the comparison recorded as flat, and nothing
    else.
    """
    return cell.split("/")[0] in flat and cell.endswith(" at the bottom")


def _declared_axis(exploration: Exploration) -> list[str]:
    """The rules' ``axis``, written as one field or as a list of them."""
    raw = (exploration.rules or {}).get("axis")
    return [raw] if isinstance(raw, str) else [str(f) for f in raw or []]


def _declared_gate(exploration: Exploration) -> str:
    """The rules' ``method_gate``; ``direct`` when they leave it out, as a comparison does."""
    return str((exploration.rules or {}).get("method_gate", "direct"))


def arm_rows(session: Session, exploration: Exploration) -> dict[str, dict[str, Any]]:
    """Each arm's whole prediction set row; an arm linked twice is read at its last link."""
    return {
        arm: row
        for arm, psets in _arm_sets(session, exploration).items()
        if (row := read_row(session, _PREDICTION_SET_SQL, psets[-1])) is not None
    }


def _arm_sides(
    session: Session, exploration: Exploration, rows: dict[str, dict[str, Any]]
) -> dict[str, GateSide]:
    """The arms as sides of the method gate: a one-axis pair through its declared gate.

    Only a one-axis exploration is held to a gate, so only its two arms are read
    through the readings they may be; every other arm is its row.
    """
    if exploration.kind != "one_axis" or len(rows) != 2:
        return {arm: GateSide(row=row, name=str(row["id"])) for arm, row in rows.items()}
    (name_a, a), (name_b, b) = rows.items()
    side_a, side_b = gate_sides(session, _declared_gate(exploration), a, b)
    return {name_a: side_a, name_b: side_b}


def launch_blockers(session: Session, exploration: Exploration) -> tuple[list[str], dict[str, Any]]:
    """What forbids freezing the rules now, and the method layer that says so.

    Only the method layer can block a launch: a one-axis exploration whose arms
    already differ in more than the declared axis, through the declared gate.
    Arms not yet linked as prediction sets leave it ``not recorded``, and the
    check runs again when they are linked.
    """
    if exploration.kind != "one_axis" or len(_arm_sets(session, exploration)) < 2:
        return [], {"status": NOT_RECORDED}
    sides = _arm_sides(session, exploration, arm_rows(session, exploration))
    layer = method_layer(
        exploration.kind, _declared_axis(exploration), sides, _declared_gate(exploration)
    )
    blockers = (
        ["the arms differ in more than the declared axis"] if layer["status"] == "crossed" else []
    )
    return blockers, layer


def compute(
    session: Session,
    exploration: Exploration,
    compared: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """The receipt as the rows stand now, with what blocks a launch or a verdict.

    ``compared`` is :func:`comparisons` when the caller has read it already.
    """
    rules = exploration.rules or {}
    sets = arm_rows(session, exploration)
    results = _results(session, exploration)
    compared = comparisons(session, exploration) if compared is None else compared
    layers = {
        "method": method_layer(
            exploration.kind,
            _declared_axis(exploration),
            _arm_sides(session, exploration, sets),
            _declared_gate(exploration),
        ),
        "recipe": _recipe_layer(session, sets),
        "population": {"status": NOT_RECORDED},
        "frame": _frame_layer(results),
        "coverage": {"status": NOT_RECORDED},
        "execution": {"status": NOT_RECORDED},
        "scale": _scale_layer(session, results, compared),
    }
    if rules.get("operating_point") == FIXED:
        layers["scale"] = {
            **layers["scale"],
            "operating_point": FIXED,
            "declared_at_edge": declared_at_edge(compared, rules.get("deciding_panels")),
        }
    blocks_launch = []
    if exploration.kind == "one_axis" and layers["method"]["status"] == "crossed":
        blocks_launch.append("the arms differ in more than the declared axis")
    blocks_verdict = list(blocks_launch)
    if layers["frame"]["status"] in ("crossed", "unsealed"):
        blocks_verdict.append(f"the results are {layers['frame']['status']}")
    blocks_verdict += _scale_blocks(layers["scale"], rules, compared)
    return {"layers": layers, "blocks_launch": blocks_launch, "blocks_verdict": blocks_verdict}
