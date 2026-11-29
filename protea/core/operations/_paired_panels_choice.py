"""Two protocol checks of a ladder comparison: a choice's confirmation, and the guarantee's arms.

**A choice's confirmation** (decision 10, step 4) compares the candidate a
``pick_on_fitting_windows`` job picked against the choice's reference on the
selection window, once, at the declared thresholds under the adoption rule's
simultaneous intervals. A comparison whose ladder declaration has the role
``choice_confirmation`` is refused unless the job it names declared the choice the
confirmation names and picked a candidate other than the reference, its two arms are
the picked candidate's and the reference's sets (applied from their weights, under
the label each image was read at) read at those weights' thresholds on the selection
window (role ``validation``), and no other comparison has read it for the choice.

**Which comparisons count as a read of the selection window.** Every other
``compare_paired_panels`` job that is QUEUED, RUNNING or SUCCEEDED (a FAILED or
CANCELLED one read nothing) and whose ladder declaration has an adoption role
(:data:`SELECTION_READ_ROLES`: ``against_reference``, ``choice_confirmation``,
``sub_source_calibration``, ``comparator``, ``against_previous_stack_version``). A
confirmation is refused when one of them read the same pair, either way round (the
same two declared-threshold weights, or the same two evaluation results); when
another confirmation confirms the same choice on the same selection window; or when
another confirmation names a pick of the same declaration (its ``choice_digest``,
whatever job made the pick). And once a pair is confirmed, every later comparison of
an adoption role of that pair, either way round, is refused
(:func:`refuse_a_confirmed_pair`). Ids are compared in their canonical spelling.

**The coverage guarantee** is the recipe's last step, and every adoption comparison
reads arms without it (decision 13). A comparison of an adoption role is refused when
either arm was written by ``apply_coverage_guarantee`` or read a set it wrote, at any
depth of ``input_sets`` (:func:`is_guaranteed`); the guarantee's own comparison (role
``coverage_guarantee_cost``) reads the delivered set against the very set it completed.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core.calibration.guarantee import GUARANTEE_RULE
from protea.core.ladder_declaration import ADOPTION_ROLES
from protea.core.operating_point import applied_label
from protea.core.operating_point.declared_for import applied_weights
from protea.core.operations._paired_panels_artifact import PanelComparabilityError

if TYPE_CHECKING:
    from protea.core.operations.compare_paired_panels import ComparePairedPanelsPayload

_PICK_RESULT = (
    "SELECT j.operation, j.status, e.fields FROM job j LEFT JOIN job_event e "
    "ON e.job_id = j.id AND e.event = 'job.succeeded' WHERE j.id = CAST(:j AS uuid) "
    "ORDER BY e.id DESC LIMIT 1"
)

#: The comparisons that read the selection window for a choice: ``compare_paired_panels``
#: jobs that are QUEUED, RUNNING or SUCCEEDED and whose ladder declaration has an
#: adoption role (:data:`protea.core.ladder_declaration.ADOPTION_ROLES`: against_reference,
#: choice_confirmation, sub_source_calibration, comparator, against_previous_stack_version).
#: Matched in Python on canonical ids, so no spelling of a uuid escapes it.
SELECTION_READ_ROLES: tuple[str, ...] = ADOPTION_ROLES
SELECTION_READ_STATUSES: tuple[str, ...] = ("QUEUED", "RUNNING", "SUCCEEDED")

_SELECTION_READS = (
    "SELECT id::text, payload -> 'ladder_declaration' ->> 'role', "
    "payload -> 'ladder_declaration' ->> 'label', "
    "payload -> 'ladder_declaration' ->> 'choice_pick_job_id', "
    "payload ->> 'declared_threshold_id', payload ->> 'baseline_declared_threshold_id', "
    "payload ->> 'evaluation_result_id', payload ->> 'baseline_evaluation_result_id' "
    "FROM job WHERE operation = 'compare_paired_panels' AND status = ANY(:statuses) "
    "AND payload -> 'ladder_declaration' ->> 'role' = ANY(:roles)"
)

#: The role of the selection window: a confirmation reads it and no other.
SELECTION_ROLE = "validation"


def _canonical(value: Any) -> str:
    """A uuid in its one spelling; anything that is not one, as it is written."""
    try:
        return str(uuid.UUID(str(value)))
    except ValueError:
        return str(value)


def pick_result(session: Session, job_id: str) -> dict[str, Any]:
    """The result a succeeded ``pick_on_fitting_windows`` job recorded, or a refusal."""
    row = session.execute(text(_PICK_RESULT), {"j": job_id}).first()
    if row is None:
        raise PanelComparabilityError(f"the choice's pick job {job_id} is not in the record")
    operation, status, fields = row
    if operation != "pick_on_fitting_windows" or str(status) != "SUCCEEDED" or not fields:
        raise PanelComparabilityError(
            f"job {job_id} is a {operation} job in state {status}; a confirmation names the "
            "succeeded pick_on_fitting_windows job of its choice"
        )
    return dict(fields.get("result") or {})


def _refuse_unless_its_arm(
    session: Session, row: dict[str, Any], candidate: dict[str, Any], role: str
) -> None:
    """The arm compared for a candidate is the candidate's set: applied from its weights."""
    weights = _canonical(candidate["weights_id"])
    applied = {_canonical(w) for w in applied_weights(session, row.get("method_id"))}
    label, found = candidate.get("label_in_weights"), applied_label(row.get("meta"))
    if weights not in applied or (label is not None and found != label):
        raise PanelComparabilityError(
            f"the {role} arm ({row['id']}) applies {found!r} from weights {sorted(applied)}; the "
            f"candidate's set is applied from weights {weights}"
            + (f" under its label {label!r}" if label is not None else "")
        )


@dataclass(frozen=True)
class _Read:
    """A comparison of the selection window: its job, role, label, pick and the pair it read."""

    job: str
    role: str | None
    label: str | None
    pick_job: str | None
    weights: frozenset[str]
    results: frozenset[str]
    first_result: str | None

    def reads(self, weights: frozenset[str], results: frozenset[str]) -> bool:
        """Whether it read the same pair, either way round, by weights or by results."""
        return (len(self.weights) == 2 and self.weights == weights) or (
            len(self.results) == 2 and self.results == results
        )


def _pair(*values: Any) -> frozenset[str]:
    return frozenset(_canonical(v) for v in values if v)


def _selection_reads(session: Session, job_id: str | None) -> list[_Read]:
    """Every comparison of an adoption role, queued, running or done, but this one."""
    me = None if job_id is None else _canonical(job_id)
    rows = session.execute(
        text(_SELECTION_READS),
        {"statuses": list(SELECTION_READ_STATUSES), "roles": list(SELECTION_READ_ROLES)},
    ).all()
    return [
        _Read(str(job), role, label, pick, _pair(arm, base), _pair(first, second), first)
        for job, role, label, pick, arm, base, first, second in rows
        if me is None or _canonical(job) != me
    ]


def _window_of_result(session: Session, result_id: str | None) -> str | None:
    if not result_id:
        return None
    window = session.execute(
        text("SELECT evaluation_set_id::text FROM evaluation_result WHERE id = CAST(:r AS uuid)"),
        {"r": _canonical(result_id)},
    ).scalar_one_or_none()
    return None if window is None else _canonical(window)


def _earlier_read(
    session: Session,
    job_id: str | None,
    choice: tuple[str, str, str],
    pair: tuple[frozenset[str], frozenset[str]],
) -> str | None:
    """A comparison other than this one that read the selection window for the choice.

    ``choice`` is the choice's name, its digest and the selection window; ``pair`` the
    weights and the results compared. Counted: any comparison of an adoption role that
    read the same pair either way round, and any confirmation of the same choice on the
    same window or of a pick of the same declaration, whatever job made it.
    """
    name, digest, window = choice
    for read in _selection_reads(session, job_id):
        if read.reads(*pair):
            return read.job
        if read.role != "choice_confirmation":
            continue
        if read.label == name and _window_of_result(session, read.first_result) == window:
            return read.job
        if read.pick_job:
            try:
                named = pick_result(session, str(read.pick_job))
            except PanelComparabilityError:
                continue
            if named.get("choice_digest") == digest:
                return read.job
    return None


def refuse_a_confirmed_pair(
    session: Session, p: ComparePairedPanelsPayload, job_id: str | None
) -> None:
    """An adoption comparison of a pair a choice's confirmation read, either way round, is refused.

    A confirmation reads the selection window once for its choice; any later comparison
    of an adoption role of the same weights or results is a second read of it.
    """
    declaration = p.ladder_declaration
    if declaration is None or not declaration.adopts or declaration.role == "choice_confirmation":
        return
    weights = _pair(p.declared_threshold_id, p.baseline_declared_threshold_id)
    results = _pair(p.evaluation_result_id, p.baseline_evaluation_result_id)
    for read in _selection_reads(session, job_id):
        if read.role == "choice_confirmation" and read.reads(weights, results):
            raise PanelComparabilityError(
                f"job {read.job} confirmed a choice on this pair; the selection window is read "
                "once per choice, so no other adoption comparison of it, either way round, "
                "follows the confirmation"
            )


def _refuse_outside_the_selection(session: Session, windows: tuple[str, str]) -> None:
    """A confirmation reads the selection window, both arms on it."""
    roles = []
    for window in windows:
        role = session.execute(
            text("SELECT window_role FROM evaluation_set WHERE id = CAST(:w AS uuid)"),
            {"w": str(window)},
        ).scalar_one_or_none()
        roles.append(role)
    if any(role != SELECTION_ROLE for role in roles):
        raise PanelComparabilityError(
            f"a choice's confirmation reads the selection window (role {SELECTION_ROLE!r}); "
            f"its arms are read on windows of roles {roles}"
        )


def refuse_unless_its_pick(
    session: Session,
    p: ComparePairedPanelsPayload,
    job_id: str | None,
    rows: tuple[dict[str, Any], dict[str, Any]],
    windows: tuple[str, str],
) -> None:
    """A choice's confirmation reads its pick's set against its reference's, once per choice.

    ``rows`` are the two compared sets and ``windows`` the windows they are read on.
    """
    declaration = p.ladder_declaration
    if declaration is None or declaration.role != "choice_confirmation":
        return
    pick_job = str(declaration.choice_pick_job_id)
    result = pick_result(session, pick_job)
    pick = result.get("pick") or {}
    if result.get("choice") != declaration.label or not result.get("choice_digest"):
        raise PanelComparabilityError(
            f"pick job {pick_job} declared the choice {result.get('choice')!r}, and this "
            f"confirmation confirms {declaration.label!r}; a confirmation names its own choice's pick"
        )
    if pick.get("reference_stays", True):
        raise PanelComparabilityError(
            f"pick job {pick_job} kept the reference {pick.get('reference')!r}; a choice whose "
            "reference stays has nothing to confirm"
        )
    candidates = result.get("candidates") or {}
    expected = (
        _canonical(candidates[pick["picked"]]["weights_id"]),
        _canonical(candidates[pick["reference"]]["weights_id"]),
    )
    given = tuple(
        _canonical(v) if v else None
        for v in (p.declared_threshold_id, p.baseline_declared_threshold_id)
    )
    if given != expected or p.interval_family != "simultaneous":
        raise PanelComparabilityError(
            f"a confirmation of pick job {pick_job} reads the picked {pick['picked']!r} against "
            f"the reference {pick['reference']!r} at their declared thresholds {expected}, with "
            f"simultaneous intervals; this comparison reads {given} with "
            f"{p.interval_family!r} intervals"
        )
    _refuse_unless_its_arm(session, rows[0], candidates[pick["picked"]], "picked")
    _refuse_unless_its_arm(session, rows[1], candidates[pick["reference"]], "reference")
    _refuse_outside_the_selection(session, windows)
    choice = (str(declaration.label), str(result["choice_digest"]), _canonical(windows[0]))
    pair = (
        frozenset(expected),
        _pair(p.evaluation_result_id, p.baseline_evaluation_result_id),
    )
    earlier = _earlier_read(session, job_id, choice, pair)
    if earlier is not None:
        raise PanelComparabilityError(
            f"the choice {declaration.label!r} of pick job {pick_job} was already read on the "
            f"selection window by job {earlier} (queued, running or done); the selection window "
            "is read once per choice"
        )


_RULE_OF_SET = (
    "SELECT m.recipe ->> 'rule' AS rule, p.meta -> 'input_sets' AS inputs "
    "FROM prediction_set p LEFT JOIN method m ON m.id = p.method_id "
    "WHERE p.id = CAST(:p AS uuid)"
)


def is_guaranteed(
    session: Session, row: dict[str, Any], _seen: frozenset[str] = frozenset()
) -> bool:
    """Whether the coverage guarantee wrote a set or any set it read, through ``input_sets``.

    A set is guaranteed when its method's rule is the guarantee's, or when one of the
    sets it names in ``input_sets`` is, recursively: a set computed from a delivered
    set carries the guarantee's raised terms as much as the delivered set does.
    """
    method_id = row.get("method_id")
    if method_id is not None:
        recipe = session.execute(
            text("SELECT recipe FROM method WHERE id = CAST(:m AS uuid)"), {"m": str(method_id)}
        ).scalar_one_or_none()
        if isinstance(recipe, dict) and recipe.get("rule") == GUARANTEE_RULE:
            return True
    seen = _seen | {str(row.get("id"))}
    for set_id in sorted(((row.get("meta") or {}).get("input_sets") or {}).values()):
        if str(set_id) in seen:
            continue
        found = session.execute(text(_RULE_OF_SET), {"p": str(set_id)}).mappings().first()
        if found is None:
            continue
        child = {"id": str(set_id), "method_id": None, "meta": {"input_sets": found["inputs"]}}
        if found["rule"] == GUARANTEE_RULE or is_guaranteed(session, child, seen):
            return True
    return False


def refuse_guaranteed_arms(
    session: Session, p: ComparePairedPanelsPayload, rows: tuple[dict[str, Any], dict[str, Any]]
) -> None:
    """An adoption comparison reads arms without the guarantee; its own cost reads one with it."""
    declaration = p.ladder_declaration
    guaranteed = (is_guaranteed(session, rows[0]), is_guaranteed(session, rows[1]))
    if declaration is not None and declaration.role == "coverage_guarantee_cost":
        completed = ((rows[0].get("meta") or {}).get("input_sets") or {}).get("prediction_set")
        if not guaranteed[0] or guaranteed[1] or str(completed) != str(rows[1]["id"]):
            raise PanelComparabilityError(
                "the coverage guarantee's comparison reads the delivered set (the arm) against "
                "the set it completed (the baseline)"
            )
        return
    if any(guaranteed) and (declaration is None or declaration.adopts):
        raise PanelComparabilityError(
            "an arm here was completed by the coverage guarantee, the recipe's last step; every "
            "adoption comparison reads arms without it, and its cost is its own comparison "
            "(role coverage_guarantee_cost)"
        )


__all__ = [
    "SELECTION_READ_ROLES",
    "SELECTION_READ_STATUSES",
    "SELECTION_ROLE",
    "is_guaranteed",
    "pick_result",
    "refuse_a_confirmed_pair",
    "refuse_guaranteed_arms",
    "refuse_unless_its_pick",
]
