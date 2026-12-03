"""run_method's parts, without a database: the call, the gates, the bundle's sync, the run.

The container is replaced by a small Python program, podman and the card by functions the
tests set. The whole job, on Postgres and through the image's real ``predict`` verb, is
``tests/test_run_method_through_the_image.py``.
"""

from __future__ import annotations

import hashlib
import sys
import time
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from protea.core.contracts.operation import RetryLaterError
from protea.core.method_runtime.bundle import (
    BundleInput,
    InputsManifest,
    build_bundle,
    compartment,
    write_inputs_manifest,
)
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.methods import declaration
from protea.core.operation_catalog import build_operation_registry
from protea.core.operation_spec import refuse_job_request
from protea.core.operations import _card_guard, build_method_bundle
from protea.core.operations import _method_node as node
from protea.core.operations import run_method as rm
from protea.infrastructure.storage.local import LocalFsArtifactStore

CODE = "term-frequency-direct-reviewed-experimental-container"
METHOD_ID = "0b4f2a6e-1c2d-5e3f-8a9b-0c1d2e3f4a5b"
WINDOW = "4228a366-3dc4-4c30-b4a4-287482a59edf"
#: ADR-D53's laboratory payload, as a job stored under run_lab_method carries it.
LAB_PAYLOAD = {
    "method_name": "lab-reader-cut211",
    "image": "localhost/lab:dev",
    "image_id": "d" * 64,
    "bundle_path": "/srv/bundle",
    "bundle_mount": "/opt/bundle",
    "cut": 211,
    "queries_fasta_uri": "evaluation-targets/queries.fasta",
    "queries_fasta_sha256": "0" * 64,
    "embedding_config_id": str(uuid.uuid4()),
    "annotation_set_id": str(uuid.uuid4()),
    "ontology_snapshot_id": str(uuid.uuid4()),
}


class Events:
    def __init__(self) -> None:
        self.seen: list[tuple[str, dict[str, Any]]] = []

    def __call__(self, event: str, message: Any, fields: dict[str, Any], level: str) -> None:
        self.seen.append((event, fields))

    def named(self, event: str) -> list[dict[str, Any]]:
        return [fields for name, fields in self.seen if name == event]


def _run(device: str = "cpu", timeout_hours: float = 12.0) -> node.ContainerRun:
    card = 10_000 if device == "gpu" else None
    resources = node.Resources(device, 6, card)
    bundle = Path("/srv/bundles/" + "a" * 64)
    return node.ContainerRun("f" * 64, bundle, METHOD_ID, resources, timeout_hours)


# The payload and the old name ------------------------------------------------------------


def test_the_payload_names_a_method_and_one_population() -> None:
    p = rm.RunMethodPayload.model_validate({"method_id": METHOD_ID, "evaluation_set_id": WINDOW})
    assert (p.method_id, p.evaluation_set_id, p.query_set_id) == (METHOD_ID, WINDOW, None)
    for wrong in (
        {"method_id": METHOD_ID},
        {"method_id": METHOD_ID, "evaluation_set_id": WINDOW, "query_set_id": WINDOW},
        {"method_id": "a-name", "evaluation_set_id": WINDOW},
    ):
        with pytest.raises(ValidationError):
            rm.RunMethodPayload.model_validate(wrong)


def test_a_lab_payload_is_refused_with_the_payload_this_operation_reads() -> None:
    with pytest.raises(ValueError, match="names method_id and a window") as refused:
        rm.RunMethodOperation().execute(
            SimpleNamespace(), {**LAB_PAYLOAD, "_job_id": "j"}, emit=Events()
        )
    assert "run_lab_method's laboratory payload" in str(refused.value)


def test_the_old_name_resolves_to_run_method_and_new_jobs_use_the_new_one() -> None:
    registry = build_operation_registry()
    assert registry.get("run_lab_method") is registry.get("run_method")
    assert registry.spec("run_lab_method") == registry.spec("run_method")
    assert registry.aliases()["run_lab_method"] == "run_method"
    assert "run_lab_method" not in registry.specs()
    refused = refuse_job_request(registry.specs(), "run_lab_method", rm.NODE_QUEUE)
    assert refused is not None and refused.error == "unknown_operation"
    assert refuse_job_request(registry.specs(), "run_method", rm.NODE_QUEUE) is None
    summary = registry.get("run_lab_method").summarize_payload(LAB_PAYLOAD)
    assert summary == "lab-reader-cut211 at cut 211 (lab contract)"


def test_an_old_name_cannot_shadow_or_point_nowhere() -> None:
    registry = build_operation_registry()
    with pytest.raises(ValueError, match="is a registered operation"):
        registry.alias("run_method", "ping")
    with pytest.raises(ValueError, match="not registered"):
        registry.alias("run_something", "no_such_operation")


def test_the_pin_and_the_kind_are_the_bundles() -> None:
    assert (rm.BUNDLE_ROLE, rm.BUNDLE_KIND) == (
        build_method_bundle.BUNDLE_ROLE,
        build_method_bundle.KIND,
    )


# The image and its resources -------------------------------------------------------------


def test_the_container_runs_predict_with_no_network_and_the_bundle_read_only() -> None:
    command = node.container_command(_run(), Path("/scratch/run"), "protea-method-x")
    assert command[:2] == ["podman", "run"]
    assert command[command.index("--network") + 1] == "none"
    assert "--device" not in command, "a method on the processor gets no card"
    assert f"/srv/bundles/{'a' * 64}:/bundle:ro" in command
    assert "/scratch/run/in:/app/data:ro" in command
    assert command[command.index("--memory") + 1] == "6g"
    assert command[command.index("f" * 64) + 1 :] == [
        "predict",
        "--bundle", "/bundle",
        "--query_file", "/app/data/queries.fasta",
        "--output", "/app/output/predictions.tsv",
        "--method_id", METHOD_ID,
    ]  # fmt: skip
    on_card = node.container_command(_run("gpu"), Path("/w"), "n")
    assert on_card[on_card.index("--device") + 1] == "nvidia.com/gpu=all"


@pytest.mark.parametrize(("euid", "mapped"), [(1000, True), (0, False)])
def test_a_rootless_container_runs_as_the_workers_own_user(
    monkeypatch: pytest.MonkeyPatch, euid: int, mapped: bool
) -> None:
    monkeypatch.setattr(node.os, "geteuid", lambda: euid)
    command = node.container_command(_run(), Path("/w"), "n")
    assert ("--userns" in command) is mapped
    if mapped:
        assert command[command.index("--userns") + 1] == "keep-id"


@pytest.mark.parametrize("revision", ["unknown", "c" * 40 + "+dirty"])
def test_an_unnamed_revision_names_no_image(monkeypatch: pytest.MonkeyPatch, revision: str) -> None:
    monkeypatch.setattr(node, "code_revision", lambda: revision)
    with pytest.raises(ValueError, match="names no runtime image"):
        node.runtime_image()
    monkeypatch.setattr(node, "code_revision", lambda: "c" * 40)
    assert node.runtime_image() == f"protea-method-runtime:{'c' * 40}"


def test_the_resources_come_from_the_methods_describe_document() -> None:
    from protea.core.method_runtime.verbs import describe_document

    assert node.resources_of(describe_document(CODE, None), CODE) == node.Resources("cpu", 4, None)
    gpu = {"method": {"code": CODE}, "resources": {"device": "gpu", "memory_gb": 40}}
    for document, words in [
        ({"method": {"code": "other"}, "resources": {}}, "not 'term-frequency"),
        ({"method": {"code": CODE}, "resources": {"device": "cpu"}}, "no usable resources"),
        (gpu, "declares no min_free_card_mib"),
    ]:
        with pytest.raises(ValueError, match=words):
            node.resources_of(document, CODE)
    card = {**gpu, "resources": {**gpu["resources"], "min_free_card_mib": 9000}}
    assert node.resources_of(card, CODE) == node.Resources("gpu", 40, 9000)


def test_the_card_is_asked_only_by_a_method_on_the_card(monkeypatch: pytest.MonkeyPatch) -> None:
    state = SimpleNamespace(holder=None, free=20_000, asked=0)

    def busy(session: Any, own: Any) -> str | None:
        state.asked += 1
        return state.holder

    monkeypatch.setattr(_card_guard, "card_busy", busy)
    monkeypatch.setattr(node, "free_card_mib", lambda: state.free)
    rm.wait_for_the_card(SimpleNamespace(), None, _run().resources)
    assert state.asked == 0
    rm.wait_for_the_card(SimpleNamespace(), None, _run("gpu").resources)
    state.holder = "compute_embeddings job x still holds the card"
    with pytest.raises(RetryLaterError, match="the card is busy"):
        rm.wait_for_the_card(SimpleNamespace(), str(uuid.uuid4()), _run("gpu").resources)
    state.holder, state.free = None, 500
    with pytest.raises(RetryLaterError, match="500 MiB free and the method declares 10000"):
        rm.wait_for_the_card(SimpleNamespace(), None, _run("gpu").resources)


def test_the_least_free_card_decides_and_a_node_without_nvidia_smi_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        node.subprocess, "run", lambda *a, **k: SimpleNamespace(stdout="9000\n3000\n")
    )
    assert node.free_card_mib() == 3000

    def missing(*a: Any, **k: Any) -> Any:
        raise FileNotFoundError("nvidia-smi")

    monkeypatch.setattr(node.subprocess, "run", missing)
    with pytest.raises(ValueError, match="nvidia-smi"):
        node.free_card_mib()


# The bundle's sync -----------------------------------------------------------------------


def _compartment(tmp_path: Path) -> tuple[LocalFsArtifactStore, SimpleNamespace]:
    """A rung-0 bundle stored in its compartment, and its weights row as the pin names it."""
    table = pa.table({"go_id": ["GO:1"], "aspect": ["P"], "score": pa.array([0.5], pa.float64())})
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    pq.write_table(table, inputs / "term-frequency.parquet")
    blob = (inputs / "term-frequency.parquet").read_bytes()
    item = BundleInput("term-frequency.parquet", hashlib.sha256(blob).hexdigest(), len(blob))
    manifest = write_inputs_manifest(
        inputs, InputsManifest(CODE, 211, "5c1a2b3c-0000-4000-8000-000000000211", (item,))
    )
    record = build_bundle(manifest, tmp_path / "built", declaration(CODE))
    prefix = compartment("explainable-units", CODE, record["bundle_sha256"])
    store = LocalFsArtifactStore(tmp_path / "store")
    for path in ("term-frequency.parquet", "inputs.json", "MANIFEST.json", "SHA256SUMS"):
        store.put(f"{prefix}/{path}", tmp_path / "built" / path)
    weights = SimpleNamespace(
        sha256=record["bundle_sha256"],
        uri=f"{prefix}/SHA256SUMS",
        meta={"files": record["files"]},
    )
    return store, weights


def test_a_bundle_is_synced_into_its_sha256_and_found_there_again(tmp_path: Path) -> None:
    store, weights = _compartment(tmp_path)
    (tmp_path / "bundles").mkdir()
    root = node.checked_root(str(tmp_path / "bundles"))
    folder, fetched = node.synced_bundle(store, weights, root)
    assert (folder, fetched) == (root / weights.sha256, True)
    assert sorted(p.name for p in folder.iterdir()) == [
        "MANIFEST.json",
        "SHA256SUMS",
        "inputs.json",
        "term-frequency.parquet",
    ]
    assert node.synced_bundle(store, weights, root) == (folder, False)
    assert [p.name for p in root.iterdir()] == [weights.sha256], "no partial folder is left"


def test_a_changed_bundle_on_the_node_is_refused_never_repaired(tmp_path: Path) -> None:
    store, weights = _compartment(tmp_path)
    (tmp_path / "bundles").mkdir()
    root = node.checked_root(str(tmp_path / "bundles"))
    folder, _ = node.synced_bundle(store, weights, root)
    (folder / "term-frequency.parquet").write_bytes(b"changed")
    with pytest.raises(BundleRefused, match="term-frequency.parquet has"):
        node.synced_bundle(store, weights, root)
    assert (folder / "term-frequency.parquet").read_bytes() == b"changed"


def test_a_compartment_that_is_not_the_pinned_root_leaves_nothing(tmp_path: Path) -> None:
    store, weights = _compartment(tmp_path)
    (tmp_path / "bundles").mkdir()
    root = node.checked_root(str(tmp_path / "bundles"))
    other = SimpleNamespace(**{**weights.__dict__, "sha256": "b" * 64})
    with pytest.raises(BundleRefused, match="not " + "b" * 64):
        node.synced_bundle(store, SimpleNamespace(**{**other.__dict__, "uri": weights.uri}), root)
    assert list(root.iterdir()) == []


@pytest.mark.parametrize(("root", "words"), [(None, "sets no"), ("/", "bounds nothing")])
def test_no_bundle_is_synced_on_a_node_without_a_root(root: str | None, words: str) -> None:
    with pytest.raises(ValueError, match=words):
        node.checked_root(root)


# The queries, the run and its record -----------------------------------------------------


def test_the_query_file_writes_an_empty_sequence_as_none(tmp_path: Path) -> None:
    from protea.core.method_runtime.verbs import read_queries

    path = tmp_path / "in" / "queries.fasta"
    sha = rm.write_queries(path, [("P1", "MKV"), ("P2", ""), ("P3", "MAL")])
    assert path.read_text() == ">P1\nMKV\n>P2\n>P3\nMAL\n"
    assert sha == hashlib.sha256(path.read_bytes()).hexdigest()
    assert read_queries(path) == {"P1": "MKV", "P2": "", "P3": "MAL"}


def _play(monkeypatch: pytest.MonkeyPatch, program: str) -> None:
    monkeypatch.setattr(
        node, "container_command", lambda run, work, name: [sys.executable, "-c", program]
    )


def test_a_long_run_emits_while_it_works(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(node, "HEARTBEAT_SECONDS", 0.1)
    _play(monkeypatch, "import time; time.sleep(0.6)")
    events = Events()
    node.run_container(_run(), tmp_path, "n", events)
    assert len(events.named("run_method.running")) >= 2


def test_a_failing_container_fails_the_job_with_its_last_words(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _play(monkeypatch, "import sys; print('the bundle has no count table'); sys.exit(3)")
    events = Events()
    with pytest.raises(RuntimeError, match="exited 3"):
        node.run_container(_run(), tmp_path, "n", events)
    (failed,) = events.named("run_method.container_failed")
    assert "no count table" in failed["tail"]


def test_a_run_past_its_limit_is_stopped(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    stopped: list[str] = []
    monkeypatch.setattr(node, "HEARTBEAT_SECONDS", 0.1)
    monkeypatch.setattr(node, "clear_previous_attempt", stopped.append)
    _play(monkeypatch, "import time; time.sleep(30)")
    with pytest.raises(TimeoutError):
        node.run_container(_run(timeout_hours=0.0001), tmp_path, "protea-method-x", Events())
    assert stopped == ["protea-method-x"]


MEASURED = {
    "name": CODE,
    "cut": 211,
    "query file sha256": "q" * 64,
    "predictions sha256": "a" * 64,
    "bundle sha256": "b" * 64,
    "method id": METHOD_ID,
}
HONEST = {
    "name": CODE,
    "cut": 211,
    "query_file": ["/app/data/queries.fasta", "q" * 64],
    "predictions": {"sha256": "a" * 64, "rows": 3},
    "bundle_sha256": "b" * 64,
    "method_id": METHOD_ID,
}


def test_the_record_must_state_what_the_platform_gave_and_measured() -> None:
    rm.check_provenance(MEASURED, node.RunOutputs("k", "a" * 64, "j", HONEST))
    for lie, words in [
        ({"bundle_sha256": "c" * 64}, "bundle sha256"),
        ({"method_id": str(uuid.uuid4())}, "method id"),
        ({"cut": 227}, "cut 227"),
        ({"name": "term-frequency-lafa-direct"}, "name 'term-frequency-lafa-direct'"),
    ]:
        with pytest.raises(ValueError, match=words):
            rm.check_provenance(MEASURED, node.RunOutputs("k", "a" * 64, "j", {**HONEST, **lie}))
    partial = {k: v for k, v in HONEST.items() if k not in ("bundle_sha256", "method_id")}
    with pytest.raises(ValueError, match="does not state its bundle sha256, method id"):
        rm.check_provenance(MEASURED, node.RunOutputs("k", "a" * 64, "j", partial))


def test_a_run_without_its_record_is_not_evidence(tmp_path: Path) -> None:
    (tmp_path / "out").mkdir()
    (tmp_path / "out" / "predictions.tsv").write_text("protein\tgo_id\taspect\tscore\n")
    store = LocalFsArtifactStore(tmp_path / "store")
    with pytest.raises(RuntimeError, match="wrote no predictions.json"):
        node.store_outputs(store, "methods/x", tmp_path)


def test_a_runs_files_are_stored_under_its_method_and_its_queries() -> None:
    method = SimpleNamespace(family="explainable-units", code=CODE, id=METHOD_ID)
    prefix = rm.runs_prefix(method, "q" * 64)  # type: ignore[arg-type]
    assert prefix == f"methods/explainable-units/{CODE}/{METHOD_ID}/runs/{'q' * 64}"
    assert node.content_key(prefix, "predictions", "ab" * 32, ".tsv") == (
        f"{prefix}/predictions-abababababababab.tsv"
    )


def test_a_long_step_beats_until_it_ends() -> None:
    events = Events()
    with node.beating(events, "run_method.storing", 0.05):
        time.sleep(0.3)
    beats = len(events.named("run_method.storing"))
    assert beats >= 3
    time.sleep(0.15)
    assert len(events.named("run_method.storing")) == beats


def test_the_scratch_folder_comes_from_the_node_tuning(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from protea.config.tuning import get_tuning

    folder = tmp_path / "disk" / "method-scratch"
    monkeypatch.setenv("PROTEA_TUNING__operation__method_scratch_dir", str(folder))
    get_tuning.cache_clear()
    try:
        assert node.scratch_root() == str(folder)
        assert folder.is_dir()
    finally:
        monkeypatch.delenv("PROTEA_TUNING__operation__method_scratch_dir")
        get_tuning.cache_clear()
