"""What a method run does on the node: the runtime image, its container and the bundle's folder.

``run_method`` (ADR-D70) decides what runs and checks what came back; this module is
how it runs on the node with the card, each step a function its tests replace:

* the runtime image of the revision this process runs (:func:`runtime_image`), its id
  and digest on the node (:func:`image_on_node`), and its ``describe`` document for a
  method (:func:`image_describe`), from which :func:`resources_of` reads the device, the
  memory ceiling and, on the card, the free memory the run waits for;
* the bundle's folder: :func:`synced_bundle` fetches a compartment into
  ``operation.method_bundle_root/<bundle sha256>`` through a hidden folder it verifies
  and renames, and verifies a folder already there, refusing one that differs;
* the container: :func:`container_command` (no network, the bundle read only, the
  memory ceiling, the card only for a method on the card), :func:`run_container` (an
  event every ten minutes, stopped at its limit, its last words on failure), and the
  outputs stored under names that carry their sha256 (:func:`store_outputs`,
  :func:`keep_log`).

The scratch folder is the node's ``operation.method_scratch_dir``, because a TSV of
several GB in a tmpfs sits in memory beside the database.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import threading
import time
import uuid
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from protea.core.code_revision import DIRTY_SUFFIX, UNKNOWN, code_revision
from protea.core.contracts.operation import EmitFn
from protea.core.file_stage import file_sha256
from protea.core.method_runtime.bundle import LINES_FILE, MANIFEST_FILE, verify_bundle
from protea.core.method_runtime.contract import BundleRefused
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights

#: Seconds between the events a long step emits.
HEARTBEAT_SECONDS = 600
#: Seconds the container gets to stop when the wall-clock limit is reached.
STOP_GRACE_SECONDS = 30
#: The runtime image's name; its tag is the revision it was built from (ADR-D70).
RUNTIME_IMAGE = "protea-method-runtime"
#: Where the image reads the bundle, the queries and writes its output.
BUNDLE_MOUNT = "/bundle"
DATA_MOUNT = "/app/data"
OUTPUT_MOUNT = "/app/output"
QUERY_FILE = "queries.fasta"
PREDICTIONS_FILE = "predictions.tsv"
RECORD_FILE = "predictions.json"
LOG_FILE = "container.log"


def runtime_image() -> str:
    """The tag of the runtime image of the revision this process runs."""
    revision = code_revision()
    if revision == UNKNOWN or revision.endswith(DIRTY_SUFFIX):
        raise ValueError(
            f"this worker runs the revision {revision!r}, which names no runtime image: a "
            "method runs from the image of a committed revision"
        )
    return f"{RUNTIME_IMAGE}:{revision}"


@dataclass(frozen=True)
class ImageOnNode:
    """The image a tag names on the node: its id and its digest."""

    tag: str
    image_id: str
    digest: str


def image_on_node(tag: str) -> ImageOnNode:
    """The id and digest the node's podman holds under ``tag``."""
    proc = subprocess.run(
        ["podman", "image", "inspect", "--format", "{{.Id}} {{.Digest}}", tag],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    words = proc.stdout.split()
    if proc.returncode != 0 or len(words) != 2:
        raise ValueError(
            f"the node holds no image {tag}: build it with deploy/method_runtime/build_image.sh "
            f"({proc.stderr.strip()[-300:]})"
        )
    return ImageOnNode(tag, words[0], words[1])


def image_describe(image_id: str, code: str) -> dict[str, Any]:
    """The image's ``describe`` document for a method, read with no network."""
    proc = subprocess.run(
        ["podman", "run", "--rm", "--network", "none", image_id, "describe", "--method", code],
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    if proc.returncode != 0:
        raise ValueError(f"the image does not describe {code}: {proc.stderr.strip()[-300:]}")
    document = json.loads(proc.stdout)
    if not isinstance(document, dict):
        raise ValueError("the image's describe document is not a JSON object")
    return document


@dataclass(frozen=True)
class Resources:
    """What the container is given: the device, the memory ceiling, the card memory awaited."""

    device: str
    memory_gb: int
    min_free_card_mib: int | None

    @property
    def on_card(self) -> bool:
        return self.device == "gpu"


def resources_of(document: Mapping[str, Any], code: str) -> Resources:
    """The resources a describe document declares for ``code``, refused when it is not its own."""
    method = document.get("method") or {}
    declared = document.get("resources") or {}
    if method.get("code") != code:
        raise ValueError(f"the image describes {method.get('code')!r}, not {code!r}")
    device, memory = declared.get("device"), declared.get("memory_gb")
    if device not in ("cpu", "gpu") or not isinstance(memory, int) or memory <= 0:
        raise ValueError(f"the image declares no usable resources for {code}: {declared}")
    card = declared.get("min_free_card_mib")
    if device == "gpu" and not isinstance(card, int):
        raise ValueError(f"{code} runs on the card and declares no min_free_card_mib")
    return Resources(device, memory, card if device == "gpu" else None)


def bundle_root() -> str | None:
    """The folder bundles are synced into: the node's ``operation.method_bundle_root``."""
    from protea.config.tuning import get_tuning

    return get_tuning().operation.method_bundle_root


def checked_root(root: str | None) -> Path:
    """The node's bundle root, resolved, refused when unset or when it bounds nothing."""
    if not root:
        raise ValueError(
            "this node sets no operation.method_bundle_root, so it syncs and mounts no bundle; "
            "set PROTEA_TUNING__operation__method_bundle_root to a folder on disk"
        )
    try:
        base = Path(root).resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        raise ValueError(f"the node's bundle root {root} cannot be resolved: {exc}") from exc
    if base == Path(base.anchor):
        raise ValueError(f"the node's bundle root {root} resolves to {base}, which bounds nothing")
    return base


def _verified(folder: Path, root_sha256: str) -> Path:
    record = verify_bundle(folder).record
    if record.get("bundle_sha256") != root_sha256:
        raise BundleRefused(
            f"{folder} holds the bundle {record.get('bundle_sha256')}, not {root_sha256}"
        )
    return folder


def synced_bundle(store: Any, weights: ModelWeights, root: Path) -> tuple[Path, bool]:
    """The bundle's folder on the node, synced from its compartment when absent; and whether
    it had to be fetched.

    The folder is ``<root>/<bundle sha256>``. Absent, the compartment's files are fetched
    into a hidden folder beside it, verified against the bundle's record and the pinned
    root, and renamed into place, so a folder under the root's name is always whole.
    Present, it is verified the same way and refused, never repaired, when it differs.
    """
    folder = root / weights.sha256
    if folder.is_dir():
        return _verified(folder, weights.sha256), False
    prefix = weights.uri.removesuffix(f"/{LINES_FILE}")
    files = [str(f["path"]) for f in (weights.meta or {}).get("files", [])]
    partial = root / f".{weights.sha256}.partial-{uuid.uuid4().hex[:8]}"
    try:
        for path in [*files, MANIFEST_FILE, LINES_FILE]:
            target = partial / path
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open("wb") as handle:
                for chunk in store.iter_chunks(f"{prefix}/{path}"):
                    handle.write(chunk)
        _verified(partial, weights.sha256)
        try:
            partial.rename(folder)
        except OSError:
            if not folder.is_dir():
                raise
            return _verified(folder, weights.sha256), False
    finally:
        shutil.rmtree(partial, ignore_errors=True)
    return folder, True


@dataclass(frozen=True)
class ContainerRun:
    """One predict call: the image, the bundle, the method, the resources and the limit."""

    image_id: str
    bundle: Path
    method_id: str
    resources: Resources
    timeout_hours: float


def container_command(run: ContainerRun, work: Path, name: str) -> list[str]:
    """The ``predict`` call in the image: no network, the bundle read only, the ceiling set."""
    command = ["podman", "run", "--rm", "--name", name, "--network", "none"]
    if os.geteuid() != 0:
        # Rootless podman maps the image's user (protea, uid 1000) to a subordinate uid on the
        # host, which cannot write the run's output folder: the predictions file is refused with
        # Permission denied. keep-id runs the container as the worker's own user, who owns that
        # folder. Root podman refuses the option and needs no mapping.
        command += ["--userns", "keep-id"]
    if run.resources.on_card:
        command += ["--device", "nvidia.com/gpu=all"]
    command += [
        "-v", f"{run.bundle}:{BUNDLE_MOUNT}:ro",
        "-v", f"{work / 'in'}:{DATA_MOUNT}:ro",
        "-v", f"{work / 'out'}:{OUTPUT_MOUNT}",
        "--memory", f"{run.resources.memory_gb}g",
        run.image_id,
        "predict",
        "--bundle", BUNDLE_MOUNT,
        "--query_file", f"{DATA_MOUNT}/{QUERY_FILE}",
        "--output", f"{OUTPUT_MOUNT}/{PREDICTIONS_FILE}",
        "--method_id", run.method_id,
    ]  # fmt: skip
    return command


@contextmanager
def beating(emit: EmitFn, event: str, every: float) -> Iterator[None]:
    """Emit ``event`` every ``every`` seconds while the block runs, so a long step shows it is alive."""
    stop = threading.Event()
    started = time.monotonic()

    def beat() -> None:
        while not stop.wait(every):
            emit(event, None, {"elapsed_seconds": round(time.monotonic() - started)}, "info")

    thread = threading.Thread(target=beat, name=f"beat-{event}", daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()


def scratch_root() -> str | None:
    """The folder runs work in: the node's tuning, else the system's temporary folder.

    A method's TSV can be several GB, and on a node whose temporary folder is a tmpfs it
    would sit in memory beside the database, so a node sets
    ``PROTEA_TUNING__operation__method_scratch_dir`` to a folder on disk.
    """
    from protea.config.tuning import get_tuning

    root = get_tuning().operation.method_scratch_dir
    if root:
        Path(root).mkdir(parents=True, exist_ok=True)
    return root


def clear_previous_attempt(name: str) -> None:
    """Remove a container an interrupted attempt of this job left behind, if any."""
    subprocess.run(
        ["podman", "rm", "--force", "--ignore", "--time", str(STOP_GRACE_SECONDS), name],
        capture_output=True,
        timeout=STOP_GRACE_SECONDS + 120,
        check=False,
    )


def free_card_mib() -> int:
    """The least free memory over the node's cards, in MiB: the container is given all of them."""
    try:
        proc = subprocess.run(
            ["nvidia-smi", "--query-gpu=memory.free", "--format=csv,noheader,nounits"],
            capture_output=True,
            text=True,
            timeout=60,
            check=True,
        )
    except (FileNotFoundError, subprocess.CalledProcessError) as exc:
        raise ValueError(f"this node cannot read a card with nvidia-smi: {exc}") from exc
    return min(int(line) for line in proc.stdout.split())


def run_container(run: ContainerRun, work: Path, name: str, emit: EmitFn) -> None:
    """Run the container to its end, with an event every HEARTBEAT_SECONDS; stop it at the limit."""
    log = work / LOG_FILE
    started = time.monotonic()
    with log.open("wb") as out:
        proc = subprocess.Popen(
            container_command(run, work, name), stdout=out, stderr=subprocess.STDOUT
        )
        while True:
            try:
                code = proc.wait(timeout=HEARTBEAT_SECONDS)
                break
            except subprocess.TimeoutExpired:
                elapsed = time.monotonic() - started
                if elapsed > run.timeout_hours * 3600:
                    clear_previous_attempt(name)
                    proc.kill()
                    proc.wait()
                    raise TimeoutError(
                        f"the method ran past {run.timeout_hours} h and was stopped"
                    ) from None
                emit("run_method.running", None, {"elapsed_seconds": round(elapsed)}, "info")
    if code != 0:
        tail = log.read_bytes()[-2000:].decode("utf-8", "replace")
        emit("run_method.container_failed", None, {"returncode": code, "tail": tail}, "error")
        raise RuntimeError(f"the method's container exited {code}: {tail[-300:]}")


@dataclass(frozen=True)
class RunOutputs:
    """What a run left in the store, and the record the image wrote about the run."""

    predictions_key: str
    predictions_sha256: str
    provenance_key: str
    provenance: dict[str, Any]
    container_log_key: str | None = None


def content_key(prefix: str, kind: str, digest: str, suffix: str) -> str:
    """Store key of an output: the run's folder and the content's own hash."""
    return f"{prefix}/{kind}-{digest[:16]}{suffix}"


def store_outputs(store: Any, prefix: str, work: Path) -> RunOutputs:
    """Put the TSV and its record in the store under keys that carry their hash."""
    tsv = work / "out" / PREDICTIONS_FILE
    if not tsv.is_file():
        raise RuntimeError(f"the container exited 0 and wrote no {PREDICTIONS_FILE}")
    side = work / "out" / RECORD_FILE
    if not side.is_file():
        raise RuntimeError(
            f"the container wrote no {RECORD_FILE} beside its TSV: the record of what ran is "
            "part of the contract, and a run without it is not evidence"
        )
    record = json.loads(side.read_text())
    if not isinstance(record, dict):
        raise RuntimeError(f"{RECORD_FILE} is not a JSON object")
    sha = file_sha256(tsv)
    key = content_key(prefix, "predictions", sha, ".tsv")
    store.put(key, tsv)
    side_key = content_key(prefix, "provenance", file_sha256(side), ".json")
    store.put(side_key, side)
    return RunOutputs(key, sha, side_key, record)


def keep_log(store: Any, prefix: str, log: Path, emit: EmitFn) -> str | None:
    """Store the container's log, the only evidence of why a run died. Never raises."""
    if not log.is_file():
        return None
    try:
        key = content_key(prefix, "container-log", file_sha256(log), ".txt")
        store.put(key, log)
    except Exception as exc:  # a lost log must not hide the run's own error
        emit("run_method.container_log_lost", str(exc)[-300:], {}, "warning")
        return None
    emit("run_method.container_log", None, {"key": key, "bytes": log.stat().st_size}, "info")
    return key


__all__ = [
    "HEARTBEAT_SECONDS",
    "ContainerRun",
    "ImageOnNode",
    "Resources",
    "RunOutputs",
    "beating",
    "bundle_root",
    "checked_root",
    "clear_previous_attempt",
    "container_command",
    "content_key",
    "free_card_mib",
    "image_describe",
    "image_on_node",
    "keep_log",
    "resources_of",
    "run_container",
    "runtime_image",
    "scratch_root",
    "store_outputs",
    "synced_bundle",
]
