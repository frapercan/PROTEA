"""The cluster scripts of ADR-D59: what they ship and what they refuse.

``deploy/cluster/send_builder_code.sh`` ships ``builder_files.txt`` and nothing else,
so the list must be exactly the import closure of the measure and build tools inside
``protea/``, and that closure must need nothing a compute node lacks (the standard
library and pyarrow). The download and job scripts refuse a cut after the mark and a
UniProt release at or after the ceiling before they touch a byte; those refusals are
run here, offline.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests.helpers.import_closure import closure

ROOT = Path(__file__).resolve().parents[1]
CLUSTER = ROOT / "deploy" / "cluster"
#: Each tool a cluster runs, with what its compute node may need beyond the standard
#: library. The embedding bank runs the protea-backends plugins, so its node has the
#: cluster's own environment (numpy, torch and the plugins it discovers by entry point).
ENTRY_POINTS = {
    "protea.core.cut_photo.build": frozenset({"pyarrow"}),
    "protea.core.cut_photo.measure": frozenset({"pyarrow"}),
    "protea.core.homology.build": frozenset({"pyarrow"}),
    "protea.core.homology.self_scores": frozenset({"pyarrow"}),
    "protea.core.homology.diagnostics": frozenset({"pyarrow"}),
    "protea.core.embedding_bank.build": frozenset({"pyarrow", "numpy", "torch"}),
    "protea.core.lexicon_bank.build": frozenset({"pyarrow", "numpy", "torch", "triton"}),
    # torch only through protea.core.file_stage, which asks it about the card when it is
    # installed; the families run in the cluster's own environment, which has it.
    "protea.core.segment_families.build": frozenset({"pyarrow", "numpy", "torch"}),
    # The own segment encoder trains and reads its vectors on a card in the same environment.
    "protea.core.own_encoder.train": frozenset({"pyarrow", "numpy", "torch"}),
    "protea.core.own_encoder.vectors": frozenset({"pyarrow", "numpy", "torch"}),
    # The UniRef50 sample it is pretrained on is declared on a CPU node of that environment.
    "protea.core.own_encoder.uniref50": frozenset({"pyarrow", "numpy", "torch"}),
    # Its homologous pairs are prepared on a CPU node, its segment retrieval read on a card.
    "protea.core.own_encoder.homologous_pairs": frozenset({"pyarrow", "numpy", "torch"}),
    "protea.core.own_encoder.multi_vector_retrieval": frozenset({"pyarrow", "numpy", "torch"}),
    # The supervised heads are fitted, nested, on a card in the same environment.
    "protea.core.heads.train": frozenset({"pyarrow", "numpy", "torch"}),
    # The trees over the sources are fitted on a CPU node of an environment with the
    # platform's LightGBM and protea-contracts, whose source columns the trees read.
    "protea.core.reranker_sources.train": frozenset(
        {"pyarrow", "numpy", "lightgbm", "protea_contracts"}
    ),
    # The GO term codes run in their own environment (term_codes_environment.txt): the space
    # statistics' numpy, scipy and pyarrow, torch and the text encoder's transformers.
    "protea.core.term_codes.build": frozenset(
        {"numpy", "scipy", "pyarrow", "torch", "transformers"}
    ),
    # The calibration fits of stage G run on a CPU node of a fits-only environment with the
    # platform's numpy, scipy and pyarrow, whose cores they fit with.
    "protea.core.calibration_files.stage": frozenset({"pyarrow", "numpy", "scipy"}),
    # The annotation world model is fitted, nested, on a card of the heads' environment.
    "protea.core.world_model.build": frozenset({"pyarrow", "numpy", "scipy", "torch"}),
    # The truth-photo series asks it on a compute node and on the login node: the standard
    # library only; so do the history sources of a list, the companions' records the stream
    # reads before it deletes a GAF, and the dating of a GO file (run as a script by
    # fetch_source.sh).
    "protea.core.cut_photo.release_series": frozenset(),
    "protea.core.cut_photo.history_sources": frozenset(),
    "protea.core.cut_photo.companion_records": frozenset(),
    "protea.core.cut_photo.go_file_dates": frozenset(),
    # The photo companion and the GPAD and GPI census run on a compute node with pyarrow, and
    # so does the pass that writes the declaring release into any-row files made before it.
    "protea.core.cut_photo.companion": frozenset({"pyarrow"}),
    "protea.core.cut_photo.gpad_census": frozenset({"pyarrow"}),
    "protea.core.cut_photo.declaring_release": frozenset({"pyarrow"}),
    # The knowledge presence store and its instance views are built on a CPU node, and so are
    # the two passes read against a store that is already built: the one that compares its
    # views (invariant 7) and the one that sets the bits above a cut to a declared pattern
    # (invariant 6). Both stay outside the builder's own closure on purpose, and each
    # docstring says why: a pass inside it would change the builder of every store built
    # afterwards and leave the stores already written unable to agree with their own views.
    "protea.core.knowledge_presence.build": frozenset({"pyarrow"}),
    "protea.core.knowledge_presence.instance_views": frozenset({"pyarrow"}),
    "protea.core.knowledge_presence.prefix_invariance": frozenset({"pyarrow"}),
    # So are the ontology history store and its instance views.
    "protea.core.ontology_history.build": frozenset({"pyarrow"}),
    # So are the protein facts store, its flat-file passes and its instance views.
    "protea.core.protein_facts.build": frozenset({"pyarrow"}),
    # The observation attribution of every instance of a presence store runs on a CPU node.
    "protea.core.observation_model.build": frozenset({"pyarrow"}),
}


def _closure(entry_points: tuple[str, ...] = tuple(ENTRY_POINTS)) -> tuple[set[str], set[str]]:
    """The files under ``protea/`` the entry points import, and every outside module."""
    return closure(entry_points)


def _listed() -> set[str]:
    lines = (CLUSTER / "builder_files.txt").read_text(encoding="utf-8").splitlines()
    return {line.strip() for line in lines if line.strip() and not line.startswith("#")}


def test_the_shipped_list_is_the_import_closure_and_the_job_scripts() -> None:
    files, _ = _closure()
    listed = _listed()
    assert {name for name in listed if name.startswith("protea/")} == files
    scripts = {name for name in listed if not name.startswith("protea/")}
    assert scripts == {
        "deploy/cluster/cut_photo_measure.sh",
        "deploy/cluster/cut_photo_build.sh",
        "deploy/cluster/cut_photo_truth.sh",
        "deploy/cluster/cut_photo_truth_series.sh",
        "deploy/cluster/record_the_declaring_release.sh",
        "deploy/cluster/homology_build.sh",
        "deploy/cluster/homology_self_scores.sh",
        "deploy/cluster/homology_diagnostics.sh",
        "deploy/cluster/embedding_bank_prepare.sh",
        "deploy/cluster/embedding_bank.sh",
        "deploy/cluster/lexicon_bank.sh",
        "deploy/cluster/segment_families.sh",
        "deploy/cluster/own_encoder_bank.sh",
        "deploy/cluster/supervised_head.sh",
        "deploy/cluster/reranker_over_sources_fit.sh",
        "deploy/cluster/term_codes.sh",
        "deploy/cluster/calibration_fit.sh",
        "deploy/cluster/world_model.sh",
        "deploy/cluster/knowledge_presence.sh",
        "deploy/cluster/compare_instance_views.sh",
        "deploy/cluster/compare_prefix_invariance.sh",
        "deploy/cluster/ontology_history.sh",
        "deploy/cluster/protein_facts.sh",
        "deploy/cluster/observation_model.sh",
        "deploy/cluster/uniref50_extract.sh",
        "deploy/cluster/uniref50_prepare.sh",
        # Sourced by the jobs that stream a UniRef archive or the lines extracted from it.
        "deploy/cluster/uniref50_stream.sh",
        # Sourced by the jobs that read a manifest's status.
        "deploy/cluster/manifest_status.sh",
        # Not a job: the login node's download, which the runbooks run from the shipped code.
        "deploy/cluster/fetch_source.sh",
        # Not a job either: the login node's stream of a release list through fetch_source.sh.
        "deploy/cluster/fetch_release_series.sh",
        # Nor its fetch of the pilot's GPAD and GPI files.
        "deploy/cluster/fetch_gpad_and_gpi.sh",
        # Declared data the truth-photo series reads from the shipped code.
        "deploy/cluster/release_lists/instance_211/lookback_lattice.tsv",
        "deploy/cluster/release_lists/instance_211/release_series.tsv",
        "deploy/cluster/release_lists/instance_211/release_series_back_extension.tsv",
        "deploy/cluster/release_lists/instance_211/release_series_with_back_extension.tsv",
        "deploy/cluster/release_lists/instance_211/go_history_files.tsv",
        "deploy/cluster/release_lists/instance_211/gpad_gpi_pilot.tsv",
        # Declared tables the ontology history copies into every store it builds.
        "deploy/cluster/declared_tables/ontology_history/go_ref_renumbering.tsv",
        "deploy/cluster/declared_tables/ontology_history/mapping_file_aliases.tsv",
        "deploy/cluster/declared_tables/ontology_history/mapping_file_source_changes.tsv",
        "deploy/cluster/declared_tables/ontology_history/ontology_format_seams.tsv",
        "deploy/cluster/declared_tables/ontology_history/releases_with_two_builds.tsv",
    }
    assert all((ROOT / name).is_file() for name in scripts)


@pytest.mark.parametrize("entry_point", sorted(ENTRY_POINTS))
def test_each_tool_needs_only_what_its_node_has(entry_point: str) -> None:
    _, outside = _closure((entry_point,))
    allowed = ENTRY_POINTS[entry_point] | {"__future__"}
    unexpected = outside - set(sys.stdlib_module_names) - allowed
    assert not unexpected, f"a compute node would need {sorted(unexpected)}"


def _run(script: str, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(CLUSTER / script), *args],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


@pytest.mark.parametrize(
    "url",
    [
        "https://ftp.ebi.ac.uk/pub/databases/GO/goa/old/UNIPROT/goa_uniprot_all.gaf.228.gz",
        # The older series' name, which GOA used up to release 155: the mark holds under both.
        "https://ftp.ebi.ac.uk/pub/databases/GO/goa/old/UNIPROT/gene_association.goa_uniprot.228.gz",
        # The GPAD and GPI files GOA publishes beside each GAF, under both series' names.
        "https://ftp.ebi.ac.uk/pub/databases/GO/goa/old/UNIPROT/goa_uniprot_all.gpa.228.gz",
        "https://ftp.ebi.ac.uk/pub/databases/GO/goa/old/UNIPROT/goa_uniprot_all.gpi.228.gz",
        "https://ftp.ebi.ac.uk/pub/databases/GO/goa/old/UNIPROT/gp_association.goa_uniprot.228.gz",
        "https://ftp.ebi.ac.uk/pub/databases/GO/goa/old/UNIPROT/gp_information.goa_uniprot.228.gz",
        "https://ftp.uniprot.org/pub/databases/uniprot/previous_releases/release-2025_04/"
        "knowledgebase/uniprot_sprot-only2025_04.tar.gz",
    ],
)
def test_the_download_refuses_a_source_past_the_mark(url: str, tmp_path: Path) -> None:
    done = _run("fetch_source.sh", url, str(tmp_path / "file"), "10", "1")
    assert done.returncode == 2, done.stdout + done.stderr
    assert "REFUSED" in done.stdout
    assert not any(tmp_path.iterdir())


#: curl, stood in for: a HEAD request (-I) answers a redirect, then FAKE_SERVED as the
#: Content-Length (none when empty); a range request (-r S-E -o OUT) writes those bytes of
#: FAKE_BODY. Each request is logged in FAKE_CURL_CALLS.
FAKE_CURL = r"""#!/bin/bash
range= out= head= url=
while [ $# -gt 0 ]; do
  case $1 in
    -r) range=$2; shift ;;
    -o) out=$2; shift ;;
    --retry|--retry-delay) shift ;;
    -*I*) head=1 ;;
    http*) url=$1 ;;
  esac
  shift
done
if [ -n "$head" ]; then
  echo "HEAD $url" >> "$FAKE_CURL_CALLS"
  printf 'HTTP/1.1 301 Moved Permanently\r\nContent-Length: 0\r\n\r\nHTTP/1.1 200 OK\r\n'
  [ -n "${FAKE_SERVED:-}" ] && printf 'Content-Length: %s\r\n' "$FAKE_SERVED"
  printf '\r\n'
  exit 0
fi
echo "RANGE $range $url" >> "$FAKE_CURL_CALLS"
s=${range%-*}; e=${range#*-}
if [ -n "$out" ]; then
  tail -c +$((s + 1)) "$FAKE_BODY" | head -c $((e - s + 1)) > "$out"
else
  tail -c +$((s + 1)) "$FAKE_BODY" | head -c $((e - s + 1))
fi
"""
#: The GPI file of release 125, whose declared size was once a hundredth of the file's.
GPI_125 = "https://ftp.ebi.ac.uk/pub/databases/GO/goa/old/UNIPROT/gp_information.goa_uniprot.125.gz"


@pytest.mark.parametrize(
    ("declared", "served", "said"),
    [
        ("100", "100", "SOURCE_FETCHED"),
        ("10", "100", "declared 10 bytes, the server gives 100"),
        ("100", "", "the server gives no Content-Length"),
    ],
)
def test_the_download_fetches_only_the_size_the_server_gives(
    tmp_path: Path, declared: str, served: str, said: str
) -> None:
    """The byte ranges and the size check read the declared size: a smaller one would fetch,
    check and hash a prefix of the file."""
    body = tmp_path / "remote.gz"
    body.write_bytes(bytes(range(100)))
    curl = tmp_path / "bin" / "curl"
    curl.parent.mkdir()
    curl.write_text(FAKE_CURL)
    curl.chmod(0o755)
    calls = tmp_path / "calls"
    file = tmp_path / "goa" / "gp_information.goa_uniprot.125.gz"
    env = os.environ | {
        "PATH": f"{curl.parent}{os.pathsep}{os.environ['PATH']}",
        "FAKE_BODY": str(body),
        "FAKE_SERVED": served,
        "FAKE_CURL_CALLS": str(calls),
        "FETCH_RETRY_SECONDS": "0",
    }
    done = subprocess.run(
        ["bash", str(CLUSTER / "fetch_source.sh"), GPI_125, str(file), declared, "4"],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
        env=env,
    )
    assert said in done.stdout, done.stdout + done.stderr
    ranges = [c for c in calls.read_text().splitlines() if c.startswith("RANGE")]
    if served == declared:
        assert done.returncode == 0
        assert file.read_bytes() == body.read_bytes() and len(ranges) == 4
        return
    assert done.returncode == 1
    assert not ranges and not file.exists()


#: A Swiss-Prot archive, to show that a source that is not GOA's keeps the scheme it declares.
ARCHIVE_2013_01 = (
    "https://ftp.uniprot.org/pub/databases/uniprot/previous_releases/release-2013_01"
    "/knowledgebase/uniprot_sprot-only2013_01.tar.gz"
)


def _fetch_with_a_fake_curl(tmp_path: Path, url: str, **extra: str) -> tuple[str, list[str]]:
    """Runs the fetch of a hundred bytes with the fake curl; returns its log and its calls."""
    body = tmp_path / "remote.gz"
    body.write_bytes(bytes(range(100)))
    curl = tmp_path / "bin" / "curl"
    curl.parent.mkdir(exist_ok=True)
    curl.write_text(FAKE_CURL)
    curl.chmod(0o755)
    calls = tmp_path / "calls"
    done = subprocess.run(
        [
            "bash",
            str(CLUSTER / "fetch_source.sh"),
            url,
            str(tmp_path / "out" / "file.gz"),
            "100",
            "2",
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
        env=os.environ
        | {
            "PATH": f"{curl.parent}{os.pathsep}{os.environ['PATH']}",
            "FAKE_BODY": str(body),
            "FAKE_SERVED": "100",
            "FAKE_CURL_CALLS": str(calls),
            "FETCH_RETRY_SECONDS": "0",
            **extra,
        },
    )
    seen = calls.read_text().splitlines() if calls.exists() else []
    return done.stdout + done.stderr, seen


def test_the_goa_files_are_asked_for_over_the_scheme_it_is_given(tmp_path: Path) -> None:
    """EBI's TLS service refused nine of ten connections from the login node on 2026-12-16,
    while its plain http service answered the first try."""
    log, seen = _fetch_with_a_fake_curl(tmp_path, GPI_125, FETCH_GOA_SCHEME="http")
    assert "SOURCE_FETCHED" in log, log
    assert "GOA OVER PLAIN HTTP" in log
    assert seen and all(c.split()[-1].startswith("http://ftp.ebi.ac.uk/") for c in seen), seen


def test_the_goa_files_are_asked_for_over_the_declared_scheme_by_default(tmp_path: Path) -> None:
    log, seen = _fetch_with_a_fake_curl(tmp_path, GPI_125)
    assert "SOURCE_FETCHED" in log, log
    assert "GOA OVER PLAIN HTTP" not in log
    assert seen and all(c.split()[-1].startswith("https://ftp.ebi.ac.uk/") for c in seen), seen


def test_a_source_that_is_not_goa_keeps_the_scheme_it_declares(tmp_path: Path) -> None:
    log, seen = _fetch_with_a_fake_curl(tmp_path, ARCHIVE_2013_01, FETCH_GOA_SCHEME="http")
    assert "SOURCE_FETCHED" in log, log
    assert "GOA OVER PLAIN HTTP" not in log
    assert seen and all(c.split()[-1].startswith("https://ftp.uniprot.org/") for c in seen), seen


def test_a_scheme_other_than_plain_http_is_refused(tmp_path: Path) -> None:
    log, seen = _fetch_with_a_fake_curl(tmp_path, GPI_125, FETCH_GOA_SCHEME="ftp")
    assert "REFUSED: FETCH_GOA_SCHEME takes http, not ftp" in log, log
    assert not seen


@pytest.mark.parametrize(
    ("url", "not_after", "said"),
    [
        (
            "https://release.geneontology.org/2022-11-03/ontology/go.obo",
            "2022-09-16",
            "the GO release of 2022-11-03 is after 2022-09-16",
        ),
        ("https://current.geneontology.org/ontology/go.obo", "2022-09-16", "dated release folder"),
        # A purl resolves to a release folder, but only the folder's own URL is dated here.
        (
            "http://purl.obolibrary.org/obo/go/releases/2022-11-03/go.obo",
            "2022-09-16",
            "dated release folder",
        ),
        ("http://purl.obolibrary.org/obo/go.obo", "2022-09-16", "dated release folder"),
        ("https://example.org/mirror/go-basic.obo", "2022-09-16", "dated release folder"),
        ("https://release.geneontology.org/2016-11-01/ontology/go.obo", "", "needs NOT_AFTER"),
    ],
)
def test_the_download_refuses_a_go_release_it_cannot_date_before_the_cut(
    url: str, not_after: str, said: str, tmp_path: Path
) -> None:
    done = _run("fetch_source.sh", url, str(tmp_path / "go.obo"), "10", "1", "", "join", not_after)
    assert done.returncode == 2, done.stdout + done.stderr
    assert said in done.stdout
    assert not any(tmp_path.iterdir())


@pytest.mark.parametrize(
    ("version", "refused"),
    [
        ("releases/2016-10-29", False),
        ("releases/2022-11-03", True),
        # The form GO wrote before its release of 2014-02-25, checked the same way.
        ("2013-10-31", False),
        ("2022-11-03", True),
        # A value GO wrote in its release of 2013-06-01: compared as written, never parsed.
        ("2013-05-32", False),
    ],
)
def test_a_fetched_go_release_is_dated_by_its_header(
    version: str, refused: bool, tmp_path: Path
) -> None:
    """A file already fetched is checked as a new one: its data-version, then its sha256."""
    file = tmp_path / "2016-11-01" / "go.obo"
    file.parent.mkdir()
    file.write_text(f"format-version: 1.2\ndata-version: {version}\n\n[Term]\n", encoding="utf-8")
    url = "https://release.geneontology.org/2016-11-01/ontology/go.obo"
    size = str(file.stat().st_size)
    done = _run("fetch_source.sh", url, str(file), size, "1", "", "join", "2022-09-16")
    if refused:
        assert done.returncode == 2 and "after 2022-09-16" in done.stdout
        assert not file.exists()
        return
    assert done.returncode == 0, done.stdout + done.stderr
    assert f"data-version {version} {file}" in done.stdout
    assert "SOURCE_FETCHED" in done.stdout


def test_a_fetched_go_release_without_a_data_version_is_dated_by_its_folder(
    tmp_path: Path,
) -> None:
    """GO's files before its release of 2012-07-31 carry no data-version: their folder and
    their 'date:' line date them (invariant 31; tests/test_a_fetched_go_file_is_dated_by_its_folder.py)."""
    file = tmp_path / "2012-07-01" / "go.obo"
    file.parent.mkdir()
    file.write_text("format-version: 1.2\ndate: 29:06:2012 03:56\n\n[Term]\n", encoding="utf-8")
    url = "https://release.geneontology.org/2012-07-01/ontology/go.obo"
    size = str(file.stat().st_size)
    done = _run("fetch_source.sh", url, str(file), size, "1", "", "join", "2012-07-09")
    assert done.returncode == 0, done.stdout + done.stderr
    assert f"INTERNAL_DATE date 2012-06-29 2012-06-29 {file}" in done.stdout
    assert f"data-version none {file}" in done.stdout
    assert file.exists()


@pytest.mark.parametrize(
    ("mode", "not_after", "said"),
    [("everything", "2022-09-16", "MODE is"), ("all", "16/09/2022", "NOT_AFTER is a date")],
)
def test_the_term_codes_job_refuses_an_unknown_mode_or_bound(
    mode: str, not_after: str, said: str, tmp_path: Path
) -> None:
    args = ["python", str(tmp_path)] + [str(tmp_path)] * 4 + ["rev", mode, not_after]
    done = _run("term_codes.sh", *args)
    assert done.returncode == 2
    assert said in done.stdout


@pytest.mark.parametrize(
    ("seed", "mode", "part", "said"),
    [
        ("x", "train", "all", "SEED is"),
        ("0", "everything", "all", "MODE is"),
        ("0", "train", "inner:9-", "PART is"),
        ("0", "SAMPLE", "outer", "a SAMPLE runs PART all"),
    ],
)
def test_the_world_model_job_refuses_an_unknown_seed_mode_or_part(
    seed: str, mode: str, part: str, said: str, tmp_path: Path
) -> None:
    args = ["python", str(tmp_path)] + [str(tmp_path)] * 4 + ["rev", seed, mode, part]
    done = _run("world_model.sh", *args)
    assert done.returncode == 2
    assert said in done.stdout


def test_the_world_model_job_refuses_an_unknown_past(tmp_path: Path) -> None:
    # The eleventh argument picks the past the masks are calibrated on; held_at_cut is the
    # presence form's declared arm, and anything else is refused before a pass.
    args = ["python", str(tmp_path)] + [str(tmp_path)] * 4 + ["rev", "0", "train", "all"]
    done = _run("world_model.sh", *args, "intersected")
    assert done.returncode == 2
    assert "PAST is as_exported or held_at_cut" in done.stdout


def test_the_build_job_refuses_a_cut_past_the_mark(tmp_path: Path) -> None:
    args = ["python", str(tmp_path), "228", "2025-11-01", "2025_03", "2025-06-18"]
    args += [str(tmp_path)] * 3 + ["rev", "url", "0" * 64, "url"]
    args += [str(tmp_path / "kb"), "0" * 32, "url"]
    done = _run("cut_photo_build.sh", *args)
    assert done.returncode == 2
    assert "after the mark 227" in done.stdout


def test_the_truth_only_job_refuses_a_cut_past_the_mark(tmp_path: Path) -> None:
    args = ["python", str(tmp_path), "228", "2025-11-01", "2025_03", "2025-06-18"]
    args += [str(tmp_path)] * 3 + ["rev", "url", "0" * 64, "url"]
    done = _run("cut_photo_truth.sh", *args)
    assert done.returncode == 2
    assert "after the mark 227" in done.stdout


def test_the_measure_job_refuses_a_cut_past_the_mark(tmp_path: Path) -> None:
    args = ["python", str(tmp_path), "228", "2025-11-01", "2025_03", "2025-06-18"]
    args += [str(tmp_path / "sprot"), str(tmp_path / "uniref"), "0" * 32, str(tmp_path), "rev"]
    done = _run("cut_photo_measure.sh", *args)
    assert done.returncode == 2
    assert "after the mark 227" in done.stdout


def _repo_with_a_list(tmp_path: Path, listed: str) -> Path:
    """A git repository holding a copy of the send script beside a committed list."""
    cluster = tmp_path / "deploy" / "cluster"
    cluster.mkdir(parents=True)
    send = (CLUSTER / "send_builder_code.sh").read_text(encoding="utf-8")
    (cluster / "send_builder_code.sh").write_text(send, encoding="utf-8")
    (cluster / "builder_files.txt").write_text(listed, encoding="utf-8")
    git = ["git", "-C", str(tmp_path), "-c", "user.name=t", "-c", "user.email=t@example.org"]
    for args in (["init", "-q"], ["add", "-A"], ["commit", "-qm", "list"]):
        subprocess.run([*git, *args], check=True, capture_output=True, timeout=30)
    return cluster / "send_builder_code.sh"


def _send(script: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(script), "HEAD", "nowhere", "/tmp/x"],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


def test_the_send_refuses_a_name_that_is_not_protea_code(tmp_path: Path) -> None:
    script = _repo_with_a_list(tmp_path, "protea/core/marks.py\ndata/photo.parquet\n")
    done = _send(script)
    assert done.returncode == 2
    assert "REFUSED: data/photo.parquet is neither a Python file" in done.stdout


@pytest.mark.parametrize(
    ("name", "refused"),
    [
        ("deploy/cluster/release_lists/instance_211/release_series.tsv", False),
        ("deploy/cluster/release_lists/instance_211/photos.parquet", True),
        ("deploy/cluster/declared_tables/ontology_history/go_ref_renumbering.tsv", False),
        ("deploy/cluster/declared_tables/ontology_history/notes.parquet", True),
        ("deploy/cluster/notes.tsv", True),
    ],
)
def test_the_send_takes_a_release_list_and_no_other_data(
    tmp_path: Path, name: str, refused: bool
) -> None:
    """The release lists and the declared tables are declared data; nothing else is."""
    done = _send(_repo_with_a_list(tmp_path, f"protea/core/marks.py\n{name}\n"))
    assert ("REFUSED" in done.stdout) == refused, done.stdout


def test_the_send_reads_the_list_of_the_revision_not_of_the_working_tree(
    tmp_path: Path,
) -> None:
    # A working-tree list naming a data file is never read: the committed one is.
    script = _repo_with_a_list(tmp_path, "protea/core/marks.py\n")
    (script.parent / "builder_files.txt").write_text("data/photo.parquet\n", encoding="utf-8")
    done = _send(script)
    assert "REFUSED" not in done.stdout


#: ssh, stood in for: runs the remote command here, as the host would. With FAKE_CORRUPT,
#: the file it names is changed once it has arrived, before the manifest is checked.
FAKE_SSH = """#!/bin/bash
while [ "$1" = -o ]; do shift 2; done
shift
bash -c "$1" || exit
if [ -n "${FAKE_CORRUPT:-}" ] && [[ "$1" == mkdir* ]]; then
  for file in "$HOME"/code/*/"$FAKE_CORRUPT"; do echo changed >> "$file"; done
fi
"""


def _send_here(
    script: Path, tmp_path: Path, *, corrupt: str = ""
) -> subprocess.CompletedProcess[str]:
    """A send through the ssh stand-in; ``corrupt`` names a file changed on arrival."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "ssh").write_text(FAKE_SSH, encoding="utf-8")
    (bin_dir / "ssh").chmod(0o755)
    env = {"PATH": f"{bin_dir}:/usr/bin:/bin", "HOME": str(tmp_path / "host")}
    return subprocess.run(
        ["bash", str(script), "HEAD", "cluster", str(tmp_path / "host" / "code")],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
        env=env | {"FAKE_CORRUPT": corrupt},
    )


def test_the_send_writes_and_checks_a_sha256_manifest_on_the_host(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    listed = "protea/core/marks.py\ndeploy/cluster/fetch_source.sh\n"
    script = _repo_with_a_list(repo, listed)
    for name in ("protea/core/marks.py", "deploy/cluster/fetch_source.sh"):
        (repo / name).parent.mkdir(parents=True, exist_ok=True)
        (repo / name).write_bytes((ROOT / name).read_bytes())
    git = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.org"]
    for args in (["add", "-A"], ["commit", "-qm", "code"]):
        subprocess.run([*git, *args], check=True, capture_output=True, timeout=30)
    done = _send_here(script, tmp_path)
    assert done.returncode == 0, done.stdout + done.stderr
    assert "SHA256_CHECKED" in done.stdout and "sha256 manifest builder_files.sha256" in done.stdout
    sent = next((tmp_path / "host" / "code").iterdir())
    manifest = (sent / "builder_files.sha256").read_text().splitlines()
    assert sorted(line.split("  ", 1)[1] for line in manifest) == sorted(listed.split())


def test_a_file_that_does_not_arrive_as_committed_fails_the_send(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    script = _repo_with_a_list(repo, "protea/core/marks.py\n")
    (repo / "protea" / "core").mkdir(parents=True)
    (repo / "protea" / "core" / "marks.py").write_bytes(
        (ROOT / "protea/core/marks.py").read_bytes()
    )
    git = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.org"]
    for args in (["add", "-A"], ["commit", "-qm", "code"]):
        subprocess.run([*git, *args], check=True, capture_output=True, timeout=30)
    done = _send_here(script, tmp_path, corrupt="protea/core/marks.py")
    assert done.returncode == 1, done.stdout + done.stderr
    assert "FAILED: the files on cluster:" in done.stdout
    assert "protea/core/marks.py: FAILED" in done.stdout + done.stderr
