#!/usr/bin/env python3
"""Refresh PROTEA's copy of the semantic model from a release tag, or check the copy.

The copy lives in ``protea/core/semantic_model/`` (see that package's docstring):
``concepts.json``, the model's ``data/concepts.yaml`` at the tag converted to JSON,
and ``pin.json``, the pin record (the repository, the tag, the commit the tag names,
the model's version, and the sha256 of each vendored file and of its source).

Refresh from a tag::

    python scripts/sync_semantic_model.py --tag v0.2.9
    python scripts/sync_semantic_model.py --tag v0.2.9 --commit <the commit the tag must name>

The tag alone is fetched into a scratch repository (``git fetch --depth 1``), its
commit is resolved and, with ``--commit``, must be the one given; the version the
tag names must be the version its concepts declare. The copy and the pin record are
then written, deterministically: the same tag gives the same bytes.

The web app's front page names the pinned version too, as ``semanticModelVersion`` in
``apps/web/lib/ladderStatus.json``. A refresh writes it with the pin, changing that field
and no other byte of the file, so every pull request that moves the pin moves it in the
same change; ``apps/web/tests/frontPageStory.test.ts`` holds it to ``pin.json`` as well.

Check the copy::

    python scripts/sync_semantic_model.py --check            # offline: the files hash as pinned
    python scripts/sync_semantic_model.py --check --remote   # and the tag still names the commit

The offline check is what the tests and the lint gate run; it also finds a
``semanticModelVersion`` other than the pin's version. ``--remote`` asks the repository
again, so a tag moved after it was pinned is found.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from protea.core import semantic_model  # noqa: E402

#: The model's repository, and the name the pin record gives it.
REPOSITORY = "https://github.com/frapercan/protein-function-prediction-semantic-model"
MODEL = "frapercan/protein-function-prediction-semantic-model"
#: The model's file the copy is made from, and the copy's name.
SOURCE = "data/concepts.yaml"
COPY = "concepts.json"
#: The web app's ladder status, whose ``semanticModelVersion`` the front page names.
LADDER_STATUS = ROOT / "apps" / "web" / "lib" / "ladderStatus.json"
#: That field as the file writes it, so a refresh rewrites its value and nothing else.
LADDER_VERSION_FIELD = re.compile(r'("semanticModelVersion"\s*:\s*")([^"\\]*)(")')


def git(*args: str, cwd: Path | None = None) -> str:
    """Run git and return its output; a failure stops the script with git's own words."""
    done = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, check=False)
    if done.returncode != 0:
        raise SystemExit(f"git {' '.join(args)} failed: {done.stderr.strip()}")
    return done.stdout


def fetch_tag(repository: str, tag: str, scratch: Path) -> tuple[str, bytes]:
    """The commit ``tag`` names in ``repository`` and the source file's bytes at it."""
    git("init", "-q", str(scratch))
    git("fetch", "-q", "--depth", "1", repository, f"refs/tags/{tag}:refs/tags/{tag}", cwd=scratch)
    commit = git("rev-parse", f"refs/tags/{tag}^{{commit}}", cwd=scratch).strip()
    blob = subprocess.run(
        ["git", "show", f"{commit}:{SOURCE}"], cwd=scratch, capture_output=True, check=False
    )
    if blob.returncode != 0:
        raise SystemExit(f"{tag} holds no {SOURCE}: {blob.stderr.decode(errors='replace').strip()}")
    return commit, blob.stdout


def remote_commit(repository: str, tag: str) -> str:
    """The commit ``tag`` names in ``repository`` now, peeled when the tag is annotated."""
    lines = git("ls-remote", "--tags", repository, f"refs/tags/{tag}", f"refs/tags/{tag}^{{}}")
    found = dict(reversed(line.split("\t")) for line in lines.splitlines() if line.strip())
    commit = found.get(f"refs/tags/{tag}^{{}}") or found.get(f"refs/tags/{tag}")
    if not commit:
        raise SystemExit(f"{repository} has no tag {tag}")
    return commit


def as_json(source: bytes) -> bytes:
    """The concepts as JSON: one conversion, the same bytes for the same source."""
    document = yaml.safe_load(source.decode("utf-8"))
    return (json.dumps(document, ensure_ascii=False, indent=1) + "\n").encode("utf-8")


def shown(path: Path) -> str:
    """``path`` as the messages give it: from the repository's root when it lies inside."""
    return str(path.relative_to(ROOT)) if path.is_relative_to(ROOT) else str(path)


def ladder_status_with(ladder_status: Path, version: str) -> str:
    """The ladder status's text with ``semanticModelVersion`` set to ``version``.

    Every other byte of the file is kept. A file without exactly one such field, at its top
    level, stops the refresh before anything is written.
    """
    if not ladder_status.is_file():
        raise SystemExit(f"{shown(ladder_status)} is missing: nothing written")
    text = ladder_status.read_text(encoding="utf-8")
    rewritten, fields = LADDER_VERSION_FIELD.subn(
        lambda found: found.group(1) + version + found.group(3), text
    )
    if fields != 1 or json.loads(rewritten).get("semanticModelVersion") != version:
        raise SystemExit(
            f"{shown(ladder_status)} does not hold one semanticModelVersion field at its top"
            f" level ({fields} found): nothing written"
        )
    return rewritten


def ladder_status_problems(ladder_status: Path, version: str) -> list[str]:
    """What keeps the ladder status from naming the pinned ``version``: empty when it does."""
    if not ladder_status.is_file():
        return [f"{shown(ladder_status)} is missing"]
    named = json.loads(ladder_status.read_text(encoding="utf-8")).get("semanticModelVersion")
    if named != version:
        return [
            f"{shown(ladder_status)} names the semantic model version {named!r}, not the pinned"
            f" {version}: move it with the pin (a refresh from the tag writes both)"
        ]
    return []


def refresh(
    tag: str,
    commit: str | None,
    repository: str,
    folder: Path,
    ladder_status: Path | None = None,
) -> str:
    """Write the copy and its pin record from ``tag``; return what was written, in words.

    With ``ladder_status``, the web app's ladder status gets the tag's version as its
    ``semanticModelVersion`` too, checked before anything is written.
    """
    with tempfile.TemporaryDirectory(prefix="semantic-model-") as scratch:
        found, source = fetch_tag(repository, tag, Path(scratch))
    if commit is not None and found != commit:
        raise SystemExit(f"{tag} names {found}, not the commit given, {commit}: nothing written")
    copy = as_json(source)
    version = str(json.loads(copy)["version"])
    if tag != f"v{version}":
        raise SystemExit(f"{tag} holds the concepts of version {version}: nothing written")
    pin = {
        "model": MODEL,
        "repository": repository,
        "tag": tag,
        "commit": found,
        "version": version,
        "files": [
            {
                "path": COPY,
                "source": SOURCE,
                "source_sha256": hashlib.sha256(source).hexdigest(),
                "sha256": hashlib.sha256(copy).hexdigest(),
            }
        ],
    }
    status = None if ladder_status is None else ladder_status_with(ladder_status, version)
    (folder / COPY).write_bytes(copy)
    (folder / "pin.json").write_text(json.dumps(pin, indent=2) + "\n", encoding="utf-8")
    written = f"vendored {MODEL} {tag} ({found}) into {folder}"
    if ladder_status is None or status is None:
        return written
    ladder_status.write_text(status, encoding="utf-8")
    return f"{written}; {shown(ladder_status)} names {version}"


def check(folder: Path, remote: bool, ladder_status: Path | None = None) -> list[str]:
    """What is wrong with the copy in ``folder``: offline, and with ``remote`` the tag too.

    With ``ladder_status``, a ``semanticModelVersion`` there other than the pin's version is
    a problem too.
    """
    pin_path = folder / "pin.json"
    problems = semantic_model.copy_problems(pin_path)
    if ladder_status is not None:
        problems += ladder_status_problems(ladder_status, semantic_model.read_pin(pin_path).version)
    if remote:
        pin = semantic_model.read_pin(pin_path)
        now = remote_commit(pin.repository, pin.tag)
        if now != pin.commit:
            problems.append(
                f"{pin.tag} names {now} in {pin.repository}, not the pinned {pin.commit}"
            )
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--tag", help="the release tag to vendor, such as v0.2.9")
    action.add_argument("--check", action="store_true", help="check the copy instead")
    parser.add_argument("--commit", help="the commit the tag must name (refresh only)")
    parser.add_argument("--repository", default=REPOSITORY, help="the model's repository")
    parser.add_argument("--remote", action="store_true", help="with --check: ask the repository")
    parser.add_argument("--folder", type=Path, default=semantic_model.HERE, help=argparse.SUPPRESS)
    parser.add_argument("--ladder-status", type=Path, default=LADDER_STATUS, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.check:
        problems = check(args.folder, args.remote, args.ladder_status)
        for problem in problems:
            print(f"semantic model copy: {problem}", file=sys.stderr)
        if not problems:
            print(
                f"semantic model copy: {semantic_model.read_pin(args.folder / 'pin.json').tag} holds"
            )
        return 1 if problems else 0
    print(refresh(args.tag, args.commit, args.repository, args.folder, args.ladder_status))
    return 0


if __name__ == "__main__":
    sys.exit(main())
