"""The shared fold assignment of an instance: protein groups, five folds, one digest.

Every fit of an instance (regime calibration, the calibrated maximum, the
champion, the heads' cross-fitting, the reranker, the stratum mixture) scores a
protein with models trained without its fold, and all of them use one
assignment, so a protein's inputs at every level come from models that excluded
the same fold.

**Groups.** The connected components of the graph whose nodes are accessions and
sequence md5s and whose edges are the (accession, ``sequence_md5``) pairs of the
``cut_photo_member`` rows carrying the truth or the superset flag in the
instance's photos. Two accessions share a group when they share a sequence at any
cut of the instance, and an accession whose sequence changed between cuts joins
both sequences' groups, so a protein's twins never score it.

**Assignment.** ``fold(group) = int(sha256(seed + "|" + smallest accession), 16)
mod count``, with the seed recorded (the ladder's is ``ladder-folds-1``). An
accession that no photo of the instance holds is its own group, by the same rule,
so its fold is the same wherever it is asked for.

**Digest.** The sha256 of the sorted lines ``"<accession>,<fold>\\n"`` of every
accession the photos hold. Every fit records it, with the seed, the count and the
photos, and refuses an input fitted under another digest
(:func:`refuse_other_assignment`).

**Kept once per instance.** Given a store, :func:`fold_assignment` keeps the first
assignment it draws for an instance under a key named by the seed, the count and the
photos (each by id and manifest sha256), and every later draw is checked against the
kept one: its folds must hash to its digest and its digest must be the fresh draw's.

Nothing here imports the database at module level: the one reader,
:func:`fold_assignment`, takes a session, and the rest is pure.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import numpy as np

if TYPE_CHECKING:  # pragma: no cover - typing only
    from sqlalchemy.orm import Session

#: The separator between the seed and a group's smallest accession in the hashed text.
SEED_SEPARATOR = "|"


class FoldsDiffer(ValueError):
    """An input was fitted under another fold assignment than the fit reading it."""


class PhotoWithoutManifest(ValueError):
    """A photo of the instance has no manifest, so the assignment kept for it cannot be named."""


def _root(parent: dict[str, str], node: str) -> str:
    """The representative of ``node``'s component, compressing the path behind it."""
    root = node
    while parent[root] != root:
        root = parent[root]
    while parent[node] != root:
        parent[node], node = root, parent[node]
    return root


def protein_groups(pairs: Iterable[tuple[str, str | None]]) -> dict[str, str]:
    """Each accession's group, named by the group's smallest accession.

    ``pairs`` are (accession, sequence md5) edges; a pair without an md5 adds the
    accession alone. Union-find over accession and md5 nodes, spelled apart so an
    accession can never be mistaken for a sequence.
    """
    parent: dict[str, str] = {}

    def add(node: str) -> None:
        parent.setdefault(node, node)

    for accession, md5 in pairs:
        left = f"a:{accession}"
        add(left)
        if md5:
            right = f"s:{md5}"
            add(right)
            a, b = _root(parent, left), _root(parent, right)
            if a != b:
                parent[max(a, b)] = min(a, b)
    members: dict[str, list[str]] = {}
    for node in parent:
        if node.startswith("a:"):
            members.setdefault(_root(parent, node), []).append(node[2:])
    return {
        accession: min(accessions) for accessions in members.values() for accession in accessions
    }


def group_fold(smallest_accession: str, seed: str, count: int) -> int:
    """The fold of a group: the seeded sha256 of its smallest accession, modulo ``count``."""
    if count < 2:
        raise ValueError(f"a fold assignment needs at least two folds, not {count}")
    text = f"{seed}{SEED_SEPARATOR}{smallest_accession}".encode()
    return int(hashlib.sha256(text).hexdigest(), 16) % count


def assignment_digest(folds: Mapping[str, int]) -> str:
    """The sha256 of the sorted ``"<accession>,<fold>\\n"`` lines."""
    lines = "".join(f"{accession},{fold}\n" for accession, fold in sorted(folds.items()))
    return hashlib.sha256(lines.encode()).hexdigest()


@dataclass(frozen=True)
class FoldAssignment:
    """One instance's assignment: each accession's fold, how it was drawn and its digest."""

    seed: str
    count: int
    photo_ids: tuple[str, ...]
    folds: Mapping[str, int]
    groups: int
    largest_group: int
    digest: str
    photo_releases: tuple[int, ...] = field(default=())

    def fold_of(self, accession: str) -> int:
        """The accession's fold; one no photo holds is its own group."""
        found = self.folds.get(accession)
        return group_fold(accession, self.seed, self.count) if found is None else found

    def folds_of(self, accessions: Sequence[str]) -> np.ndarray:
        """The folds of ``accessions``, as an integer array in their order."""
        return np.fromiter(
            (self.fold_of(a) for a in accessions), dtype=np.int64, count=len(accessions)
        )

    def outside(self, accessions: Iterable[str]) -> int:
        """How many of ``accessions`` no photo of the instance holds (each its own group)."""
        return sum(1 for a in set(accessions) if a not in self.folds)

    def document(self) -> dict[str, Any]:
        """The whole assignment, every accession's fold included, as the store keeps it."""
        return {**self.record(), "folds": dict(sorted(self.folds.items()))}

    @classmethod
    def from_document(cls, document: Mapping[str, Any]) -> FoldAssignment:
        """An assignment read back from the store, refused unless its folds hash to its digest."""
        folds = {str(a): int(f) for a, f in document["folds"].items()}
        if assignment_digest(folds) != document["digest"]:
            raise FoldsDiffer("a kept fold assignment does not hash to the digest it records")
        return cls(
            seed=str(document["seed"]),
            count=int(document["count"]),
            photo_ids=tuple(str(p) for p in document["photo_ids"]),
            folds=folds,
            groups=int(document["groups"]),
            largest_group=int(document["largest_group"]),
            digest=str(document["digest"]),
            photo_releases=tuple(int(r) for r in document["photo_releases"]),
        )

    def record(self) -> dict[str, Any]:
        """What a fit records about the assignment it used."""
        return {
            "seed": self.seed,
            "count": self.count,
            "photo_ids": list(self.photo_ids),
            "photo_releases": list(self.photo_releases),
            "digest": self.digest,
            "accessions": len(self.folds),
            "groups": self.groups,
            "largest_group": self.largest_group,
        }


def assign_folds(
    pairs: Iterable[tuple[str, str | None]],
    *,
    seed: str,
    count: int,
    photos: Sequence[tuple[str, int]] = (),
) -> FoldAssignment:
    """The assignment of the accessions in ``pairs``: groups, their folds and the digest.

    ``photos`` are the (photo id, cut release) pairs the edges were read from,
    recorded with the assignment.
    """
    group_of = protein_groups(pairs)
    sizes: dict[str, int] = {}
    for smallest in group_of.values():
        sizes[smallest] = sizes.get(smallest, 0) + 1
    fold_of_group = {smallest: group_fold(smallest, seed, count) for smallest in sizes}
    folds = {accession: fold_of_group[smallest] for accession, smallest in group_of.items()}
    return FoldAssignment(
        seed=seed,
        count=count,
        photo_ids=tuple(str(photo) for photo, _ in photos),
        folds=folds,
        groups=len(sizes),
        largest_group=max(sizes.values(), default=0),
        digest=assignment_digest(folds),
        photo_releases=tuple(int(release) for _, release in photos),
    )


_MEMBER_PAIRS = (
    "SELECT accession, sequence_md5 FROM cut_photo_member "
    "WHERE photo_id = ANY(CAST(:photos AS uuid[])) AND (truth OR superset)"
)


def instance_photos(session: Session, release: int) -> list[tuple[str, int]]:
    """The full photos of an instance: every full photo whose cut is at or before ``release``."""
    from sqlalchemy import text

    rows = session.execute(
        text(
            "SELECT id, cut_release FROM cut_photo WHERE kind = 'full' AND cut_release <= :r "
            "ORDER BY cut_release"
        ),
        {"r": int(release)},
    ).all()
    return [(str(photo), int(cut)) for photo, cut in rows]


_PHOTO_MANIFESTS = (
    "SELECT id::text, manifest_sha256 FROM cut_photo WHERE id = ANY(CAST(:photos AS uuid[]))"
)


def assignment_key(seed: str, count: int, photos: Mapping[str, str]) -> str:
    """The store key of an assignment: its seed, count and photos (id to manifest sha256)."""
    named = json.dumps(
        {"seed": seed, "count": count, "photos": dict(sorted(photos.items()))},
        sort_keys=True,
        separators=(",", ":"),
    )
    return f"calibration-folds/{hashlib.sha256(named.encode()).hexdigest()}.json"


def fold_assignment(
    session: Session,
    photos: Sequence[tuple[str, int]],
    seed: str,
    count: int,
    store: Any | None = None,
) -> FoldAssignment:
    """The instance's assignment, drawn from the truth and superset members of ``photos``.

    It is drawn from the members every time. With a ``store``, the instance's
    assignment is kept under a key named by the seed, the count and its photos'
    manifests (:func:`assignment_key`), and every later draw is checked against it: a
    kept assignment that does not hash to its own digest, or whose digest is not the
    fresh draw's (its photos' members, or the drawing rule, changed since), is refused
    (:class:`FoldsDiffer`); a photo without a manifest to name it by is refused on its own
    (:class:`PhotoWithoutManifest`).
    """
    from sqlalchemy import text

    if not photos:
        raise ValueError("a fold assignment is drawn over at least one photo of the instance")
    ids = [str(photo) for photo, _ in photos]
    rows = session.execute(text(_MEMBER_PAIRS), {"photos": ids}).all()
    pairs = [(str(accession), None if md5 is None else str(md5)) for accession, md5 in rows]
    assignment = assign_folds(pairs, seed=seed, count=count, photos=photos)
    if store is None:
        return assignment
    manifests: dict[str, str] = {
        str(photo): str(sha)
        for photo, sha in session.execute(text(_PHOTO_MANIFESTS), {"photos": ids}).all()
        if sha
    }
    unnamed = [photo for photo in ids if photo not in manifests]
    if unnamed:
        raise PhotoWithoutManifest(
            f"photos {unnamed} have no manifest, so the assignment kept for the instance cannot "
            "be named by what its photos hold"
        )
    key = assignment_key(seed, count, {photo: manifests[photo] for photo in ids})
    if not store.exists(key):
        store.put(key, json.dumps(assignment.document(), sort_keys=True).encode())
        return assignment
    kept = FoldAssignment.from_document(json.loads(store.get(key)))
    if kept.digest != assignment.digest:
        raise FoldsDiffer(
            f"the assignment kept for this instance ({kept.digest[:12]}) is not the one its "
            f"photos' members draw ({assignment.digest[:12]}); the members or the drawing rule "
            "changed since it was kept"
        )
    return assignment


def refuse_other_assignment(
    recorded: Mapping[str, Any], assignment: FoldAssignment, *, what: str
) -> None:
    """Refuse an input whose recorded assignment is not ``assignment``, naming what differs."""
    differ = {
        key: (recorded.get(key), value)
        for key, value in (
            ("seed", assignment.seed),
            ("count", assignment.count),
            ("digest", assignment.digest),
        )
        if recorded.get(key) != value
    }
    if differ:
        raise FoldsDiffer(
            f"{what} was fitted under another fold assignment ({differ}); a protein's input "
            "from it may come from a model that saw the protein's fold, so a fit on this "
            "assignment cannot read it"
        )


__all__ = [
    "SEED_SEPARATOR",
    "FoldAssignment",
    "FoldsDiffer",
    "PhotoWithoutManifest",
    "assign_folds",
    "assignment_digest",
    "assignment_key",
    "fold_assignment",
    "group_fold",
    "instance_photos",
    "protein_groups",
    "refuse_other_assignment",
]
