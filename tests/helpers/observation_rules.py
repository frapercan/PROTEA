"""A store whose steps hold one event of each kind rules 4 to 13 attribute.

Six snapshots, 188, 190, 194, 201, 202 and 205, each paired with a GO folder of its own (so
a snapshot's ordinal is its GO release's), whose ``external2go`` folder holds the
``interpro2go`` and ``ec2go`` files the published lag is read from. The presence store
reads every snapshot with one obo file, :data:`TERMS` (the cut axis); the ontology history
store's go.obo differs from it at GO release 201, where ``GO:0000011`` enters
``gocheck_do_not_annotate``, ``GO:0000010`` is obsoleted and ``GO:0000013`` is merged into
``GO:0000012``.

The step 194 -> 201 holds (each protein's direct term, its expected class):

- ``E1`` gains an ``IEA`` key on an applied fact new at the step, published from GO
  release 190 on (``instrument:mapping``, lag 2); ``E1B`` one never published
  (``instrument:mapping``, ``unpublished_at_step``);
- ``E2`` loses an ``IEA`` key whose applied fact is gone, withdrawn from the mapping file
  at GO release 194 (``instrument:mapping``, lag 1); ``E2B`` one still published
  (``instrument:mapping``, ``unpublished_at_step``);
- ``E3S``, ``E3C``, ``E3U`` gain an ``IEA`` key on an applied fact ``H1`` holds throughout,
  with the md5 the same, changed and unknown (``instrument:signature_release``,
  ``world:sequence_change``, ``unresolved`` with ``sequence_unknown``);
- ``E4`` and ``E5`` gain a reviewed-field (EC) and a Compara key on stable facts
  (``world:entry_curation``, ``instrument:orthology_pipeline``);
- ``E6A`` and ``E6B`` gain a GO_REF:0000108 key from ``GO:0006412``, ``E6A`` with its own
  key on that term new at the step and ``E6B`` with it held (``world:propagated``,
  ``instrument:ontology_inference``);
- ``X1`` and ``X2`` gain an ``IBA`` key whose UniProtKB member first held the term
  experimentally after the PANTHER node's fact last changed (``X1``,
  ``world:propagated``) or before it (``X2``, ``instrument:phylogenetic_release``);
  ``X3``'s member is no accession of the store (``members_unresolved``);
- ``C1`` and ``C2`` gain an ``ISS`` key from a UniProtKB source that held the term
  experimentally (``world:propagated``) and one that did not (``world:new_assertion``);
- ``D1`` and ``D2`` lose their key on the term entering the subset and on the term
  obsoleted (``instrument:ontology_rule``); ``G1`` gains a new key on the merge target
  (``world:new_assertion``).

The scope and format step 201 -> 202 holds ``A9``, outside Swiss-Prot, losing its only
curated row and its membership (``instrument:scope``), ``K1`` recoded (``instrument:format``)
and ``K3``'s relation class turned ``contributes_to`` (``instrument:format``). The coarser step
202 -> 205 contains the declared span 202 -> 203: ``A10`` leaving and ``K2`` recoded there
carry ``seam_inside_step`` and fall to the later rules.

:func:`stores` builds both; ``later`` changes what snapshots 202 and 205 and GO releases
202 and 205 hold, so a reading of the steps up to 201 must not move.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Final

from protea.core.knowledge_presence.store import Store, open_store
from protea.core.observation_model.ontology_steps import OntologySteps
from protea.core.ontology_history.layout import MAPPING_FOLDER, SINGLE_PATHS, local_path
from tests.helpers import ontology_history
from tests.helpers.presence_companions import scenario_list
from tests.helpers.presence_photos import TERMS as SCENARIO_TERMS
from tests.helpers.presence_photos import PhotoSpec, Row, build_from, obo_text

RELEASES: Final[tuple[int, ...]] = (188, 190, 194, 201, 202, 205)
#: GOA dates in order, those of 194 and 205 the declared lattice's.
DATES: Final[dict[int, date]] = {
    188: date(2019, 2, 1),
    190: date(2019, 6, 1),
    194: date(2019, 11, 12),
    201: date(2020, 12, 1),
    202: date(2021, 3, 1),
    205: date(2021, 11, 9),
}
#: The step every rule from 7 to 13 is read on, and its ordinals.
STEP: Final[tuple[int, int]] = (194, 201)
#: The declared scope and format step, and the coarser step around a declared span.
SEAM_STEP: Final[tuple[int, int]] = (201, 202)
COARSE_STEP: Final[tuple[int, int]] = (202, 205)

OBSOLETED, DO_NOT_ANNOTATE, MERGE_TARGET, MERGED = (
    "GO:0000010",
    "GO:0000011",
    "GO:0000012",
    "GO:0000013",
)
HYDROLASE, CATALYTIC, NUCLEUS, TRANSLATION, STRESS = (
    "GO:0016787",
    "GO:0003824",
    "GO:0005634",
    "GO:0006412",
    "GO:0006950",
)
#: The cut axis: the scenario's terms and four process leaves, all of them live.
TERMS: Final[tuple[dict[str, Any], ...]] = (
    *SCENARIO_TERMS,
    *(
        {"id": t, "namespace": "biological_process", "is_a": ["GO:0008150"]}
        for t in (OBSOLETED, DO_NOT_ANNOTATE, MERGE_TARGET, MERGED)
    ),
)


def _md5(letter: str) -> str:
    return letter * 32


@dataclass(frozen=True)
class Protein:
    """One protein's rows, each held at the ordinals given, and its md5 per ordinal."""

    accession: str
    rows: tuple[tuple[Row, tuple[int, ...]], ...]
    md5: tuple[str | None, ...] = (_md5("a"),) * len(RELEASES)


ALL: Final[tuple[int, ...]] = tuple(range(len(RELEASES)))
FROM_STEP: Final[tuple[int, ...]] = (3, 4, 5)
BEFORE_STEP: Final[tuple[int, ...]] = (0, 1, 2)


def _iea(accession: str, reference: str, item: str, term: str, assigner: str) -> Row:
    return (accession, term, "", "IEA", reference, item, assigner)


def _ida(accession: str, term: str, code: str = "IDA", qualifier: str = "") -> Row:
    return (accession, term, qualifier, code, "PMID:100", "", "UniProt")


def _iba(accession: str, node: str, member: str, term: str = HYDROLASE) -> Row:
    with_from = f"PANTHER:{node}|{member}" if member else f"PANTHER:{node}"
    return (accession, term, "", "IBA", "GO_REF:0000033", with_from, "GO_Central")


def proteins(later: bool = False) -> list[Protein]:
    """Every protein of the scenario; ``later`` changes only what follows snapshot 201."""
    after = (4, 5)
    return [
        # The holder of every stable applied fact, at every snapshot.
        Protein(
            "H11111",
            (
                (
                    _iea("H11111", "GO_REF:0000002", "InterPro:IPR000001", HYDROLASE, "InterPro"),
                    ALL,
                ),
                (_iea("H11111", "GO_REF:0000003", "EC:1.1.1.1", CATALYTIC, "UniProt"), ALL),
                (_iea("H11111", "GO_REF:0000107", "Ensembl:ENSG9", NUCLEUS, "Ensembl"), ALL),
                (_iea("H11111", "GO_REF:0000108", TRANSLATION, STRESS, "GOC"), ALL),
            ),
        ),
        Protein(
            "E11111",
            (
                (
                    _iea("E11111", "GO_REF:0000002", "InterPro:IPR000010", HYDROLASE, "InterPro"),
                    FROM_STEP,
                ),
                (_ida("E11111", NUCLEUS), ALL),
            ),
        ),
        Protein(
            "E1B111",
            (
                (
                    _iea("E1B111", "GO_REF:0000002", "InterPro:IPR000011", HYDROLASE, "InterPro"),
                    FROM_STEP,
                ),
                (_ida("E1B111", NUCLEUS), ALL),
            ),
        ),
        Protein(
            "E22222",
            (
                (
                    _iea("E22222", "GO_REF:0000002", "InterPro:IPR000020", CATALYTIC, "InterPro"),
                    BEFORE_STEP + ((4,) if later else ()),
                ),
                (_ida("E22222", NUCLEUS), ALL),
            ),
        ),
        Protein(
            "E2B222",
            (
                (
                    _iea("E2B222", "GO_REF:0000002", "InterPro:IPR000021", CATALYTIC, "InterPro"),
                    BEFORE_STEP,
                ),
                (_ida("E2B222", NUCLEUS), ALL),
            ),
        ),
        Protein(
            "E3S333",
            (
                (
                    _iea("E3S333", "GO_REF:0000002", "InterPro:IPR000001", HYDROLASE, "InterPro"),
                    FROM_STEP,
                ),
                (_ida("E3S333", NUCLEUS), ALL),
            ),
        ),
        Protein(
            "E3C333",
            (
                (
                    _iea("E3C333", "GO_REF:0000002", "InterPro:IPR000001", HYDROLASE, "InterPro"),
                    FROM_STEP,
                ),
                (_ida("E3C333", NUCLEUS), ALL),
            ),
            md5=(_md5("b"),) * 3 + (_md5("c"),) * 3,
        ),
        Protein(
            "E3U333",
            (
                (
                    _iea("E3U333", "GO_REF:0000002", "InterPro:IPR000001", HYDROLASE, "InterPro"),
                    FROM_STEP,
                ),
                (_ida("E3U333", NUCLEUS), ALL),
            ),
            md5=(None,) * len(RELEASES),
        ),
        Protein(
            "E44444",
            (
                (_iea("E44444", "GO_REF:0000003", "EC:1.1.1.1", CATALYTIC, "UniProt"), FROM_STEP),
                (_ida("E44444", NUCLEUS), ALL),
            ),
        ),
        Protein(
            "E55555",
            (
                (_iea("E55555", "GO_REF:0000107", "Ensembl:ENSG9", NUCLEUS, "Ensembl"), FROM_STEP),
                (_ida("E55555", HYDROLASE), ALL),
            ),
        ),
        Protein(
            "E6A666",
            (
                (_iea("E6A666", "GO_REF:0000108", TRANSLATION, STRESS, "GOC"), FROM_STEP),
                (_ida("E6A666", TRANSLATION), FROM_STEP),
                (_ida("E6A666", NUCLEUS), ALL),
            ),
        ),
        Protein(
            "E6B666",
            (
                (_iea("E6B666", "GO_REF:0000108", TRANSLATION, STRESS, "GOC"), FROM_STEP),
                (_ida("E6B666", TRANSLATION), ALL),
            ),
        ),
        # The PANTHER nodes' holders, from snapshot 190 on, and the members.
        Protein("Y11111", ((_iba("Y11111", "PTN000001", ""), (1, 2, 3, 4, 5)),)),
        Protein("Y22222", ((_iba("Y22222", "PTN000002", ""), (1, 2, 3, 4, 5)),)),
        Protein(
            "M11111", ((_ida("M11111", NUCLEUS), ALL), (_ida("M11111", HYDROLASE), (2, 3, 4, 5)))
        ),
        Protein("M22222", ((_ida("M22222", HYDROLASE), ALL),)),
        Protein("X11111", ((_iba("X11111", "PTN000001", "UniProtKB:M11111"), FROM_STEP),)),
        Protein("X22222", ((_iba("X22222", "PTN000002", "UniProtKB:M22222"), FROM_STEP),)),
        Protein("X33333", ((_iba("X33333", "PTN000001", "UniProtKB:Z99999"), FROM_STEP),)),
        # The curated sources.
        Protein("S11111", ((_ida("S11111", CATALYTIC), ALL),)),
        Protein(
            "S22222",
            ((_ida("S22222", NUCLEUS), ALL),)
            + (((_ida("S22222", HYDROLASE), after),) if later else ()),
        ),
        Protein(
            "C11111",
            (
                (
                    ("C11111", CATALYTIC, "", "ISS", "PMID:21", "UniProtKB:S11111", "UniProt"),
                    FROM_STEP,
                ),
                (_ida("C11111", NUCLEUS), ALL),
            ),
        ),
        Protein(
            "C22222",
            (
                (
                    ("C22222", HYDROLASE, "", "ISS", "PMID:22", "UniProtKB:S22222", "UniProt"),
                    FROM_STEP,
                ),
                (_ida("C22222", NUCLEUS), ALL),
            ),
        ),
        # The ontology's annotation rules and a merge target.
        Protein(
            "D11111",
            ((_ida("D11111", DO_NOT_ANNOTATE), BEFORE_STEP), (_ida("D11111", NUCLEUS), ALL)),
        ),
        Protein(
            "D22222", ((_ida("D22222", OBSOLETED), BEFORE_STEP), (_ida("D22222", NUCLEUS), ALL))
        ),
        Protein(
            "G11111", ((_ida("G11111", MERGE_TARGET), FROM_STEP), (_ida("G11111", NUCLEUS), ALL))
        ),
        # The declared scope and format step, and the coarser step around a span.
        Protein(
            "A99999",
            ((("A99999", CATALYTIC, "", "ISS", "PMID:31", "", "UniProt"), (3,)),),
            md5=(None,) * len(RELEASES),
        ),
        Protein(
            "K11111",
            (
                (_ida("K11111", CATALYTIC), (0, 1, 2, 3)),
                (_ida("K11111", CATALYTIC, "IMP"), (4, 5)),
            ),
        ),
        Protein(
            "K33333",
            (
                (_ida("K33333", CATALYTIC), (0, 1, 2, 3)),
                (_ida("K33333", CATALYTIC, qualifier="contributes_to"), (4, 5)),
            ),
        ),
        Protein(
            "A10000",
            ((("A10000", CATALYTIC, "", "ISS", "PMID:32", "", "UniProt"), (4,)),),
            md5=(None,) * len(RELEASES),
        ),
        Protein(
            "K22222",
            (
                (_ida("K22222", HYDROLASE), (0, 1, 2, 3, 4)),
                (_ida("K22222", HYDROLASE, "IMP"), (5,)),
            ),
        ),
    ]


def specs(later: bool = False) -> list[PhotoSpec]:
    """One photo per snapshot: each protein's rows held there, Swiss-Prot when its md5 is,
    with its flat file's (empty) secondary accessions, so every merge is known."""
    held = proteins(later)
    return [
        PhotoSpec(
            release,
            DATES[release],
            [row for p in held for row, at in p.rows if ordinal in at],
            swissprot={p.accession: p.md5[ordinal] for p in held if p.md5[ordinal] is not None},
            terms=TERMS,
            secondaries=[],
        )
        for ordinal, release in enumerate(RELEASES)
    ]


def go_date(release: int) -> date:
    return DATES[release] - timedelta(days=3)


def _history_terms(ordinal: int) -> str:
    """The history's go.obo at GO ordinal ``ordinal``: the rule events from 201 on."""
    terms = [dict(t) for t in TERMS]
    changed = ordinal >= RELEASES.index(201)
    if changed:
        terms = [t for t in terms if t["id"] != MERGED]
        for term in terms:
            if term["id"] == OBSOLETED:
                term["obsolete"] = True
                term.pop("is_a")
            if term["id"] == MERGE_TARGET:
                term["alt_id"] = [MERGED]
    text = obo_text(go_date(RELEASES[ordinal]).isoformat(), terms)
    if changed:
        text = text.replace(
            f"id: {DO_NOT_ANNOTATE}\n", f"id: {DO_NOT_ANNOTATE}\nsubset: gocheck_do_not_annotate\n"
        )
    header = 'subsetdef: gocheck_do_not_annotate "Term not to be used for direct annotation"\n'
    return text.replace("\n\n", f"\n{header}\n", 1)


#: Each mapping file line, held at the GO ordinals given (``later`` adds what follows 201).
def _mapping_lines(later: bool) -> dict[str, list[tuple[str, tuple[int, ...]]]]:
    interpro = [
        (f"InterPro:IPR000010 Ten > GO:hydrolase activity ; {HYDROLASE}", (1, 2, 3, 4, 5)),
        (f"InterPro:IPR000020 Twenty > GO:catalytic activity ; {CATALYTIC}", (0, 1)),
        (f"InterPro:IPR000021 Twentyone > GO:catalytic activity ; {CATALYTIC}", ALL),
        (f"InterPro:IPR000001 One > GO:hydrolase activity ; {HYDROLASE}", ALL),
    ]
    if later:
        interpro.append(
            (f"InterPro:IPR000011 Eleven > GO:hydrolase activity ; {HYDROLASE}", (4, 5))
        )
        interpro[1] = (interpro[1][0], (0, 1, 5))
    return {
        "interpro2go": interpro,
        "ec2go": [(f"EC:1.1.1.1 > GO:catalytic activity ; {CATALYTIC}", ALL)],
    }


def ontology_store(root: Path, later: bool = False) -> OntologySteps:
    """The ontology history store of the six GO folders, each with its mapping files."""
    archive = root / "archive"
    mappings = _mapping_lines(later)
    for ordinal, release in enumerate(RELEASES):
        when = go_date(release)
        path = archive / local_path(when, "go_obo", SINGLE_PATHS["go_obo"])
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(_history_terms(ordinal), encoding="utf-8")
        version = f"!version date: {(when - timedelta(days=5)).strftime('%Y/%m/%d')} 10:00:00\n"
        for name, lines in mappings.items():
            text = version + "".join(f"{line}\n" for line, at in lines if ordinal in at)
            mapping = archive / local_path(when, MAPPING_FOLDER, f"ontology/external2go/{name}")
            mapping.parent.mkdir(parents=True, exist_ok=True)
            mapping.write_text(text, encoding="utf-8")
    rows = [(r, DATES[r].isoformat(), go_date(r).isoformat()) for r in RELEASES]
    ontology_history.write_release_list(root / "list.tsv", rows)
    code, folder = ontology_history.scenario_store(root, RELEASES[-1])
    assert code == 0 and folder is not None, code
    return OntologySteps(folder)


def presence_store(root: Path, later: bool = False) -> Store:
    chosen = specs(later)
    folder, _manifest = build_from(root, scenario_list(root, RELEASES[-1], chosen, extras={}))
    return open_store(folder)


def stores(root: Path, later: bool = False) -> tuple[Store, OntologySteps]:
    """The scenario's presence store and ontology history store under ``root``."""
    return presence_store(root / "presence", later), ontology_store(root / "ontology", later)


__all__ = [
    "COARSE_STEP",
    "DATES",
    "RELEASES",
    "SEAM_STEP",
    "STEP",
    "TERMS",
    "ontology_store",
    "presence_store",
    "proteins",
    "specs",
    "stores",
]
