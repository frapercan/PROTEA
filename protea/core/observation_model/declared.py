"""The declared rows of the observation model: instrument events, seams and arms.

The ontology and annotation history addendum, sections 6.1, 6.3 and 6.4, under decision
B10 (a). Three tables are declared here as data, each with a canonical sha256 the
observation store's manifest records (:func:`declared_sha256`):

:data:`DECLARED_INSTRUMENT_EVENTS`
    The instrument's declared history, rows I01 to I42 of 6.1 (ontology files and content,
    mapping files, GO_REFs, the GAF format and scope, UniProt, the evidence vocabulary,
    assigners, curation blocks, GPAD). **Reporting and review only, never an input** (the
    critique, issue 6): several rest on files after the steps they describe (the 2022-07-01
    GO_REF catalogue, the inventory's hindsight). Inputs are the measured rows of
    :mod:`.instruments`, written per instance from facts at or before each step.
:data:`DECLARED_SEAMS`
    The seams of 6.3, each dated by declared snapshot spans, by the census's first release
    of a value, by a GO folder, or by the named blocks; :mod:`.seams` checks every one
    (invariant 47).
:data:`DECLARED_ARMS`
    The arms S12c pre-registers (6.4, B10 (a)): instrument-blind, attribution head and
    instrument-conditioned, each against the others, per instance, nothing fitted on
    labels after its cut. No architecture is chosen; the masked-target arm is not among
    them (it needs the author's explicit word, B10 (b)).

The two spans the attribution rules read, :data:`SCOPE_SPANS` (rule 4) and
:data:`FORMAT_SPANS` (rule 5), are the declared rows' own steps (I25, I29; I20, I23, I24),
known before any of the steps they describe is read.

Standard library only.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from typing import Any, Final

from protea.core.ontology_history.facts import Kind


@dataclass(frozen=True)
class DeclaredInstrumentEvent:
    """One declared row of the instrument history (6.1); reporting only."""

    event_id: str
    component: str
    when: str
    event: str
    evidence: str
    status: str
    status_note: str = ""
    scope: tuple[str, ...] = ()


def _row(*fields: Any) -> DeclaredInstrumentEvent:
    return DeclaredInstrumentEvent(*fields)


_V, _M, _U = "verified", "measured", "unverified"

#: Rows I01 to I42 of the addendum's 6.1, as written there (evidence: inv = the source
#: inventory's section, today = the addendum's own check of that day, crit = the critique).
DECLARED_INSTRUMENT_EVENTS: Final[tuple[DeclaredInstrumentEvent, ...]] = (
    _row(
        "I01",
        "ontology files",
        "GO folders 2010-11-01 .. 2012-07-01 (snapshots 89-110)",
        "go.obo without data-version",
        "inv 4",
        _V,
    ),
    _row(
        "I02",
        "ontology files",
        "folders 2012-08-01 .. 2014-02-01",
        "bare-date data-version; malformed 2012-08-32 and 2013-05-32",
        "inv 4; release list",
        _V,
    ),
    _row("I03", "ontology files", "folder 2014-03-01", "the releases/<date> form", "inv 4", _V),
    _row(
        "I04",
        "ontology files",
        "folder 2013-04-01 (snapshots 117 -> 118)",
        "go-basic and go-plus.owl first; go.obo and go-basic there are different builds",
        "inv 4; today 1, 2",
        _V,
    ),
    _row(
        "I05",
        "ontology files",
        "2013-07-01 .. 2018-02-01; 2017-02-01 .. 2022-07-01",
        "go-plus.obo, then go-plus.json",
        "today 7",
        _V,
    ),
    _row(
        "I06",
        "ontology files",
        "over 2012-2022",
        "taxon constraints carried by x-taxon-importer.owl, never_in_taxon.obo, go-plus, "
        "go_taxon_constraints.owl and go.obo",
        "inv 4, 5",
        _V,
        "verified as listed; the first go.obo folder with constraints unverified",
        ("taxon_constraint",),
    ),
    _row(
        "I07",
        "ontology content",
        "2013-04-01 -> 2016-04-01",
        "results_in edges gone; gocheck_do_not_annotate and gocheck_do_not_manually_annotate "
        "appear in go.obo",
        "today 5, 7",
        _V,
        "verified for the interval",
        ("subset:gocheck_do_not_annotate", "subset:gocheck_do_not_manually_annotate"),
    ),
    _row(
        "I08",
        "ontology content",
        "2016-04-01 -> 2022-07-01",
        "subset memberships 10,625 -> 2,610; xrefs 46,498 -> 25,675; never_in_taxon Typedef "
        "dropped, term_tracker_item added",
        "today 5; inv 5",
        _V,
        "verified for the interval; the steps unverified",
    ),
    _row(
        "I09",
        "ontology content",
        "every GO step",
        "named bulk edits (obsoletions, merges, re-parenting)",
        "measured by the store",
        _M,
    ),
    _row(
        "I10",
        "mapping files",
        "folders 2012-03-01 .. 2012-06-01",
        "spkw2go and spsl2go renamed uniprotkb_kw2go and uniprotkb_sl2go",
        "inv 7",
        _V,
    ),
    _row(
        "I11",
        "mapping files",
        "2012-09-01 (111); 2018-03-06 .. 2018-06-01 (176-179); 2018-07-02 .. 2019-02-01 (180-186)",
        "no external2go; then no interpro2go",
        "today 7",
        _V,
    ),
    _row(
        "I12",
        "mapping files",
        "folder 2015-10-01; between 125 and 183",
        "unirule2go first (GO_REF:0000104); IEA with/from HAMAP replaced by UniRule",
        "inv 3, 4, 7",
        _V,
        "verified as presence; the GOA release unverified",
        ("GO_REF:0000104", "with_from:HAMAP", "with_from:UniRule"),
    ),
    _row(
        "I13",
        "mapping files",
        "folders 2012-05-01 .. 2018-02-01",
        "unipathway2go present, then gone",
        "inv 4",
        _V,
    ),
    _row(
        "I14",
        "mapping files",
        "from 2016",
        "ec2go and reactome2go (rhea2go by 2022) generated from the ontology release; "
        "version lines lag their folders",
        "inv 4",
        _V,
    ),
    _row(
        "I15",
        "GO_REF",
        "2011-2012; 2016",
        "keyword and location GO_REFs renumbered (0000037/38 to 0000043; 0000039/40 to "
        "0000044; 0000023 obsolete); Compara 0000019 to 0000107, 0000049 obsolete",
        "inv 7",
        _V,
        "verified as entries; switch releases unverified",
        (
            "GO_REF:0000037",
            "GO_REF:0000038",
            "GO_REF:0000043",
            "GO_REF:0000039",
            "GO_REF:0000040",
            "GO_REF:0000044",
            "GO_REF:0000019",
            "GO_REF:0000107",
        ),
    ),
    _row(
        "I16",
        "GO_REF",
        "2016; 2020; 2021",
        "0000108 inter-ontology inference; 0000116 Rhea; 0000117 ARBA",
        "inv 3, 7",
        _V,
        "entries verified; first GOA releases unverified",
        ("GO_REF:0000108", "GO_REF:0000116", "GO_REF:0000117", "assigner:RHEA"),
    ),
    _row(
        "I17",
        "GO_REF catalogue",
        "folder 2019-03-10; 2022-07-01",
        "first catalogue in the folders; the 2022 copy deprecated, 31 OBSOLETE titles, "
        "0000057 dropped",
        "inv 7",
        _V,
    ),
    _row(
        "I18",
        "phylogenetic",
        "GO_REF year 2010; between 125 and 183",
        "PAINT (GO_REF:0000033) with/from from the PANTHER node only to node plus member genes",
        "inv 3, 7",
        _V,
        "counts verified; PAINT release dates unverified",
        ("GO_REF:0000033", "code:IBA", "with_from:PANTHER"),
    ),
    _row(
        "I19",
        "GAF format",
        "133 (2014-07-09); 137 (2014-11-26)",
        "!Generated:; !GO-version:",
        "inv 2",
        _V,
        "verified on sampled releases",
    ),
    _row("I20", "GAF format", "146 (2015-09-15)", "GAF 2.0 to 2.1", "inv 2", _V, "", ("relation",)),
    _row(
        "I21",
        "GAF format",
        "156 (2016-06-08)",
        "file renamed goa_uniprot_all.gaf.<N>.gz",
        "inv 2",
        _V,
    ),
    _row(
        "I22",
        "GAF format",
        "169 (2017-08-29)",
        "declared ontology go.owl to extensions/go-plus.owl",
        "inv 2",
        _V,
    ),
    _row(
        "I23",
        "GAF format",
        "202 (2021-02-17)",
        "GAF 2.2 declared; column 4 filled on 6 of 37,964 sampled rows",
        "inv 2",
        _V,
        "verified on the sample",
        ("relation",),
    ),
    _row(
        "I24",
        "GAF format",
        "203 (2021-04-12)",
        "a relation on every sampled row",
        "inv 2",
        _V,
        "verified on the first 512 KiB",
        ("relation",),
    ),
    _row(
        "I25",
        "GAF scope",
        "202",
        "header: UniProt reference proteomes, one protein per gene; 24.3 GB file",
        "inv 2",
        _V,
        "verified; cause unverified",
        ("membership",),
    ),
    _row(
        "I26",
        "GAF scope",
        "from 183 at the latest",
        "ComplexPortal and RNAcentral identifiers announced",
        "inv 2, 3",
        _V,
        "header verified; rows not counted",
    ),
    _row(
        "I27",
        "GAF content",
        "125 against 183's read part",
        "column 17 rows 6,715 against 259; column 11 fill 100 % against 96.9 %",
        "inv 3",
        _V,
        "counts verified; cause unverified (partial read)",
        ("isoform",),
    ),
    _row(
        "I28",
        "GAF content",
        "every release",
        "electronic rows dated by the release",
        "inv 3",
        _V,
        "verified (dates are never read)",
    ),
    _row(
        "I29",
        "UniProt",
        "2015_03 -> 2015_04 (140 -> 141)",
        "TrEMBL 92,124,243 -> 46,714,516 entries",
        "inv 7",
        _V,
        "counts verified; cause not in the files read",
        ("membership",),
    ),
    _row(
        "I30",
        "UniProt",
        "pairing",
        "gaps up to 377 days before 2014; a jump at 127 -> 128 (2013_01 to 2014_01)",
        "release list",
        _V,
    ),
    _row(
        "I31",
        "UniProt",
        "2010-2022",
        "flat-file format changes (evidence tags, DE forms)",
        "not read",
        _U,
        "not read",
    ),
    _row(
        "I32",
        "evidence vocabulary",
        "between 160 and 177",
        "HDA appears; HEP, HGI, HMP in 183's read part, absent from 125",
        "DESIGN 4.10; inv 3",
        _V,
        "verified for the interval",
        ("code:HDA", "code:HEP", "code:HGI", "code:HMP"),
    ),
    _row(
        "I33",
        "assigners",
        "160/177; 177/194",
        "ASPGD to AspGD; WormBase to WB (decision 22)",
        "DESIGN 3",
        _V,
        "",
        ("assigner:ASPGD", "assigner:AspGD", "assigner:WormBase", "assigner:WB"),
    ),
    _row(
        "I34",
        "assigners",
        "between 125 and 183",
        "RefGenome / GO_Central, EnsemblPlants/Gramene / EnsemblPlants, GeneDB_Pfalciparum / "
        "GeneDB; new EnsemblMetazoa, EnsemblProtists, SynGO",
        "inv 3",
        _V,
        "names and counts verified; rename semantics unverified",
    ),
    _row(
        "I35",
        "curation blocks",
        "177 -> 194",
        "component removal burst over 73,079 proteins (93,559 pairs)",
        "DESIGN 5.12",
        _V,
    ),
    _row(
        "I36",
        "curation blocks",
        "194 -> 205; 205 -> 211",
        "IPI +72 %; IC 7,435 -> 28,033 with ComplexPortal",
        "DESIGN 4.10",
        _V,
        "",
        ("code:IPI", "code:IC", "assigner:ComplexPortal"),
    ),
    _row(
        "I37",
        "curation blocks",
        "every atomic step",
        "named campaign blocks (decision 11)",
        "measured",
        _M,
    ),
    _row(
        "I38",
        "ontology files",
        "GO folders monthly to 2018-02-01, irregular from 2018-03-06",
        "a change of GO's release pipeline; text churn may partly be serialization",
        "inv 4; crit 3",
        _V,
        "folder dates verified; effect on content measured by the text-burst checks",
    ),
    _row(
        "I39",
        "ontology archive",
        "folders 2011-06-01, 2013-07-01, 2016-04-01, 2017-02-01",
        "written to the archive on 2020-12-22 (assembled or migrated then)",
        "crit 6",
        _V,
        "verified on four objects; the rest unverified",
    ),
    _row(
        "I40",
        "GAF header",
        "from 137",
        "the declared GO release can be later than the paired folder",
        "crit 7",
        _V,
        "verified at 183; flag ontology_lag",
    ),
    _row(
        "I41",
        "GPAD (B13)",
        "1.0 at 89, 101, 113; 1.1 by 119",
        "GPAD 1.1 writes a relation on every row, evidence as ECO ids",
        "crit 5; inv 1.2",
        _V,
        "verified on samples",
        ("relation",),
    ),
    _row(
        "I42",
        "GO annotation rules",
        "over 2010-2022",
        "GO's annotation quality-control rules remove or move annotations",
        "not read",
        _U,
        "availability of a history in the go-site repository unverified",
    ),
)


@dataclass(frozen=True)
class DeclaredSeam:
    """One seam of 6.3 and how its steps are found.

    ``dated_by`` names the source of its steps: ``spans`` (declared snapshot spans, each
    ``(first, last)``: the seam lies between those releases), ``census`` (the first release
    of each ``(census table, value)`` in ``census_values``), ``go_folder`` (the step whose
    paired GO folders cross ``go_folder``), ``named_blocks`` (the steps a block is named
    at) or ``gaf_header`` (every snapshot's declared GO release, which the presence store
    does not hold).
    """

    name: str
    instrument_events: tuple[str, ...]
    dated_by: str
    compared: str
    spans: tuple[tuple[int, int], ...] = ()
    census_values: tuple[tuple[str, str], ...] = ()
    go_folder: str = ""
    fact_kind: int | None = None
    categories: tuple[str, ...] = ()


DATED_BY: Final[tuple[str, ...]] = (
    "spans",
    "census",
    "go_folder",
    "ontology_first_fact",
    "ontology_bulk",
    "named_blocks",
    "gaf_header",
)
#: The fact kind of a taxon constraint in the ontology history store.
TAXON_CONSTRAINT_KIND: Final[int] = int(Kind.TAXON_CONSTRAINT)

DECLARED_SEAMS: Final[tuple[DeclaredSeam, ...]] = (
    DeclaredSeam(
        "gaf_2_0_to_2_1",
        ("I20",),
        "spans",
        "keys per channel and relation class; key continuity",
        ((145, 146),),
    ),
    DeclaredSeam(
        "gaf_file_rename", ("I21",), "spans", "GAF lineage; rows per channel", ((155, 156),)
    ),
    DeclaredSeam(
        "declared_ontology_to_go_plus",
        ("I22",),
        "spans",
        "naming drops under the paired release",
        ((168, 169),),
    ),
    DeclaredSeam(
        "gaf_2_2_scope_note_and_large_file",
        ("I23", "I25"),
        "spans",
        "relation class per key; census rows by member flag and taxon",
        ((201, 202), (202, 203)),
    ),
    DeclaredSeam(
        "relation_written",
        ("I24",),
        "spans",
        "relation class per key equal; written-relation distribution",
        ((202, 203),),
    ),
    DeclaredSeam(
        "trembl_redundancy_removal",
        ("I29",),
        "spans",
        "census rows by member flag; members lost by accession kind; left_membership retractions",
        ((140, 141),),
    ),
    DeclaredSeam(
        "hamap_to_unirule_go_ref_renumbering_inter_ontology_arba",
        ("I12", "I15", "I16"),
        "census",
        "signature keys lost and gained on the same term with the old and new source; "
        "electronic-kind continuity",
        census_values=(
            ("reference_class", "GO_REF:0000104"),
            ("reference_class", "GO_REF:0000043"),
            ("reference_class", "GO_REF:0000044"),
            ("reference_class", "GO_REF:0000107"),
            ("reference_class", "GO_REF:0000108"),
            ("reference_class", "GO_REF:0000116"),
            ("reference_class", "GO_REF:0000117"),
            ("with_from_prefixes", "UniRule"),
        ),
    ),
    DeclaredSeam(
        "new_evidence_codes",
        ("I32",),
        "census",
        "recoded against new keys",
        census_values=(("code", "HDA"), ("code", "HEP"), ("code", "HGI"), ("code", "HMP")),
    ),
    DeclaredSeam(
        "phylogenetic_with_from_form",
        ("I18",),
        "census",
        "applied (node, term) continuity",
        census_values=(("code_by_with_from_prefixes", "IBA\tUniProtKB"),),
    ),
    DeclaredSeam(
        "mapping_archive_gaps",
        ("I11",),
        "spans",
        "applied mappings fill; the published lag unknown",
        ((110, 111), (175, 186)),
    ),
    DeclaredSeam(
        "go_basic_introduced",
        ("I04",),
        "spans",
        "the truth view's source changes; both views compared (2.7)",
        ((117, 118),),
    ),
    DeclaredSeam(
        "go_plus_obo_to_json",
        ("I05",),
        "go_folder",
        "both read; disagreements counted per fact kind; reader-specific kinds masked",
        go_folder="2018-03-06",
    ),
    DeclaredSeam(
        "go_release_pipeline",
        ("I38",),
        "go_folder",
        "text-kind events per kind by the description-length rule; a burst "
        "attributed instrument:ontology_format",
        go_folder="2018-03-06",
    ),
    DeclaredSeam(
        "isoform_column",
        ("I27",),
        "census",
        "isoforms side rows per step; key continuity of the canonical accessions",
        census_values=(("columns", "17"),),
    ),
    DeclaredSeam(
        "declared_go_release_lag",
        ("I40",),
        "gaf_header",
        "the declared release against the paired folder; ontology causes of the step "
        "reported with ontology_lag",
    ),
    DeclaredSeam(
        "gpad_version_and_relations",
        ("I41",),
        "spans",
        "relation per row; ECO against GAF codes; row alignment with the GAF",
        ((113, 119),),
    ),
    DeclaredSeam(
        "taxon_constraints_into_go_obo",
        ("I06",),
        "ontology_first_fact",
        "go-plus and go.obo constraint sets equal",
        fact_kind=TAXON_CONSTRAINT_KIND,
    ),
    DeclaredSeam(
        "subset_and_xref_purges",
        ("I07", "I08"),
        "ontology_bulk",
        "ontology signal only; no annotation event expected (the gocheck subsets excepted: rule 7)",
        categories=("subset_removed|", "xref_removed|"),
    ),
    DeclaredSeam(
        "uniprot_pairing_jumps",
        ("I30",),
        "spans",
        "reviewed-status changes, member runs",
        ((127, 128),),
    ),
    DeclaredSeam(
        "campaign_and_bulk_blocks",
        ("I35", "I36", "I37"),
        "named_blocks",
        "per-assigner held-out analysis and block exclusion (decision 11)",
    ),
)

#: The declared scope steps of rule 4 (I25, I29) and format seams of rule 5 (I20, I23, I24),
#: as snapshot spans. I41's GPAD seam is not a GAF event's: GPAD rows are not in the store.
SCOPE_SPANS: Final[tuple[tuple[int, int], ...]] = ((140, 141), (201, 202), (202, 203))
FORMAT_SPANS: Final[tuple[tuple[int, int], ...]] = ((145, 146), (201, 202), (202, 203))


@dataclass(frozen=True)
class DeclaredArm:
    """One arm S12c pre-registers (6.4); declared, no architecture chosen."""

    name: str
    targets: str
    inputs: str
    reading: str


DECLARED_ARMS: Final[tuple[DeclaredArm, ...]] = (
    DeclaredArm(
        "instrument_blind",
        "every event of every group, as S12c is designed",
        "no instrument state",
        "every transition reading three ways: all events, world-classed, instrument-classed "
        "with campaign-flagged events apart",
    ),
    DeclaredArm(
        "attribution_head",
        "every event stays a target in every group; an extra head predicts each event's "
        "primary class, so the instrument's share is learned and read beside the world's",
        "no instrument state",
        "as instrument_blind, plus the class head's calibration per class",
    ),
    DeclaredArm(
        "instrument_conditioned",
        "every event of every group",
        "the step's instrument state (step_instrument_state.parquet) as an input known at the "
        "later snapshot, computed per instance from facts measured at or before it; at an "
        "opening cut read twice: no instrument change, and the instrument forecast",
        "as instrument_blind, for each of the two states at the cut",
    ),
)

#: What the arms never do (6.4): the scored truth is unchanged, and no arm masks targets.
ARM_RULES: Final[tuple[str, ...]] = (
    "the scored truth never changes: the evaluator's windows, the stored groundtruth, "
    "invariant 9 (invariant 48)",
    "nothing fitted on labels after each instance's cut",
    "no masked-target arm without the author's explicit word (B10 (b))",
)


def declared_sha256(rows: Any) -> str:
    """The canonical sha256 of a declared table: its rows as sorted-key JSON."""
    payload = json.dumps([asdict(r) for r in rows], sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def declared_record() -> dict[str, Any]:
    """The declared tables' sha256s and sizes, as the manifest records them."""
    return {
        "instrument_events": {
            "rows": len(DECLARED_INSTRUMENT_EVENTS),
            "sha256": declared_sha256(DECLARED_INSTRUMENT_EVENTS),
            "input": False,
        },
        "seams": {"rows": len(DECLARED_SEAMS), "sha256": declared_sha256(DECLARED_SEAMS)},
        "arms": {
            "rows": len(DECLARED_ARMS),
            "sha256": declared_sha256(DECLARED_ARMS),
            "names": [arm.name for arm in DECLARED_ARMS],
            "rules": list(ARM_RULES),
        },
    }


__all__ = [
    "ARM_RULES",
    "DATED_BY",
    "DECLARED_ARMS",
    "DECLARED_INSTRUMENT_EVENTS",
    "DECLARED_SEAMS",
    "FORMAT_SPANS",
    "SCOPE_SPANS",
    "TAXON_CONSTRAINT_KIND",
    "DeclaredArm",
    "DeclaredInstrumentEvent",
    "DeclaredSeam",
    "declared_record",
    "declared_sha256",
]
