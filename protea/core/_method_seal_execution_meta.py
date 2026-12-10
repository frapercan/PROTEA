"""The ``meta`` keys of a prediction set that are NOT method identity, each with why.

Part of :mod:`protea.core.method_seal`, which imports this mapping as its
``_EXECUTION_META`` and reads it exactly as it did when the mapping lived there: a key
classified here is excused from agreeing, with the reason it cannot change a result. It
lives apart so the seal's module stays within the size budget of ``check_smells.py``;
a key is classified by adding it here with its reason, never by leaving it out.
"""

from __future__ import annotations

from collections.abc import Mapping

EXECUTION_META: Mapping[str, str] = {
    "scored_from": (
        "which candidate set a scored set was scored from. The id of a row, "
        "like id: a method re-run and scored again has another, and the method "
        "it ran is the candidate set's record, copied into the scored set's"
    ),
    "scoring_config_id": (
        "which ScoringConfig row the arithmetic was read from. Two rows holding "
        "the same arithmetic score alike, and the arithmetic itself is the "
        "scoring key, which is identity"
    ),
    "denied_removed": (
        "how many candidates the bank's denials removed. A consequence of the "
        "data the method met, not a choice: two runs of the same method over "
        "different queries remove different numbers. The choice is the "
        "denials key, which is identity"
    ),
    "neighbourhoods_recorded": (
        "that every neighbour each query's search returned was recorded beside the "
        "candidates (prediction_neighbourhood). It changes no candidate, and the "
        "neighbours follow from the method's inputs, which are identity"
    ),
    "batch_size": (
        "how many queries ride in one forward pass. The search is per query and "
        "the arithmetic does not read the batch, so the same query gets the same "
        "neighbours at 256 or at 1024. This exclusion becomes wrong the day a "
        "backend builds an index per batch, which is why it is written down "
        "rather than assumed"
    ),
    "job_id": (
        "which job row ran it. Load-bearing provenance and not method: a set "
        "re-run under a new job id is the same method, and requiring it to agree "
        "would refuse every comparison for the same reason id would"
    ),
    # The keys a native method's set carries (protea.core.method_write). Its
    # identity is method_id, the method row with its recipe and pins, which is
    # an identity column; these are labels of it or counts of what it met.
    "algorithm": (
        "'native_method' on every set a native method writes. It follows from "
        "method_id being set, and method_id is identity"
    ),
    "method": (
        "the method's short name, read off the row method_id names. It cannot "
        "move unless method_id does"
    ),
    "targets_with_a_term": (
        "how many of the targets got a row, counted off the rows written. A "
        "consequence of the data, like denied_removed"
    ),
    "targets_without_a_sequence": (
        "how many targets had no sequence to read. Which ones follows from the "
        "population and the cut, both identity"
    ),
    "aspects": (
        "what a count map's fit found per aspect: its sizes and the strength the "
        "bits chose. Outcomes of the method over its inputs, which are identity "
        "(method_id with its pins, the cut, the population)"
    ),
    "source": (
        "where an ingested file was read from and what its scan counted (rows, "
        "unknown terms, aspect disagreements). The location of the same bytes "
        "can change and the counts follow from them; the bytes are named by "
        "predictions_sha256, which is identity"
    ),
    # The two keys every native writer of the literature ladder adds
    # (run_term_frequency, run_homology_transfer, run_own_annotations, run_co_annotation).
    "evidence_artifact": (
        "the uri and sha256 of a parquet of the facts behind a native set's rows: a "
        "homology vote's donors, a term frequency's counts, the channels of an own "
        "annotation, the pair counts of a co-annotation. They follow from the method's "
        "inputs and recipe, which are identity, and the same facts written again under a "
        "new job land on the same sha256"
    ),
    "written_counts": (
        "what a native writer read, wrote, forced or left out: targets, rows, hits, "
        "twins without a self score, denominators. A consequence of the data the "
        "method met, like denied_removed; the choices behind it are the method's "
        "recipe, which method_id carries"
    ),
    # The knowledge categories a set writes rows for (protea.core.declared_coverage).
    "covered_knowledge_categories": (
        "the knowledge categories a set writes rows for, as co-annotation writes none for a "
        "target without knowledge, carried on by the sets derived from it. A consequence of "
        "the code and the recipe, which method_id carries, and of the inputs of an applied "
        "set, which input_identities carries; it changes no score, and the evaluator checks "
        "it against the rows before it leaves a setting unscored"
    ),
    # The inputs of an applied set, by id (rungs 5, 7, 8 and the coverage guarantee).
    "input_sets": (
        "the ids of the sets an apply step read, by label, rows like scored_from: an "
        "input re-run under a new job has another id and the same method, and what the "
        "input is, its method identity, is input_identities, which is identity. The "
        "leakage guard follows these ids to certify every input on the frame"
    ),
    # Written by both applies of ADR-D69, the world model's (rung 12c) and the reader's (rung 11b).
    "input_artifacts": (
        "the uri and sha256 of every file an apply read besides its input sets (the neighbour "
        "lists' export, a token export). They follow from the pinned weights, the input sets and "
        "the recipe, which are identity, and the same files exported again land on the same sha256"
    ),
    "input_coverage": (
        "the uri and sha256 of the apply window's t0-keyed coverage table and the inputs the "
        "parity rule flagged on it (protea.core.input_coverage). A consequence of the data, "
        "like denied_removed: a flag pauses the ladder before a fit and changes no score"
    ),
    # The key a stratum mixture's apply adds (apply_stratum_mixture, rung 13). Its identity is
    # method_id: the method's code carries the weights document's content digest, and its pins
    # name the mixture's weights by sha256 (role stratum-mixture) and each member it read.
    "table_sha256": (
        "the sha256 of the mixture's weights table the apply read. The weights document records "
        "it and the method pins that document by sha256, so it is identity through method_id; "
        "the apply refuses a table whose bytes do not hash to it, so a set exists only with the "
        "pinned table"
    ),
    # The keys a supervised head's apply adds (apply_supervised_head, rung 10). Its identity is
    # method_id: the method's recipe names the embedding configuration, and its pins name the
    # head's weights by sha256 (role supervised-head) and the embedding bank.
    "model_weights_id": (
        "the id of the head's weights row the apply read. The method row pins those weights by "
        "sha256, which is identity through method_id; the row id names where the bytes are "
        "registered, and the same bytes under another row score alike, as a set re-run under a "
        "new job does"
    ),
    "fold_assignment_digest": (
        "the digest of the fold assignment the head's fit recorded, against which the apply "
        "checks the folds the pinned arrays give the head's training members. The scores read "
        "the arrays' own folds and never the assignment, so a set the check let through scores "
        "alike under any assignment that agrees with them"
    ),
    "members_checked_against_the_folds": (
        "how many of the head's training members that check read. The check refuses on any "
        "disagreement, so a set exists only when it passed, and the count is the pinned "
        "head's number of members"
    ),
    "members_per_model": (
        "per model of the head (each fold's and the full one), the members it was trained on "
        "and the members it leaves out, counted off the pinned head's arrays. A consequence "
        "of the head, as written_counts is of the data"
    ),
}

__all__ = ["EXECUTION_META"]
