"""Per-(query, candidate) record builder collaborator for the KNN runner.

Extracted from ``_knn_transfer_runner._KnnTransferRunner`` (T2B.5 partial
#8) to keep both the runner class and the runner module under the §3
LOC ceilings. The builder is a stateless collaborator that reads the
runner's pre-computed feature dictionaries and materialises the
per-(query, candidate-GO) record dict + ancestor expansion.

Design:

* ``_LeafRecordBuilder`` holds a back-reference to its
  ``_KnnTransferRunner`` so it can read attributes (``rr_*``,
  ``tax_*``, ``idx_of_go``, ``all_norm``, ``has_emb_mask``, ...).
* Method signatures use the small ``_LeafContext`` / ``_LeafInputs``
  parameter objects defined in the runner module.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import numpy as np

from protea.core.producer_sentinels import CLASSIFIER, NO_PRODUCER
from protea.core.reranker import EMBEDDING_PCA_DIM, LABEL_COLUMN
from protea.core.reranker_sources.columns import declared_absent_source_fields

if TYPE_CHECKING:
    from protea.core._knn_transfer_runner import (
        _KnnTransferRunner,
        _LeafContext,
        _LeafInputs,
    )


def _reranker_default_fields() -> dict[str, Any]:
    """KNN reranker-feature block for a non-KNN row (InterPro-only / classifier).

    Distances / ranks are NaN (no KNN evidence). The two genuine zero-counts
    stay 0: zero KNN neighbours voted, a true absence rather than a missing
    measurement. Column ORDER mirrors
    :meth:`_LeafRecordBuilder._reranker_fields` exactly (the tax_voters block is
    emitted separately, AFTER anc2vec, by :func:`_tax_consensus_default_fields`)
    so a non-KNN record's column order is byte-identical to a KNN leaf and the
    pyarrow ParquetWriter schema (fixed by the first batch) accepts later
    batches.
    """
    nan = float("nan")
    return {
        "vote_count": 0,
        "k_position": nan,
        "go_term_frequency": nan,
        "ref_annotation_density": nan,
        "neighbor_distance_std": nan,
        "neighbor_vote_fraction": 0.0,
        "neighbor_min_distance": nan,
        "neighbor_mean_distance": nan,
    }


def _tax_consensus_default_fields() -> dict[str, Any]:
    """Taxonomy-consensus block for a non-KNN row (no per-voter measurement).

    Emitted AFTER the anc2vec block to match the canonical KNN column order
    produced by :meth:`_LeafRecordBuilder._tax_consensus_fields`.
    """
    nan = float("nan")
    return {
        "tax_voters_same_frac": nan,
        "tax_voters_close_frac": nan,
        "tax_voters_mean_common_ancestors": nan,
    }


def _protst_default_fields() -> dict[str, Any]:
    """Declared-absent defaults for the 3 protst_text columns (ADR-D45).

    The ProtST text-to-GO producer (``apply_protst_text``) is opt-in behind the
    ``compute_protst`` flag and is NOT wired into the export by default, so every
    record carries all three columns unconditionally (the canonical-column
    boundary holds) at ``NaN`` (missing measurement), never ``0.0``. A separate
    sibling of :meth:`_LeafRecordBuilder._candidate_score_default_fields` because the
    protst_text family's produced-but-no-evidence default differs from the LAFA
    families: the producer, when it runs on a COVERED query, stamps a measured
    ``0.0`` on ``protst_vote_fraction`` / ``protst_present`` and leaves
    ``protst_text_score`` at this ``NaN`` for a term that drew no vote, so a
    covered-but-unvoted candidate stays a missing score, not a measured zero. An
    uncovered query keeps all three at ``NaN``. LightGBM reads ``NaN`` as
    missing; the export degeneracy check (#710/#720) then treats an all-null
    protst family as declared absent, not a bug.
    """
    nan = float("nan")
    return {
        "protst_text_score": nan,
        "protst_vote_fraction": nan,
        "protst_present": nan,
    }


def _declared_absent_fields() -> dict[str, Any]:
    """The families no producer of this export runs, at their declared-absent defaults.

    The three protst_text columns (:func:`_protst_default_fields`) and the 57
    columns of the source families of the trees over the sources, NaN or null for a
    categorical, which only the export over a window's stored sources fills
    (:func:`protea.core.reranker_sources.columns.declared_absent_source_fields`).
    """
    return {**_protst_default_fields(), **declared_absent_source_fields()}


class _LeafRecordBuilder:
    """Builds the per-(query, candidate-GO) record dicts + ancestor expansion.

    Stateless apart from the runner back-reference. Splitting it out of
    ``_KnnTransferRunner`` keeps that class focused on phase
    orchestration and KNN/feature pre-computation; this collaborator
    owns the dict-materialisation hot path.
    """

    def __init__(self, runner: _KnnTransferRunner) -> None:
        self.runner = runner
        # S3b InterPro union caches, derived once on first use.
        self._interpro_table: dict[tuple[str, str], Any] | None = None
        self._union_maps: tuple[dict[str, set[str]], dict[str, str]] | None = None

    # ── leaf record materialisation ───────────────────────────────────

    def build_leaves_for_aspect(self, ctx: _LeafContext) -> dict[str, dict[str, Any]]:
        """Build the leaf record dict for one ``(q_acc, aspect)`` pair."""
        from protea.core._knn_transfer_runner import _LeafInputs

        runner = self.runner
        go_map = runner.ref_by_aspect[ctx.aspect]["go_map"]
        nbs = runner.neighbors_by_aspect[ctx.aspect]
        centroid_unit, nmat = runner.neighbor_info.get(  # type: ignore[assignment]
            (ctx.q_acc, ctx.aspect), (None, None)
        )
        leaf_by_gid: dict[str, dict[str, Any]] = {}
        seen_terms: set[int] = set()
        for ref_acc, distance in nbs[ctx.q_idx]:
            for ann in go_map.get(ref_acc, []):
                go_term_id = ann["go_term_id"]
                if go_term_id in seen_terms:
                    continue
                seen_terms.add(go_term_id)
                go_id = runner.go_id_map.get(go_term_id)
                if not go_id:
                    continue
                pf = ctx.q_pairs_features.get(ref_acc, {})
                inputs = _LeafInputs(
                    q_acc=ctx.q_acc,
                    go_id=go_id,
                    go_term_id=go_term_id,
                    ref_acc=ref_acc,
                    distance=distance,
                    ann=ann,
                    pf=pf,
                    centroid_unit=centroid_unit,
                    nmat=nmat,
                    q_known_cent=ctx.q_known_cent,
                    q_known_mat=ctx.q_known_mat,
                    q_known_n=ctx.q_known_n,
                    q_pca_row=ctx.q_pca_row,
                )
                leaf_by_gid[go_id] = self.make_leaf_record(inputs)
        return leaf_by_gid

    def make_leaf_record(self, inputs: _LeafInputs) -> dict[str, Any]:
        """Materialise the per-(query, candidate-GO) record dictionary."""
        runner = self.runner
        anc_cos, anc_maxcos, anc_has, anc_q_cos, anc_q_maxcos = self._anc2vec_features(
            inputs.go_id,
            inputs.centroid_unit,
            inputs.nmat,
            inputs.q_known_cent,
            inputs.q_known_mat,
        )
        term_aspect = runner.aspect_map.get(inputs.go_term_id, "")
        label = 1 if (inputs.q_acc, inputs.go_id) in runner.gt_pairs else 0
        vote_count = runner.rr_vote_count.get(inputs.q_acc, {}).get(inputs.go_term_id, 1)
        rec: dict[str, Any] = {
            "protein_accession": inputs.q_acc,
            "go_id": inputs.go_id,
            "aspect": term_aspect,
            LABEL_COLUMN: label,
            "distance": inputs.distance,
            "ref_protein_accession": inputs.ref_acc,
            "qualifier": inputs.ann.get("qualifier") or "",
            "evidence_code": inputs.ann.get("evidence_code") or "",
        }
        rec.update(self._alignment_fields(inputs.pf))
        rec.update(self._taxonomy_fields(inputs.pf))
        rec.update(
            self._reranker_fields(
                inputs.q_acc,
                inputs.go_term_id,
                inputs.ref_acc,
                inputs.distance,
                vote_count,
            )
        )
        rec.update(
            self._anc2vec_fields(
                anc_cos, anc_maxcos, anc_has, anc_q_cos, anc_q_maxcos, inputs.q_known_n
            )
        )
        rec.update(self._tax_consensus_fields(inputs.q_acc, inputs.go_term_id, vote_count))
        rec.update({f"emb_pca_query_{i}": inputs.q_pca_row[i] for i in range(EMBEDDING_PCA_DIM)})
        rec.update(self._lineage_default_fields())
        rec.update(self._interpro_default_fields())
        rec.update({**self._candidate_score_default_fields(), **_declared_absent_fields()})
        return rec

    # ── InterPro-only candidate materialisation (S3b union) ───────────

    def add_interpro_only(
        self,
        ctx: _LeafContext,
        leaf_by_gid: dict[str, dict[str, Any]],
        synth: dict[str, dict[str, Any]],
    ) -> None:
        """Merge InterPro-only candidates into ``leaf_by_gid`` in place.

        Implements ``candidates = KNN UNION InterPro``: the protein's
        InterPro terms for ``ctx.aspect`` not already a KNN candidate
        (leaves + ``synth`` ancestors) become new rows; dedup keeps a
        both-source term as its single KNN row. The table is true-path
        propagated, so a direct hit's ancestors enter via the same union.
        No-op without a configured table; runs after ``expand_ancestors``
        so KNN vote weighting is untouched.
        """
        from protea.core._interpro_features import select_interpro_only_go_ids

        if not self.get_interpro_table():
            return
        protein_index, go_aspect = self._union_maps_cached()
        protein_go_ids = protein_index.get(ctx.q_acc)
        if not protein_go_ids:
            return
        excluded: set[str] = set(leaf_by_gid) | set(synth)
        for go_id in select_interpro_only_go_ids(protein_go_ids, go_aspect, ctx.aspect, excluded):
            leaf_by_gid[go_id] = self.make_interpro_only_record(ctx, go_id)

    def make_interpro_only_record(self, ctx: _LeafContext, go_id: str) -> dict[str, Any]:
        """Materialise one InterPro-only candidate record.

        Carries the SAME canonical column set as a KNN leaf (T1.8 holds)
        but with KNN-derived features NaN (read as missing). Query-side
        features stay real: the query PCA row and the Anc2Vec query-known
        cosines (no neighbour context). The GT label is propagated from the
        same ``runner.gt_pairs`` as KNN candidates: the recall gain.
        """
        # No KNN neighbours -> neighbour Anc2Vec cosines come back NaN;
        # the query-known cosines stay real (query-side, not KNN-derived).
        _, _, anc_has, anc_q_cos, anc_q_maxcos = self._anc2vec_features(
            go_id, None, None, ctx.q_known_cent, ctx.q_known_mat
        )
        rec: dict[str, Any] = {
            "protein_accession": ctx.q_acc,
            "go_id": go_id,
            "aspect": ctx.aspect,
            LABEL_COLUMN: 1 if (ctx.q_acc, go_id) in self.runner.gt_pairs else 0,
            "distance": float("nan"),
            "ref_protein_accession": NO_PRODUCER,
            "qualifier": "",
            "evidence_code": "",
        }
        rec.update(self._alignment_fields({}))
        rec.update(self._taxonomy_fields({}))
        rec.update(_reranker_default_fields())
        rec.update(
            self._anc2vec_fields(
                float("nan"), float("nan"), anc_has, anc_q_cos, anc_q_maxcos, ctx.q_known_n
            )
        )
        rec.update(_tax_consensus_default_fields())
        rec.update({f"emb_pca_query_{i}": ctx.q_pca_row[i] for i in range(EMBEDDING_PCA_DIM)})
        self._apply_non_knn_defaults(rec)
        return rec

    def _apply_non_knn_defaults(self, rec: dict[str, Any]) -> None:
        """Stamp the lineage / interpro / lafa default blocks + ``knn_present``.

        Shared tail of the two non-KNN candidate rows (InterPro-only and
        classifier-only): both carry the full canonical column set with the
        lineage / interpro / lafa families at their zero-fill defaults and
        ``knn_present`` False (no KNN neighbour proposed the term).
        """
        rec.update(self._lineage_default_fields())
        rec.update(self._interpro_default_fields())
        rec.update({**self._candidate_score_default_fields(), **_declared_absent_fields()})
        rec["knn_present"] = False

    def get_interpro_table(self) -> dict[tuple[str, str], Any]:
        """Load + cache the InterPro GO-prediction table once.

        ``None`` is the not-yet-loaded sentinel; an empty dict is a valid
        loaded value (env var unset -> records keep the zero-fill
        defaults). Shared by the S3 feature post-pass and the S3b union.
        """
        if self._interpro_table is None:
            from protea.core._interpro_features import load_interpro_go_pred

            self._interpro_table = load_interpro_go_pred()
        return self._interpro_table

    def _union_maps_cached(self) -> tuple[dict[str, set[str]], dict[str, str]]:
        """Build + cache the ``(protein->go_ids, go_id->aspect)`` maps.

        The first groups the InterPro table by protein; the second inverts
        the runner's id-keyed maps so InterPro-only candidates land in the
        right aspect group (terms with no aspect are skipped).
        """
        if self._union_maps is None:
            from protea.core._interpro_features import index_by_protein

            runner = self.runner
            go_aspect = {
                go_id: aspect
                for term_id, aspect in runner.aspect_map.items()
                if (go_id := runner.go_id_map.get(term_id))
            }
            self._union_maps = index_by_protein(self.get_interpro_table()), go_aspect
        return self._union_maps

    @staticmethod
    def _interpro_default_fields() -> dict[str, Any]:
        """Zero-filled defaults for the 11 InterPro columns (contracts 1.1.0).

        Every KNN leaf record carries all 11 ``interpro_*`` / presence
        columns unconditionally so the T1.8 canonical-column boundary
        (:func:`protea.core.parquet_export._assert_canonical_columns`)
        and the contracts producer-coverage guard never fail the dump
        after hours of compute. The real values are filled in by a
        post-pass keyed on ``(protein, go_id)`` against the InterPro
        GO-prediction table; see
        :func:`protea.core._interpro_features.apply_interpro_features`.
        Records with no InterPro evidence keep these defaults: a
        well-defined zero/False with ``interpro_present`` False so a true
        zero is distinguishable from an absent source. ``knn_present`` is
        True because this slice only emits on KNN candidates.
        """
        return {
            "interpro_hit": False,
            "interpro_score": 0.0,
            "interpro_n_signatures": 0,
            "interpro_db_pfam": False,
            "interpro_db_panther": False,
            "interpro_db_superfamily": False,
            "interpro_db_smart": False,
            "interpro_db_cdd": False,
            "interpro_db_prosite": False,
            "knn_present": True,
            "interpro_present": False,
        }

    @staticmethod
    def _lineage_default_fields() -> dict[str, Any]:
        """Zero-filled defaults for the 4 lineage columns.

        T-RES.1b added ``lineage_*`` to the canonical ``ALL_FEATURES``
        set so the parquet_export boundary invariant
        (:func:`protea.core.parquet_export._assert_canonical_columns`)
        requires every non-empty shard to carry them. The live
        compute path (``protea_method.lineage.compute_lineage_features``)
        is opt-in at predict time and the offline dump pipeline does
        not invoke it, so without these defaults the eval shard write
        fails the canonical-column gate. Defaults match the
        convention used by the lineage producer for proteins with no
        known terms: well-defined zero, not NaN.
        """
        return {
            "lineage_is_ancestor_of_known": 0.0,
            "lineage_is_descendant_of_known": 0.0,
            "lineage_ancestor_of_count": 0.0,
            "lineage_descendant_of_count": 0.0,
        }

    @staticmethod
    def _candidate_score_default_fields() -> dict[str, Any]:
        """Declared-absent defaults for the 6 LAFA columns (ADR-D45).

        The ``classifier`` / ``self_prior`` / ``association`` producers are NOT
        wired into the export by default; every record still carries all six
        columns so the canonical-column boundary holds. The value is ``NaN``
        (missing measurement), not ``0.0``, following the
        :func:`_reranker_default_fields` yardstick: NaN means "no producer ran";
        a true ``0`` means "a producer ran and counted zero". The old ``0.0``
        made these declared-absent families indistinguishable from a genuine
        zero and let them ship semantically null under an unchanged
        ``feature_schema_sha``. LightGBM reads NaN as missing. When the export
        wires a producer (the ``compute_*`` flags),
        ``_export_features.apply_export_parity_features`` resets the family to
        its true-zero baseline before marking hits, so a non-hit of a produced
        family is ``0`` while a declared-absent family stays ``NaN``.
        """
        nan = float("nan")
        return {
            "classifier_score": nan,
            "classifier_present": nan,
            "self_prior_score": nan,
            "association_total": nan,
            "association_cross": nan,
            "association_present": nan,
        }

    @staticmethod
    def _alignment_fields(pf: dict[str, Any]) -> dict[str, Any]:
        """Extract the 12 NW + SW + length alignment fields from pair_features."""
        return {
            "identity_nw": pf.get("identity_nw"),
            "similarity_nw": pf.get("similarity_nw"),
            "alignment_score_nw": pf.get("alignment_score_nw"),
            "gaps_pct_nw": pf.get("gaps_pct_nw"),
            "alignment_length_nw": pf.get("alignment_length_nw"),
            "identity_sw": pf.get("identity_sw"),
            "similarity_sw": pf.get("similarity_sw"),
            "alignment_score_sw": pf.get("alignment_score_sw"),
            "gaps_pct_sw": pf.get("gaps_pct_sw"),
            "alignment_length_sw": pf.get("alignment_length_sw"),
            "length_query": pf.get("length_query"),
            "length_ref": pf.get("length_ref"),
        }

    @staticmethod
    def _taxonomy_fields(pf: dict[str, Any]) -> dict[str, Any]:
        return {
            "taxonomic_distance": pf.get("taxonomic_distance"),
            "taxonomic_common_ancestors": pf.get("taxonomic_common_ancestors"),
            "taxonomic_relation": pf.get("taxonomic_relation", ""),
        }

    def _reranker_fields(
        self,
        q_acc: str,
        go_term_id: int,
        ref_acc: str,
        distance: float,
        vote_count: int,
    ) -> dict[str, Any]:
        runner = self.runner
        return {
            "vote_count": vote_count,
            "k_position": runner.rr_k_position.get(q_acc, {}).get(go_term_id, 1),
            "go_term_frequency": runner.go_term_freq.get(go_term_id, 0),
            "ref_annotation_density": runner.ref_ann_density.get(ref_acc, 0),
            "neighbor_distance_std": runner.rr_distance_std.get(q_acc, 0.0),
            "neighbor_vote_fraction": vote_count / runner.k_limit,
            "neighbor_min_distance": runner.rr_vote_min_d.get(q_acc, {}).get(
                go_term_id, float(distance)
            ),
            "neighbor_mean_distance": (
                runner.rr_vote_sum_d.get(q_acc, {}).get(go_term_id, float(distance))
                / max(1, vote_count)
            ),
        }

    @staticmethod
    def _anc2vec_fields(
        anc_cos: float,
        anc_maxcos: float,
        anc_has: float,
        anc_q_cos: float,
        anc_q_maxcos: float,
        q_known_n: int,
    ) -> dict[str, Any]:
        return {
            "anc2vec_neighbor_cos": anc_cos,
            "anc2vec_neighbor_maxcos": anc_maxcos,
            "anc2vec_has_emb": anc_has,
            "anc2vec_query_known_cos": anc_q_cos,
            "anc2vec_query_known_maxcos": anc_q_maxcos,
            "anc2vec_query_known_count": float(q_known_n),
        }

    def _tax_consensus_fields(self, q_acc: str, go_term_id: int, vote_count: int) -> dict[str, Any]:
        return {
            "tax_voters_same_frac": self._tax_same_frac(q_acc, go_term_id, vote_count),
            "tax_voters_close_frac": self._tax_close_frac(q_acc, go_term_id, vote_count),
            "tax_voters_mean_common_ancestors": self._tax_ca_mean(q_acc, go_term_id),
        }

    def _anc2vec_features(
        self,
        go_id: str,
        centroid_unit: np.ndarray | None,
        nmat: np.ndarray | None,
        q_known_cent: np.ndarray | None,
        q_known_mat: np.ndarray | None,
    ) -> tuple[float, float, float, float, float]:
        """Return ``(neighbor_cos, neighbor_maxcos, has_emb, q_cos, q_maxcos)``."""
        runner = self.runner
        cand_i = runner.idx_of_go.get(go_id, -1)
        if cand_i < 0 or not runner.has_emb_mask[cand_i]:
            return float("nan"), float("nan"), 0.0, float("nan"), float("nan")
        cand_vec = runner.all_norm[cand_i]
        anc_cos = float(cand_vec @ centroid_unit) if centroid_unit is not None else float("nan")
        anc_maxcos = float((nmat @ cand_vec).max()) if nmat is not None else float("nan")
        anc_q_cos = float(cand_vec @ q_known_cent) if q_known_cent is not None else float("nan")
        anc_q_maxcos = (
            float((q_known_mat @ cand_vec).max()) if q_known_mat is not None else float("nan")
        )
        return anc_cos, anc_maxcos, 1.0, anc_q_cos, anc_q_maxcos

    def _tax_same_frac(self, q_acc: str, go_term_id: int, vote_count: int) -> float:
        runner = self.runner
        if not runner.do_taxonomy:
            return float("nan")
        return runner.tax_same_cnt.get(q_acc, {}).get(go_term_id, 0) / max(1, vote_count)

    def _tax_close_frac(self, q_acc: str, go_term_id: int, vote_count: int) -> float:
        runner = self.runner
        if not runner.do_taxonomy:
            return float("nan")
        return runner.tax_close_cnt.get(q_acc, {}).get(go_term_id, 0) / max(1, vote_count)

    def _tax_ca_mean(self, q_acc: str, go_term_id: int) -> float:
        runner = self.runner
        if not runner.do_taxonomy:
            return float("nan")
        n = runner.tax_ca_n.get(q_acc, {}).get(go_term_id, 0)
        if n <= 0:
            return float("nan")
        return runner.tax_ca_sum.get(q_acc, {}).get(go_term_id, 0.0) / max(1, n)

    # ── ancestor expansion (per (q_acc, aspect) group) ────────────────

    def _ancestors(self, gid: str) -> set[str]:
        runner = self.runner
        cached = runner.ancestor_closure.get(gid)
        if cached is not None:
            return cached
        seen: set[str] = set()
        stack = [gid]
        while stack:
            node = stack.pop()
            for parent in (runner.parent_map_str or {}).get(node, ()):
                if parent not in seen:
                    seen.add(parent)
                    stack.append(parent)
        runner.ancestor_closure[gid] = seen
        return seen

    def _ia_weight(self, anc_gid: str, leaf_gid: str) -> float:
        runner = self.runner
        if not runner.ia_weights:
            return 1.0
        anc_w = float(runner.ia_weights.get(anc_gid, 0.0))
        leaf_w = float(runner.ia_weights.get(leaf_gid, 0.0))
        if leaf_w <= 0.0:
            return 1.0
        return anc_w / leaf_w

    def expand_ancestors(
        self,
        q_acc: str,
        leaf_by_gid: dict[str, dict[str, Any]],
    ) -> dict[str, dict[str, Any]]:
        """Synthesise records for every ancestor of each predicted leaf.

        Neighbor-vote-fraction is additively weighted by IA(ancestor)/
        IA(leaf) when an IA table is provided (else weight = 1). The
        closest leaf donates its per-pair features (distance, alignment,
        taxonomy) to the synthesised ancestor record.
        """
        synth: dict[str, dict[str, Any]] = {}
        if not self.runner.expand:
            return synth
        for leaf_gid, leaf_rec in list(leaf_by_gid.items()):
            self._expand_one_leaf(q_acc, leaf_gid, leaf_rec, leaf_by_gid, synth)
        return synth

    def _expand_one_leaf(
        self,
        q_acc: str,
        leaf_gid: str,
        leaf_rec: dict[str, Any],
        leaf_by_gid: dict[str, dict[str, Any]],
        synth: dict[str, dict[str, Any]],
    ) -> None:
        """Propagate one leaf's votes / distance into ``synth`` + leaf_by_gid."""
        runner = self.runner
        leaf_d = float(leaf_rec.get("distance", 1.0))
        for anc in self._ancestors(leaf_gid):
            w = self._ia_weight(anc, leaf_gid)
            if anc in leaf_by_gid:
                leaf_anc = leaf_by_gid[anc]
                leaf_anc["neighbor_vote_fraction"] = min(
                    1.0,
                    float(leaf_anc.get("neighbor_vote_fraction", 0.0)) + w / runner.k_limit_f,
                )
                lmd = float(leaf_rec.get("neighbor_min_distance", leaf_d))
                cur_md = float(leaf_anc.get("neighbor_min_distance", leaf_d))
                if lmd < cur_md:
                    leaf_anc["neighbor_min_distance"] = lmd
                continue
            entry = synth.get(anc)
            if entry is None or leaf_d < float(entry["distance"]):
                base = dict(leaf_rec)
                base["go_id"] = anc
                base[LABEL_COLUMN] = 1 if (q_acc, anc) in runner.gt_pairs else 0
                prior_frac = float(entry["neighbor_vote_fraction"]) if entry is not None else 0.0
                base["neighbor_vote_fraction"] = min(1.0, prior_frac + w / runner.k_limit_f)
                synth[anc] = base
            else:
                entry["neighbor_vote_fraction"] = min(
                    1.0,
                    float(entry["neighbor_vote_fraction"]) + w / runner.k_limit_f,
                )


def build_classifier_only_record(
    builder: _LeafRecordBuilder, q_acc: str, go_id: str, aspect: str, score: float
) -> dict[str, Any]:
    """Materialise one classifier-only candidate record (native pool-union).

    Module-level twin of :meth:`_LeafRecordBuilder.make_interpro_only_record`
    (kept out of the class so the class stays under the §3 LOC ceiling). The
    classifier proposes ``go_id`` from the query's PLM embeddings, not from a
    KNN neighbour, so this row carries no KNN / alignment / taxonomy / Anc2Vec /
    emb_pca evidence: every such column is NaN (LightGBM reads it as missing),
    matching the distribution the predict path's ``_new_classifier_record``
    serves at inference. Only the classifier family is real (``classifier_score``
    / ``classifier_present`` 1.0); the self_prior / association columns stay at
    the zero-fill default until the per-query parity producers run over the
    unioned record list. Carries the FULL canonical column set so the T1.8
    parquet boundary holds, and gets the SAME ``(protein, go_id)`` GT label
    downstream the KNN rows do (a leakage-free placeholder, re-applied per
    category by the train / test split labelers).
    """
    nan = float("nan")
    rec: dict[str, Any] = {
        "protein_accession": q_acc,
        "go_id": go_id,
        "aspect": aspect,
        LABEL_COLUMN: 1 if (q_acc, go_id) in builder.runner.gt_pairs else 0,
        "distance": nan,
        "ref_protein_accession": CLASSIFIER,
        "qualifier": "",
        "evidence_code": "",
    }
    rec.update(builder._alignment_fields({}))
    rec.update(builder._taxonomy_fields({}))
    rec.update(_reranker_default_fields())
    rec.update(builder._anc2vec_fields(nan, nan, 0.0, nan, nan, 0))
    rec.update(_tax_consensus_default_fields())
    rec.update({f"emb_pca_query_{i}": nan for i in range(EMBEDDING_PCA_DIM)})
    builder._apply_non_knn_defaults(rec)
    rec["classifier_score"] = float(score)
    rec["classifier_present"] = 1.0
    return rec
