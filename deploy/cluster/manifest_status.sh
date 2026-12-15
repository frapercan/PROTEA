# shellcheck shell=bash
# Sourced, never run: the outcome of a pass that writes a manifest, in one word. The jobs that
# read a manifest's status (cut_photo_build.sh, cut_photo_truth.sh, cut_photo_truth_series.sh,
# homology_build.sh, homology_diagnostics.sh, homology_self_scores.sh, segment_families.sh,
# embedding_bank.sh, lexicon_bank.sh, own_encoder_bank.sh, supervised_head.sh,
# reranker_over_sources_fit.sh, term_codes.sh, calibration_fit.sh, world_model.sh,
# knowledge_presence.sh, ontology_history.sh and protein_facts.sh)
# source this file from their CODE_DIR before their first pass, as send_builder_code.sh ships
# it beside them; it runs their PY.
#
#   manifest_status EXIT MANIFEST
#       Prints the status MANIFEST records (complete, measurement or refused), read only when
#       the pass exited 0 or 3 (EXIT), which it does once it has written the manifest, so a
#       manifest left by an earlier run is never read; "failed" otherwise, and when the
#       manifest cannot be read or records another status. PY reads it in isolated mode (-I),
#       so neither PYTHONPATH nor the working directory changes what is read. Returns 0.
manifest_status() {  # EXIT MANIFEST
  local status=failed
  case $1 in
    0|3) status=$("$PY" -I -c \
           'import json, sys; print(json.load(open(sys.argv[1], encoding="utf-8"))["status"])' \
           "$2" 2>/dev/null) || status=failed ;;
  esac
  case $status in complete|measurement|refused) echo "$status" ;; *) echo failed ;; esac
}
