#!/bin/bash
# The trees over the sources of rung 11a, fitted on the cluster (the weights back by record),
# with the tools shipped as code only by send_builder_code.sh. EXPORT_DIR is one export as
# export_reranker_dataset_from_sources wrote it (reranker-dataset.json and one parquet file
# per fitting window), fetched from the platform's store; its manifest must hash to
# MANIFEST_SHA256, the last part of the export's prefix, and every window file to what the
# manifest records. Nothing is downloaded, no ontology and no label beyond the export's is read.
#
# For each objective of OBJECTIVE (both, binary or lambdarank), python -m
# protea.core.reranker_sources.train fits the trees with the platform's search, nested in the
# export's folds, and writes OUT/<objective>/: models/ (the five fold models and the full
# model), curves.npz, selection.npz, out-of-fold.npy and trees.json, its record, written last.
# A fit's folder is written once: one that holds a trees.json is refused. The trees run on
# eight threads, as the platform's parameters fix them; the environment needs the platform's
# LightGBM and protea-contracts (a record names its LightGBM, and the platform reads only a fit
# of its own version; an export whose columns this environment does not give is refused).
#
# The log names each fit's outcome in one word: complete, as its trees.json records it after
# an exit 0; refused after an exit 2 (its inputs did not hold, nothing was written); failed
# otherwise, and after an exit 0 whose record says anything else. Each record is logged with
# its sha256: fit_reranker_over_sources reads the fit with the folder as trees_dir and that
# sha256 as record_sha256. Every objective is fitted even when an earlier one fails; the job
# then exits with the first failing fit's code (2 refused, 1 failed) and logs
# RERANKER_OVER_SOURCES_FITTED only when every fit succeeded. The submission sets the time and
# memory from a measured fit, two to three times what it took.
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR EXPORT_DIR MANIFEST_SHA256 OUT REVISION OBJECTIVE
#SBATCH -J reranker-over-sources
#SBATCH -c 8
#SBATCH --mem=32G
#SBATCH -t 04:00:00
#SBATCH -o reranker-over-sources-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; EXPORT=${3:?export dir}; SHA=${4:?manifest sha256}
OUT=${5:?out}; REV=${6:?revision}; OBJECTIVE=${7:?both or an objective}
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
case $OBJECTIVE in
  both) objectives=(binary lambdarank) ;;
  binary|lambdarank) objectives=("$OBJECTIVE") ;;
  *) log "REFUSED: OBJECTIVE is both, binary or lambdarank"; exit 2 ;;
esac
[[ "$SHA" =~ ^[0-9a-f]{64}$ ]] || { log "REFUSED: MANIFEST_SHA256 is 64 lowercase hexadecimal characters"; exit 2; }
[ -s "$EXPORT/reranker-dataset.json" ] || { log "MISSING $EXPORT/reranker-dataset.json"; exit 1; }
# manifest_status EXIT MANIFEST: a fit's outcome in one word (complete, refused or failed), from
# the helper shipped with the jobs into CODE_DIR.
source "$CODE/deploy/cluster/manifest_status.sh"
log "start trees over the sources, ${objectives[*]}, export $SHA, code $REV on $(hostname)"
first=0
for objective in "${objectives[@]}"; do
  fit="$OUT/$objective"
  t=$(date +%s)
  set +e
  "$PY" -m protea.core.reranker_sources.train --export "$EXPORT" --manifest-sha256 "$SHA" \
    --objective "$objective" --out "$fit" --revision "$REV" < /dev/null
  rc=$?
  set -e
  # After an exit 0 only a record that says complete is a fit: no record, a measurement or a
  # refusal written by a stage that exited 0 is failed.
  case $rc in
    0) said=$(manifest_status "$rc" "$fit/trees.json")
       [ "$said" = complete ] || said="failed" ;;
    2) said="refused" ;;
    *) said="failed" ;;
  esac
  log "train $objective exit $rc in $(( $(date +%s) - t )) s ($said)"
  if [ "$rc" -eq 0 ] && [ "$said" = "complete" ]; then
    log "record $fit/trees.json sha256 $(sha256sum "$fit/trees.json" | cut -d' ' -f1)"
  fi
  if [ "$first" -eq 0 ]; then
    case $said in
      complete) ;;
      refused) first=2 ;;
      *) first=$(( rc == 0 ? 1 : rc )) ;;
    esac
  fi
done
log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
[ "$first" -eq 0 ] || exit "$first"
log "RERANKER_OVER_SOURCES_FITTED $OUT"
