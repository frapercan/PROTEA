#!/bin/bash
# The annotation world model of one cut (rung 12c, block design 3.4), with the tools shipped as
# code only by send_builder_code.sh and nothing downloaded: EXPORT_DIR is the cut's training
# set as export_world_model_training_set wrote it, the folder named by its manifest's sha256
# (every file is checked against the manifest); BANK_DIR holds the embedding bank the export
# names (bank-<config>.json and its shards); TERM_CODES_DIR holds the cut's term-codes files
# the export names by sha256 (the folder term_codes.sh wrote and load_term_codes loaded).
# Nothing is read after the cut: the export holds the cut's states, its rebuilt past and the
# neighbour lists of the platform's search, all at the cut.
#
# MODE is train or SAMPLE. PART (train) is all (the inner fits, then the outer fits, the
# bundle and the parity scores, in one job), inner (the five inner fits), inner:<f> or
# inner:<a>-<b> (those folds' inner fits), or outer (the fold models, the full model, the
# bundle and the parity scores, once every inner fit is done). OUT/world-model.json is the
# bundle's document, beside the six models it names and OUT/parity-scores.parquet; an inner
# part records its fits in OUT/inner/<part>.json. SAMPLE, the pilot, runs one inner fit at 200
# steps per stage and the rows of ten targets, timed, with projected_seconds for the whole
# stage in OUT/sample.json (status measurement), never loaded. A fit resumes from its
# checkpoint, so a job its time limit stopped is submitted again as it was.
#
# The log names the outcome in one word: complete (or measurement for SAMPLE) after an exit 0,
# refused after an exit 2 (the inputs did not hold) or 3 (the export's manifest did not),
# stopped after an exit 4 (the time ran out between two calls of a fit), failed otherwise. A
# written record is logged with its sha256, and WORLD_MODEL_DONE closes a pass that ended
# complete or measured.
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR EXPORT_DIR BANK_DIR TERM_CODES_DIR OUT REVISION SEED MODE PART [PAST]
# PAST is the past the masks are calibrated on: as_exported (the default) or held_at_cut, the
# declared arm of a presence-form export (the pairs the cut's state also holds).
#SBATCH -J world-model
#SBATCH -c 16
#SBATCH --mem=32G
#SBATCH -t 00:20:00
#SBATCH -o world-model-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; EXPORT=${3:?export dir}; BANK=${4:?bank dir}
CODES=${5:?term codes dir}; OUT=${6:?out}; REV=${7:?revision}; SEED=${8:?seed}
MODE=${9:?mode}; PART=${10:?part}; PAST=${11:-as_exported}
export PYTHONPATH=$CODE
# torch's deterministic algorithms on a card need cuBLAS's fixed workspace.
export CUBLAS_WORKSPACE_CONFIG=:4096:8
log() { echo "$(date -Is) $*"; }
[[ "$SEED" =~ ^[0-9]+$ ]] || { log "REFUSED: SEED is a non-negative integer"; exit 2; }
case $MODE in
  train) mode=train ;;
  SAMPLE) mode=sample ;;
  *) log "REFUSED: MODE is train or SAMPLE"; exit 2 ;;
esac
case $PAST in
  as_exported|held_at_cut) ;;
  *) log "REFUSED: PAST is as_exported or held_at_cut"; exit 2 ;;
esac
case $PART in
  all|outer) record=$OUT/world-model.json ;;
  inner|inner:[0-9]|inner:[0-9]-[0-9]) record=$OUT/inner/${PART/:/-}.json ;;
  *) log "REFUSED: PART is all, inner, inner:<f>, inner:<a>-<b> or outer"; exit 2 ;;
esac
if [ "$mode" = sample ]; then
  [ "$PART" = all ] || { log "REFUSED: a SAMPLE runs PART all"; exit 2; }
  record=$OUT/sample.json
fi
for dir in "$EXPORT" "$BANK" "$CODES"; do
  [ -d "$dir" ] || { log "MISSING $dir"; exit 1; }
done
# manifest_status EXIT MANIFEST: the outcome in one word, from the helper shipped beside the jobs.
source "$CODE/deploy/cluster/manifest_status.sh"
left=$(squeue -h -j "${SLURM_JOB_ID:-0}" -o %L 2>/dev/null || true)
log "start world model, mode $MODE, part $PART, past $PAST, seed $SEED, code $REV on $(hostname), time left ${left:-unknown}"
t=$(date +%s)
set +e
"$PY" -m protea.core.world_model.build --export-dir "$EXPORT" --bank-dir "$BANK" \
  --term-codes-dir "$CODES" --out "$OUT" --revision "$REV" --seed "$SEED" --mode "$mode" \
  --part "$PART" --past "$PAST" --time-left "${left:-}" < /dev/null
rc=$?
set -e
said=failed
case $rc in
  0) said=$(manifest_status "$rc" "$record") ;;
  2|3) said=refused ;;
  4) said=stopped ;;
esac
log "world model $MODE $PART exit $rc in $(( $(date +%s) - t )) s ($said)"
if [ "$rc" -eq 0 ] && [ -s "$record" ]; then
  log "record $record sha256 $(sha256sum "$record" | cut -d' ' -f1)"
fi
log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
case $said in
  complete|measurement) ;;
  refused) exit "$rc" ;;
  stopped) exit 4 ;;
  *) exit $(( rc == 0 ? 1 : rc )) ;;
esac
log "WORLD_MODEL_DONE $OUT"
