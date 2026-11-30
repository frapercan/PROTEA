#!/bin/bash
# One lexicon's bank over a population (ADR-D63) on ONE card, with the tools shipped as code
# only by send_builder_code.sh. The population is the one prepared in BANK_DIR: the photos'
# members by an embedding bank (ADR-D62), or a declared UniRef50 sample by
# uniref50_prepare.sh (ADR-D67, decision 3). The lexicon's weights are placed beforehand: they
# must hash to LEXICON_SHA256 before anything is read. Nothing is downloaded.
#
#   cut      FIRST LAST    the shards FIRST..LAST not done yet: segments and columns on the
#                          best path; stops before a shard it could not finish by the job's
#                          limit (exit 4: resubmit the same range, it resumes)
#   mass     FIRST LAST    the same for the theme mass
#   pilot    SHARDS JOB_MINUTES
#                          the measured first job of a cut: a slice of each of SHARDS shards
#                          placed by mean length (the first, the last and a grid even in log
#                          length, then the middles of the stretches the projection gives the
#                          most seconds), timed, nothing written into the cut; its record
#                          lexicon/NAME/pilot-<run>.json says why each slice was chosen,
#                          projects the whole cut's hours and groups the shards into ranges of
#                          at most JOB_MINUTES of work, also written as lexicon/NAME/
#                          ranges-<run>.txt (one FIRST LAST MINUTES line per range); no slice
#                          past the grid starts unless it fits by the job's limit
#   replan   PLAN_JSON JOB_MINUTES
#                          the shards not written yet, projected again through the plan's
#                          slices and every written shard's measured seconds, grouped into new
#                          ranges (lexicon/NAME/replan-<run>.json and ranges-<run>.txt), each
#                          range of PLAN_JSON (a pilot or replan record) compared with what its
#                          shards took; reads records only, so a CPU job. A shard whose job is
#                          still running has no record yet and is planned again
#   manifest PARITY_JSON [cut]
#                          writes lexicon/NAME/lexicon-bank.json (exit 3 when refused, 1 when
#                          the pass exits 0 without a manifest that can be read): both
#                          passes, or the cut alone for a population only the segment encoder
#                          reads; a complete bank ends with the line LEXICON_BANK_COMPLETE
#
# The log names each pass's outcome in words (done, complete, refused, stopped for time or
# failed); LEXICON_<MODE>_EXIT gives the job's exit.
#
# Triton builds a small launcher with the interpreter's headers the first time a kernel runs;
# the cluster's uv-managed Python ships them. Resources go on the sbatch line. The host holds
# one shard at a time: the largest peaks measured were 2.6 GiB for the cut (job 3873455, the
# two UniRef50 shards with the most residues), 1.9 GiB for the theme mass (job 3736330, the
# photos' bank) and 1.8 GiB for the pilot (job 3871296), so 16G leaves a wide margin:
#   sbatch -p gpu_partition --gres=gpu:1 --constraint=b200 -c 8 --mem=16G lexicon_bank.sh ...
#   sbatch -c 2 --mem=8G lexicon_bank.sh ... manifest PARITY_JSON
#   sbatch -c 1 --mem=2G -t 00:15:00 lexicon_bank.sh ... replan PLAN_JSON JOB_MINUTES
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR BANK_DIR LEXICON_PATH LEXICON_SHA256 NAME REVISION MODE [MODE ARGUMENTS]
#SBATCH -J lexicon-bank
#SBATCH -t 02:00:00
#SBATCH -o lexicon-bank-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; BANK=${3:?bank dir}; LEX=${4:?lexicon path}
LEX_SHA=${5:?lexicon sha256}; NAME=${6:?lexicon name}; REV=${7:?revision}; MODE=${8:?mode}
shift 8
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
[ -s "$BANK/prepare.json" ] || { log "MISSING $BANK/prepare.json"; exit 1; }
[ -s "$LEX" ] || { log "MISSING $LEX"; exit 1; }
RUN=${SLURM_JOB_ID:-$$}
# The pass stops starting shards (the pilot, slices past its grid) past this many seconds,
# leaving the tail for the records.
STOP_AFTER=${STOP_AFTER:-6600}
lexbank() { "$PY" -m protea.core.lexicon_bank.build "$@"; }
# manifest_status EXIT MANIFEST: the manifest pass's outcome in one word (complete,
# measurement, refused or failed), from the helper shipped with the jobs into CODE_DIR.
source "$CODE/deploy/cluster/manifest_status.sh"
MANIFEST=$BANK/lexicon/$NAME/lexicon-bank.json
log "start $MODE, lexicon $NAME, code $REV on $(hostname)"
nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader 2>/dev/null || true
t=$(date +%s)
set +e
case "$MODE" in
  cut|mass)
    lexbank "$MODE" --bank "$BANK" --name "$NAME" --lexicon "$LEX" --lexicon-sha256 "$LEX_SHA" \
      --first "${1:?first}" --last "${2:?last}" --run-id "$RUN" --stop-after "$STOP_AFTER"; rc=$? ;;
  pilot)
    lexbank pilot --bank "$BANK" --name "$NAME" --lexicon "$LEX" --lexicon-sha256 "$LEX_SHA" \
      --shards "${1:?shards}" --job-minutes "${2:?job minutes}" --run-id "$RUN" \
      --stop-after "$STOP_AFTER"; rc=$? ;;
  replan)
    lexbank replan --bank "$BANK" --name "$NAME" --lexicon-sha256 "$LEX_SHA" \
      --plan "${1:?plan json}" --job-minutes "${2:?job minutes}" --run-id "$RUN"; rc=$? ;;
  manifest)
    passes=(cut mass)
    case "${2:-}" in
      "") ;;
      cut) passes=(cut) ;;
      *) log "REFUSED: a bank holds both passes or the cut alone, not $2"; exit 2 ;;
    esac
    lexbank manifest --bank "$BANK" --name "$NAME" --lexicon-sha256 "$LEX_SHA" \
      --parity "${1:?parity json}" --passes "${passes[@]}" --revision "$REV"; rc=$? ;;
  *) log "REFUSED: unknown mode $MODE"; rc=2 ;;
esac
set -e
case "$MODE:$rc" in
  *:2) said="refused" ;;
  manifest:*) said=$(manifest_status "$rc" "$MANIFEST") ;;
  *:0) said="done" ;;
  *:4) said="stopped for time" ;;
  *) said="failed" ;;
esac
log "$MODE exit $rc in $(( $(date +%s) - t )) s ($said)"
log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
# An exit 0 is a success only when the manifest says so: refused exits 3, no readable status 1.
if [ "$rc" -eq 0 ]; then case $said in refused) rc=3 ;; failed) rc=1 ;; esac; fi
log "LEXICON_${MODE^^}_EXIT $rc"
# A complete bank's success line comes last.
if [ "$MODE" = manifest ] && [ "$rc" -eq 0 ]; then
  log "LEXICON_BANK_COMPLETE $NAME sha256 $(sha256sum "$MANIFEST" | cut -d' ' -f1)"
fi
exit "$rc"
