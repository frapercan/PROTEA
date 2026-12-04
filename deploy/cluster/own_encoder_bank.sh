#!/bin/bash
# The own segment encoder (jepa-segments) and its embedding bank, with the tools shipped as
# code only by send_builder_code.sh. The input is a complete lexicon bank's cut over the
# population prepared in BANK_DIR: the photos' (an embedding bank's, ADR-D62, ADR-D63) or a
# declared UniRef50 sample's (uniref50_prepare.sh, ADR-D67 decision 3, cut by lexicon_bank.sh),
# or the cut over a parent population that sample is nested in (PARENT_BANK_DIR); nothing is
# downloaded and the encoder never reads a label.
#
# CORPUS is a file of member md5s, one per line (corpus photo-members), or the word uniref50:
# every sequence of the sample BANK_DIR holds, its held-out sample the curve's proteins.
# INITIAL_ENCODER_DIR, when given, is a complete pretrained encoder's folder: the run starts
# from its last state and is a fine-tune, whose weights get a configuration of their own; the
# word none stands for no such folder when a PARENT_BANK_DIR or a VARIANT follows. PARENT_BANK_DIR
# (none when a VARIANT follows without one), with
# the corpus uniref50, is the folder of a UniRef50 sample that BANK_DIR's sample is nested in
# (the same release, lines, rule and seed, the same held-out file, every training accession in
# its list): its LEXICON cut is read for BANK_DIR's sequences alone, in their own order, and
# BANK_DIR needs no cut of its own. VARIANT names a declared variant of the encoder
# (protea.core.own_encoder.variants: segments, the laboratory's arm and the default;
# segments-with-residues; segments-with-residues-and-spread; the summary variants
# segments-with-residues-learned-summary and
# segments-with-residues-learned-summary-and-homologous-pairs, fine-tuned from a
# segments-with-residues encoder, and
# segments-with-residues-learned-summary-and-homologous-pairs-full-weight, which may also
# continue a summary-and-pairs encoder, and
# segments-with-residues-learned-summary-and-homologous-pairs-and-hard-negatives, which continues
# one); a variant that reads the residues inside each segment
# reads them from the sequences.parquet of the population the cut was made over, and a
# bank's vectors from BANK_DIR's. PAIRS_FILE (the variants with homologous pairs only) is the
# pairs parquet python -m protea.core.own_encoder.homologous_pairs prepared, and
# PAIR_BANK_DIR (none: no such folder) a second population whose LEXICON cut holds the pair
# sequences the corpus does not. HARD_NEGATIVES_FILE (the variant with hard negatives only) is
# the parquet python -m protea.core.own_encoder.hard_negative_mining mined for PAIRS_FILE, its record
# beside it.
#
#   train   CORPUS PLAN_STEPS WALL_MINUTES [INITIAL_ENCODER_DIR [PARENT_BANK_DIR [VARIANT
#           [PAIRS_FILE [PAIR_BANK_DIR [HARD_NEGATIVES_FILE]]]]]]
#           trains the encoder in ENCODER_DIR: a plan of PLAN_STEPS steps (the learning
#           rate and the target's momentum are functions of the step), declared by the
#           first job and kept by every job that resumes it, this job stopping after
#           WALL_MINUTES or at a SIGTERM (the time limit, a cancel) with its state saved
#           (exit 4: submit it again and it resumes from state.pt at the next step); the
#           state is also saved every 20 minutes. A SIGTERM while it loads or writes its
#           files ends it with 143: submit it again too. It writes encoder.npz and
#           own-encoder.json, each whole. One job at a time: a second one on ENCODER_DIR is
#           refused (exit 2) while the first holds ENCODER_DIR/training.lock.
#   sample  CORPUS PLAN_STEPS MINUTES [INITIAL_ENCODER_DIR [PARENT_BANK_DIR [VARIANT
#           [PAIRS_FILE [PAIR_BANK_DIR [HARD_NEGATIVES_FILE]]]]]]
#           the measured first job: the first MINUTES of a PLAN_STEPS plan on the same
#           data in ENCODER_DIR/sample-<run>, the held-out loss every minute, the rate
#           (progress.steps_per_minute, from which the training's PLAN_STEPS is chosen),
#           the card's and the process's peaks, and 20 steps profiled (profile-table.txt,
#           profile-trace.json.gz); its record says "measurement" and no bank reads it.
#   vectors ENCODER_SHA256 FIRST LAST
#           the vectors of the bank shards FIRST..LAST not done yet, with the encoder in
#           ENCODER_DIR, which must hash to ENCODER_SHA256; stops before a shard it could
#           not finish by the job's limit (exit 4). Once no shard of the bank is missing it
#           writes bank-<config>.json (exit 3 when refused). One shard (FIRST = LAST) is the
#           measured first job. BANK_DIR is the photos' bank, whatever the encoder trained on.
#
# The log names each pass's outcome in words. A training's record (own-encoder.json) is its
# manifest, read after an exit 0: complete, or measurement for a sample, and an exit 0
# without a record that says so ends the job with 1. Vectors says done after an exit 0 (the
# bank's manifest, when it writes one, is then complete) and refused after an exit 3. Any
# pass says refused for 2, stopped for time for 4 and for 143 (submit it again), failed
# otherwise. OWN_ENCODER_<MODE>_EXIT gives the job's exit.
#
# Resources go on the sbatch line; the training's memory from the sample's record
# (host_peak_gb, the training process's peak: its draw workers share its pages, which the
# log's peak memory counts once per process; the whole lexico-93k cut of the photos, 9.6
# million segments, loads in 1.3 GB on the desktop's CPU):
#   sbatch -p gpu_partition --gres=gpu:1 --constraint=b200 -c 16 --mem=16G -t 00:15:00 \
#     own_encoder_bank.sh ... sample CORPUS PLAN_STEPS 5
#   sbatch -p gpu_partition --gres=gpu:1 --constraint=b200 -c 16 --mem=MEM \
#     -t 01:15:00 own_encoder_bank.sh ... train CORPUS PLAN_STEPS 65
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR BANK_DIR LEXICON ENCODER_DIR REVISION MODE [MODE ARGUMENTS]
#SBATCH -J own-encoder-bank
#SBATCH -t 01:15:00
#SBATCH -o own-encoder-bank-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; BANK=${3:?bank dir}; LEX=${4:?lexicon name}
ENC=${5:?encoder dir}; REV=${6:?revision}; MODE=${7:?mode}
shift 7
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
# The folder whose LEXICON cut is read: BANK_DIR, or a training's PARENT_BANK_DIR.
CUT=$BANK
case "$MODE" in train|sample) CUT=${5:-none}; [ "$CUT" != none ] || CUT=$BANK ;; esac
[ -s "$BANK/prepare.json" ] || { log "MISSING $BANK/prepare.json"; exit 1; }
[ -s "$CUT/lexicon/$LEX/lexicon-bank.json" ] || { log "MISSING the lexicon bank $LEX in $CUT"; exit 1; }
RUN=${SLURM_JOB_ID:-$$}
# The training's draw workers: half the job's CPUs (a residue variant's draws cost about twice
# the laboratory arm's); they change how fast a job goes, never its weights.
DRAW_WORKERS=$(( ${SLURM_CPUS_PER_TASK:-8} / 2 ))
# The vectors pass stops starting shards past this many seconds, leaving the tail for the records.
STOP_AFTER=${STOP_AFTER:-3300}
train() { "$PY" -m protea.core.own_encoder.train "$@"; }
vectors() { "$PY" -m protea.core.own_encoder.vectors "$@"; }
# manifest_status EXIT MANIFEST: the manifest pass's outcome in one word (complete,
# measurement, refused or failed), from the helper shipped with the jobs into CODE_DIR.
source "$CODE/deploy/cluster/manifest_status.sh"
# The corpus and the start of a training mode, as the training's arguments.
corpus_of() {  # CORPUS [INITIAL_ENCODER_DIR [PARENT_BANK_DIR [VARIANT [PAIRS [PAIR_BANK [HARD]]]]]]
  if [ "$1" = uniref50 ]; then
    FROM=(--corpus uniref50)
  else
    [ -s "$1" ] || { log "MISSING $1"; exit 1; }
    FROM=(--corpus photo-members --members "$1")
  fi
  if [ -n "${2:-}" ] && [ "$2" != none ]; then
    [ -s "$2/own-encoder.json" ] || { log "MISSING the pretrained encoder $2/own-encoder.json"; exit 1; }
    FROM+=(--initial-encoder "$2")
  fi
  if [ -n "${3:-}" ] && [ "$3" != none ]; then
    FROM+=(--parent-bank "$3")
  fi
  if [ -n "${4:-}" ]; then
    FROM+=(--variant "$4")
  fi
  if [ -n "${5:-}" ] && [ "$5" != none ]; then
    [ -s "$5" ] || { log "MISSING the pairs $5"; exit 1; }
    FROM+=(--pairs "$5")
  fi
  if [ -n "${6:-}" ] && [ "$6" != none ]; then
    FROM+=(--pair-bank "$6")
  fi
  if [ -n "${7:-}" ] && [ "$7" != none ]; then
    [ -s "$7" ] || { log "MISSING the hard negatives $7"; exit 1; }
    FROM+=(--hard-negatives "$7")
  fi
}
# The training saves its state and stops at a SIGTERM; the script waits for it and logs.
trap 'log "SIGTERM: the job saves its state and stops"' TERM
log "start $MODE, lexicon $LEX, encoder $ENC, code $REV on $(hostname)"
[ "$CUT" = "$BANK" ] || log "the cut of $LEX is the parent population's, in $CUT"
nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader 2>/dev/null || true
t=$(date +%s)
case "$MODE" in
  train|sample) corpus_of "${1:?corpus}" "${4:-}" "${5:-}" "${6:-}" "${7:-}" "${8:-}" "${9:-}" ;;
esac
set +e
case "$MODE" in
  train)
    train --bank "$BANK" --lexicon "$LEX" "${FROM[@]}" --out "$ENC" \
      --plan-steps "${2:?plan steps}" --wall-minutes "${3:?wall minutes}" \
      --draw-workers "$DRAW_WORKERS" --revision "$REV" --run-id "$RUN"; rc=$? ;;
  sample)
    train --bank "$BANK" --lexicon "$LEX" "${FROM[@]}" --out "$ENC/sample-$RUN" \
      --plan-steps "${2:?plan steps}" --wall-minutes "${3:?minutes}" --eval-minutes 1 \
      --profile-steps 20 --measurement --draw-workers "$DRAW_WORKERS" --revision "$REV" \
      --run-id "$RUN"; rc=$? ;;
  vectors)
    vectors --bank "$BANK" --lexicon "$LEX" --encoder "$ENC" --encoder-sha256 "${1:?encoder sha256}" \
      --first "${2:?first}" --last "${3:?last}" --stop-after "$STOP_AFTER" \
      --revision "$REV" --run-id "$RUN"; rc=$? ;;
  *) log "REFUSED: unknown mode $MODE"; rc=2 ;;
esac
set -e
case "$MODE:$rc" in
  *:2) said="refused" ;;
  train:0) said=$(manifest_status "$rc" "$ENC/own-encoder.json") ;;
  sample:0) said=$(manifest_status "$rc" "$ENC/sample-$RUN/own-encoder.json") ;;
  vectors:0) said="done" ;;
  vectors:3) said="refused" ;;
  # 143 is the time limit's SIGTERM where a pass does not stop by itself: submit it again.
  *:4|*:143) said="stopped for time" ;;
  *) said="failed" ;;
esac
log "$MODE exit $rc in $(( $(date +%s) - t )) s ($said)"
log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
# An exit 0 is a success only when the record says so: refused exits 3, no readable status 1.
if [ "$rc" -eq 0 ]; then case $said in refused) rc=3 ;; failed) rc=1 ;; esac; fi
log "OWN_ENCODER_${MODE^^}_EXIT $rc"
exit "$rc"
