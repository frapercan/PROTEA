#!/bin/bash
# A declared sample of UniRef50 representatives in ONE CPU job (protea.core.own_encoder.uniref50,
# shipped as code only by send_builder_code.sh): the population the segment encoder
# (jepa-segments) is pretrained on (ADR-D67, decision 3), written as a bank population that
# lexicon_bank.sh cuts unchanged.
#
# The second of two steps. The input is LINES, the UniRef50 lines uniref50_extract.sh kept
# from the release's archive (each entry's opening line and its representative's sequence,
# compressed), with their record LINES.json, which must name LINES_SHA256, the release and
# the module's own filter. The lines are streamed by uniref50_stream.sh (sourced, mode lines),
# their sha256 taken as they pass, into the module. The pass writes into OUT.partial, which
# becomes OUT only once every step succeeded and the lines' sha256 is LINES_SHA256; a
# population already in OUT is never rewritten. Every PROGRESS_SECONDS (300) the bytes read
# and the module's lines, entries and rate are logged, and the module logs each phase. The
# log names the sample pass's outcome in one word (done, refused or failed), and the success
# line, UNIREF50_SAMPLE_PREPARED, is printed, last, only when every step exited 0; otherwise
# the job exits with the failing step's code (2 when the pass refuses its inputs, 1 when a
# step of the stream failed or the lines are not the declared ones).
#
# TRAINING is a count of representatives or the word all (every entry but the held-out
# ones). Memory goes on the sbatch line: about 0.8 GiB per million representatives kept
# (measured on five and twenty million), so 96G for all of 2022_03's 53.6 million.
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR CUT CUT_DATE UNIPROT_RELEASE UNIPROT_PUBLISHED LINES LINES_SHA256
#   OUT SEED HELD_OUT TRAINING SHARD_TOKENS REVISION
#SBATCH -J uniref50-prepare
#SBATCH -c 8
#SBATCH -t 01:00:00
#SBATCH -o uniref50-prepare-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; CUT=${3:?cut}; CUT_DATE=${4:?cut date}
REL=${5:?uniprot release}; REL_DATE=${6:?uniprot published}; LINES=${7:?lines file}
LINES_SHA256=${8:?lines sha256}; OUT=${9:?out}; SEED=${10:?seed}; HELD_OUT=${11:?held out}
TRAINING=${12:?training}; SHARD_TOKENS=${13:?shard tokens}; REV=${14:?revision}
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
# The mark, checked before anything is read (the module checks the release's date too).
[[ "$CUT" =~ ^[0-9]+$ ]] && [ "$CUT" -le 227 ] || { log "REFUSED: cut $CUT is after the mark 227"; exit 2; }
[ ! -e "$OUT" ] || { log "REFUSED: $OUT already holds a population"; exit 2; }
[ -s "$LINES" ] && [ -s "$LINES.json" ] || { log "MISSING $LINES or its record $LINES.json"; exit 1; }
source "$CODE/deploy/cluster/uniref50_stream.sh"
rm -rf "$OUT.partial"
log "start UniRef50 sample, UniProt $REL ($REL_DATE) for cut $CUT, seed $SEED, held out $HELD_OUT, training $TRAINING, lines $LINES, code $REV on $(hostname)"
t=$(date +%s)
rc=0
uniref50_stream lines "$LINES" "$LINES_SHA256" "$OUT.stream-sha256" \
  "$PY" -m protea.core.own_encoder.uniref50 --out "$OUT.partial" --release "$REL" \
    --published "$REL_DATE" --cut-release "$CUT" --cut-date "$CUT_DATE" \
    --lines-record "$LINES.json" --lines-sha256 "$LINES_SHA256" --seed "$SEED" \
    --held-out "$HELD_OUT" --training "$TRAINING" --shard-tokens "$SHARD_TOKENS" \
    --progress-seconds "${PROGRESS_SECONDS:-300}" --revision "$REV" || rc=$?
case $rc in 0) said="done" ;; 2) said="refused" ;; *) said="failed" ;; esac
log "sample pass exit $rc in $(( $(date +%s) - t )) s ($said)"
if [ "$rc" != 0 ]; then
  rm -f "$OUT.stream-sha256"
  [ ! -d "$OUT.partial" ] || log "$OUT.partial kept, not used"
  exit "$rc"
fi
mv "$OUT.partial" "$OUT"
rm -f "$OUT.stream-sha256"
log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
log "UNIREF50_SAMPLE_PREPARED $OUT prepare.json sha256 $(sha256sum "$OUT/prepare.json" | cut -d' ' -f1)"
