#!/bin/bash
# The GO term codes of an instance's opening cuts (ADR-D69, decisions 3 and 6), with the tools
# shipped as code only by send_builder_code.sh and nothing downloaded: OBO_DIR holds each
# opening cut's archived OBO, named <cut>.obo, as the platform's store keeps it for the cut's
# ontology snapshot; FULL_OBO_DIR holds the full go.obo of each snapshot's GO release, fetched
# on the login node by fetch_source.sh's GO rule; MODEL_DIR holds the admitted text encoder at
# its pinned revision, every file hashed against it. NOT_AFTER is the instance's cut date: an
# OBO dated after it is refused, so no ontology or text dated after the instance's cut is read.
# The pass runs in the stage's own pinned environment (term_codes_environment.txt), apart from
# the embedding bank's.
#
# MODE is text, ontology or typed_relation_profile (one file per cut, OUT/<source>-<cut>.npz),
# manifest (OUT/term-codes.json over the files written, the payload of load_term_codes), all
# (the four in that order, in one job) or SAMPLE, the pilot: the first cut's first 1,000 texts
# and the ten fixture texts, two epochs of the ontology's training and the first cut's typed
# profile, timed with their projections in OUT/sample/term-codes-sample.json (status
# measurement), never loaded. A file this build already wrote is kept, so a job its time limit
# stopped resumes; a file of another build is refused.
#
# The log names the outcome in one word: complete (or measurement for SAMPLE) after an exit 0,
# refused after an exit 2 (the inputs did not hold), failed otherwise. A written manifest or
# sample record is logged with its sha256, and TERM_CODES_BUILT closes a pass that ended
# complete or measured.
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR OBO_DIR FULL_OBO_DIR MODEL_DIR OUT REVISION MODE NOT_AFTER
#SBATCH -J term-codes
#SBATCH -c 8
#SBATCH --mem=32G
#SBATCH -t 00:15:00
#SBATCH -o term-codes-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; OBO=${3:?archived obo dir}; FULL=${4:?full obo dir}
MODEL=${5:?model dir}; OUT=${6:?out}; REV=${7:?revision}; MODE=${8:?mode}; NOT_AFTER=${9:?not after}
export PYTHONPATH=$CODE
# The compute nodes cannot reach the internet: the encoder is read from MODEL_DIR only.
export HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1
# torch's deterministic algorithms on a card need cuBLAS's fixed workspace.
export CUBLAS_WORKSPACE_CONFIG=:4096:8
log() { echo "$(date -Is) $*"; }
case $MODE in
  text|ontology|typed_relation_profile) mode=$MODE; record= ;;
  manifest|all) mode=$MODE; record=$OUT/term-codes.json ;;
  SAMPLE) mode=sample; record=$OUT/sample/term-codes-sample.json ;;
  *) log "REFUSED: MODE is text, ontology, typed_relation_profile, manifest, all or SAMPLE"; exit 2 ;;
esac
[[ "$NOT_AFTER" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { log "REFUSED: NOT_AFTER is a date, YYYY-MM-DD"; exit 2; }
for dir in "$OBO" "$FULL" "$MODEL"; do
  [ -d "$dir" ] || { log "MISSING $dir"; exit 1; }
done
# manifest_status EXIT MANIFEST: the outcome in one word, from the helper shipped beside the jobs.
source "$CODE/deploy/cluster/manifest_status.sh"
log "start term codes, mode $MODE, not after $NOT_AFTER, code $REV on $(hostname)"
t=$(date +%s)
set +e
"$PY" -m protea.core.term_codes.build --mode "$mode" --archived-obo-dir "$OBO" \
  --full-obo-dir "$FULL" --model-dir "$MODEL" --out "$OUT" --revision "$REV" \
  --not-after "$NOT_AFTER" < /dev/null
rc=$?
set -e
said=failed
case $rc in
  0) if [ -n "$record" ]; then said=$(manifest_status "$rc" "$record"); else said=complete; fi ;;
  2) said=refused ;;
esac
log "term codes $MODE exit $rc in $(( $(date +%s) - t )) s ($said)"
if [ "$rc" -eq 0 ] && [ -n "$record" ] && [ -s "$record" ]; then
  log "record $record sha256 $(sha256sum "$record" | cut -d' ' -f1)"
fi
log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
case $said in
  complete|measurement) ;;
  refused) exit 2 ;;
  *) exit $(( rc == 0 ? 1 : rc )) ;;
esac
log "TERM_CODES_BUILT $OUT"
