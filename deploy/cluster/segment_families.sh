#!/bin/bash
# The segment families of one cut and one lexicon (ADR-D65, decision 2) on CPU, with the
# tools shipped as code only by send_builder_code.sh: prepare over the photo and the
# complete lexicon bank already on the cluster (donors = the photo's truth members,
# targets = its other superset members, both by sequence md5; no label read), the three
# MMseqs2 searches, the families at both scopes and the manifest. Nothing is downloaded
# and no data is sent.
#
# MMSEQS is the static MMseqs2 binary the homology table pins (18-8cc5c); it must hash to
# MMSEQS_SHA256 before it runs. MODE runs one pass (prepare, search, strict, permissive,
# manifest) or all of them in order (all); a pass already done is not repeated by "all".
# The manifest says complete or refused, and the log names which. The job logs
# SEGMENT_FAMILIES_DONE only when every pass it ran exited 0 and, when the manifest ran, it
# reads complete; otherwise it exits with the first failing pass's code (3 when the
# manifest is refused, 2 when a pass refuses its inputs, 1 when the manifest cannot be
# read; an unknown MODE is refused with 2 before any pass runs).
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR PHOTO_DIR BANK_DIR LEXICON_NAME OUT REVISION MMSEQS MMSEQS_SHA256 [MODE]
#SBATCH -J segment-families
#SBATCH -c 32
#SBATCH --mem=96G
#SBATCH -t 02:00:00
#SBATCH -o segment-families-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; PHOTO=${3:?photo dir}; BANK=${4:?bank dir}
NAME=${5:?lexicon name}; OUT=${6:?out}; REV=${7:?revision}; MMSEQS=${8:?mmseqs binary}
MMSEQS_SHA=${9:?mmseqs sha256}; MODE=${10:-all}
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
case "$MODE" in
  all|prepare|search|strict|permissive|manifest) ;;
  *) log "REFUSED: unknown mode $MODE"; exit 2 ;;
esac
[ -s "$PHOTO/photo.json" ] || { log "MISSING $PHOTO/photo.json"; exit 1; }
[ -s "$BANK/lexicon/$NAME/lexicon-bank.json" ] || { log "MISSING the lexicon bank of $NAME"; exit 1; }
[ -x "$MMSEQS" ] || { log "MISSING $MMSEQS"; exit 1; }
mkdir -p "$OUT"
TMP=${TMPDIR:-/tmp}/segment-families-${SLURM_JOB_ID:-$$}
mkdir -p "$TMP"
trap 'rm -rf "$TMP"' EXIT
threads=${SLURM_CPUS_PER_TASK:-8}
build() { "$PY" -m protea.core.segment_families.build "$@"; }
# The manifest pass's outcome in words: the status its manifest records (complete, measurement
# or refused), read only when the pass exited 0 or 3, which it does once it has written the
# manifest, so a manifest left by an earlier run is never read; "failed" otherwise, and when
# the manifest cannot be read or records another status.
manifest_status() {  # EXIT MANIFEST
  local status=failed
  case $1 in
    0|3) status=$("$PY" -I -c \
           'import json, sys; print(json.load(open(sys.argv[1], encoding="utf-8"))["status"])' \
           "$2" 2>/dev/null) || status=failed ;;
  esac
  case $status in complete|measurement|refused) echo "$status" ;; *) echo failed ;; esac
}
tool=(--mmseqs "$MMSEQS" --mmseqs-sha256 "$MMSEQS_SHA" --threads "$threads" --tmp "$TMP")
log "start segment families ($MODE), photo $PHOTO, lexicon $NAME, code $REV on $(hostname), $threads threads"
step() {  # NAME DONE_FILE COMMAND...
  local name=$1 done=$2; shift 2
  if [ "$MODE" = all ] && [ -e "$OUT/$done" ]; then log "$name already done"; return; fi
  local t; t=$(date +%s); "$@"; log "$name in $(( $(date +%s) - t )) s"
}
case "$MODE" in all|prepare) step prepare prepare.json build prepare --photo "$PHOTO" --bank "$BANK" --name "$NAME" --out "$OUT" ;; esac
case "$MODE" in all|search) step search search.json build search --out "$OUT" "${tool[@]}" ;; esac
case "$MODE" in all|strict) step strict families-strict.json build families --out "$OUT" --scope strict "${tool[@]}" ;; esac
case "$MODE" in all|permissive) step permissive families-permissive.json build families --out "$OUT" --scope permissive "${tool[@]}" ;; esac
rc=0 status=""
case "$MODE" in all|manifest)
  set +e; build manifest --out "$OUT" --revision "$REV"; rc=$?; set -e
  status=$(manifest_status "$rc" "$OUT/segment-families.json")
  log "manifest exit $rc ($status); sha256 $(sha256sum "$OUT/segment-families.json" | cut -d' ' -f1)" ;;
esac
log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
[ "$rc" -eq 0 ] || exit "$rc"
# An exit 0 is a success only when the manifest says so: refused exits 3, no readable status 1.
case $status in refused) exit 3 ;; failed) exit 1 ;; esac
log "SEGMENT_FAMILIES_DONE $OUT"
