#!/bin/bash
# The homology diagnostics of the literature ladder's toy windows (design-final 6.1, P2) in
# ONE job, with the tools shipped as code only by send_builder_code.sh: the prepare pass over
# the photos already on the cluster (each window's targets, by the sequence md5s TARGETS
# lists, and the level-1 pool of the photo of the cut that opens the window, as the
# platform's level-1 declaration chooses it), two MMseqs2 searches per cut at the homology
# tables' scoring (mmseqs2-defaults, MMseqs2's defaults as the tables ran, and
# blast-like-breadth, -e 10 --max-seqs 500), and the report, diagnostics.json. Nothing is
# downloaded and nothing is loaded: the report is kept in the ladder's verification record.
# The only data sent are the targets' md5 lists.
#
# MMSEQS is the static MMseqs2 binary the tables ran, and it must hash to MMSEQS_SHA256
# before it runs. TARGETS holds <cut>.md5 for the cut of each photo, one sequence md5 per
# line; the log gives each list's sha256. The report says complete or refused, and the log
# names which. The job refuses an OUT that already holds a run. It logs
# HOMOLOGY_DIAGNOSTICS_BUILT, last, only when every pass exited 0 and the report reads
# complete; otherwise it exits with the first failing pass's code (1 when an input is
# missing or the report cannot be read, 2 when an input is refused, 3 when a search failed
# or the report is refused).
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR OUT REVISION MMSEQS MMSEQS_SHA256 TARGETS PHOTO_DIR [PHOTO_DIR ...]
#SBATCH -J homology-diagnostics
#SBATCH -c 16
#SBATCH --mem=32G
#SBATCH -t 00:30:00
#SBATCH -o homology-diagnostics-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; OUT=${3:?out}; REV=${4:?revision}
MMSEQS=${5:?mmseqs binary}; MMSEQS_SHA=${6:?mmseqs sha256}; TARGETS=${7:?targets dir}
shift 7
[ "$#" -ge 1 ] || { echo "MISSING: at least one photo directory"; exit 1; }
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
photos=()
for photo in "$@"; do
  [ -s "$photo/photo.json" ] || { log "MISSING $photo/photo.json"; exit 1; }
  photos+=(--photo "$photo")
done
[ -d "$TARGETS" ] || { log "MISSING $TARGETS"; exit 1; }
[ -x "$MMSEQS" ] || { log "MISSING $MMSEQS"; exit 1; }
[ -z "$(find "$OUT" -mindepth 1 -maxdepth 1 -print -quit 2>/dev/null)" ] \
  || { log "REFUSED: $OUT already holds a run"; exit 2; }
mkdir -p "$OUT"
TMP=${TMPDIR:-/tmp}/homology-diagnostics-${SLURM_JOB_ID:-$$}
mkdir -p "$TMP"
trap 'rm -rf "$TMP"' EXIT
threads=${SLURM_CPUS_PER_TASK:-8}
# MMseqs2 reads the node's memory, not the job's: split its index to 70 % of the job.
split=""
[ -n "${SLURM_MEM_PER_NODE:-}" ] && split="$(( SLURM_MEM_PER_NODE * 7 / 10 ))M"
stage() { "$PY" -m protea.core.homology.diagnostics "$@"; }
# diagnostics.json is this job's manifest, and the report pass its manifest pass.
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
log "start homology diagnostics, $# photos, targets $TARGETS, code $REV on $(hostname), $threads threads"
for list in "$TARGETS"/*.md5; do
  [ -e "$list" ] || continue
  log "targets $list sha256 $(sha256sum "$list" | cut -d' ' -f1)"
done
t=$(date +%s)
stage prepare "${photos[@]}" --targets "$TARGETS" --out "$OUT"
log "prepare pass in $(( $(date +%s) - t )) s"; t=$(date +%s)
stage search --out "$OUT" --mmseqs "$MMSEQS" --mmseqs-sha256 "$MMSEQS_SHA" \
  --threads "$threads" ${split:+--split-memory-limit "$split"} --tmp "$TMP"
log "search pass in $(( $(date +%s) - t )) s"
set +e
stage report --out "$OUT" --revision "$REV"; rc=$?
set -e
status=$(manifest_status "$rc" "$OUT/diagnostics.json")
log "report exit $rc ($status); sha256 $(sha256sum "$OUT/diagnostics.json" | cut -d' ' -f1)"
log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
[ "$rc" -eq 0 ] || exit "$rc"
# An exit 0 is a success only when the report reads complete: refused exits 3; no readable
# status, or one a diagnostics run never writes (measurement), 1.
case $status in complete) ;; refused) exit 3 ;; *) exit 1 ;; esac
log "HOMOLOGY_DIAGNOSTICS_BUILT $OUT"
