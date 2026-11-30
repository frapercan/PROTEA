#!/bin/bash
# The self-alignment bit scores of the queries of one or more cuts' homology tables, in ONE
# job, with the tools shipped as code only by send_builder_code.sh: the prepare pass over the
# photos already on the cluster (each table's queries, the superset's unique sequences, taken
# as the table's own prepare pass takes them, and their union), the forced alignment of each
# sequence with itself with MMseqs2 at the tables' scoring and no e-value cut, and one
# manifest per cut. Nothing is downloaded and no data is sent.
#
# MMSEQS is the static MMseqs2 binary the tables ran (fetched on the login node from the
# release the record pins), and it must hash to MMSEQS_SHA256 before it runs. SAMPLE is
# "full", or a number of queries of the first photo to align and check against an
# easy-search of the same queries in that photo's bank, self hits kept: the two bit scores
# must be equal. A sampled manifest says "measurement" and the platform does not load it.
# Each cut's manifest says complete, measurement or refused, and the log names each. The job
# logs HOMOLOGY_SELF_SCORES_BUILT only when every pass exited 0 and every manifest reads
# complete or measurement; otherwise it exits with the first failing pass's code (4 when the
# sampled check finds a bit score that differs, 3 when a manifest is refused, 2 when a pass
# refuses its inputs, 1 when no manifest was written or one cannot be read).
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR OUT REVISION MMSEQS MMSEQS_SHA256 SAMPLE PHOTO_DIR [PHOTO_DIR ...]
#SBATCH -J homology-self-scores
#SBATCH -c 32
#SBATCH --mem=32G
#SBATCH -t 00:45:00
#SBATCH -o homology-self-scores-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; OUT=${3:?out}; REV=${4:?revision}
MMSEQS=${5:?mmseqs binary}; MMSEQS_SHA=${6:?mmseqs sha256}; SAMPLE=${7:?full or a sample size}
shift 7
[ "$#" -ge 1 ] || { echo "MISSING: at least one photo directory"; exit 1; }
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
photos=()
for photo in "$@"; do
  [ -s "$photo/photo.json" ] || { log "MISSING $photo/photo.json"; exit 1; }
  photos+=(--photo "$photo")
done
[ -x "$MMSEQS" ] || { log "MISSING $MMSEQS"; exit 1; }
[ ! -e "$OUT/prepare.json" ] || { log "REFUSED: $OUT already holds a run"; exit 2; }
sample=()
if [ "$SAMPLE" != "full" ]; then
  [[ "$SAMPLE" =~ ^[1-9][0-9]*$ ]] || { log "REFUSED: SAMPLE is full or a positive count"; exit 2; }
  sample=(--sample "$SAMPLE")
fi
mkdir -p "$OUT"
TMP=${TMPDIR:-/tmp}/homology-self-scores-${SLURM_JOB_ID:-$$}
mkdir -p "$TMP"
trap 'rm -rf "$TMP"' EXIT
threads=${SLURM_CPUS_PER_TASK:-8}
stage() { "$PY" -m protea.core.homology.self_scores "$@"; }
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
log "start self scores, $# photos, sample $SAMPLE, code $REV on $(hostname), $threads threads"
t=$(date +%s)
stage prepare "${photos[@]}" --out "$OUT" "${sample[@]}"
log "prepare pass in $(( $(date +%s) - t )) s"; t=$(date +%s)
stage align --out "$OUT" --mmseqs "$MMSEQS" --mmseqs-sha256 "$MMSEQS_SHA" --threads "$threads"
log "align pass in $(( $(date +%s) - t )) s"
checked=0
if [ "$SAMPLE" != "full" ]; then
  t=$(date +%s)
  set +e
  stage check --out "$OUT" --mmseqs "$MMSEQS" --threads "$threads" --tmp "$TMP"; checked=$?
  set -e
  case $checked in
    0) said="every bit score equal" ;;
    4) said="some bit scores differ" ;;
    *) said="failed" ;;
  esac
  log "check pass in $(( $(date +%s) - t )) s, exit $checked ($said)"
fi
set +e
stage manifest --out "$OUT" --revision "$REV"; rc=$?
set -e
statuses=""
for manifest in "$OUT"/*/self-scores.json; do
  [ -e "$manifest" ] || continue
  status=$(manifest_status "$rc" "$manifest")
  case ", $statuses, " in *", $status, "*) ;; *) statuses=${statuses:+$statuses, }$status ;; esac
  log "manifest $manifest status $status sha256 $(sha256sum "$manifest" | cut -d' ' -f1)"
done
statuses=${statuses:-failed}
log "manifest exit $rc ($statuses)"
log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
[ "$checked" -eq 0 ] || exit "$checked"
[ "$rc" -eq 0 ] || exit "$rc"
# An exit 0 is a success only when every manifest says so: a refused one exits 3, none written
# or one without a readable status 1.
case ", $statuses, " in *", failed, "*) exit 1 ;; *", refused, "*) exit 3 ;; esac
log "HOMOLOGY_SELF_SCORES_BUILT $OUT"
