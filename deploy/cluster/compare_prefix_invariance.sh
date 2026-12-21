#!/bin/bash
# Read invariant 6 on a knowledge presence store that is already built: what the store holds
# above a cut is not read at the cut (protea.core.knowledge_presence.prefix_invariance).
#
# The view a store is read through clears the bits after the cut, and the build job contrasts
# that view with a build at the mark, which is invariant 7. Invariant 6 is the stronger claim,
# that those bits may hold ANY value and the reading at the cut must not change; clearing is its
# weak form, so a store can read equal at every mark of invariant 7 and leave this unread. This
# job fills the bits above the cut with each declared pattern (ones, alternating, complement),
# takes the view of the mutated copy with the same code that views the store, and contrasts the
# sha256 of every file with the build's. A pattern passes when they agree exactly.
#
# REVISION must be the revision the STORE records, and CODE_DIR must hold the builder files the
# store's manifest names. The pass is outside the builder's import closure on purpose, so a
# later revision still hashes those files as the store declares them; it checks both before it
# reads anything and refuses with exit 2 when they disagree.
#
# VIEWS_OUT is where the builds at those marks are looked for and written, as in the instance
# views job: give an earlier job's folder, OUT/instance-views/<job id>, to reuse its builds and
# build nothing here.
#
# Time: the pass writes a mutated copy of each of the thirteen files that carry presence words,
# plus the member runs, and views each copy, so a mark costs about twice what its comparison
# costs in the instance views job (measured there at about 4 to 6 minutes a mark with the build
# reused) for each pattern asked. Three patterns at one reused mark is about half an hour, which
# is what the 00:40 asked here covers; sbatch -t overrides it. Ask one mark a job: on
# cpu_partition a window under two hours is scheduled in seconds and a longer one waits hours.
#
# The record, <store sha256>.prefix-invariance.json beside the store, is MERGED: a run that
# reads one mark updates that mark and leaves the others, so a narrow reading can never shorten
# a wider one.
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR STORE LIST OUT REVISION VIEWS_OUT MARKS [PATTERNS]
#SBATCH -J compare-prefix-invariance
#SBATCH -c 8
#SBATCH --mem=16G
#SBATCH -t 00:40:00
#SBATCH -o compare-prefix-invariance-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; STORE=${3:?store folder}; LIST=${4:?snapshot list}
OUT=${5:?out}; REV=${6:?revision}; VIEWS_OUT=${7:?views out}; MARKS=${8:?marks}
PATTERNS=${9:-ones,alternating,complement}
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
[[ "$MARKS" =~ ^[0-9]+(,[0-9]+)*$ ]] \
  || { log "REFUSED: MARKS is a comma-separated list of releases, not $MARKS"; exit 2; }
[[ "$PATTERNS" =~ ^[a-z]+(,[a-z]+)*$ ]] \
  || { log "REFUSED: PATTERNS is a comma-separated list of names, not $PATTERNS"; exit 2; }
[ -s "$STORE/manifest.json" ] || { log "MISSING $STORE/manifest.json"; exit 1; }
[ -f "$LIST" ] || { log "MISSING $LIST"; exit 1; }
JOB=${SLURM_JOB_ID:-$$}
WORK=$OUT/.work-prefix-$JOB
mkdir -p "$WORK"
trap 'rm -rf "$WORK"' EXIT
# A view writes one spill stream per accession partition through the build it may have to make.
ulimit -n "$(ulimit -Hn)" 2>/dev/null || true
# REVISION names the builder the store was built by, which is not always the revision the code
# directory was shipped as: a pass added after the store, and outside the builder's closure,
# leaves the builder's files alone. Both are logged, so a reader of this log can tell them apart.
log "start prefix invariance of $(basename "$STORE"), list $LIST sha256" \
  "$(sha256sum "$LIST" | cut -d' ' -f1), marks $MARKS, patterns $PATTERNS," \
  "builder $REV, code from $CODE on $(hostname), open files $(ulimit -n)"
t=$(date +%s)
set +e
"$PY" -m protea.core.knowledge_presence.prefix_invariance --store "$STORE" --snapshots "$LIST" \
  --out "$OUT" --work "$WORK" --revision "$REV" --code-dir "$CODE" --job-id "$JOB" \
  --views-out "$VIEWS_OUT" --view-marks "$MARKS" --patterns "$PATTERNS" < /dev/null
rc=$?
set -e
log "prefix invariance exit $rc in $(( $(date +%s) - t )) s"
RECORD=$STORE.prefix-invariance.json
if [ -s "$RECORD" ]; then
  log "record $RECORD sha256 $(sha256sum "$RECORD" | cut -d' ' -f1)"
fi
case $rc in
  0) log "PREFIX_INVARIANCE_EQUAL $RECORD" ;;
  4) log "PREFIX_INVARIANCE_DIFFERS $RECORD" ;;
  2) log "REFUSED: the builder, a mark or a pattern given is not the store's" ;;
esac
exit "$rc"
