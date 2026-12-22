#!/bin/bash
# Compare the instance views of a knowledge presence store that is already built (invariant 7,
# protea.core.knowledge_presence.instance_views), reusing the view builds that are on disk.
#
# The build job answers invariant 7 in the run that builds the store, which means a run cut
# short by its time limit leaves a complete store and finished view builds behind and the next
# run rebuilds all of them. This job starts from what is there: it reads the store, reuses a
# mark's build when one under VIEWS_OUT/<mark>/ was built from the same inputs by the same
# builder, builds only the marks that are missing, and writes the same
# <manifest sha256>.instance-views.json beside the store.
#
# REVISION must be the revision the store records, and CODE_DIR must hold the builder files
# the store's manifest names: a build by another builder differs from the store's view on the
# manifest while the files agree, which says nothing about the invariant. The pass checks both
# before it builds anything and refuses with exit 2 when they disagree.
#
# VIEWS_OUT is where the view builds are looked for and written. To reuse the builds of an
# earlier job, give that job's folder, OUT/instance-views/<job id>.
#
# Time: measured on job 4388077, which built the store and two of its three views before its
# limit cut it. From nothing, the three marks of store 211 cost about 2 h 53 min (33 min at
# 160, about 45 at 177, at most 101 at 194, and about 5 minutes a comparison); with the builds
# at 160 and 177 reused, about 2 hours. The 3:00 asked here covers the first case; sbatch -t
# overrides it.
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR STORE LIST OUT REVISION VIEWS_OUT MARKS
#SBATCH -J compare-instance-views
#SBATCH -c 8
#SBATCH --mem=16G
#SBATCH -t 03:00:00
#SBATCH -o compare-instance-views-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; STORE=${3:?store folder}; LIST=${4:?snapshot list}
OUT=${5:?out}; REV=${6:?revision}; VIEWS_OUT=${7:?views out}; MARKS=${8:?marks}
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
[[ "$MARKS" =~ ^[0-9]+(,[0-9]+)*$ ]] \
  || { log "REFUSED: MARKS is a comma-separated list of releases, not $MARKS"; exit 2; }
[ -s "$STORE/manifest.json" ] || { log "MISSING $STORE/manifest.json"; exit 1; }
[ -f "$LIST" ] || { log "MISSING $LIST"; exit 1; }
JOB=${SLURM_JOB_ID:-$$}
WORK=$OUT/.work-views-$JOB
mkdir -p "$WORK"
trap 'rm -rf "$WORK"' EXIT
# A view writes one spill stream per accession partition through the build it may have to make.
ulimit -n "$(ulimit -Hn)" 2>/dev/null || true
# REVISION names the builder the store was built by, which is not always the revision the
# code directory was shipped as: a pass added after the store, and outside the builder's
# closure, leaves the builder's files alone. Both are logged, so a reader of this log can
# tell them apart.
log "start instance views of $(basename "$STORE"), list $LIST sha256" \
  "$(sha256sum "$LIST" | cut -d' ' -f1), marks $MARKS, builder $REV, code from $CODE" \
  "on $(hostname), open files $(ulimit -n)"
t=$(date +%s)
set +e
"$PY" -m protea.core.knowledge_presence.instance_views --store "$STORE" --snapshots "$LIST" \
  --out "$OUT" --work "$WORK" --revision "$REV" --code-dir "$CODE" --job-id "$JOB" \
  --views-out "$VIEWS_OUT" --view-marks "$MARKS" < /dev/null
rc=$?
set -e
log "instance views exit $rc in $(( $(date +%s) - t )) s"
RECORD=$STORE.instance-views.json
if [ -s "$RECORD" ]; then
  log "record $RECORD sha256 $(sha256sum "$RECORD" | cut -d' ' -f1)"
fi
case $rc in
  0) log "INSTANCE_VIEWS_EQUAL $RECORD" ;;
  4) log "INSTANCE_VIEWS_DIFFER $RECORD" ;;
  2) log "REFUSED: the builder given is not the store's" ;;
esac
exit "$rc"
