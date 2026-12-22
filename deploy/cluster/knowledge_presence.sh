#!/bin/bash
# Build the knowledge presence store of a mark (design step 8, section 7.1) in ONE job, with
# the tools shipped as code only by send_builder_code.sh: from the declared SNAPSHOT_LIST
# (JSON: the mark and, per snapshot, its release, role, photo folder, obo file and, when
# known, its secondaries.tsv and protein_existence.tsv), every photo is verified against its
# manifest, every key's presence is spilled by accession partition on disk (OUT/.work-<job>,
# removed at the end) and reduced one partition at a time, so the job holds one partition,
# never the whole store. The store goes to OUT/<mark>/<manifest sha256>/.
#
# A list that asks for format 2 ("format": 2, "presence_list": lattice or series, and per
# snapshot "companion": the folder of its photo companion) adds the side tables: every
# companion is verified against its photo and GAF before the build reads a row, and its
# files are read beside the photo's. Memory holds one partition at a time: the side values
# travel in the same accession partitions, and other objects, applied mappings and extension
# sets in hash partitions sized from the companions' rows (each partition a range of the key's
# hash, so the files keep one order whatever the count); spill disk grows by the with/from
# and the companions' rows.
#
# A list of format 2 also names the instance's history stores under one key (ADR-D75, the
# addendum's section 4.4): "history_stores", a mapping of axis name to the absolute folder of
# a complete store, each folder named by its manifest sha256. The two axes this revision
# places a snapshot on are "ontology_history" and "protein_facts"; an axis it does not know
# refuses the build. Every snapshot is then placed on every named axis and each place
# verified (its GO release's truth-view file is the snapshot's obo file; its UniProt release
# and archive are the snapshot's), one row per snapshot and axis goes to
# snapshot_axes.parquet, and the manifest and the build id name every store with the count
# it places per axis. A list that names none builds an unlinked store, whose
# snapshot_axes.parquet has no rows and which the loader declares as unlinked. A job whose
# store must be linked (store 211 version 2) is submitted by submit_presence_store.sh,
# which reads the list it wrote back and refuses unless it names both axes; this script
# builds whatever its list declares and does not check that.
#
# VIEW_MARKS (none, or marks like 160,177,194) builds, after a complete store, the store of
# each mark from the same list under OUT/instance-views/<job>/ and compares the store's view
# at that mark with it (invariant 7); the comparison is written beside the store as
# <manifest sha256>.instance-views.json.
#
# The log names the outcome in one word: complete after an exit 0 or 4, refused after an
# exit 2 (the inputs did not hold) or 3 (the manifest records refusals), failed otherwise.
# The store's manifest is logged with its sha256; KNOWLEDGE_PRESENCE_BUILT closes a job whose
# store is complete and whose views, when asked for, equal their builds; INSTANCE_VIEWS_DIFFER
# and exit 4 report a view that does not.
#
# Time: the design's P17 row asks 45 minutes for store 211 (three times an estimate of about
# 15 minutes); the 1:30 asked here also covers the instance views (one build per mark) and the
# reader comparison. sbatch -t overrides it.
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR SNAPSHOT_LIST OUT REVISION VIEW_MARKS
#SBATCH -J knowledge-presence
#SBATCH -c 8
#SBATCH --mem=32G
#SBATCH -t 01:30:00
#SBATCH -o knowledge-presence-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; LIST=${3:?snapshot list}; OUT=${4:?out}
REV=${5:?revision}; VIEWS=${6:?view marks or none}
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
case $VIEWS in
  none) VIEWS= ;;
  *) [[ "$VIEWS" =~ ^[0-9]+(,[0-9]+)*$ ]] \
       || { log "REFUSED: VIEW_MARKS is none or marks like 160,177,194"; exit 2; } ;;
esac
[ -f "$LIST" ] || { log "MISSING $LIST"; exit 1; }
# manifest_status EXIT MANIFEST: the outcome in one word, from the helper shipped beside the jobs.
source "$CODE/deploy/cluster/manifest_status.sh"
JOB=${SLURM_JOB_ID:-$$}
WORK=$OUT/.work-$JOB
mkdir -p "$WORK"
trap 'rm -rf "$WORK"' EXIT
# Every partition's spill stream stays open through the spill pass.
ulimit -n "$(ulimit -Hn)" 2>/dev/null || true
log "start knowledge presence, list $LIST sha256 $(sha256sum "$LIST" | cut -d' ' -f1)," \
  "views ${VIEWS:-none}, code $REV on $(hostname), open files $(ulimit -n)"
t=$(date +%s)
views=()
if [ -n "$VIEWS" ]; then views=(--view-marks "$VIEWS" --views-out "$OUT/instance-views/$JOB"); fi
set +e
"$PY" -m protea.core.knowledge_presence.build --snapshots "$LIST" --out "$OUT" --work "$WORK" \
  --revision "$REV" --code-dir "$CODE" --job-id "$JOB" ${views[@]+"${views[@]}"} \
  < /dev/null > "$WORK/summary.json"
rc=$?
set -e
cat "$WORK/summary.json"
folder=$("$PY" -I -c \
  'import json, sys; print(json.loads(open(sys.argv[1]).read().splitlines()[-1]).get("folder", ""))' \
  "$WORK/summary.json" 2>/dev/null) || folder=
said=failed
case $rc in
  0|4) if [ -n "$folder" ]; then said=$(manifest_status 0 "$folder/manifest.json"); fi ;;
  3) if [ -n "$folder" ]; then said=$(manifest_status 3 "$folder/manifest.json"); fi ;;
  2) said=refused ;;
esac
log "knowledge presence exit $rc in $(( $(date +%s) - t )) s ($said)"
if [ -n "$folder" ] && [ -s "$folder/manifest.json" ]; then
  log "store $folder manifest sha256 $(sha256sum "$folder/manifest.json" | cut -d' ' -f1)"
fi
log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
case $said in
  complete) ;;
  refused) exit "$rc" ;;
  *) exit $(( rc == 0 ? 1 : rc )) ;;
esac
if [ "$rc" -eq 4 ]; then
  log "INSTANCE_VIEWS_DIFFER $folder.instance-views.json"
  exit 4
fi
log "KNOWLEDGE_PRESENCE_BUILT $folder"
