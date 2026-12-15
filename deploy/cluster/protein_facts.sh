#!/bin/bash
# Build the protein facts store of a mark (knowledge-state data model addendum, section 5.3)
# in ONE job, with the tools shipped as code only by send_builder_code.sh. From the declared
# SNAPSHOT_LIST (JSON: the mark and, per snapshot, its release, role and photo folder and,
# when its photo holds no protein facts, flat_file_pass, the folder of its flat-file pass,
# and uniprot_archive, the paired Swiss-Prot archive to run that pass on), the job first
# runs the passes the list still needs, WORKERS at once, each into its own folder, never
# into a photo (python -m protea.core.protein_facts.build passes); then it builds the store:
# every release's facts and every snapshot's facts seen through its GAF rows are spilled by
# accession range on disk (OUT/.work-<job>, removed at the end) and reduced one range at a
# time. The store goes to OUT/<mark>/<manifest sha256>/.
#
# VIEW_MARKS (none, or marks like 160,177,194) builds, after a complete store, the store of
# each mark from the same list under OUT/instance-views/<job>/ and compares the store's view
# at that mark with it (invariant 44); the comparison is written beside the store as
# <manifest sha256>.instance-views.json.
#
# The log names the outcome in one word: complete after an exit 0 or 4, refused after an
# exit 2 (the inputs did not hold) or 3 (the manifest records refusals), failed otherwise.
# The store's manifest is logged with its sha256; PROTEIN_FACTS_BUILT closes a job whose
# store is complete and whose views, when asked for, equal their builds;
# INSTANCE_VIEWS_DIFFER and exit 4 report a view that does not.
#
# Time: the addendum's 8.3 row asks 1:30 for the ontology and protein history (14 archives
# at 60-120 s each over three workers, 5-9 minutes, an estimate); sbatch -t overrides it.
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way; the last one is small, as the cluster's sbatch wrapper copies it):
#   PYTHON CODE_DIR SNAPSHOT_LIST OUT REVISION VIEW_MARKS WORKERS
#SBATCH -J protein-facts
#SBATCH -c 6
#SBATCH --mem=16G
#SBATCH -t 01:30:00
#SBATCH -o protein-facts-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; LIST=${3:?snapshot list}; OUT=${4:?out}
REV=${5:?revision}; VIEWS=${6:?view marks or none}; WORKERS=${7:?workers}
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
case $VIEWS in
  none) VIEWS= ;;
  *) [[ "$VIEWS" =~ ^[0-9]+(,[0-9]+)*$ ]] \
       || { log "REFUSED: VIEW_MARKS is none or marks like 160,177,194"; exit 2; } ;;
esac
[[ "$WORKERS" =~ ^[1-6]$ ]] || { log "REFUSED: WORKERS is 1 to 6, not $WORKERS"; exit 2; }
[ -f "$LIST" ] || { log "MISSING $LIST"; exit 1; }
# manifest_status EXIT MANIFEST: the outcome in one word, from the helper shipped beside the jobs.
source "$CODE/deploy/cluster/manifest_status.sh"
JOB=${SLURM_JOB_ID:-$$}
WORK=$OUT/.work-$JOB
mkdir -p "$WORK"
trap 'rm -rf "$WORK"' EXIT
# Every partition's spill stream stays open through the spill pass.
ulimit -n "$(ulimit -Hn)" 2>/dev/null || true
log "start protein facts, list $LIST sha256 $(sha256sum "$LIST" | cut -d' ' -f1)," \
  "views ${VIEWS:-none}, $WORKERS workers, code $REV on $(hostname)"
t=$(date +%s)
set +e
"$PY" -m protea.core.protein_facts.build passes --snapshots "$LIST" --workers "$WORKERS" \
  < /dev/null > "$WORK/passes.json"
rc=$?
set -e
cat "$WORK/passes.json"
log "flat-file passes exit $rc in $(( $(date +%s) - t )) s"
if [ "$rc" -ne 0 ]; then
  [ "$rc" -eq 2 ] && { log "protein facts refused before the store"; exit 2; }
  log "protein facts failed in the flat-file passes"; exit 1
fi
t=$(date +%s)
views=()
if [ -n "$VIEWS" ]; then views=(--view-marks "$VIEWS" --views-out "$OUT/instance-views/$JOB"); fi
set +e
"$PY" -m protea.core.protein_facts.build store --snapshots "$LIST" --out "$OUT" --work "$WORK" \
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
log "protein facts exit $rc in $(( $(date +%s) - t )) s ($said)"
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
log "PROTEIN_FACTS_BUILT $folder"
