#!/bin/bash
# Build the ontology history store of a mark (the design addendum on the history of the
# ontology and of the annotation set, sections 2 and 3; decisions B3 (a) and B4) in ONE job,
# with the tools shipped as code only by send_builder_code.sh: from the declared RELEASE_LIST
# (the snapshots, their GOA dates and their paired GO folders) and GO_ROOT, the history-source
# fetch's SRC_DIR/go (<GO_ROOT>/<YYYY-MM-DD>/go.obo, go-basic.obo, go-plus.obo, go-plus.json,
# GO.references and external2go/<name>, flat, as protea.core.ontology_history.layout defines
# it), every paired release is checked against the declaration of its files,
# go_history_files.tsv beside RELEASE_LIST (a declared file missing or of another size, or a
# file it does not list, refuses), then read one at a time in axis order: its facts, the
# events of the step from the release before, its truth view and its check, its mappings and
# GO_REF catalogue. The job holds the distinct facts of the history and two releases' sets,
# never the 106 releases. The store goes to OUT/<MARK>/<manifest sha256>/, with the declared
# tables of deploy/cluster/declared_tables/ontology_history/ copied in and hashed in its
# manifest.
#
# VIEW_MARKS (none, or marks like 160,177,194) builds, after a complete store, the store of
# each mark from the same list under OUT/<MARK>/<mark>/ and compares the store's view at that
# mark with it (invariant 34); the comparison is written beside the store as
# <manifest sha256>.instance-views.json, and each view's build and written view are removed
# once it is written.
#
# The log names the outcome in one word: complete after an exit 0 or 4, refused after an exit
# 2 (the inputs did not hold: a folder that differs from its declared files, a file dated
# after its snapshot, a missing go.obo, a truth view that fails its check) or 3 (the manifest
# records refusals), failed otherwise. The store's manifest is logged with its sha256;
# ONTOLOGY_HISTORY_BUILT closes a job whose store is complete and whose views, when asked
# for, equal their builds; INSTANCE_VIEWS_DIFFER and exit 4 report a view that does not.
#
# Time: the desktop smoke run read 12 releases (5 for its store, 3 and 4 for two views) in
# 258 s, about 21.5 s per release read, peak RSS 1.66 GB. The store at mark 211 reads its 106
# releases and the views 160, 177 and 194 read 66, 82 and 95 more: 349 reads, about 2.1 h at
# that rate, more where the go-plus.json of later folders is 100-118 MB. The default below is
# about 2.4x that; the pilot's measured rate sets the request (sbatch -t overrides it).
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR RELEASE_LIST GO_ROOT OUT REVISION MARK VIEW_MARKS
#SBATCH -J ontology-history
#SBATCH -c 6
#SBATCH --mem=16G
#SBATCH -t 05:00:00
#SBATCH -o ontology-history-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; LIST=${3:?release list}; ROOT=${4:?go root}
OUT=${5:?out}; REV=${6:?revision}; MARK=${7:?mark}; VIEWS=${8:?view marks or none}
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
[[ "$MARK" =~ ^[0-9]+$ ]] || { log "REFUSED: MARK is a GOA release number"; exit 2; }
case $VIEWS in
  none) VIEWS= ;;
  *) [[ "$VIEWS" =~ ^[0-9]+(,[0-9]+)*$ ]] \
       || { log "REFUSED: VIEW_MARKS is none or marks like 160,177,194"; exit 2; } ;;
esac
[ -f "$LIST" ] || { log "MISSING $LIST"; exit 1; }
GO_FILES=$(dirname "$LIST")/go_history_files.tsv
[ -f "$GO_FILES" ] || { log "MISSING $GO_FILES"; exit 1; }
[ -d "$ROOT" ] || { log "MISSING $ROOT"; exit 1; }
DECLARED=$CODE/deploy/cluster/declared_tables/ontology_history
[ -d "$DECLARED" ] || { log "MISSING $DECLARED"; exit 1; }
# manifest_status EXIT MANIFEST: the outcome in one word, from the helper shipped beside the jobs.
source "$CODE/deploy/cluster/manifest_status.sh"
JOB=${SLURM_JOB_ID:-$$}
mkdir -p "$OUT"
SUMMARY=$OUT/.summary-$JOB.json
trap 'rm -f "$SUMMARY"' EXIT
log "start ontology history, mark $MARK, list $LIST sha256 $(sha256sum "$LIST" | cut -d' ' -f1)," \
  "declared files sha256 $(sha256sum "$GO_FILES" | cut -d' ' -f1), root $ROOT," \
  "views ${VIEWS:-none}, code $REV on $(hostname)"
t=$(date +%s)
views=()
if [ -n "$VIEWS" ]; then views=(--view-marks "$VIEWS" --views-out "$OUT/$MARK"); fi
set +e
"$PY" -m protea.core.ontology_history.build --release-list "$LIST" --mark "$MARK" \
  --go-root "$ROOT" --declared-files "$GO_FILES" --declared "$DECLARED" --out "$OUT" \
  --revision "$REV" --code-dir "$CODE" \
  --job-id "$JOB" ${views[@]+"${views[@]}"} < /dev/null > "$SUMMARY"
rc=$?
set -e
cat "$SUMMARY"
folder=$("$PY" -I -c \
  'import json, sys; print(json.loads(open(sys.argv[1]).read().splitlines()[-1]).get("folder", ""))' \
  "$SUMMARY" 2>/dev/null) || folder=
said=failed
case $rc in
  0|4) if [ -n "$folder" ]; then said=$(manifest_status 0 "$folder/manifest.json"); fi ;;
  3) if [ -n "$folder" ]; then said=$(manifest_status 3 "$folder/manifest.json"); fi ;;
  2) said=refused ;;
esac
log "ontology history exit $rc in $(( $(date +%s) - t )) s ($said)"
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
log "ONTOLOGY_HISTORY_BUILT $folder"
