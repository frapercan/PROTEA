#!/usr/bin/env bash
# Write the declaring release into the any-row files of a release list that were made before
# that column existed (protea.core.cut_photo.declaring_release), so a store of format 2 can
# check its set against it without the GAFs being fetched again.
#
# The column comes from the photos' own members.parquet, which are on disk; the pass walks
# the declaring list in release order, reads each release's members once, and writes into no
# file whose accessions are not exactly the ones it computed and whose paired bit is not its
# photo's own Swiss-Prot. Each record keeps the sha256 of the file it was migrated from.
# CHECK names releases whose whole set is rebuilt through the companion's own presence_set
# and compared accession by accession; give one early, one middle and one late.
#
# Run it on a compute node, not on the login node: it reads every member table of the list.
#   record_the_declaring_release.sh PYTHON CODE_DIR LIST MARK PHOTOS_ROOT CHECK [FOLDERS]
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; LIST_NAME=${3:?release list}; MARK=${4:?mark}
PHOTOS=${5:?photos root}; CHECK=${6:?releases to check against}; FOLDERS=${7:-}
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
[[ "$MARK" =~ ^[0-9]+$ ]] && [ "$MARK" -le 227 ] || { log "REFUSED: the mark $MARK is after the mark 227"; exit 2; }
[[ "$CHECK" =~ ^[0-9]+(,[0-9]+)*$ ]] || { log "REFUSED: CHECK is a comma-separated list of releases, not $CHECK"; exit 2; }
LIST=$CODE/deploy/cluster/release_lists/$LIST_NAME
[ -s "$LIST" ] || { log "MISSING $LIST"; exit 1; }
[ -d "$PHOTOS" ] || { log "MISSING $PHOTOS"; exit 1; }
args=("$LIST" "$MARK" "$PHOTOS" --check-against "$CHECK")
[ -n "$FOLDERS" ] && args+=(--folders "$FOLDERS")
log "the declaring release into the any-row files of $LIST_NAME ($(sha256sum "$LIST" | cut -d' ' -f1)), mark $MARK"
set +e
"$PY" -m protea.core.cut_photo.declaring_release "${args[@]}"; rc=$?
set -e
log "record_the_declaring_release exit $rc"
exit "$rc"
