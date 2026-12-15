#!/usr/bin/env bash
# Fetch the GPAD and GPI files of the pilot's releases (ontology and annotation history,
# decision B13 (a)) to the cluster's shared scratch ON THE LOGIN NODE, for
# cut_photo_truth_series.sh to count beside the GAF of the same release (gpad_census.py,
# counts only), and delete them once their census is written.
#
# The releases and sizes are declared data of the shipped code
# (deploy/cluster/release_lists/PILOT, read by history_sources.py pilot); a release after the
# instance's MARK, or a mark after the universe's (227), is refused before any byte is
# fetched, and fetch_source.sh refuses those names after 227 on its own. For each release:
# - when OUT_ROOT/<release>/gpad_gpi_census/gpad_census.json records the sha256 the fetch
#   logged for both files, they are deleted (announced, then logged with that sha256): the
#   census holds the counts, and nothing reads the files again;
# - else, when SRC_DIR/fetched/<release>.gpad.verified names both files on disk, nothing;
# - else both are fetched through fetch_source.sh (eight byte ranges each) and the marker is
#   written (kind, path, sha256, bytes); a failed or refused fetch is logged and the script
#   goes on, exiting 1 at the end.
# Run it before the series job of the pilot (whose RELEASES argument names the same
# releases), and again after the job, to delete the counted files.
#   fetch_gpad_and_gpi.sh PYTHON CODE_DIR PILOT MARK SRC_DIR OUT_ROOT
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; PILOT_NAME=${3:?pilot list}; MARK=${4:?mark}
SRC=${5:?source dir}; OUT_ROOT=${6:?out root}
export PYTHONPATH=$CODE FETCH_PYTHON=$PY
log() { echo "$(date -Is) $*"; }
[[ "$MARK" =~ ^[0-9]+$ ]] && [ "$MARK" -le 227 ] || { log "REFUSED: the mark $MARK is after the mark 227"; exit 2; }
PILOT=$CODE/deploy/cluster/release_lists/$PILOT_NAME
FETCH=$CODE/deploy/cluster/fetch_source.sh
for f in "$PILOT" "$FETCH"; do [ -s "$f" ] || { log "MISSING $f"; exit 1; }; done
set +e
rows=$("$PY" -m protea.core.cut_photo.history_sources pilot --pilot "$PILOT" --mark "$MARK"); rc=$?
set -e
[ "$rc" -eq 0 ] || { log "$rows"; exit "$rc"; }
mkdir -p "$SRC/goa" "$SRC/fetched"
log "the GPAD and GPI files of $PILOT_NAME ($(sha256sum "$PILOT" | cut -d' ' -f1)), mark $MARK"
counted() {  # RELEASE KIND SHA: the release's census records this sha256 for the file
  local census=$OUT_ROOT/$1/gpad_gpi_census/gpad_census.json
  [ -s "$census" ] && "$PY" -I -c 'import json, sys
record = json.load(open(sys.argv[1]))
sys.exit(record.get("inputs", {}).get(sys.argv[2], {}).get("sha256") != sys.argv[3])' \
    "$census" "$2" "$3"
}
failed=0
for release in $(printf '%s\n' "$rows" | cut -f1 | sort -un); do
  marker=$SRC/fetched/$release.gpad.verified
  if [ -s "$marker" ]; then
    kept=
    while IFS=$'\t' read -r kind path sha _; do
      [ -e "$path" ] || continue
      if counted "$release" "$kind" "$sha"; then
        log "DELETING $path sha256 $sha: the census of release $release counted it"
        rm -f "$path"; log "DELETED $path sha256 $sha"
      else
        kept=1
      fi
    done < "$marker"
    [ -n "$kept" ] && log "release $release: its GPAD and GPI files are here, not counted yet"
    continue
  fi
  lines=
  while IFS=$'\t' read -r r kind url size; do
    [ "$r" = "$release" ] || continue
    file=$SRC/goa/${url##*/}
    set +e
    text=$(bash "$FETCH" "$url" "$file" "$size" 8 "" join "" 2>&1 < /dev/null); rc=$?
    set -e
    while IFS= read -r line; do echo "  $line"; done <<< "$text"
    sha=$(printf '%s\n' "$text" | awk '$2 == "sha256" {print $3}' | tail -n 1)
    if [ "$rc" -ne 0 ] || [ -z "$sha" ]; then
      log "FAILED the $kind file of release $release (exit $rc): $(printf '%s\n' "$text" | tail -n 1)"
      failed=1; lines=; break
    fi
    lines+=$(printf '%s\t%s\t%s\t%s\t' "$kind" "$file" "$sha" "$size")$'\n'
  done <<< "$rows"
  [ -n "$lines" ] || continue
  printf '%s' "$lines" > "$SRC/fetched/.$release.gpad.verified.partial"
  mv "$SRC/fetched/.$release.gpad.verified.partial" "$marker"
  log "VERIFIED the GPAD and GPI files of release $release"
done
log "GPAD_AND_GPI_DONE"
exit "$failed"
