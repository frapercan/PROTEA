#!/bin/bash
# Build the TRUTH-ONLY photos of a release list (the lookback lattice or the release series
# of an instance; knowledge-state data model, design step 4) in ONE job, BUILDERS at once,
# with the tools shipped as code only by send_builder_code.sh.
#
# Each release of the list is the truth-only passes of cut_photo_truth.sh (the superset
# measure pass on its paired Swiss-Prot archive, then the members, rows, sequences and
# manifest passes), plus the secondary-accession pass on the same archive, and ends with its
# snapshot manifest (snapshot.json: the list's row, the files read with their sha256, the
# photo manifest's sha256 and status, where its merges come from; release_series.py). A
# loaded photo (role loaded_photo: built earlier and loaded in the platform) runs only the
# secondary-accession pass and its snapshot manifest. A release whose OUT_ROOT/<release>
# already holds a photo manifest and no snapshot manifest (a pilot built by
# cut_photo_truth.sh into the same folders) is taken as built: the secondary-accession pass
# runs on its archive, then the manifest pass again, so the photo manifest lists both tables.
# That manifest pass keeps the revision the photo manifest already names (the revision that
# ran the photo's passes); the snapshot manifest records it under photo.revision, and this
# job's REVISION as its own revision, the secondary-accession pass's.
#
# The list is a declared file of the shipped code (deploy/cluster/release_lists/LIST). The
# job refuses, before reading a byte, a mark after the universe's (227) and any listed
# release after the instance's MARK. It then reads mmlsquota (bytes and files) and refuses
# when the stream's projected peak passes the headroom (decision 24). A release is built
# once its verified download is present: fetch_release_series.sh, on the login node, writes
# SRC_DIR/fetched/<release>.verified (the GAF, the archive and the GO file with their
# sha256), <release>.refused (a guard refused a source) or <release>.failed (a download
# failed), and deletes a raw GAF only once its snapshot manifest verifies it. A .verified
# marker that names a file no longer on disk (a photo moved aside to be rebuilt) is waited
# on: the stream fetches that release again and writes a new marker. The GOA date is the GO file's NOT_AFTER at the fetch, and the snapshot pass
# checks the GO file's header against it again.
#
# Refusals are isolated per photo (decision 7): a photo refused for an unlisted evidence
# code or GO_REF writes its unknown_evidence.tsv, and the job goes on with the rest; a pass
# that fails marks its release failed and the job goes on too. The job ends with the list of
# what was refused and why, and logs TRUTH_PHOTO_SERIES_BUILT only when every listed release
# ended complete. Exits: 0 all complete, 3 some refused, 1 some failed (or left half
# built), 4 stopped before every release was fetched (the fetch stream stopped, or the time
# limit struck while the job waited for a download), 2 refused before anything ran. A time
# limit that strikes while photos are being built kills their builders: their folders are
# left half built and the job exits 1. A release whose OUT_ROOT/<release> already holds a
# snapshot manifest is not built again; the runbook gives the recipe to rebuild one.
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them this
# way; the last one is small, as the cluster's sbatch wrapper copies it):
#   PYTHON CODE_DIR LIST MARK SRC_DIR MEASURED_ROOT OUT_ROOT REVISION BUILDERS
# Environment, with its defaults: SERIES_FILESET=fscratch (the mmlsquota line read),
# SERIES_POLL_SECONDS=30 (how often a missing download is looked for).
#SBATCH -J cut-photo-truth-series
#SBATCH -c 18
#SBATCH --mem=16G
#SBATCH -t 02:00:00
#SBATCH -o cut-photo-truth-series-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; LIST_NAME=${3:?release list}; MARK=${4:?mark}
SRC=${5:?source dir}; MEAS_ROOT=${6:?measured root}; OUT_ROOT=${7:?out root}
REV=${8:?revision}; BUILDERS=${9:?builders}
FILESET=${SERIES_FILESET:-fscratch}; POLL=${SERIES_POLL_SECONDS:-30}
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
[[ "$MARK" =~ ^[0-9]+$ ]] && [ "$MARK" -le 227 ] || { log "REFUSED: the mark $MARK is after the mark 227"; exit 2; }
[[ "$BUILDERS" =~ ^[1-6]$ ]] || { log "REFUSED: BUILDERS is 1 to 6, not $BUILDERS"; exit 2; }
LIST=$CODE/deploy/cluster/release_lists/$LIST_NAME
[ -s "$LIST" ] || { log "MISSING $LIST"; exit 1; }
# manifest_status EXIT MANIFEST: the manifest pass's outcome in one word (complete,
# measurement, refused or failed), from the helper shipped with the jobs into CODE_DIR.
source "$CODE/deploy/cluster/manifest_status.sh"
series() { "$PY" -m protea.core.cut_photo.release_series "$@"; }
logged() { local line; while IFS= read -r line; do log "$line"; done <<< "$1"; }
set +e
rows=$(series rows --list "$LIST" --mark "$MARK"); rc=$?
set -e
[ "$rc" -eq 0 ] || { logged "$rows"; exit "$rc"; }
log "start truth-photo series $LIST_NAME ($(sha256sum "$LIST" | cut -d' ' -f1)), mark $MARK," \
  "code $REV, $BUILDERS builders, on $(hostname)"
mkdir -p "$MEAS_ROOT" "$OUT_ROOT"
QUOTA=$MEAS_ROOT/quota-${SLURM_JOB_ID:-$$}.txt
PATH=$PATH:/usr/lpp/mmfs/bin
mmlsquota > "$QUOTA" 2>&1 || { log "REFUSED: mmlsquota cannot be read: $(tail -1 "$QUOTA")"; exit 2; }
set +e
preflight=$(series preflight --list "$LIST" --mark "$MARK" --quota "$QUOTA" --fileset "$FILESET" \
  --out-root "$OUT_ROOT"); rc=$?
set -e
logged "$preflight"
[ "$rc" -eq 0 ] || exit "$rc"

# One release, in the background: every pass's exit is logged, the first failure ends the
# passes, and the snapshot pass always runs and records what happened.
FAILED_PASS=; FAILED_EXIT=
run_pass() {  # RELEASE NAME COMMAND...: the pass's output goes to the release's passes.log
  local release=$1 name=$2 t rc; shift 2
  t=$(date +%s)
  "$@" >> "$MEAS_ROOT/$release/passes.log" 2>&1; rc=$?
  log "release $release: $name pass exit $rc in $(( $(date +%s) - t )) s"
  [ "$rc" -eq 0 ] && return 0
  FAILED_PASS=$name; FAILED_EXIT=$rc
  tail -n 5 "$MEAS_ROOT/$release/passes.log" | while IFS= read -r line; do log "release $release:   $line"; done
  return 1
}
marker_field() {  # MARKER KIND FIELD (path, sha256)
  awk -F'\t' -v kind="$2" -v n="$([ "$3" = path ] && echo 2 || echo 3)" '$1 == kind {print $n}' "$1"
}
build_release() {  # the fields of a list row
  local release=$1 role=$2 goa_date=$3 gaf_url=$4 urel=$6 upub=$7 archive_url=$9
  local out=$OUT_ROOT/$release meas=$MEAS_ROOT/$release marker=$SRC/fetched/$release.verified
  local gaf gaf_sha archive archive_sha got rc status
  set +e
  mkdir -p "$out" "$meas"
  gaf=$(marker_field "$marker" gaf path); gaf_sha=$(marker_field "$marker" gaf sha256)
  archive=$(marker_field "$marker" uniprot_archive path)
  archive_sha=$(marker_field "$marker" uniprot_archive sha256)
  local at_cut=(--cut-release "$release" --cut-date "$goa_date" --out "$out")
  local uniprot=(--archive "$archive" --release "$urel" --published "$upub")
  local declared=(--source-url "$archive_url" --source-sha256 "$archive_sha")
  local goa=(--release "$release" --published "$goa_date" "${at_cut[@]}" --source-url "$gaf_url"
    --source-sha256 "$gaf_sha")
  local photo_rev=$REV
  if [ -n "${BUILT_EARLIER:-}" ]; then
    photo_rev=$("$PY" -c 'import json, sys; print(json.load(open(sys.argv[1])).get("revision") or "")' \
      "$out/photo.json" 2>/dev/null)
    log "release $release ($role): a photo built earlier, status" \
      "$(manifest_status 0 "$out/photo.json"), revision ${photo_rev:-none};" \
      "secondary accessions at $REV and manifest pass only"
    if [ -z "$photo_rev" ]; then
      log "release $release: the photo built earlier names no revision"
      FAILED_PASS=photo-revision; FAILED_EXIT=2
    fi
  else
    log "release $release ($role): start"
  fi
  if [ "$role" != loaded_photo ] && [ -z "${BUILT_EARLIER:-}" ]; then
    got=$(sha256sum "$gaf" 2>/dev/null | cut -d' ' -f1)
    if [ "$got" != "$gaf_sha" ]; then
      log "release $release: $gaf hashes to ${got:-nothing}, not $gaf_sha"
      FAILED_PASS=gaf-sha256; FAILED_EXIT=2
    fi
    [ -z "$FAILED_PASS" ] && run_pass "$release" superset "$PY" -m protea.core.cut_photo.measure \
      superset "${uniprot[@]}" --cut-release "$release" --cut-date "$goa_date" --out "$meas" \
      --revision "$REV"
    [ -z "$FAILED_PASS" ] && run_pass "$release" members bash -c 'set -o pipefail; pigz -dc -p 4 "$1" | "$2" -m \
      protea.core.cut_photo.build members --superset-table "$3" --truth-only "${@:4}"' _ \
      "$gaf" "$PY" "$meas/superset.tsv" "${goa[@]}"
    [ -z "$FAILED_PASS" ] && run_pass "$release" rows bash -c 'set -o pipefail; pigz -dc -p 4 "$1" | "$2" -m \
      protea.core.cut_photo.build rows --members "$3" "${@:4}"' _ \
      "$gaf" "$PY" "$out/members.parquet" "${goa[@]}"
    [ -z "$FAILED_PASS" ] && run_pass "$release" sequences "$PY" -m protea.core.cut_photo.build \
      sequences "${uniprot[@]}" "${at_cut[@]}" "${declared[@]}"
  fi
  [ -z "$FAILED_PASS" ] && run_pass "$release" secondaries "$PY" -m protea.core.cut_photo.build \
    secondaries "${uniprot[@]}" "${at_cut[@]}" "${declared[@]}"
  if [ "$role" != loaded_photo ] && [ -z "$FAILED_PASS" ]; then
    "$PY" -m protea.core.cut_photo.build manifest --out "$out" --revision "$photo_rev" \
      >> "$meas/passes.log" 2>&1; rc=$?
    status=$(manifest_status "$rc" "$out/photo.json")
    log "release $release: manifest exit $rc ($status); sha256" \
      "$(sha256sum "$out/photo.json" 2>/dev/null | cut -d' ' -f1)"
    case $status in complete|refused) ;; *) FAILED_PASS=manifest; FAILED_EXIT=$rc ;; esac
  fi
  logged "release $release: $(series snapshot --list "$LIST" --mark "$MARK" --release "$release" \
    --out "$out" --marker "$marker" --revision "$REV" --failed-pass "$FAILED_PASS" \
    --failed-exit "$FAILED_EXIT" 2>&1)"
}

# fetch_ended RELEASE NEEDS_GAF: the stream refused the release, its download failed, or its
# .verified marker names files that are all on disk (the GAF only when NEEDS_GAF). A marker
# naming a missing file sets MISSING to it: the stream fetches such a release again.
fetch_ended() {
  local marker=$SRC/fetched/$1.verified kind path
  MISSING=
  [ -e "$SRC/fetched/$1.refused" ] || [ -e "$SRC/fetched/$1.failed" ] && return 0
  [ -e "$marker" ] || return 1
  while IFS=$'\t' read -r kind path _; do
    [ "$kind" = gaf ] && [ -z "$2" ] && continue
    [ -n "$path" ] && [ ! -e "$path" ] && { MISSING=$path; return 1; }
  done < "$marker"
  return 0
}

summary() {  # EXIT when nothing else decides it
  wait || true
  local text code
  set +e
  text=$(series summary --list "$LIST" --mark "$MARK" --out-root "$OUT_ROOT"); code=$?
  set -e
  logged "$text"
  log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
  [ "$code" -eq 0 ] && log "TRUTH_PHOTO_SERIES_BUILT $OUT_ROOT"
  exit "$code"
}
trap 'log "stopped by a signal (the time limit?)"; trap - TERM INT; summary' TERM INT

while IFS=$'\t' read -r -a row; do
  release=${row[0]}; role=${row[1]}; out=$OUT_ROOT/$release
  if [ -e "$out/snapshot.json" ]; then
    log "release $release ($role): already processed, not built again"; continue
  fi
  built_earlier=
  if [ "$role" != loaded_photo ] && [ -e "$out/photo.json" ]; then
    built_earlier=1
  elif [ -n "$(ls -A "$out" 2>/dev/null)" ]; then
    log "release $release: $out holds files but no photo manifest; move it aside to rebuild"
    continue
  fi
  needs_gaf=; [ "$role" != loaded_photo ] && [ -z "$built_earlier" ] && needs_gaf=1
  said=
  until fetch_ended "$release" "$needs_gaf"; do
    if [ -n "$MISSING" ] && [ -z "$said" ]; then
      log "release $release: its .verified marker names $MISSING, which is not on disk;" \
        "waiting for the stream to fetch it again"
      said=1
    fi
    if [ -e "$SRC/fetched/stream.stopped" ]; then
      log "the fetch stream stopped before release $release: $(cat "$SRC/fetched/stream.stopped")"
      summary
    fi
    sleep "$POLL"
  done
  for ended in refused failed; do
    [ -e "$SRC/fetched/$release.$ended" ] || continue
    logged "release $release: $(series snapshot --list "$LIST" --mark "$MARK" --release "$release" \
      --out "$out" --marker "$SRC/fetched/$release.$ended" --revision "$REV" 2>&1 < /dev/null)"
    continue 2
  done
  while [ "$(jobs -rp | wc -l)" -ge "$BUILDERS" ]; do wait -n || true; done
  mkdir -p "$MEAS_ROOT/$release"
  # The loop reads the rows on its stdin: a release's passes read nothing of it.
  BUILT_EARLIER=$built_earlier build_release "${row[@]}" < /dev/null &
done <<< "$rows"
summary
