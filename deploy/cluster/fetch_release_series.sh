#!/usr/bin/env bash
# Stream the sources of a release list to the cluster's shared scratch ON THE LOGIN NODE,
# through a rolling window (knowledge-state data model, decision 24), for
# cut_photo_truth_series.sh to build them, and their photo companions, as they land.
#
# The list is a declared file of the shipped code (deploy/cluster/release_lists/LIST); a
# mark after the universe's (227) or a listed release after the instance's MARK is refused
# before any byte is fetched, and so is a list whose history-source columns disagree with
# the GO files declared beside it (go_history_files.tsv, history_sources.py check). The
# script first reads mmlsquota (bytes and files), logs the reading and the projected peak of
# the stream, and sets the window: the most raw GAFs in flight at once, at most WINDOW_MAX
# when one is given and otherwise the largest the quota allows,
# and never above six, whose peak keeps the account at or below 90 % of its soft quota
# (release_quota.py). It refuses when not even one fits.
#
# Then, in the list's order, for each release that still needs something: it waits while
# the window is full and while the next files would not fit under the quota share (a fresh
# mmlsquota reading; the GAF counts twice, as its parts and the joined file exist side by
# side), then fetches through fetch_source.sh, from this same shipped code, every history
# source of the release's GO folder (ontology and annotation history, B3 (a): go.obo,
# go-basic where the folder holds it, go-plus, every external2go file and GO.references, as
# go_history_files.tsv declares them; each dated by its folder and its own dates against the
# release's GOA date, invariant 31), the paired Swiss-Prot archive (checked against its md5)
# and the GAF. A release needs its GAF while its photo is to be built or its companion (the
# second read of the GAF, cut_photo_truth_series.sh) is not verified for the list run; a
# loaded photo needs it for its companion. When all are fetched it writes
# SRC_DIR/fetched/<release>.verified (each file's kind, path, sha256, bytes and, for an obo
# file, its data-version). When a guard refuses a source (fetch_source.sh exits 2) it writes
# <release>.refused with the reason: a data refusal, for the author (decision 7). When a
# download fails (any other exit: a byte range that failed five times, a size or md5
# mismatch) it deletes what that download left (the file and its parts, each path logged)
# and writes <release>.failed. Either way it goes on with the next release. A GO folder
# without go-basic (before 2013-04-01) is no longer refused: its go.obo is the truth view.
#
# A release whose .verified marker names a file no longer on disk, or names no GAF while the
# release needs one (a marker written before the companion), is fetched again: the marker is
# deleted, logged, and the release goes through the fetch as if new. A marker that names
# every file it needs but not every declared file of its GO folder (one written before the
# history sources, which named go-basic alone) keeps its lines: the missing files are
# fetched, dated as for a new release, and appended to it (a built photo's too, since the
# ontology history reads every paired folder); a refusal or failure among them is recorded
# as for a new release.
#
# A raw GAF is deleted only once the release's snapshot manifest (OUT_ROOT/<release>/
# snapshot.json) says its photo is complete or refused, names the GAF's sha256 as the one
# fetched (a loaded photo's names none: its companion's records do), AND every companion
# file read from the GAF is verified for every declared release list that holds the release
# (decision B1 (a); companion_records.py deletable): a lattice or loaded photo stays until
# the series list has written its any-row file too. The deletion is announced, then logged
# with that sha256. A GAF that is kept is logged once with the reason. An archive is deleted
# once no release left in the list pairs with it. GO files are kept: the store names each
# snapshot's terms with them.
#
# The window counts the raw GAFs of the releases before the current one whose work for this
# list has not ended (their photo built and their companion verified for this list; a failed
# photo's GAF holds its place). A GAF held for another list, or adopted before the stream
# started for a release it has not reached, takes no place: the quota reading bounds those
# (more than five GAFs adopted ahead of the stream deadlocked the window before).
#
# When nothing moves for SERIES_IDLE_SECONDS (the job stopped or a photo failed and holds
# the window), it writes SRC_DIR/fetched/stream.stopped with the reason, which the job
# reads, and exits 4. Run with nohup; one log line per event.
#   fetch_release_series.sh PYTHON CODE_DIR LIST MARK SRC_DIR OUT_ROOT [WINDOW_MAX]
# Environment, with its defaults: SERIES_FILESET=fscratch, SERIES_POLL_SECONDS=60,
# SERIES_IDLE_SECONDS=21600 (six hours).
# SERIES_OVER_SOFT_QUOTA, when it holds a reason, declares that the account sits above
# its soft quota for files this run does not own: the files of the peak are then measured
# against 90 % of the hard limit, their bytes against the soft quota's share as always,
# and only while the grace above the soft quota still outlasts the run. The declaration
# and its reason are logged.
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; LIST_NAME=${3:?release list}; MARK=${4:?mark}
SRC=${5:?source dir}; OUT_ROOT=${6:?out root}; WINDOW_MAX=${7:-}
FILESET=${SERIES_FILESET:-fscratch}; POLL=${SERIES_POLL_SECONDS:-60}
IDLE=${SERIES_IDLE_SECONDS:-21600}
export PYTHONPATH=$CODE FETCH_PYTHON=$PY
log() { echo "$(date -Is) $*"; }
logged() { local line; while IFS= read -r line; do log "$line"; done <<< "$1"; }
[[ "$MARK" =~ ^[0-9]+$ ]] && [ "$MARK" -le 227 ] || { log "REFUSED: the mark $MARK is after the mark 227"; exit 2; }
# Left out, the window is the largest the quota allows, which the preflight works out.
[ -z "$WINDOW_MAX" ] || [[ "$WINDOW_MAX" =~ ^[1-9][0-9]?$ ]] \
  || { log "REFUSED: WINDOW_MAX is a count of releases, not $WINDOW_MAX"; exit 2; }
LIST=$CODE/deploy/cluster/release_lists/$LIST_NAME
GO_FILES=$(dirname "$LIST")/go_history_files.tsv
FETCH=$CODE/deploy/cluster/fetch_source.sh
for f in "$LIST" "$GO_FILES" "$FETCH"; do [ -s "$f" ] || { log "MISSING $f"; exit 1; }; done
series() { "$PY" -m protea.core.cut_photo.release_series "$@"; }
history() { "$PY" -m protea.core.cut_photo.history_sources "$@"; }
records() { "$PY" -m protea.core.cut_photo.companion_records "$@"; }
set +e
rows=$(series rows --list "$LIST" --mark "$MARK"); rc=$?
[ "$rc" -eq 0 ] && { checked=$(history check --files "$GO_FILES" --list "$LIST" --mark "$MARK"); rc=$?; }
set -e
[ "$rc" -eq 0 ] || { logged "$rows"; logged "${checked:-}"; exit "$rc"; }
logged "$checked"
mkdir -p "$SRC/goa" "$SRC/uniprot" "$SRC/go" "$SRC/fetched" "$OUT_ROOT"
rm -f "$SRC/fetched/stream.stopped"
QUOTA=$SRC/fetched/quota.txt
PATH=$PATH:/usr/lpp/mmfs/bin
quota_now() { mmlsquota > "$QUOTA" 2>&1; }
quota_now || { log "REFUSED: mmlsquota cannot be read: $(tail -1 "$QUOTA")"; exit 2; }
set +e
preflight=$(series preflight --list "$LIST" --mark "$MARK" --quota "$QUOTA" --fileset "$FILESET" \
  --out-root "$OUT_ROOT" ${WINDOW_MAX:+--window-max "$WINDOW_MAX"}); rc=$?
set -e
logged "$preflight"
[ "$rc" -eq 0 ] || exit "$rc"
WINDOW=$(printf '%s\n' "$preflight" | awk '$1 == "WINDOW" {print $2}')
log "start the stream of $LIST_NAME ($(sha256sum "$LIST" | cut -d' ' -f1)), mark $MARK," \
  "window $WINDOW, on $(hostname)"

declare -a RELEASE ROLE GOA_DATE GAF_URL GAF_BYTES UREL ARCHIVE_URL ARCHIVE_BYTES ARCHIVE_MD5
declare -a GO_RELEASE GO_HISTORY_BYTES
while IFS=$'\t' read -r -a f; do
  RELEASE+=("${f[0]}"); ROLE+=("${f[1]}"); GOA_DATE+=("${f[2]}"); GAF_URL+=("${f[3]}")
  GAF_BYTES+=("${f[4]}"); UREL+=("${f[5]}"); ARCHIVE_URL+=("${f[8]}"); ARCHIVE_BYTES+=("${f[9]}")
  ARCHIVE_MD5+=("${f[10]}"); GO_RELEASE+=("${f[11]}")
  GO_HISTORY_BYTES+=("$(( f[12] + f[14] + f[16] + f[17] ))")
done <<< "$rows"
gaf_path() { echo "$SRC/goa/${GAF_URL[$1]##*/}"; }
archive_path() { echo "$SRC/uniprot/uniprot_sprot-only${UREL[$1]}.tar.gz"; }
marker_gaf() {  # I: the GAF sha256 the release's .verified marker names, if any
  awk -F'\t' '$1 == "gaf" {print $3}' "$SRC/fetched/${RELEASE[$1]}.verified" 2>/dev/null || true
}
outcome() { local s=$OUT_ROOT/${RELEASE[$1]}/snapshot.json; [ -s "$s" ] && series outcome --snapshot "$s"; }
declare -A DONE=() RUN_DONE=()
done_ok() {  # I: the release's photo is complete or refused, as its snapshot manifest says
  # A cached answer holds only while the manifest is there: a folder moved aside to be
  # rebuilt makes its release pending again, and keeps its archive.
  [ -n "${DONE[$1]:-}" ] && [ -e "$OUT_ROOT/${RELEASE[$1]}/snapshot.json" ] && return 0
  unset "DONE[$1]"
  case $(outcome "$1" | cut -f1) in complete|refused) DONE[$1]=1; return 0 ;; esac
  return 1
}
companion_verified() {  # I: the companion and this list's any-row file are verified
  # Fails closed: only the helper's exit 0 is verified, its exit 3 is not, and any other
  # exit (a crash, an argument error) is a failed check, logged on stderr (this runs inside
  # command substitutions), and read as not verified: the GAF stays and is fetched.
  local text rc=0
  text=$(records needs-gaf --out "$OUT_ROOT/${RELEASE[$1]}" --gaf-sha256 "$(marker_gaf "$1")" \
    --list "$LIST" --release "${RELEASE[$1]}") || rc=$?
  [ "$rc" -eq 0 ] && return 0
  [ "$rc" -eq 3 ] \
    || log "release ${RELEASE[$1]}: the companion check failed (exit $rc): ${text:-no answer}" >&2
  return 1
}
run_done() {  # I: the release's work for this list has ended: photo and companion verified
  [ -n "${RUN_DONE[$1]:-}" ] && [ -e "$OUT_ROOT/${RELEASE[$1]}/snapshot.json" ] && return 0
  unset "RUN_DONE[$1]"
  done_ok "$1" && companion_verified "$1" && { RUN_DONE[$1]=1; return 0; }
  return 1
}
needs_gaf() {  # I: the photo is to be built, or its companion is not verified for this list
  [ "${ROLE[$1]}" != loaded_photo ] && [ ! -e "$OUT_ROOT/${RELEASE[$1]}/snapshot.json" ] && return 0
  ! companion_verified "$1"
}
gafs_in_flight() {  # I: raw GAFs on disk of the releases before I whose work has not ended
  local j n=0
  for (( j = 0; j < $1; j++ )); do
    [ -e "$(gaf_path "$j")" ] && ! run_done "$j" && n=$((n + 1))
  done
  echo "$n"
}
gafs_on_disk() { find "$SRC/goa" -maxdepth 1 -type f -name '*.gz' | wc -l; }

LAST_MOVE=$(date +%s)
declare -A KEPT=()
reconcile() {  # delete what verified photos and companions no longer need; note any move
  local i gaf got status sha want why text rc
  for i in "${!RELEASE[@]}"; do
    gaf=$(gaf_path "$i")
    [ -e "$gaf" ] && [ -s "$OUT_ROOT/${RELEASE[$i]}/snapshot.json" ] || continue
    # A snapshot manifest or a marker that cannot be read keeps the GAF; it never stops the stream.
    got=$(outcome "$i" || true); status=${got%%$'\t'*}; sha=${got#*$'\t'}
    want=$(marker_gaf "$i")
    [ "${ROLE[$i]}" = loaded_photo ] && sha=$want
    if ! [[ "$status" =~ ^(complete|refused)$ ]] || [ -z "$sha" ] || [ "$sha" != "$want" ]; then
      why="photo ${RELEASE[$i]} is ${status:-unread}, its GAF sha256 ${sha:-none} (fetched ${want:-none})"
    else
      # Decided on the exit, never on parsed output: only exit 0 with the answer
      # "deletable" deletes; exit 3 keeps with the helper's reason; any other exit keeps
      # as a failed check (its traceback, on stderr, is in the log).
      rc=0
      text=$(records deletable --out "$OUT_ROOT/${RELEASE[$i]}" --gaf-sha256 "$want" \
        --list "$LIST" --release "${RELEASE[$i]}") || rc=$?
      if [ "$rc" -eq 0 ] && [ "$text" = deletable ]; then
        why=
      elif [ "$rc" -eq 3 ]; then
        why=${text#kept: }; why=${why:-the deletable check gave no reason}
      else
        why="the deletable check failed (exit $rc): ${text:-no answer}"
      fi
    fi
    if [ -z "$why" ]; then
      log "DELETING $gaf sha256 $sha: photo ${RELEASE[$i]} is $status and every companion file read from it is verified"
      rm -f "$gaf"; log "DELETED $gaf sha256 $sha"; LAST_MOVE=$(date +%s)
    elif [ "${KEPT[$i]:-}" != "$why" ]; then
      log "KEPT $gaf: $why"
      KEPT[$i]=$why
    fi
  done
  local archive needed j
  for archive in $(for j in "${!RELEASE[@]}"; do archive_path "$j"; done | sort -u); do
    [ -e "$archive" ] || continue
    needed=
    for j in "${!RELEASE[@]}"; do
      [ "$(archive_path "$j")" = "$archive" ] && ! run_done "$j" && { needed=1; break; }
    done
    [ -n "$needed" ] && continue
    sha=$(sha256sum "$archive" | cut -d' ' -f1)
    log "DELETING $archive sha256 $sha: every release that pairs with it has its photo" \
      "and this list's companion verified"
    rm -f "$archive"; log "DELETED $archive sha256 $sha"; LAST_MOVE=$(date +%s)
  done
}
idle_check() {  # stop when nothing has moved for IDLE seconds
  local moved
  moved=$(find "$OUT_ROOT" -mindepth 2 -maxdepth 3 \( -name snapshot.json -o -name 'verified.*.json' \) | wc -l)
  if [ "$moved" != "${MOVED:-}" ]; then MOVED=$moved; LAST_MOVE=$(date +%s); fi
  if [ $(( $(date +%s) - LAST_MOVE )) -ge "$IDLE" ]; then
    echo "nothing moved for $IDLE s; raw GAFs on disk: $(gafs_on_disk)" > "$SRC/fetched/stream.stopped"
    log "STREAM_STOPPED $(cat "$SRC/fetched/stream.stopped")"
    exit 4
  fi
}
fetch() {  # URL FILE BYTES PARTS MD5 NOT_AFTER: logs fetch_source.sh; sets FETCH_RC, FETCHED_*
  local text rc
  set +e
  text=$(bash "$FETCH" "$1" "$2" "$3" "$4" "$5" join "$6" 2>&1 < /dev/null); rc=$?
  set -e
  FETCH_RC=$rc
  while IFS= read -r line; do echo "  $line"; done <<< "$text"
  FETCH_LAST=$(printf '%s\n' "$text" | tail -n 1)
  FETCHED_SHA=$(printf '%s\n' "$text" | awk '$2 == "sha256" {print $3}' | tail -n 1)
  FETCHED_VERSION=$(printf '%s\n' "$text" | awk '$2 == "data-version" {print $3}' | tail -n 1)
  [ "$rc" -eq 0 ] && [ -n "$FETCHED_SHA" ] && return 0
  [ "$rc" -ne 0 ] || FETCH_RC=1  # a fetch that printed no sha256 failed
  return 1
}
refuse_release() {  # I REASON: a guard refused a source
  printf '%s\n' "$2" > "$SRC/fetched/${RELEASE[$1]}.refused"
  log "REFUSED release ${RELEASE[$1]} at the fetch: $2"; refused=$((refused + 1))
}
fail_release() {  # I FILE REASON: a download failed; what it left is deleted
  local left
  for left in "$2" "$2".part*; do
    [ -e "$left" ] || continue
    rm -f "$left"; log "DELETED $left: left by a failed download of release ${RELEASE[$1]}"
  done
  printf '%s\n' "$3" > "$SRC/fetched/${RELEASE[$1]}.failed"
  log "FAILED release ${RELEASE[$1]} at the fetch: $3"; failed=$((failed + 1))
}
fetched_or_not() {  # I URL FILE BYTES PARTS MD5 NOT_AFTER WHAT: 0 fetched, 1 refused or failed
  local i=$1 file=$3 what=$8
  fetch "$2" "$3" "$4" "$5" "$6" "$7" && return 0
  if [ "$FETCH_RC" -eq 2 ]; then
    refuse_release "$i" "$what: $FETCH_LAST"
  else
    fail_release "$i" "$file" "$what (exit $FETCH_RC): $FETCH_LAST"
  fi
  return 1
}
fetch_go_folder() {  # I: every history source of the release's GO folder, added to MARKER
  local i=$1 kind url path size listed version rc
  set +e
  listed=$(history files --files "$GO_FILES" --go-release "${GO_RELEASE[$i]}"); rc=$?
  set -e
  [ "$rc" -eq 0 ] || { refuse_release "$i" "the GO folder ${GO_RELEASE[$i]}: $listed"; return 1; }
  while IFS=$'\t' read -r kind url path size; do
    fetched_or_not "$i" "$url" "$SRC/go/$path" "$size" 1 "" "${GOA_DATE[$i]}" \
      "the GO file $path" || return 1
    version=; [[ "$path" == *.obo ]] && version=$FETCHED_VERSION
    MARKER+=$(printf '%s\t%s\t%s\t%s\t%s' "$kind" "$SRC/go/$path" "$FETCHED_SHA" "$size" "$version")$'\n'
  done <<< "$listed"
}
complete_go_folder() {  # I: fetch the declared GO files its .verified marker does not name
  # A marker written before the history sources (version 1 named go-basic alone) keeps its
  # lines; only the missing files are fetched, as for a new release, and appended to it.
  local i=$1 marker=$SRC/fetched/${RELEASE[$1]}.verified listed rc kind url path size
  local missing= need=0 added= version
  [ -e "$marker" ] || return 0
  rc=0; listed=$(history files --files "$GO_FILES" --go-release "${GO_RELEASE[$i]}") || rc=$?
  [ "$rc" -eq 0 ] || { refuse_release "$i" "the GO folder ${GO_RELEASE[$i]}: $listed"; return 1; }
  while IFS=$'\t' read -r kind url path size; do
    awk -F'\t' -v p="$SRC/go/$path" '$2 == p {found = 1} END {exit !found}' "$marker" && continue
    missing+=$(printf '%s\t%s\t%s\t%s' "$kind" "$url" "$path" "$size")$'\n'
    need=$(( need + size ))
  done <<< "$listed"
  [ -n "$missing" ] || return 0
  log "release ${RELEASE[$i]}: $(printf '%s' "$missing" | wc -l) declared files of the GO folder" \
    "${GO_RELEASE[$i]} are not in its marker; they are fetched and added to it"
  until quota_now && series room --quota "$QUOTA" --fileset "$FILESET" --bytes "$need" \
      --files 45 > /dev/null; do
    log "waiting for quota room for the GO files of release ${RELEASE[$i]} ($need bytes)"
    sleep "$POLL"; reconcile; idle_check
  done
  while IFS=$'\t' read -r kind url path size; do
    [ -n "$kind" ] || continue
    fetched_or_not "$i" "$url" "$SRC/go/$path" "$size" 1 "" "${GOA_DATE[$i]}" \
      "the GO file $path" || return 1
    version=; [[ "$path" == *.obo ]] && version=$FETCHED_VERSION
    added+=$(printf '%s\t%s\t%s\t%s\t%s' "$kind" "$SRC/go/$path" "$FETCHED_SHA" "$size" "$version")$'\n'
  done <<< "$missing"
  { cat "$marker"; printf '%s' "$added"; } > "$SRC/fetched/.${RELEASE[$i]}.verified.partial"
  mv "$SRC/fetched/.${RELEASE[$i]}.verified.partial" "$marker"
  log "COMPLETED $marker with the history sources of the GO folder ${GO_RELEASE[$i]}"
  LAST_MOVE=$(date +%s)
}
stale_marker() {  # I: the .verified marker names a file no longer on disk, or no GAF it needs
  local marker=$SRC/fetched/${RELEASE[$1]}.verified path
  [ -e "$marker" ] || return 1
  while IFS=$'\t' read -r _ path _; do
    [ -n "$path" ] && [ ! -e "$path" ] && { STALE_PATH="$path, which is not on disk"; return 0; }
  done < "$marker"
  if [ -z "$(marker_gaf "$1")" ] && needs_gaf "$1"; then
    STALE_PATH="no GAF, which the release's companion needs"; return 0
  fi
  return 1
}

fetched=0; refused=0; failed=0
for i in "${!RELEASE[@]}"; do
  r=${RELEASE[$i]}
  reconcile
  ended_at_fetch=; [ -e "$SRC/fetched/$r.refused" ] || [ -e "$SRC/fetched/$r.failed" ] && ended_at_fetch=1
  if [ -e "$OUT_ROOT/$r/snapshot.json" ] && ! needs_gaf "$i"; then
    [ -z "$ended_at_fetch" ] && { complete_go_folder "$i" || true; }
    continue
  fi
  if stale_marker "$i"; then
    log "STALE $SRC/fetched/$r.verified: it names $STALE_PATH; release $r is fetched again"
    rm -f "$SRC/fetched/$r.verified"; log "DELETED $SRC/fetched/$r.verified"
  fi
  [ -n "$ended_at_fetch" ] && continue
  if [ -e "$SRC/fetched/$r.verified" ]; then complete_go_folder "$i" || true; continue; fi
  gaf=$(gaf_path "$i"); archive=$(archive_path "$i")
  want_gaf=; needs_gaf "$i" && want_gaf=1
  # A GAF already on disk (adopted at its declared size) adds nothing to the window.
  if [ -n "$want_gaf" ] && ! { [ -e "$gaf" ] && [ "$(stat -c %s "$gaf")" = "${GAF_BYTES[$i]}" ]; }; then
    while [ "$(gafs_in_flight "$i")" -ge "$WINDOW" ]; do sleep "$POLL"; reconcile; idle_check; done
    reconcile  # a GAF whose work ended as the window opened goes before the next comes
  fi
  next=${GO_HISTORY_BYTES[$i]}
  # The GAF twice: fetch_source.sh joins its parts beside the joined file.
  [ -n "$want_gaf" ] && [ ! -e "$gaf" ] && next=$(( next + 2 * ${GAF_BYTES[$i]} ))
  [ -e "$archive" ] || next=$(( next + ${ARCHIVE_BYTES[$i]} ))
  until quota_now && series room --quota "$QUOTA" --fileset "$FILESET" --bytes "$next" \
      --files 45 > /dev/null; do
    log "waiting for quota room for release $r ($next bytes)"; sleep "$POLL"; reconcile; idle_check
  done
  log "release $r (${ROLE[$i]}): fetch, $(gafs_in_flight "$i") of $WINDOW raw GAFs in flight," \
    "$(gafs_on_disk) on disk"
  MARKER=
  fetch_go_folder "$i" || continue
  fetched_or_not "$i" "${ARCHIVE_URL[$i]}" "$archive" "${ARCHIVE_BYTES[$i]}" 4 "${ARCHIVE_MD5[$i]}" "" \
    "the Swiss-Prot archive of ${UREL[$i]}" || continue
  MARKER+=$(printf 'uniprot_archive\t%s\t%s\t%s\t' "$archive" "$FETCHED_SHA" "${ARCHIVE_BYTES[$i]}")$'\n'
  if [ -n "$want_gaf" ]; then
    fetched_or_not "$i" "${GAF_URL[$i]}" "$gaf" "${GAF_BYTES[$i]}" 8 "" "" "the GAF of $r" || continue
    MARKER+=$(printf 'gaf\t%s\t%s\t%s\t' "$gaf" "$FETCHED_SHA" "${GAF_BYTES[$i]}")$'\n'
  fi
  printf '%s' "$MARKER" > "$SRC/fetched/.$r.verified.partial"
  mv "$SRC/fetched/.$r.verified.partial" "$SRC/fetched/$r.verified"
  log "VERIFIED release $r"; fetched=$((fetched + 1)); LAST_MOVE=$(date +%s)
done
log "every release of the list is fetched or refused; waiting for the photos and companions"
while :; do
  pending=0
  for i in "${!RELEASE[@]}"; do
    [ -e "$SRC/fetched/${RELEASE[$i]}.verified" ] && ! run_done "$i" && pending=$((pending + 1))
  done
  reconcile  # after the count, so the last photos' files go before the stream ends
  [ "$pending" -eq 0 ] && break
  sleep "$POLL"; idle_check
done
log "STREAM_DONE fetched $fetched, refused at the fetch $refused, failed at the fetch $failed," \
  "raw GAFs on disk $(gafs_on_disk)"
