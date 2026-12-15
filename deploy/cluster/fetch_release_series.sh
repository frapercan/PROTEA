#!/usr/bin/env bash
# Stream the sources of a release list to the cluster's shared scratch ON THE LOGIN NODE,
# through a rolling window (knowledge-state data model, decision 24), for
# cut_photo_truth_series.sh to build them as they land.
#
# The list is a declared file of the shipped code (deploy/cluster/release_lists/LIST); a
# mark after the universe's (227) or a listed release after the instance's MARK is refused
# before any byte is fetched. The script first reads mmlsquota (bytes and files), logs the
# reading and the projected peak of the stream, and sets the window: the most raw GAFs on
# disk at once, at most WINDOW_MAX and never above six, whose peak keeps the account at or
# below 90 % of its soft quota (release_series.py). It refuses when not even one fits.
#
# Then, in the list's order, for each release not yet processed: it waits while the window
# is full and while the next files would not fit under the quota share (a fresh mmlsquota
# reading; the GAF counts twice, as its parts and the joined file exist side by side), then
# fetches through fetch_source.sh, from this same shipped code, the GO file (go-basic.obo,
# with the release's GOA date as NOT_AFTER), the paired Swiss-Prot archive (checked against
# its md5) and the GAF (a loaded photo, built earlier, needs no GAF). When all three are
# fetched it writes SRC_DIR/fetched/<release>.verified (each file's kind, path, sha256, bytes
# and, for the GO file, its data-version). When a guard refuses a source (fetch_source.sh
# exits 2, or the list says the release's GO folder has no go-basic.obo) it writes
# <release>.refused with the reason: a data refusal, for the author (decision 7). When a
# download fails (any other exit: a byte range that failed five times, a size or md5
# mismatch) it deletes what that download left (the file and its parts, each path logged)
# and writes <release>.failed. Either way it goes on with the next release.
#
# A release with no snapshot manifest whose .verified marker names a file no longer on disk
# (its photo was moved aside to be rebuilt, and its GAF was deleted) is fetched again: the
# marker is deleted, logged, and the release goes through the fetch as if new.
#
# A raw GAF is deleted only once the release's snapshot manifest (OUT_ROOT/<release>/
# snapshot.json) says its photo is complete or refused and names the GAF's sha256 as the
# one fetched; the deletion is announced, then logged with that sha256. A refused photo's
# GAF is deleted too: its sha256 is in the snapshot manifest and EBI remains the source, so
# its rebuild fetches the same file again (see the runbook's recipes). A failed photo's GAF
# is kept, and holds its place
# in the window. An archive is deleted once no release left in the list pairs with it. GO
# files are kept: the store names each snapshot's terms with them.
#
# When nothing moves for SERIES_IDLE_SECONDS (the job stopped or a photo failed and holds
# the window), it writes SRC_DIR/fetched/stream.stopped with the reason, which the job
# reads, and exits 4. Run with nohup; one log line per event.
#   fetch_release_series.sh PYTHON CODE_DIR LIST MARK SRC_DIR OUT_ROOT [WINDOW_MAX]
# Environment, with its defaults: SERIES_FILESET=fscratch, SERIES_POLL_SECONDS=60,
# SERIES_IDLE_SECONDS=21600 (six hours).
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; LIST_NAME=${3:?release list}; MARK=${4:?mark}
SRC=${5:?source dir}; OUT_ROOT=${6:?out root}; WINDOW_MAX=${7:-6}
FILESET=${SERIES_FILESET:-fscratch}; POLL=${SERIES_POLL_SECONDS:-60}
IDLE=${SERIES_IDLE_SECONDS:-21600}
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
logged() { local line; while IFS= read -r line; do log "$line"; done <<< "$1"; }
[[ "$MARK" =~ ^[0-9]+$ ]] && [ "$MARK" -le 227 ] || { log "REFUSED: the mark $MARK is after the mark 227"; exit 2; }
[[ "$WINDOW_MAX" =~ ^[1-6]$ ]] || { log "REFUSED: WINDOW_MAX is 1 to 6, not $WINDOW_MAX"; exit 2; }
LIST=$CODE/deploy/cluster/release_lists/$LIST_NAME
FETCH=$CODE/deploy/cluster/fetch_source.sh
for f in "$LIST" "$FETCH"; do [ -s "$f" ] || { log "MISSING $f"; exit 1; }; done
series() { "$PY" -m protea.core.cut_photo.release_series "$@"; }
set +e
rows=$(series rows --list "$LIST" --mark "$MARK"); rc=$?
set -e
[ "$rc" -eq 0 ] || { logged "$rows"; exit "$rc"; }
mkdir -p "$SRC/goa" "$SRC/uniprot" "$SRC/go" "$SRC/fetched" "$OUT_ROOT"
rm -f "$SRC/fetched/stream.stopped"
QUOTA=$SRC/fetched/quota.txt
PATH=$PATH:/usr/lpp/mmfs/bin
quota_now() { mmlsquota > "$QUOTA" 2>&1; }
quota_now || { log "REFUSED: mmlsquota cannot be read: $(tail -1 "$QUOTA")"; exit 2; }
set +e
preflight=$(series preflight --list "$LIST" --mark "$MARK" --quota "$QUOTA" --fileset "$FILESET" \
  --out-root "$OUT_ROOT" --window-max "$WINDOW_MAX"); rc=$?
set -e
logged "$preflight"
[ "$rc" -eq 0 ] || exit "$rc"
WINDOW=$(printf '%s\n' "$preflight" | awk '$1 == "WINDOW" {print $2}')
log "start the stream of $LIST_NAME ($(sha256sum "$LIST" | cut -d' ' -f1)), mark $MARK," \
  "window $WINDOW, on $(hostname)"

declare -a RELEASE ROLE GOA_DATE GAF_URL GAF_BYTES UREL ARCHIVE_URL ARCHIVE_BYTES ARCHIVE_MD5
declare -a GO_RELEASE GO_BYTES
while IFS=$'\t' read -r -a f; do
  RELEASE+=("${f[0]}"); ROLE+=("${f[1]}"); GOA_DATE+=("${f[2]}"); GAF_URL+=("${f[3]}")
  GAF_BYTES+=("${f[4]}"); UREL+=("${f[5]}"); ARCHIVE_URL+=("${f[8]}"); ARCHIVE_BYTES+=("${f[9]}")
  ARCHIVE_MD5+=("${f[10]}"); GO_RELEASE+=("${f[11]}"); GO_BYTES+=("${f[12]}")
done <<< "$rows"
gaf_path() { echo "$SRC/goa/${GAF_URL[$1]##*/}"; }
archive_path() { echo "$SRC/uniprot/uniprot_sprot-only${UREL[$1]}.tar.gz"; }
obo_path() { echo "$SRC/go/${GO_RELEASE[$1]}/go-basic.obo"; }
outcome() { local s=$OUT_ROOT/${RELEASE[$1]}/snapshot.json; [ -s "$s" ] && series outcome --snapshot "$s"; }
declare -A DONE=()
done_ok() {  # I: the release's photo is complete or refused, as its snapshot manifest says
  # A cached answer holds only while the manifest is there: a folder moved aside to be
  # rebuilt makes its release pending again, and keeps its archive.
  [ -n "${DONE[$1]:-}" ] && [ -e "$OUT_ROOT/${RELEASE[$1]}/snapshot.json" ] && return 0
  unset "DONE[$1]"
  case $(outcome "$1" | cut -f1) in complete|refused) DONE[$1]=1; return 0 ;; esac
  return 1
}
gafs_on_disk() { find "$SRC/goa" -maxdepth 1 -type f -name '*.gz' | wc -l; }

LAST_MOVE=$(date +%s)
declare -A KEPT=()
reconcile() {  # delete what verified photos no longer need; note any move
  local i gaf got status sha want
  for i in "${!RELEASE[@]}"; do
    gaf=$(gaf_path "$i")
    [ "${ROLE[$i]}" != loaded_photo ] && [ -e "$gaf" ] && [ -s "$OUT_ROOT/${RELEASE[$i]}/snapshot.json" ] || continue
    # A snapshot manifest or a marker that cannot be read keeps the GAF; it never stops the stream.
    got=$(outcome "$i" || true); status=${got%%$'\t'*}; sha=${got#*$'\t'}
    want=$(awk -F'\t' '$1 == "gaf" {print $3}' "$SRC/fetched/${RELEASE[$i]}.verified" 2>/dev/null || true)
    if [[ "$status" =~ ^(complete|refused)$ ]] && [ -n "$sha" ] && [ "$sha" = "$want" ]; then
      log "DELETING $gaf sha256 $sha: photo ${RELEASE[$i]} is $status"
      rm -f "$gaf"; log "DELETED $gaf sha256 $sha"; LAST_MOVE=$(date +%s)
    elif [ -z "${KEPT[$i]:-}" ]; then
      log "KEPT $gaf: photo ${RELEASE[$i]} is ${status:-unread}, its GAF sha256 ${sha:-none} (fetched $want)"
      KEPT[$i]=1
    fi
  done
  local archive needed j
  for archive in $(for j in "${!RELEASE[@]}"; do archive_path "$j"; done | sort -u); do
    [ -e "$archive" ] || continue
    needed=
    for j in "${!RELEASE[@]}"; do
      [ "$(archive_path "$j")" = "$archive" ] && ! done_ok "$j" && { needed=1; break; }
    done
    [ -n "$needed" ] && continue
    sha=$(sha256sum "$archive" | cut -d' ' -f1)
    log "DELETING $archive sha256 $sha: no release left in the list pairs with it"
    rm -f "$archive"; log "DELETED $archive sha256 $sha"; LAST_MOVE=$(date +%s)
  done
}
idle_check() {  # stop when nothing has moved for IDLE seconds
  local snapshots
  snapshots=$(find "$OUT_ROOT" -mindepth 2 -maxdepth 2 -name snapshot.json | wc -l)
  if [ "$snapshots" != "${SNAPSHOTS:-}" ]; then SNAPSHOTS=$snapshots; LAST_MOVE=$(date +%s); fi
  if [ $(( $(date +%s) - LAST_MOVE )) -ge "$IDLE" ]; then
    echo "nothing moved for $IDLE s; raw GAFs on disk: $(gafs_on_disk)" > "$SRC/fetched/stream.stopped"
    log "STREAM_STOPPED $(cat "$SRC/fetched/stream.stopped")"
    exit 4
  fi
}
fetch() {  # URL FILE BYTES PARTS MD5 NOT_AFTER: logs fetch_source.sh; sets FETCH_RC, FETCHED_*
  local text rc
  set +e
  text=$(bash "$FETCH" "$1" "$2" "$3" "$4" "$5" join "$6" 2>&1); rc=$?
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
stale_marker() {  # I: the .verified marker names a file no longer on disk
  local marker=$SRC/fetched/${RELEASE[$1]}.verified path
  [ -e "$marker" ] || return 1
  while IFS=$'\t' read -r _ path _; do
    [ -n "$path" ] && [ ! -e "$path" ] && { STALE_PATH=$path; return 0; }
  done < "$marker"
  return 1
}

fetched=0; refused=0; failed=0
for i in "${!RELEASE[@]}"; do
  r=${RELEASE[$i]}
  reconcile
  [ -e "$OUT_ROOT/$r/snapshot.json" ] && continue
  if stale_marker "$i"; then
    log "STALE $SRC/fetched/$r.verified: it names $STALE_PATH, which is not on disk; release $r is fetched again"
    rm -f "$SRC/fetched/$r.verified"; log "DELETED $SRC/fetched/$r.verified"
  fi
  [ -e "$SRC/fetched/$r.verified" ] || [ -e "$SRC/fetched/$r.refused" ] \
    || [ -e "$SRC/fetched/$r.failed" ] && continue
  if [ "${GO_BYTES[$i]}" -eq 0 ]; then
    refuse_release "$i" "the GO release ${GO_RELEASE[$i]} has no go-basic.obo (GO published none before 2013-04-01); the release list's header says what is open"
    continue
  fi
  gaf=$(gaf_path "$i"); archive=$(archive_path "$i"); obo=$(obo_path "$i")
  if [ "${ROLE[$i]}" != loaded_photo ]; then
    while [ "$(gafs_on_disk)" -ge "$WINDOW" ]; do sleep "$POLL"; reconcile; idle_check; done
  fi
  next=${GO_BYTES[$i]}
  # The GAF twice: fetch_source.sh joins its parts beside the joined file.
  [ "${ROLE[$i]}" != loaded_photo ] && next=$(( next + 2 * ${GAF_BYTES[$i]} ))
  [ -e "$archive" ] || next=$(( next + ${ARCHIVE_BYTES[$i]} ))
  until quota_now && series room --quota "$QUOTA" --fileset "$FILESET" --bytes "$next" \
      --files 3 > /dev/null; do
    log "waiting for quota room for release $r ($next bytes)"; sleep "$POLL"; reconcile; idle_check
  done
  log "release $r (${ROLE[$i]}): fetch, window $(gafs_on_disk) of $WINDOW raw GAFs on disk"
  fetched_or_not "$i" "https://release.geneontology.org/${GO_RELEASE[$i]}/ontology/go-basic.obo" \
    "$obo" "${GO_BYTES[$i]}" 1 "" "${GOA_DATE[$i]}" "the GO file of ${GO_RELEASE[$i]}" || continue
  marker=$(printf 'go_basic_obo\t%s\t%s\t%s\t%s' "$obo" "$FETCHED_SHA" "${GO_BYTES[$i]}" "$FETCHED_VERSION")
  fetched_or_not "$i" "${ARCHIVE_URL[$i]}" "$archive" "${ARCHIVE_BYTES[$i]}" 4 "${ARCHIVE_MD5[$i]}" "" \
    "the Swiss-Prot archive of ${UREL[$i]}" || continue
  marker+=$(printf '\nuniprot_archive\t%s\t%s\t%s\t' "$archive" "$FETCHED_SHA" "${ARCHIVE_BYTES[$i]}")
  if [ "${ROLE[$i]}" != loaded_photo ]; then
    fetched_or_not "$i" "${GAF_URL[$i]}" "$gaf" "${GAF_BYTES[$i]}" 8 "" "" "the GAF of $r" || continue
    marker+=$(printf '\ngaf\t%s\t%s\t%s\t' "$gaf" "$FETCHED_SHA" "${GAF_BYTES[$i]}")
  fi
  printf '%s\n' "$marker" > "$SRC/fetched/.$r.verified.partial"
  mv "$SRC/fetched/.$r.verified.partial" "$SRC/fetched/$r.verified"
  log "VERIFIED release $r"; fetched=$((fetched + 1)); LAST_MOVE=$(date +%s)
done
log "every release of the list is fetched or refused; waiting for the photos"
while :; do
  pending=0
  for i in "${!RELEASE[@]}"; do
    [ -e "$SRC/fetched/${RELEASE[$i]}.verified" ] && ! done_ok "$i" && pending=$((pending + 1))
  done
  reconcile  # after the count, so the last photos' files go before the stream ends
  [ "$pending" -eq 0 ] && break
  sleep "$POLL"; idle_check
done
log "STREAM_DONE fetched $fetched, refused at the fetch $refused, failed at the fetch $failed," \
  "raw GAFs on disk $(gafs_on_disk)"
