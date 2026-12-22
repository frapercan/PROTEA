#!/usr/bin/env bash
# Download one public source of a cut photo ON THE CLUSTER'S LOGIN NODE (ADR-D59).
#
# The compute nodes cannot reach the internet, so every source a photo is built from
# is downloaded here first and read by the jobs from the shared scratch. The file is
# fetched as parallel byte ranges (UniProt's and EBI's servers both answer 206), each
# retried and size-checked, then joined in order and checked against its size and,
# when given, its md5 (UniProt publishes one per file in RELEASE.metalink; EBI
# publishes none for GOA). Its sha256 is printed last, to be recorded and checked by
# the job that reads it.
#
# A range that the server cuts short is CONTINUED, never started again: each try asks only
# for the bytes its part still lacks and appends them. On 2026-12-16 EBI refused four of
# five connections from the cluster's login node and reset most of the transfers it did
# accept, and every 2 GiB part then began from zero, so 33 of 102 releases of the series
# failed to download. curl's own --retry would append a second copy of the bytes it had
# already written, so the tries are counted here, each after a pause that grows, and a
# part longer than its range is removed and fetched again. FETCH_RANGE_TRIES (5) is how
# many tries a part gets and FETCH_PARTS_MAX lowers PARTS, so that a throttling server is
# asked for one range at a time (FETCH_PARTS_MAX=1) instead of PARTS at once.
#
# FETCH_GOA_SCHEME=http asks for GOA's files, and only those, over plain http instead of the
# scheme its URL declares, which is logged for each file (the declared URL is what the release
# list keeps and what the marker records). On 2026-12-16 EBI's TLS service refused nine of ten
# connections from the cluster's login node for the whole day, while its plain http and ftp
# services answered the first try: seven of eight parallel ranges, 254 MiB in 72 s, against
# 0.4 MiB/s over TLS. Nothing about integrity rests on the transport: every file is checked
# against its declared size, against its md5 where one is published, and its sha256 is the
# one the job that reads it checks (invariant 28's chain), as public archives are
# distributed. Any value but http is refused, and a URL that is not GOA's is untouched.
#
# Because a part is continued, the split it was written under is recorded beside it, in
# FILE.split: part 1 of two parts begins at another byte than part 1 of eight, so a part
# left by a run of another split (an interrupted run leaves its parts behind) is removed
# before anything is continued, never read as this run's range. The file is removed with
# the parts once they are joined.
#
# With "nojoin" the parts stay as FILE.part<N> and are not joined: a UniRef archive of
# 190 GB joined in place would need twice its size, and the measuring job streams the
# parts in order and checks the md5 of the stream as it reads.
#
# A GOA release after the mark and a UniProt release at or after the ceiling are
# refused before any byte is fetched (protea.core.marks: GOA 227, UniProt 2025_04). GOA
# publishes a release under one of two names, the older series up to release 155
# (gene_association.goa_uniprot.<N>.gz) and the current one (goa_uniprot_all.gaf.<N>.gz),
# and the mark is checked under both; so is it for the GPAD and GPI files GOA publishes
# beside each GAF (gp_association.goa_uniprot.<N>.gz, gp_information.goa_uniprot.<N>.gz,
# goa_uniprot_all.gpa.<N>.gz, goa_uniprot_all.gpi.<N>.gz).
#
# A GO file (any URL of geneontology or obolibrary, a purl included, and any .obo) comes only
# from a dated release folder, https://release.geneontology.org/<YYYY-MM-DD>/, as one of the
# history sources read (ontology and annotation history, B3 (a)): ontology/<file>.obo
# (go.obo, go-basic.obo), ontology/extensions/go-plus.obo or .json, ontology/external2go/
# <file> or metadata/GO.references. It needs NOT_AFTER, the snapshot's GOA date: a folder
# dated after it is refused before any byte is fetched. Once fetched, the file is dated by
# its folder and by its own dates (invariant 31; protea/core/cut_photo/go_file_dates.py,
# run with FETCH_PYTHON, python3 by default): an obo header's data-version in any of GO's
# forms and its 'date:' line, go-plus's import lines, the obo-graph JSON's version
# metadata, a mapping file's version lines. Any of them after NOT_AFTER refuses the file,
# which is removed; dates are compared as written (GO wrote 2013-05-32), and a file with no
# date of its own is trusted by its folder (GO's files before 2012-08-01 have no
# data-version). Each internal date, and for an obo file its data-version, are logged beside
# the sha256, for the stage that reads the file to check against its snapshot. A file
# declared with 0 bytes (one external2go file of 2021-02-01 is empty in the archive) is
# written empty, not fetched.
#
# Before any byte is fetched, the declared BYTES is checked against the Content-Length the
# server gives for URL (a HEAD request, redirects followed, retried as the ranges are): the
# byte ranges and the size check both read BYTES, so a declared size smaller than the file
# would fetch, check and hash a prefix of it. A different length, or none at all, fails the
# fetch (exit 1) and nothing is written. A file already here at its declared size is not
# asked again. FETCH_RETRY_SECONDS (20) is the pause between two tries of that request.
#
# Run with nohup; one log line per event.
#   fetch_source.sh URL FILE BYTES PARTS [MD5] [join|nojoin] [NOT_AFTER]
set -euo pipefail
URL=${1:?url}; FILE=${2:?file}; SIZE=${3:?bytes}; PARTS=${4:?parts}; MD5=${5:-}; JOIN=${6:-join}
NOT_AFTER=${7:-}
RANGE_TRIES=${FETCH_RANGE_TRIES:-5}; RETRY_SECONDS=${FETCH_RETRY_SECONDS:-20}
log() { echo "$(date -Is) $*"; }

# The bytes START..END of URL into FILE.part<I>, continued where an earlier try stopped.
range_part() {  # I START END
  local i=$1 s=$2 e=$3 want try have
  want=$(( e - s + 1 ))
  for try in $(seq 1 "$RANGE_TRIES"); do
    have=0
    if [ -e "$FILE.part$i" ]; then have=$(stat -c %s "$FILE.part$i"); fi
    if [ "$have" -gt "$want" ]; then
      log "RANGE TOO LONG $FILE.part$i: $have bytes of $want, fetched again"
      rm -f "$FILE.part$i"; have=0
    fi
    if [ "$have" -eq "$want" ]; then return 0; fi
    if [ "$have" -gt 0 ]; then
      log "RANGE RESUMED $FILE.part$i at $have bytes of $want (try $try)"
    fi
    curl -sS -r "$(( s + have ))-$e" "$URL" >> "$FILE.part$i" || true
    if [ "$(stat -c %s "$FILE.part$i")" -eq "$want" ]; then return 0; fi
    if [ "$try" -lt "$RANGE_TRIES" ]; then sleep $(( RETRY_SECONDS * try )); fi
  done
  return 1
}
GOA_NAME='(goa_uniprot_all\.(gaf|gpa|gpi)|(gene_association|gp_association|gp_information)\.goa_uniprot)'
if [[ "$URL" =~ ${GOA_NAME}\.([0-9]+)\.gz$ ]]; then
  IS_GOA=1
else
  IS_GOA=
fi
if [ -n "$IS_GOA" ] && [ "${BASH_REMATCH[4]}" -gt 227 ]; then
  log "REFUSED: GOA ${BASH_REMATCH[4]} is after the mark 227"; exit 2
fi
if [ -n "${FETCH_GOA_SCHEME:-}" ] && [ -n "$IS_GOA" ]; then
  if [ "$FETCH_GOA_SCHEME" != http ]; then
    log "REFUSED: FETCH_GOA_SCHEME takes http, not $FETCH_GOA_SCHEME"; exit 2
  fi
  if [ "${URL#https://}" != "$URL" ]; then
    log "GOA OVER PLAIN HTTP: http://${URL#https://} (declared $URL)"
    URL="http://${URL#https://}"
  fi
fi
if [[ "$URL" =~ release-(2025_0[4-9]|2025_1[0-9]|20[3-9][0-9]_[0-9]+|202[6-9]_[0-9]+)/ ]]; then
  log "REFUSED: UniProt ${BASH_REMATCH[1]} is at or after the ceiling 2025_04"; exit 2
fi
GO_RELEASE=; GO_KIND=
GO_PATHS='ontology/[a-z-]+\.obo|ontology/extensions/go-plus\.(obo|json)|ontology/external2go/[A-Za-z0-9._-]+|metadata/GO\.references'
if [[ "$URL" == *geneontology* || "$URL" == *obolibrary* || "$URL" =~ \.obo(\.gz)?([?#].*)?$ ]]; then
  if [[ ! "$URL" =~ ^https://release\.geneontology\.org/([0-9]{4}-[0-9]{2}-[0-9]{2})/(${GO_PATHS})$ ]]; then
    log "REFUSED: a GO file comes from a dated release folder, https://release.geneontology.org/<YYYY-MM-DD>/ontology/<file>.obo (or extensions/go-plus.obo or .json, external2go/<file>, metadata/GO.references)"; exit 2
  fi
  GO_RELEASE=${BASH_REMATCH[1]}
  case ${BASH_REMATCH[2]} in
    *.obo) GO_KIND=obo ;; *.json) GO_KIND=json ;; ontology/external2go/*) GO_KIND=mapping ;;
    *) GO_KIND=references ;;
  esac
  [[ "$NOT_AFTER" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] \
    || { log "REFUSED: a GO release needs NOT_AFTER, the instance's cut date (YYYY-MM-DD)"; exit 2; }
  if [[ "$GO_RELEASE" > "$NOT_AFTER" ]]; then
    log "REFUSED: the GO release of $GO_RELEASE is after $NOT_AFTER"; exit 2
  fi
fi
mkdir -p "$(dirname "$FILE")"
if [ -e "$FILE" ] && [ "$(stat -c %s "$FILE")" = "$SIZE" ]; then
  log "already here: $FILE"
elif [ "$SIZE" = 0 ]; then
  : > "$FILE"; log "empty in the archive, written empty: $FILE"
else
  served=
  for _ in 1 2 3 4 5; do
    served=$(curl -sSIL --retry 5 --retry-delay 20 "$URL" 2>/dev/null | tr -d '\r' \
      | awk 'tolower($1) ~ /^http\// {n = ""} tolower($1) == "content-length:" {n = $2} END {print n}') \
      || served=
    [ -n "$served" ] && break
    sleep "$RETRY_SECONDS"
  done
  if [ "$served" != "$SIZE" ]; then
    log "SIZE NOT SERVED $FILE: declared $SIZE bytes, the server gives ${served:-no Content-Length}"
    exit 1
  fi
  if [ -n "${FETCH_PARTS_MAX:-}" ] && [ "$FETCH_PARTS_MAX" -lt "$PARTS" ]; then
    log "PARTS lowered from $PARTS to $FETCH_PARTS_MAX by FETCH_PARTS_MAX: $FILE"
    PARTS=$FETCH_PARTS_MAX
  fi
  SPLIT="$FILE.split"
  if [ "$(cat "$SPLIT" 2>/dev/null || true)" != "$SIZE $PARTS" ]; then
    for stale in "$FILE".part*; do
      [ -e "$stale" ] || continue
      log "STALE PART removed, written under another split: $stale"
      rm -f "$stale"
    done
    echo "$SIZE $PARTS" > "$SPLIT"
  fi
  chunk=$(( (SIZE + PARTS - 1) / PARTS )); pids=(); t0=$(date +%s)
  for i in $(seq 0 $((PARTS - 1))); do
    s=$(( i * chunk )); e=$(( (i + 1) * chunk - 1 )); [ "$e" -ge "$SIZE" ] && e=$(( SIZE - 1 ))
    range_part "$i" "$s" "$e" &
    pids+=($!)
  done
  for p in "${pids[@]}"; do wait "$p" || { log "RANGE FAILED $FILE"; exit 1; }; done
  if [ "$JOIN" = "nojoin" ]; then
    log "downloaded $PARTS parts of $FILE in $(( $(date +%s) - t0 )) s, not joined"
    log "SOURCE_FETCHED $FILE (parts)"
    exit 0
  fi
  for i in $(seq 0 $((PARTS - 1))); do cat "$FILE.part$i"; done > "$FILE"
  rm -f "$FILE".part* "$SPLIT"
  log "downloaded $FILE in $(( $(date +%s) - t0 )) s"
fi
[ "$(stat -c %s "$FILE")" = "$SIZE" ] || { log "SIZE MISMATCH $FILE"; exit 1; }
if [ -n "$MD5" ]; then
  got=$(md5sum "$FILE" | cut -d' ' -f1)
  [ "$got" = "$MD5" ] || { log "MD5 MISMATCH $FILE $got != $MD5"; exit 1; }
  log "md5 ok $FILE"
fi
if [ -n "$GO_RELEASE" ]; then
  DATES=$(cd "$(dirname "$0")/../.." && pwd)/protea/core/cut_photo/go_file_dates.py
  [ -s "$DATES" ] || { log "MISSING $DATES, which dates a GO file"; exit 1; }
  set +e
  dated=$("${FETCH_PYTHON:-python3}" -I "$DATES" --kind "$GO_KIND" --folder "$GO_RELEASE" \
    --not-after "$NOT_AFTER" "$FILE" 2>&1); rc=$?
  set -e
  while IFS= read -r line; do [ -n "$line" ] && log "$line $FILE"; done <<< "$dated"
  if [ "$rc" -eq 2 ]; then
    rm -f "$FILE"; log "REFUSED and removed: $FILE is dated after $NOT_AFTER"; exit 2
  fi
  [ "$rc" -eq 0 ] || { log "the dating of $FILE failed (exit $rc)"; exit 1; }
  if [ "$GO_KIND" = obo ]; then
    version=$(head -c 65536 "$FILE" | command grep -a -m1 '^data-version: ' | tr -d '\r' \
      | cut -d' ' -f2 || true)
    log "data-version ${version:-none} $FILE"
  fi
fi
log "sha256 $(sha256sum "$FILE" | cut -d' ' -f1) $FILE"
log "SOURCE_FETCHED $FILE"
