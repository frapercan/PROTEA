# Sourced, never run: the uniref50 lines of a UniRef release's archive, in one of three ways.
# The jobs that read a UniRef archive or the lines extracted from it (cut_photo_measure.sh,
# uniref50_extract.sh, uniref50_prepare.sh) source this file from their CODE_DIR once their
# own refusals have passed; it runs their PY and logs through their log function.
#
#   uniref50_stream archive ARCHIVE MD5 MD5_FILE INNER XML FILTER COMMAND...
#       The parts fetch_source.sh left beside ARCHIVE (ARCHIVE.part<N>, never joined) are
#       read in order, their md5 taken as they pass (MD5_FILE) and compared with MD5, the
#       release's metalink; the member INNER is taken out of the outer archive and XML out
#       of it, decompressed, and only the lines grep -E FILTER passes reach COMMAND.
#   uniref50_stream extract ARCHIVE MD5 MD5_FILE INNER XML FILTER LINES STEM
#       The same stream, whose filtered lines are written compressed (gzip) into LINES:
#       only those lines stay on disk. Beside STEM go the sha256 of LINES
#       (STEM.stream-sha256), the sha256 of the lines before they were compressed
#       (STEM.uncompressed-sha256: two extracts compare by it whatever their compressor),
#       the compressor with its version and flags (STEM.compressor: pigz before 2.4
#       stores a time even with -n) and, counted as the lines pass, the lines of each of
#       FILTER's alternatives, each an anchored literal (STEM.line-counts, JSON).
#   uniref50_stream lines LINES SHA256 SHA256_FILE COMMAND...
#       Lines an extract wrote, their sha256 taken as they pass and compared with SHA256,
#       decompressed into COMMAND.
#
# The archive or the lines are read by protea.core.file_stage's metered copy, which logs
# the bytes read and their rate every PROGRESS_SECONDS (300 unless set), as the extract's
# sink logs the bytes it writes, so a job its time limit stops still says how far it went.
# grep runs in the C locale. Returns COMMAND's own status when it failed; 1 when another
# step failed (every step's status is logged) or the digest is not the declared one; 0 only
# when every step exited 0 and the digest is the declared one.
uniref50_stream() {
  local mode=$1 seconds=${PROGRESS_SECONDS:-300} want digest_file names got c parts=() codes=()
  shift
  local unzip=(pigz -dc -p 4)
  command -v pigz >/dev/null || unzip=(gzip -dc)
  local meter=("$PY" -m protea.core.file_stage metered-copy --progress-seconds "$seconds")
  case "$mode" in
    extract)  # the archive's stream with the compressed lines file as its command
      [ "$#" = 8 ] || { log "REFUSED: an extract takes 8 arguments, not $#"; return 2; }
      uniref50_stream archive "${@:1:6}" _uniref50_store "$6" "$7" "$8"
      return ;;
    archive)
      local archive=$1 inner=$4 xml=$5 filter=$6
      want=$2; digest_file=$3; shift 6
      mapfile -t parts < <(ls "$archive".part* 2>/dev/null | sort -V)
      [ "${#parts[@]}" -gt 0 ] || { log "MISSING the parts of $archive"; return 1; }
      rm -f "$digest_file"
      names="parts, decompress, tar, tar, decompress, filter, command"
      set +e
      "${meter[@]}" --label archive --md5 "$digest_file" "${parts[@]}" \
        | "${unzip[@]}" | tar -xOf - "$inner" | tar -xOf - "$xml" | "${unzip[@]}" \
        | LC_ALL=C grep -E "$filter" \
        | "$@"
      codes=("${PIPESTATUS[@]}")
      set -e ;;
    lines)
      local lines=$1
      want=$2; digest_file=$3; shift 3
      [ -s "$lines" ] || { log "MISSING $lines"; return 1; }
      rm -f "$digest_file"
      names="lines, decompress, command"
      set +e
      "${meter[@]}" --label lines --sha256 "$digest_file" "$lines" | "${unzip[@]}" | "$@"
      codes=("${PIPESTATUS[@]}")
      set -e ;;
    *) log "REFUSED: no UniRef50 stream $mode"; return 2 ;;
  esac
  log "the stream's steps ($names) exited ${codes[*]}"
  [ "${codes[-1]}" = 0 ] || return "${codes[-1]}"
  for c in "${codes[@]}"; do
    [ "$c" = 0 ] || { log "THE STREAM FAILED (${codes[*]})"; return 1; }
  done
  got=$(cat "$digest_file" 2>/dev/null || echo none)
  if [ "$got" != "$want" ]; then
    if [ "$mode" = archive ]; then
      log "UNIREF STREAM MD5 MISMATCH $got != $want"
    else
      log "UNIREF50 LINES SHA256 MISMATCH $got != $want"
    fi
    return 1
  fi
}

# An extract's command (FILTER LINES STEM): the filtered lines counted per alternative of
# FILTER and hashed as they pass (STEM.line-counts, STEM.uncompressed-sha256), compressed
# into LINES by the compressor STEM.compressor names, metered, their sha256 into
# STEM.stream-sha256.
_uniref50_store() {
  set -o pipefail
  local filter=$1 lines=$2 stem=$3 seconds=${PROGRESS_SECONDS:-300} alternative
  local alternatives=() counting=() zip=(pigz -c -n -p 4)
  command -v pigz >/dev/null || zip=(gzip -c -n)
  echo "$("${zip[0]}" --version 2>&1 | head -1) ${zip[*]:1}" > "$stem.compressor"
  IFS='|' read -ra alternatives <<< "$filter"
  for alternative in "${alternatives[@]}"; do
    counting+=(--count-lines-starting "${alternative#^}")
  done
  "$PY" -m protea.core.file_stage metered-copy --progress-seconds "$seconds" --label lines \
      --sha256 "$stem.uncompressed-sha256" "${counting[@]}" --line-counts "$stem.line-counts" \
    | "${zip[@]}" \
    | "$PY" -m protea.core.file_stage metered-copy --progress-seconds "$seconds" --label written \
      --sha256 "$stem.stream-sha256" > "$lines"
}
