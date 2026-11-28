# Sourced, never run: the uniref50 XML of a UniRef release's archive, streamed into a command.
# The jobs that read it (cut_photo_measure.sh, uniref50_prepare.sh) source this file from their
# CODE_DIR once their own refusals have passed, and it logs through their log function.
#
#   uniref50_stream ARCHIVE MD5 MD5_FILE INNER XML FILTER COMMAND...
#
# The archive was downloaded on the login node by fetch_source.sh in parts (ARCHIVE.part<N>)
# and never joined. The parts are streamed in order: the member INNER is taken out of the
# outer archive (tar and gzip), the member XML out of it (tar), decompressed (pigz, or gzip
# where there is none), and only the lines grep -E FILTER passes reach COMMAND. The md5 of the
# parts' stream is written to MD5_FILE as it passes and, once COMMAND is done, compared with
# MD5, the one the release's RELEASE.metalink publishes.
#
# Returns COMMAND's own status when it failed; 1 when another step of the stream failed (every
# step's status is logged) or the stream was not the published archive; 0 only when every step
# exited 0 and the md5 is MD5.
uniref50_stream() {
  local archive=$1 want=$2 md5_file=$3 inner=$4 xml=$5 filter=$6 parts unzip codes got c
  shift 6
  mapfile -t parts < <(ls "$archive".part* 2>/dev/null | sort -V)
  [ "${#parts[@]}" -gt 0 ] || { log "MISSING the parts of $archive"; return 1; }
  unzip=(pigz -dc -p 4)
  command -v pigz >/dev/null || unzip=(gzip -dc)
  rm -f "$md5_file"
  set +e
  cat "${parts[@]}" \
    | tee >(md5sum | cut -d' ' -f1 > "$md5_file") \
    | tar -xzOf - "$inner" | tar -xOf - "$xml" | "${unzip[@]}" \
    | grep -E "$filter" \
    | "$@"
  codes=("${PIPESTATUS[@]}")
  set -e
  log "the stream's steps (parts, md5, tar, tar, decompress, filter, command) exited ${codes[*]}"
  [ "${codes[6]}" = 0 ] || return "${codes[6]}"
  for c in "${codes[@]}"; do
    [ "$c" = 0 ] || { log "THE STREAM FAILED (${codes[*]})"; return 1; }
  done
  # The md5 is written by a process substitution, which may end after the pipeline.
  for _ in $(seq 1 120); do [ -s "$md5_file" ] && break; sleep 5; done
  got=$(cat "$md5_file" 2>/dev/null || echo none)
  [ "$got" = "$want" ] || { log "UNIREF STREAM MD5 MISMATCH $got != $want"; return 1; }
}
