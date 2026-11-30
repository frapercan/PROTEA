#!/bin/bash
# The first of the two steps of the UniRef50 sample the segment encoder (jepa-segments) is
# pretrained on (ADR-D67, decision 3), in ONE CPU job, as the laboratory took it on
# 2026-11-02: the release's archive is read once and only the UniRef50 lines the sample reads
# are kept, so the 190 GB of parts can go and the sample step (uniref50_prepare.sh) reads a
# file of about 10 GB.
#
# The archive was downloaded on the login node by fetch_source.sh in parts and never joined.
# Its parts are streamed in order by uniref50_stream.sh (sourced, mode extract): their md5 is
# taken as they pass and must be the release's metalink's; the uniref50 member is taken out
# (uniref100 and uniref90 are read through and discarded), decompressed, and only the lines
# protea.core.own_encoder.uniref50's LINE_FILTER passes (anchored, in the C locale: each
# entry's opening line and its representative's sequence) are written, compressed, into
# LINES.partial with their sha256. No property of an entry (GO terms among them) is kept.
# Only when every step succeeded and the md5 matches does LINES take its place, after its
# record LINES.json: the release, the archive, its bytes and its md5, the members read, the
# filter, the lines' bytes and sha256, the sha256 of the lines uncompressed (by which two
# extracts compare whatever their compressor), the compressor with its version and flags,
# the lines of each of the filter's alternatives counted as they passed (for 2022_03,
# 53,625,855 entries and as many sequences, the release note's count, to check before the
# parts go), the seconds, the code's revision and the host. The success line is
# UNIREF50_LINES_EXTRACTED; LINES already there is never rewritten. The log names the
# extract's outcome in one word (done, refused or failed), and the success line is printed,
# last, only when every step exited 0; otherwise the job exits with the failing step's code
# (1 when a step of the stream failed or the md5 is not the release's).
#
# Every PROGRESS_SECONDS (300) the bytes read from the parts and written to LINES are logged
# with their rate, so a job its limit stops still says how far it went, and the next limit
# can be two to three times the time it projects.
# The outer read of a UniRef archive has run at 230 MB/s (the photos' neighbours pass of
# 2022_03, job 3674234: the stream in 824 s, the job in 14 minutes), at about 70 MB/s (the
# laboratory's job 3448891, which read the archive twice) and at about 26 MB/s (job 3870186
# on sd014, out of its two hours): 190 GB at 26 MB/s take two hours, so the limit is four,
# which waits in the cluster's slower queue.
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR UNIPROT_RELEASE UNIREF_ARCHIVE UNIREF_MD5 LINES REVISION [UNIREF_INNER] [UNIREF_XML]
# UNIREF_ARCHIVE is the path fetch_source.sh wrote the parts beside (FILE.part<N>);
# UNIREF_INNER and UNIREF_XML name the uniref50 members inside it (uniref50.tar and
# uniref50.xml.gz in the 2022_03 archive).
#SBATCH -J uniref50-extract
#SBATCH -c 8
#SBATCH -t 04:00:00
#SBATCH -o uniref50-extract-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; REL=${3:?uniprot release}; UNIREF=${4:?uniref archive}
UNIREF_MD5=${5:?uniref md5}; LINES=${6:?lines file}; REV=${7:?revision}
INNER=${8:-uniref50.tar}; XML=${9:-uniref50.xml.gz}
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
# The UniProt ceiling, checked before anything is read.
"$PY" - "$REL" <<'EOF' || exit 2
import sys

from protea.core.source_guards import (
    SourceGuardError,
    refuse_a_uniprot_release_at_or_after_the_ceiling,
)

try:
    refuse_a_uniprot_release_at_or_after_the_ceiling(sys.argv[1], source="UniRef")
except SourceGuardError as refused:
    print(f"REFUSED: {refused}")
    sys.exit(2)
EOF
[ ! -e "$LINES" ] || { log "REFUSED: $LINES is already extracted"; exit 2; }
ls "$UNIREF".part* >/dev/null 2>&1 || { log "MISSING the parts of $UNIREF"; exit 1; }
source "$CODE/deploy/cluster/uniref50_stream.sh"
SIDE=("$LINES.stream-md5" "$LINES.stream-sha256" "$LINES.uncompressed-sha256")
SIDE+=("$LINES.line-counts" "$LINES.compressor")
rm -f "$LINES.partial" "${SIDE[@]}"
FILTER=$("$PY" -c 'from protea.core.own_encoder.uniref50 import LINE_FILTER as f; print(f)')
log "start extract of $XML in $INNER, UniProt $REL, archive $UNIREF, filter '$FILTER', code $REV on $(hostname)"
t=$(date +%s)
rc=0
uniref50_stream extract "$UNIREF" "$UNIREF_MD5" "$LINES.stream-md5" "$INNER" "$XML" "$FILTER" \
  "$LINES.partial" "$LINES" || rc=$?
seconds=$(( $(date +%s) - t ))
case $rc in 0) said="done" ;; 2) said="refused" ;; *) said="failed" ;; esac
log "extract exit $rc in $seconds s ($said)"
if [ "$rc" != 0 ]; then
  rm -f "${SIDE[@]}"
  [ ! -e "$LINES.partial" ] || log "$LINES.partial kept, not used"
  exit "$rc"
fi
sha=$(cat "$LINES.stream-sha256")
log "lines counted as they passed: $("$PY" -c 'import json, sys; print(json.dumps(json.load(open(sys.argv[1]))))' "$LINES.line-counts")"
"$PY" - "$LINES" "$REL" "$UNIREF" "$UNIREF_MD5" "$INNER" "$XML" "$FILTER" "$sha" "$seconds" "$REV" <<'EOF'
import socket
import sys
from pathlib import Path

from protea.core.file_stage import read_record, write_record

lines, release, archive, md5, inner, xml, line_filter, sha, seconds, revision = sys.argv[1:]
parts = sorted(Path(archive).parent.glob(Path(archive).name + ".part*"))
write_record(
    Path(lines + ".json"),
    {
        "pass": "extract",
        "release": release,
        "archive": Path(archive).name,
        "archive_bytes": sum(part.stat().st_size for part in parts),
        "archive_md5": md5,
        "inner": inner,
        "xml": xml,
        "filter": line_filter,
        "grep": "LC_ALL=C grep -E",
        "file": Path(lines).name,
        "bytes": Path(lines + ".partial").stat().st_size,
        "sha256": sha,
        "uncompressed_sha256": Path(lines + ".uncompressed-sha256").read_text().strip(),
        "compressor": Path(lines + ".compressor").read_text().strip(),
        "line_counts": read_record(Path(lines + ".line-counts")),
        "seconds": int(seconds),
        "revision": revision,
        "host": socket.gethostname(),
    },
)
EOF
mv "$LINES.partial" "$LINES"
rm -f "${SIDE[@]}"
log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
log "UNIREF50_LINES_EXTRACTED $LINES sha256 $sha"
