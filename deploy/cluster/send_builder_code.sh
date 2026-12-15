#!/usr/bin/env bash
# Ship the photo builder to a cluster as code only (ADR-D59: only code is shipped; the
# public sources are downloaded on the cluster). Runs where the repository is.
#
# The files are the ones builder_files.txt lists AS THE COMMIT REVISION HAS IT, taken
# from that commit with git archive (so the working tree never leaks into a send, neither
# its files nor its list: a send of an older revision ships what that revision listed),
# and land in DEST_DIR/<short revision> on HOST: that directory is the CODE_DIR the jobs
# put on PYTHONPATH, and its deploy/cluster/ holds the job scripts of the same revision.
# Every name must be a Python file under protea/, a job script under deploy/cluster/, a
# declared data file under deploy/cluster/release_lists/ (the release lists, the GO history
# files of their folders and the GPAD and GPI pilot, which the truth-photo series reads) or
# a declared table under deploy/cluster/declared_tables/ (declared data a store builder
# copies into its store); anything else refuses the send.
#
# Beside the files the send writes builder_files.sha256, the sha256 of every file as the
# revision holds it (git's blob, not the working tree's file), and checks it on HOST with
# sha256sum -c: a file that did not arrive as committed fails the send (exit 1) and is
# named. A send to a directory already there checks what is there against the revision.
#   send_builder_code.sh REVISION HOST DEST_DIR
set -euo pipefail
REV=${1:?revision}; HOST=${2:?ssh host}; DEST=${3:?destination directory}
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(git -C "$HERE" rev-parse --show-toplevel)
FULL=$(git -C "$REPO" rev-parse --verify "$REV^{commit}")
LIST=$(git -C "$REPO" show "$FULL:deploy/cluster/builder_files.txt")
mapfile -t FILES < <(printf '%s\n' "$LIST" | grep -vE '^\s*(#|$)')
for f in "${FILES[@]}"; do
  case "$f" in
    protea/*.py | deploy/cluster/*.sh | deploy/cluster/release_lists/*.tsv) ;;
    deploy/cluster/declared_tables/*.tsv) ;;
    *) echo "REFUSED: $f is neither a Python file under protea/, a job script, a release list" \
         "nor a declared table"
       exit 2 ;;
  esac
done
DIR=$DEST/${FULL:0:7}
MANIFEST=builder_files.sha256
SUMS=$(for f in "${FILES[@]}"; do
  printf '%s  %s\n' "$(git -C "$REPO" cat-file blob "$FULL:$f" | sha256sum | cut -d' ' -f1)" "$f"
done)
git -C "$REPO" archive --format=tar "$FULL" "${FILES[@]}" \
  | ssh -o BatchMode=yes "$HOST" "mkdir -p '$DIR' && tar -x -C '$DIR' && find '$DIR' -type f | wc -l"
printf '%s\n' "$SUMS" | ssh -o BatchMode=yes "$HOST" \
  "cat > '$DIR/$MANIFEST' && cd '$DIR' && sha256sum --quiet -c '$MANIFEST' && echo SHA256_CHECKED" \
  || { echo "FAILED: the files on $HOST:$DIR are not the ones $FULL holds (named above)"; exit 1; }
echo "sent ${#FILES[@]} files of $FULL to $HOST:$DIR, sha256 manifest $MANIFEST" \
  "$(printf '%s\n' "$SUMS" | sha256sum | cut -d' ' -f1)"
