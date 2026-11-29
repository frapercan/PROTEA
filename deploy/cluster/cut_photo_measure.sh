#!/bin/bash
# Measure one cut on a compute node (ADR-D59, step 1), with PROTEA's own tool
# (protea.core.cut_photo.measure) shipped as code only by send_builder_code.sh.
#
# Two passes, from sources fetch_source.sh downloaded on the login node:
#   superset    the paired release's Swiss-Prot archive (its md5 checked at download);
#   neighbours  the paired release's UniRef archive, streamed from its parts in order
#               and never joined, by uniref50_stream.sh (sourced; its archive mode,
#               which uniref50_extract.sh also runs). Only the uniref50 member is
#               read, through UNIREF_LINE_FILTER, so no GO property of a UniRef entry
#               is ever written; every step of the stream must succeed and its md5
#               must be the release's metalink's before the job reports success.
# Both write a record beside their table (superset.json, neighbours.json), which the
# build passes read to name and check what they were measured from.
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR CUT CUT_DATE UNIPROT_RELEASE UNIPROT_PUBLISHED SPROT_ARCHIVE
#   UNIREF_ARCHIVE UNIREF_MD5 OUT REVISION [UNIREF_INNER] [UNIREF_XML]
# UNIREF_ARCHIVE is the path fetch_source.sh wrote the parts beside (FILE.part<N>).
# UNIREF_INNER and UNIREF_XML name the uniref50 members inside it (uniref50.tar and
# uniref50.xml.gz in the 2022_03 archive); list an older archive's members first.
# The outer read of a UniRef archive has run at 230 MB/s (the photos' neighbours pass of
# 2022_03, job 3674234: the stream in 824 s, the job in 14 minutes), at about 70 MB/s (the
# laboratory's job 3448891, which read the archive twice) and at about 26 MB/s (job 3870186
# on sd014, out of its two hours): 190 GB at 26 MB/s take two hours, so the limit is four,
# which waits in the cluster's slower queue.
#SBATCH -J cut-photo-measure
#SBATCH -c 8
#SBATCH --mem=32G
#SBATCH -t 04:00:00
#SBATCH -o cut-photo-measure-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; CUT=${3:?cut}; CUT_DATE=${4:?cut date}
REL=${5:?uniprot release}; REL_DATE=${6:?uniprot published}; SPROT=${7:?swiss-prot archive}
UNIREF=${8:?uniref archive}; UNIREF_MD5=${9:?uniref md5}; OUT=${10:?out}; REV=${11:?revision}
INNER=${12:-uniref50.tar}; XML=${13:-uniref50.xml.gz}
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
# The mark, checked before anything is read (the tool checks it again).
[[ "$CUT" =~ ^[0-9]+$ ]] && [ "$CUT" -le 227 ] || { log "REFUSED: cut $CUT is after the mark 227"; exit 2; }
ls "$UNIREF".part* >/dev/null 2>&1 || { log "MISSING the parts of $UNIREF"; exit 1; }
[ -s "$SPROT" ] || { log "MISSING $SPROT"; exit 1; }
mkdir -p "$OUT"
COMMON=(--cut-release "$CUT" --cut-date "$CUT_DATE" --out "$OUT" --revision "$REV")
log "start measure, cut $CUT ($CUT_DATE), UniProt $REL ($REL_DATE), code $REV on $(hostname)"

t=$(date +%s)
"$PY" -m protea.core.cut_photo.measure superset --archive "$SPROT" --release "$REL" \
  --published "$REL_DATE" "${COMMON[@]}"
log "superset pass in $(( $(date +%s) - t )) s"

t=$(date +%s)
FILTER=$("$PY" -c 'from protea.core.cut_photo.formats import UNIREF_LINE_FILTER as f; print(f)')
source "$CODE/deploy/cluster/uniref50_stream.sh"
uniref50_stream archive "$UNIREF" "$UNIREF_MD5" "$OUT/uniref-stream.md5" "$INNER" "$XML" "$FILTER" \
  "$PY" -m protea.core.cut_photo.measure neighbours --superset "$OUT/superset.tsv" \
    --release "$REL" --published "$REL_DATE" "${COMMON[@]}" || exit $?
log "neighbours pass in $(( $(date +%s) - t )) s, stream md5 ok"
log "CUT_PHOTO_MEASURED $OUT"
