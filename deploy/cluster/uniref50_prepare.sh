#!/bin/bash
# A declared sample of UniRef50 representatives in ONE CPU job (protea.core.own_encoder.uniref50,
# shipped as code only by send_builder_code.sh): the population the segment encoder
# (jepa-segments) is pretrained on (ADR-D67, decision 3), written as a bank population that
# lexicon_bank.sh cuts unchanged.
#
# The input is the release's UniRef archive, downloaded beforehand on the login node by
# fetch_source.sh in parts and never joined. The parts are streamed in order by
# uniref50_stream.sh (sourced, shared with cut_photo_measure.sh); uniref100 and uniref90 are
# read through and discarded, and from the uniref50 XML only the lines the module's
# LINE_FILTER passes (each entry's opening line and its representative's sequence) reach
# Python, so no property of an entry (GO terms among them) is ever written here. The pass
# writes into OUT.partial, which becomes OUT only once every step of the stream succeeded and
# its md5 matches the release's metalink; a population already in OUT is never rewritten.
#
# TRAINING is a count of representatives or the word all (every entry but the held-out
# ones). Memory goes on the sbatch line: about 32G for ten million, 96G for all.
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR CUT CUT_DATE UNIPROT_RELEASE UNIPROT_PUBLISHED UNIREF_ARCHIVE UNIREF_MD5
#   OUT SEED HELD_OUT TRAINING SHARD_TOKENS REVISION [UNIREF_INNER] [UNIREF_XML]
# UNIREF_ARCHIVE is the path fetch_source.sh wrote the parts beside (FILE.part<N>);
# UNIREF_INNER and UNIREF_XML name the uniref50 members inside it (uniref50.tar and
# uniref50.xml.gz in the 2022_03 archive).
#SBATCH -J uniref50-prepare
#SBATCH -c 8
#SBATCH -t 02:00:00
#SBATCH -o uniref50-prepare-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; CUT=${3:?cut}; CUT_DATE=${4:?cut date}
REL=${5:?uniprot release}; REL_DATE=${6:?uniprot published}; UNIREF=${7:?uniref archive}
UNIREF_MD5=${8:?uniref md5}; OUT=${9:?out}; SEED=${10:?seed}; HELD_OUT=${11:?held out}
TRAINING=${12:?training}; SHARD_TOKENS=${13:?shard tokens}; REV=${14:?revision}
INNER=${15:-uniref50.tar}; XML=${16:-uniref50.xml.gz}
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
# The mark, checked before anything is read (the module checks the release's date too).
[[ "$CUT" =~ ^[0-9]+$ ]] && [ "$CUT" -le 227 ] || { log "REFUSED: cut $CUT is after the mark 227"; exit 2; }
[ ! -e "$OUT" ] || { log "REFUSED: $OUT already holds a population"; exit 2; }
ls "$UNIREF".part* >/dev/null 2>&1 || { log "MISSING the parts of $UNIREF"; exit 1; }
source "$CODE/deploy/cluster/uniref50_stream.sh"
rm -rf "$OUT.partial"
log "start UniRef50 sample, UniProt $REL ($REL_DATE) for cut $CUT, seed $SEED, held out $HELD_OUT, training $TRAINING, code $REV on $(hostname)"
FILTER=$("$PY" -c 'from protea.core.own_encoder.uniref50 import LINE_FILTER as f; print(f)')
t=$(date +%s)
rc=0
uniref50_stream archive "$UNIREF" "$UNIREF_MD5" "$OUT.stream-md5" "$INNER" "$XML" "$FILTER" \
  "$PY" -m protea.core.own_encoder.uniref50 --out "$OUT.partial" --release "$REL" \
    --published "$REL_DATE" --cut-release "$CUT" --cut-date "$CUT_DATE" \
    --archive-md5 "$UNIREF_MD5" --seed "$SEED" --held-out "$HELD_OUT" --training "$TRAINING" \
    --shard-tokens "$SHARD_TOKENS" --revision "$REV" || rc=$?
log "sample pass exit $rc in $(( $(date +%s) - t )) s (0 written, 1 the stream failed or is not the release's, 2 refused)"
if [ "$rc" != 0 ]; then
  [ ! -d "$OUT.partial" ] || log "$OUT.partial kept, not used"
  exit "$rc"
fi
mv "$OUT.partial" "$OUT"
rm -f "$OUT.stream-md5"
log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
log "UNIREF50_SAMPLE_PREPARED $OUT prepare.json sha256 $(sha256sum "$OUT/prepare.json" | cut -d' ' -f1)"
