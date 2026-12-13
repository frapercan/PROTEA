#!/bin/bash
# A calibration fit of stage G (a regime calibration, a calibrated maximum or a stratum
# mixture), fitted on the cluster from the platform's export, with the tools shipped as code
# only by send_builder_code.sh. EXPORT_DIR is one export as the fit's operation wrote it with
# export_inputs (fit-inputs.json and its parquet files), fetched from the platform's store; its
# manifest must hash to MANIFEST_SHA256, the last part of the export's prefix, and every file
# to what the manifest records. Nothing is downloaded, and no label but the fitting windows'
# is read: an export that names a window ending after cut 211 is refused.
#
# python -m protea.core.calibration_files.stage fits the export with the platform's own core
# and writes OUT: a copy of the manifest, the fit's files (fit.json and out-of-fold.npy, with
# fold-models.npy for a mixture, under sources/<n>/ per source for a regime calibration) and
# calibration-fit.json, its record, written last. A fit's folder is written once: one that
# holds a record is refused.
#
# The numeric kernels are pinned to the platform's: OpenBLAS to its Haswell kernels on one
# thread and numpy's dispatch to its X86_V3 (AVX2) loops, so a node with AVX-512 computes the
# bits the platform's AVX2 machine computes. The environment needs the platform's Python,
# numpy, scipy and pyarrow: the platform reads only a fit of its own numpy and scipy, made
# by the code of its own checkout (the record names every protea/ file the stage loaded).
#
# The log names the fit's outcome in one word: complete, as calibration-fit.json records it
# after an exit 0; refused after an exit 2 (the export did not hold, nothing was written);
# failed otherwise, and after an exit 0 whose record says anything else. The record is logged
# with its sha256: the fit's operation reads the fit with the folder as fit_dir and that
# sha256 as record_sha256. The job logs CALIBRATION_FITTED only when the fit succeeded. The
# submission sets the memory from a measured fit, one and a half times its peak, and the
# time two to three times what it took.
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR EXPORT_DIR MANIFEST_SHA256 OUT REVISION
#SBATCH -J calibration-fit
#SBATCH -c 32
#SBATCH --mem=64G
#SBATCH -t 01:30:00
#SBATCH -o calibration-fit-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; EXPORT=${3:?export dir}; SHA=${4:?manifest sha256}
OUT=${5:?out}; REV=${6:?revision}
export PYTHONPATH=$CODE
# The platform's kernels on any node: OpenBLAS's Haswell kernels on one thread and numpy's
# AVX2 loops (the targets numpy 2.4 dispatches above X86_V3, disabled; a node without them
# runs X86_V3 anyway). The stage's record names each of these variables as it ran.
export OPENBLAS_CORETYPE=Haswell
export OPENBLAS_NUM_THREADS=1
export NPY_DISABLE_CPU_FEATURES="X86_V4 AVX512_ICL AVX512_SPR"
log() { echo "$(date -Is) $*"; }
[[ "$SHA" =~ ^[0-9a-f]{64}$ ]] || { log "REFUSED: MANIFEST_SHA256 is 64 lowercase hexadecimal characters"; exit 2; }
[ -s "$EXPORT/fit-inputs.json" ] || { log "MISSING $EXPORT/fit-inputs.json"; exit 1; }
# manifest_status EXIT MANIFEST: a fit's outcome in one word (complete, refused or failed), from
# the helper shipped with the jobs into CODE_DIR.
source "$CODE/deploy/cluster/manifest_status.sh"
log "start calibration fit, export $SHA, code $REV on $(hostname)"
t=$(date +%s)
set +e
"$PY" -m protea.core.calibration_files.stage --export "$EXPORT" --manifest-sha256 "$SHA" \
  --out "$OUT" --revision "$REV" < /dev/null
rc=$?
set -e
# After an exit 0 only a record that says complete is a fit: no record, or a record that says
# anything else, written by a stage that exited 0, is failed.
case $rc in
  0) said=$(manifest_status "$rc" "$OUT/calibration-fit.json")
     [ "$said" = complete ] || said="failed" ;;
  2) said="refused" ;;
  *) said="failed" ;;
esac
log "stage exit $rc in $(( $(date +%s) - t )) s ($said)"
if [ "$said" = "complete" ]; then
  log "record $OUT/calibration-fit.json sha256 $(sha256sum "$OUT/calibration-fit.json" | cut -d' ' -f1)"
fi
log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
case $said in
  complete) ;;
  refused) exit 2 ;;
  *) exit $(( rc == 0 ? 1 : rc )) ;;
esac
log "CALIBRATION_FITTED $OUT"
