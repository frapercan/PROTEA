#!/bin/bash
# Build the observation store of a knowledge presence store (the design addendum on the
# history of the ontology and of the annotation set, section 6; decision B10 (a)) in ONE job,
# the "observation attribution" job of its section 8.3, with the tools shipped as code only by
# send_builder_code.sh: from the presence store STORE (a folder of format 2 for the side reads),
# the ontology history store ONTOLOGY of the same mark and the cut axis of every instance,
# AXES, given as CUT=OBO pairs joined by commas (the obo file the presence store read for that
# cut's snapshot, checked against the sha256 its manifest records), every instance is
# observed: each event of each atomic step attributed to the world or to the instrument by the
# deterministic rule table, with its flags and the bitmask of every matching rule, the
# instrument history measured per instance, each step's instrument state, every declared
# seam's check and the own-axis graph-only gains counted by the ontology event that caused
# them (the window frame's rules run here, apart from the platform's database layer). Each
# instance's rows are written as soon as it is observed. The store goes to
# OUT/<mark>/<manifest sha256>/.
#
# The log names the outcome in one word: complete after an exit 0 whose store's manifest
# hashes to its folder's name, refused after an exit 2 (an input did not hold: a cut that is
# not a snapshot of the store, an axis file that is not the one it read, an ontology history
# store of another mark, or a file of CODE_DIR changed while the build ran, read again as each
# instance is observed and refused rather than recording a builder the build did not run with,
# invariant 28), failed otherwise. A build that does not finish keeps the row groups of the
# instances it did observe as OUT/<mark>/.failed-<when>-<pid>/, whose path it writes to
# standard error; nothing removes it, and the next build of the mark names it again.
# OBSERVATION_MODEL_BUILT closes a complete job.
#
# Time and memory: not yet measured on a real store. The addendum's 8.3 measures them on the
# lattice store first and sizes the series request from that run: the build writes to
# standard error how each pass's processes were sized (the probe's peak over the heaviest
# slices) and the summary records each instance's sizings and the build's own peak, beside
# the job's peak below. The defaults are a first request for the lattice store only (sbatch
# -t and --mem override them).
#
# PROCESSES is "sized" (as many as the probe's peak, the memory and the cores allow) or a
# fixed count.
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR STORE ONTOLOGY OUT REVISION AXES PROCESSES
#SBATCH -J observation-model
#SBATCH -c 6
#SBATCH --mem=24G
#SBATCH -t 06:00:00
#SBATCH -o observation-model-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; STORE=${3:?presence store}; ONTOLOGY=${4:?ontology history}
OUT=${5:?out}; REV=${6:?revision}; AXES=${7:?cut axes}; PROCESSES=${8:?processes}
export PYTHONPATH=$CODE
log() { echo "$(date -Is) $*"; }
[[ "$PROCESSES" =~ ^(sized|[1-9][0-9]?)$ ]] \
  || { log "REFUSED: PROCESSES is sized or a count from 1 to 99"; exit 2; }
[[ "$AXES" =~ ^[0-9]+=[^,=]+(,[0-9]+=[^,=]+)*$ ]] \
  || { log "REFUSED: AXES is CUT=OBO pairs joined by commas"; exit 2; }
for folder in "$STORE" "$ONTOLOGY"; do
  [ -f "$folder/manifest.json" ] || { log "MISSING $folder/manifest.json"; exit 1; }
done
axes=()
IFS=, read -r -a pairs <<< "$AXES"
for pair in "${pairs[@]}"; do
  [ -f "${pair#*=}" ] || { log "MISSING ${pair#*=}"; exit 1; }
  axes+=(--axis "$pair")
done
JOB=${SLURM_JOB_ID:-$$}
mkdir -p "$OUT"
SUMMARY=$OUT/.summary-$JOB.json
trap 'rm -f "$SUMMARY"' EXIT
log "start observation model, store $STORE, ontology history $ONTOLOGY, axes $AXES," \
  "processes $PROCESSES, code $REV on $(hostname)"
t=$(date +%s)
set +e
"$PY" -m protea.core.observation_model.build --store "$STORE" --ontology-history "$ONTOLOGY" \
  "${axes[@]}" --out "$OUT" --revision "$REV" --code-dir "$CODE" --job-id "$JOB" \
  --processes "$PROCESSES" < /dev/null > "$SUMMARY"
rc=$?
set -e
cat "$SUMMARY"
folder=$("$PY" -I -c \
  'import json, sys; print(json.loads(open(sys.argv[1]).read().splitlines()[-1]).get("store", ""))' \
  "$SUMMARY" 2>/dev/null) || folder=
said=failed
case $rc in
  0) if [ -n "$folder" ] && [ -s "$folder/manifest.json" ] \
       && [ "$(sha256sum "$folder/manifest.json" | cut -d' ' -f1)" = "$(basename "$folder")" ]; then
       said=complete
     fi ;;
  2) said=refused ;;
esac
log "observation model exit $rc in $(( $(date +%s) - t )) s ($said)"
log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
case $said in
  complete) ;;
  refused) exit "$rc" ;;
  *) exit $(( rc == 0 ? 1 : rc )) ;;
esac
log "OBSERVATION_MODEL_BUILT $folder"
