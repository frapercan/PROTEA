#!/bin/bash
# The supervised heads of rung 10 (ADR-D64: fitted on the cluster, the weights back by
# manifest), with the tools shipped as code only by send_builder_code.sh. Each TRAINING_DIR is
# one cut's training set as export_head_training_set wrote it (head-training.json, labels,
# terms and folds), fetched from the platform's store; the members' vectors come from the
# embedding bank already in BANK_DIR, by sequence md5, and the bank's manifest must hash to the
# sha256 the training set records. Nothing is downloaded and no ontology is read: the labels
# are closed on the platform.
#
# For each training set and each head of KIND (both, per_term_logistic or
# multilayer_perceptron), python -m protea.core.heads.train fits the head nested in the
# instance's shared folds and writes OUT/<cut>/<kind>/: models.npz (the five fold models and
# the full model), check-scores.npz and head.json, its record, written last. The folder of a
# head whose training set names a label rule other than the experimental one carries that
# rule, OUT/<cut>/<kind>-<label rule>/, so the heads of both rules at one cut share an OUT. A
# head's folder is written once: one that holds a head.json is refused. The per-term
# logistic is fitted on the experimental rule only: a call that asks it (KIND both or
# per_term_logistic) of a training set of another rule is refused, by the rule's name,
# before anything is read. SAMPLE is "full", or a number of outer folds to fit and time (the
# pilot): its record says "measurement", it holds the projected time of the full fit, and
# the platform never loads it. DEVICE is cuda or cpu.
#
# The log names each head's outcome in one word: complete, or measurement for a sample, as
# its head.json records it after an exit 0; refused after an exit 2 (its inputs did not hold,
# nothing was written); failed otherwise, and after an exit 0 whose record says neither. Each
# record is logged with its sha256, the payload of load_head_weights. Every head is fitted
# even when an earlier one fails; the job then exits with the first failing head's code (2
# refused, 1 failed) and logs SUPERVISED_HEAD_BUILT only when every head succeeded.
#
# Positional arguments (a cluster that cancels jobs submitted with --export takes them
# this way):
#   PYTHON CODE_DIR BANK_DIR OUT REVISION KIND SAMPLE DEVICE TRAINING_DIR [TRAINING_DIR ...]
#SBATCH -J supervised-head
#SBATCH -c 8
#SBATCH --mem=32G
#SBATCH -t 00:20:00
#SBATCH -o supervised-head-%j.log
set -euo pipefail
PY=${1:?python}; CODE=${2:?code dir}; BANK=${3:?bank dir}; OUT=${4:?out}; REV=${5:?revision}
KIND=${6:?both or a head}; SAMPLE=${7:?full or a number of outer folds}; DEVICE=${8:?cuda or cpu}
shift 8
[ "$#" -ge 1 ] || { echo "MISSING: at least one training set directory"; exit 1; }
export PYTHONPATH=$CODE
# The deterministic algorithms the trainer asks for need cuBLAS's fixed workspace.
export CUBLAS_WORKSPACE_CONFIG=:4096:8
log() { echo "$(date -Is) $*"; }
case $KIND in
  both) kinds=(per_term_logistic multilayer_perceptron) ;;
  per_term_logistic|multilayer_perceptron) kinds=("$KIND") ;;
  *) log "REFUSED: KIND is both, per_term_logistic or multilayer_perceptron"; exit 2 ;;
esac
case $DEVICE in
  cuda|cpu) ;;
  *) log "REFUSED: DEVICE is cuda or cpu"; exit 2 ;;
esac
sample=()
if [ "$SAMPLE" != "full" ]; then
  [[ "$SAMPLE" =~ ^[1-9][0-9]*$ ]] || { log "REFUSED: SAMPLE is full or a positive count"; exit 2; }
  sample=(--outer-folds "$SAMPLE")
fi
for training in "$@"; do
  [ -s "$training/head-training.json" ] || { log "MISSING $training/head-training.json"; exit 1; }
done
[ -d "$BANK" ] || { log "MISSING $BANK"; exit 1; }
# manifest_status EXIT MANIFEST: a head's outcome in one word (complete, measurement, refused
# or failed), from the helper shipped with the jobs into CODE_DIR.
source "$CODE/deploy/cluster/manifest_status.sh"
cut_of() {  # TRAINING_DIR: the cut its manifest names, read by PY in isolated mode
  "$PY" -I -c \
    'import json, sys; print(int(json.load(open(sys.argv[1], encoding="utf-8"))["photo"]["cut_release"]))' \
    "$1/head-training.json"
}
rule_of() {  # TRAINING_DIR: the label rule its manifest names, read by PY in isolated mode
  "$PY" -I -c \
    'import json, sys; print(json.load(open(sys.argv[1], encoding="utf-8"))["label_rule"])' \
    "$1/head-training.json"
}
# The experimental label rule (protea.core.heads.definitions.LABEL_RULE, which a test holds
# equal): the only one the per-term logistic is fitted on, and the one a folder leaves unnamed.
EXPERIMENTAL_RULE=own_graph_cut_state
if [ "$KIND" != multilayer_perceptron ]; then
  for training in "$@"; do
    # A set whose rule cannot be read is refused alone, by name, in the loop below.
    rule=$(rule_of "$training" 2>/dev/null) || continue
    if [ "$rule" != "$EXPERIMENTAL_RULE" ]; then
      log "REFUSED: $training/head-training.json names the label rule $rule, and" \
        "per_term_logistic is fitted on $EXPERIMENTAL_RULE only:" \
        "run it with KIND multilayer_perceptron"
      exit 2
    fi
  done
fi
log "start supervised heads, $# training sets, ${kinds[*]}, sample $SAMPLE, $DEVICE, code $REV on $(hostname)"
first=0
for training in "$@"; do
  if ! cut=$(cut_of "$training"); then
    log "REFUSED: $training/head-training.json names no cut"
    [ "$first" -ne 0 ] || first=2
    continue
  fi
  if ! rule=$(rule_of "$training"); then
    log "REFUSED: $training/head-training.json names no label rule"
    [ "$first" -ne 0 ] || first=2
    continue
  fi
  for kind in "${kinds[@]}"; do
    name=$kind
    [ "$rule" = "$EXPERIMENTAL_RULE" ] || name="$kind-$rule"
    head="$OUT/$cut/$name"
    t=$(date +%s)
    set +e
    "$PY" -m protea.core.heads.train --training "$training" --bank "$BANK" --kind "$kind" \
      --out "$head" --revision "$REV" --device "$DEVICE" "${sample[@]}" < /dev/null
    rc=$?
    set -e
    case $rc in
      0) said=$(manifest_status "$rc" "$head/head.json") ;;
      2) said="refused" ;;
      *) said="failed" ;;
    esac
    case $said in complete|measurement|refused) ;; *) said="failed" ;; esac
    log "train $cut $name exit $rc in $(( $(date +%s) - t )) s ($said)"
    if [ "$rc" -eq 0 ] && [ "$said" != "failed" ]; then
      log "record $head/head.json sha256 $(sha256sum "$head/head.json" | cut -d' ' -f1)"
    fi
    if [ "$first" -eq 0 ]; then
      case $said in
        complete|measurement) ;;
        refused) first=2 ;;
        *) first=$(( rc == 0 ? 1 : rc )) ;;
      esac
    fi
  done
done
log "peak memory $(sstat -j "${SLURM_JOB_ID:-0}.batch" --format=MaxRSS -n 2>/dev/null | tr -d ' ' || echo unknown)"
[ "$first" -eq 0 ] || exit "$first"
log "SUPERVISED_HEAD_BUILT $OUT"
