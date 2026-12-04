# Pretraining the segment encoder on UniRef50

ADR-D67, decision 3 (the author, 2026-11-28): for instance 211 the segment encoder
`jepa-segments` is pretrained on UniRef50 2022_03, the last UniProt release before
cut 211, a population no label chooses, at a far larger scale than the laboratory's
run (1,000,000 representatives, memorised after half of a 55-minute plan), and only
if needed fine-tuned afterwards on the member sequences of photos 160 to 211 as a
declared variant. Every step below is ONE job submitted by hand: positional
arguments, never `--export`, never a dependency chain, and never two jobs at once on
one encoder folder (they share its `state.pt`: a second training job is refused, exit
2, while the first holds the folder's `training.lock`). The pilots come first; each
later time limit is two to three times what its pilot measured.

## Values (Picasso, 2026-11-28)

```bash
PY=/mnt/home/users/bio_364_csic/fmperez/fscratch/protea-emb/.venv/bin/python
REV=<full sha of the shipped commit>
CODE=/mnt/home/users/bio_364_csic/fmperez/Thesis/protea-fotos/${REV:0:7}
JOBS=$CODE/deploy/cluster
BANK=/mnt/home/users/bio_364_csic/fmperez/fscratch/protea-emb/bank
LEX_PT=/mnt/fscratch/users/bio_364_csic/fmperez/sfjepa-store/runs-world/compresion/dominios/tanda-larga-v1/por-trabajo/paso-93080/modelo-ema-1600000.pt
LEX_SHA=9de26aa2bd7b475de542f354bbcb2458dc28947ba910f21e9fbee806a0bbf2dd
PARITY=/mnt/home/users/bio_364_csic/fmperez/fscratch/protea-emb/paridad/paridad-lexico-93k.json
UNIREF=/mnt/home/users/bio_364_csic/fmperez/fscratch/uniref-2022_03/uniref2022_03.tar.gz
UNIREF_MD5=d81da0822efa2f51246499978e4d3a04
LINES=/mnt/home/users/bio_364_csic/fmperez/fscratch/uniref-2022_03/uniref50-2022_03.lines.gz
SAMPLE=/mnt/home/users/bio_364_csic/fmperez/fscratch/protea-emb/uniref50-2022_03-seed0
OWN=/mnt/home/users/bio_364_csic/fmperez/fscratch/protea-emb/own-encoder
GPU="-p gpu_partition --gres=gpu:1 --constraint=b200"
cd /mnt/home/users/bio_364_csic/fmperez/Thesis/protea-fotos   # the job logs land here
```

`BANK` is the photos' bank (its lexico-93k cut is complete); `LEX_PT` is lexico-93k,
which must hash to `LEX_SHA`; `PARITY` is its parity record against the laboratory's
decoder. Ship the code first, from the desktop:
`bash deploy/cluster/send_builder_code.sh $REV picasso /mnt/home/users/bio_364_csic/fmperez/Thesis/protea-fotos`.

## 1. The UniRef 2022_03 archive (login node)

The UniRef50 FASTA converted on 2026-11-02 went in the cleanup of 2026-11-15, so the
sample is read from the release's archive again: 189,698,335,699 bytes (177 GiB) in 16
parts (the photos' fetch took 829 s). fscratch held about 793 GiB of its 953 GiB soft
quota on 2026-11-29 (1.40 TB hard limit), so the archive takes it past the soft quota,
which the file system tolerates only for its grace period, until the parts are deleted
at the end of step 2; the author approved crossing it for that time.

```bash
nohup bash $JOBS/fetch_source.sh \
  https://ftp.uniprot.org/pub/databases/uniprot/previous_releases/release-2022_03/uniref/uniref2022_03.tar.gz \
  $UNIREF 189698335699 16 $UNIREF_MD5 nojoin > uniref-2022_03-fetch.log 2>&1 &
```

## 2. The extract (one CPU job), then the parts go

The parts are read once, their md5 checked against the release's metalink, and only
the lines the sample reads are kept: each UniRef50 entry's opening line and its
representative's sequence (`LINE_FILTER`, anchored), compressed into `$LINES`, about
10 GB, with its record `$LINES.json` (the archive's md5, the filter, the lines' sha256
and their sha256 uncompressed, by which two extracts compare whatever their compressor,
the compressor with its version, the lines counted, the revision). No property line, GO
terms among them, stays on the cluster. Every 5 minutes the log gives, with their
rates, the bytes read from the parts (`archive:`), the filtered lines' bytes before
they are compressed (`lines:`) and the bytes written to `$LINES` (`written:`). The
outer read of this archive has run at 230 MB/s (the photos' neighbours pass, job
3674234: the stream in 824 s, the job in 14 minutes), at about 70 MB/s (the
laboratory's job 3448891, 2026-11-02, which read it twice) and at about 26 MB/s (job
3870186 on `sd014`, out of its two hours): 190 GB at 26 MB/s take two hours, so the
limit is four, which waits in the slower queue. If it still stops the job (exit 143),
the last `archive:` line gives the rate: submit again with two to three times the time
it projects.

```bash
sbatch -p cpu_partition --constraint=cpu -c 8 --mem=8G -t 04:00:00 \
  $JOBS/uniref50_extract.sh $PY $CODE 2022_03 $UNIREF $UNIREF_MD5 $LINES $REV
```

The success line is `UNIREF50_LINES_EXTRACTED $LINES sha256 <sha>`; that sha256 is
`LINES_SHA256` below. The record also holds the lines counted as they passed, by each
of the filter's alternatives (`line_counts`, also logged as `lines counted as they
passed:` right after the extract's exit line, before the peak memory and the success
line). Check the sha256 against the file and both counts against the release note's
53,625,855 entries (one entry line and one representative's sequence line each); only
then announce the deletion and delete the archive's parts, which no later step reads.
`$LINES` stays on fscratch for later samples (other seeds or sizes) without a new
download.

```bash
grep -E 'lines counted|UNIREF50_LINES_EXTRACTED' uniref50-extract-<job>.log
sha256sum $LINES
$PY -c 'import json, sys; r = json.load(open(sys.argv[1])); print(r["sha256"], r["archive_md5"], r["line_counts"])' $LINES.json
$PY -c 'import json, sys; c = json.load(open(sys.argv[1]))["line_counts"]; assert set(c.values()) == {53625855}, c; print("both counts are 53,625,855")' $LINES.json
rm -f $UNIREF.part*
```

## 3. The declared sample (one CPU job)

Seed 0, 2,000 held out, every other representative for training (`all`; a count
instead gives a nested sample), read from `$LINES`, whose sha256 must be
`LINES_SHA256` and whose record must name it, the release, the uniref50 member and
the module's filter; lines that count otherwise than the record's `line_counts` are
refused before anything is written.
Measured on the desktop under the cluster venv's Python, CPython 3.14.0, the pass
reads, ranks and writes 93,161 entries per second with five million entries and 81,995
with twenty million, at 0.8 GiB per million kept: about 12 minutes and 43 GiB for the
53.6 million of 2022_03. The cluster ran the same code at about half the desktop's
rate, so about 25 minutes there: one hour and 96G. Those rates hold because the module
pauses Python's cyclic garbage collector for the pass. With it running, 3.14.0's
collector went through every entry held again and again (python/cpython#139951, fixed
in 3.14.1): job 3871092 on `sd014` ran out of its hour with 34.9 of the 53.6 million
entries streamed, at 5,587 entries per second over its last five minutes. Every 5
minutes the log gives the lines, entries and rate (`streaming:`), then each phase
(`ranked:`, `split:`, `written:`). The success line is `UNIREF50_SAMPLE_PREPARED`.

```bash
sbatch -p cpu_partition --constraint=cpu -c 8 --mem=96G -t 01:00:00 \
  $JOBS/uniref50_prepare.sh $PY $CODE 211 2022-09-16 2022_03 2022-08-03 \
  $LINES LINES_SHA256 $SAMPLE 0 2000 all 8000000 $REV
```

Its `prepare.json` holds the `uniref50` block (release, cut, archive md5, the `lines`
read and their record, seed, rule, both lists' sha256); `entries` must be 53,625,855, the
release note's count (the log's line `entries 53,625,855; ...`).

## 4. The cut pilot (one B200)

A slice of 16 shards placed by mean length, nothing written into the cut: the first
shard, the last and six more on a grid even in log length, then eight that each split
the stretch between two measured slices holding the most projected seconds. The cut's
rate falls about tenfold between a few hundred and 2,000 to 3,000 residues, which
slices spaced by shard number miss: the first pilot of this sample (job 3871296, eight
slices by shard number, seven of them below 1,000 residues) projected 59.3 hours for
the 1,804 shards written by 05:05 CET on 2026-11-30, which took 79.9. The record
`$SAMPLE/lexicon/lexico-93k/pilot-<run>.json` holds each slice's sequences and
residues per second and its `placement` (the rule that chose it; a refinement also
names its stretch and the rate the slices before it gave its length),
`projection.hours` and `projection.ranges` (shards grouped in 50 projected minutes),
also written as `ranges-<run>.txt`, one `FIRST LAST MINUTES` line per range. At the
rates lexico-93k's shard records measured (40 GB chunks), the 16 slices take about 18
minutes, those between 1,000 and 4,000 residues 70 to 195 seconds each; at the 120 GB
default (section 5) the slices above 1,200 residues take about half that. The pilot
stops starting slices past its grid before it would pass the script's `STOP_AFTER`
(6,600 s) and still writes its record (`stopped_for_time`), so it gets the cut jobs'
two hours.

```bash
sbatch $GPU -c 8 --mem=16G -t 02:00:00 $JOBS/lexicon_bank.sh $PY $CODE $SAMPLE \
  $LEX_PT $LEX_SHA lexico-93k $REV pilot 16 50
```

## 5. The full cut (one B200 job per range)

The ranges are the lines of `$SAMPLE/lexicon/lexico-93k/ranges-<run>.txt`: range i is
line i + 1, `FIRST LAST MINUTES`. One job per range, every one on a B200 (the manifest
refuses a cut under two kinds of card); a job stops before a shard it could not finish
(exit 4): submit the same range again and it resumes.

A job decodes in chunks of up to 120 GB of stored states (`CUT_BUDGET`), and the bytes
do not depend on the budget. On the six trough slices of this sample (shards 516, 1033,
1689, 1760, 1789 and 1799, 241 to 3,254 residues on average), job 3882907 (code
`da5c1d7`) wrote the same tables at 40 and 120 GB, in 585 and 291 seconds (19,819 and
39,809 residues per second): 1.02 and 1.04 times faster at 241 and 438 residues, 1.87 to
2.23 times from 1,201 to 3,254, with 125 GB of the card at the peak. A cut keeps the
code, and with it the budget, it started with: a range of a cut begun at 40 GB (this
sample's lexico-93k cut, on code `84f99d7`) is resubmitted with that cut's `$CODE`.

```bash
sbatch $GPU -c 8 --mem=16G -t 02:00:00 $JOBS/lexicon_bank.sh $PY $CODE $SAMPLE \
  $LEX_PT $LEX_SHA lexico-93k $REV cut FIRST LAST
```

Between waves, when jobs stop for time or the hours drift from the plan, replan from the
records (a CPU job of seconds). It projects the shards not written yet through every
written shard's measured rate and the plan's slices, groups them into new ranges and
compares each range of the plan with what its written shards took
(`plan_ranges[].actual_over_projected`, and `plan_actual_over_projected` over all of
them); it prints the hours left and writes `replan-<run>.json` and `ranges-<run>.txt`
beside the plan. A shard whose job is still running has no record yet and is planned
again, so submit the new ranges once the running jobs have ended. A replan's record
can be the plan of the next one.

```bash
sbatch -c 1 --mem=2G -t 00:15:00 $JOBS/lexicon_bank.sh $PY $CODE $SAMPLE \
  $LEX_PT $LEX_SHA lexico-93k $REV replan $SAMPLE/lexicon/lexico-93k/pilot-<run>.json 50
```

## 6. The cut's manifest (one CPU job)

The cut alone, with every shard's sha256 and the counts of sequences, segments and
residues; the success line is `LEXICON_BANK_COMPLETE lexico-93k sha256 <sha>`.

```bash
sbatch -c 2 --mem=8G -t 00:30:00 $JOBS/lexicon_bank.sh $PY $CODE $SAMPLE \
  $LEX_PT $LEX_SHA lexico-93k $REV manifest $PARITY cut
```

## 7. The training pilot (one B200)

Ten minutes of training on the whole sample: the first ten minutes of a plan of
`PILOT_STEPS` steps, the held-out loss every minute and 20 steps profiled after the
first 11. The pilot's plan shapes its curve, not its rate: 100,000 steps (a warm-up of
3,000) unless the pretraining's size is already known. Read in
`$OWN/pretrained-uniref50/sample-<run>/own-encoder.json`:

- `load_seconds`, `corpus.segments`, `held_out_curve`, `gpu_peak_gb`;
- `progress.steps_per_minute`, the steps' own rate, from which `PLAN_STEPS` is chosen,
  and `progress.tokens` over `progress.steps`, the tokens a step reads;
- `jobs[0].draw_wait_seconds`, the seconds the steps waited for their draws (near 0
  when the four draw workers keep up with the card; on the desktop's CPU one worker
  draws about 30 of the photos' steps per second);
- `profile`: `wall_ms_per_step` against `card_ms_per_step` (a step whose time is mostly
  the card's is bound by the card, otherwise by the host); `profile-table.txt` beside
  the record lists the operators by their own time, and `profile-trace.json.gz` is the
  timeline (Perfetto reads it);
- `host_peak_gb`, the training process's peak. The log's peak memory adds the draw
  workers' resident sets, pages they share with the training process included (this
  cluster sums the processes' resident sets), so it overstates the job's memory: on
  the photos' cut each worker's resident set was 1 GB, of which 11 MB its own.

```bash
sbatch $GPU -c 16 --mem=64G -t 00:45:00 $JOBS/own_encoder_bank.sh $PY $CODE $SAMPLE \
  lexico-93k $OWN/pretrained-uniref50 $REV sample uniref50 PILOT_STEPS 10
```

## 8. The pretraining (one B200 job at a time)

`PLAN_STEPS` is the plan in steps, declared by the first job and kept by every job
that resumes it (a job with another plan, seed, corpus, lexicon or start is refused).
The learning rate and the target's momentum are functions of the step, so the encoder
of every step is regenerated from its record. It is chosen once, from the pilot: the
minutes of training the pretraining is given (`TRAINING_MINUTES`) times the pilot's
`progress.steps_per_minute`, rounded down to a thousand. This line gives it with the
tokens a step reads and the passes over the corpus's segments the plan makes:

```bash
$PY -c 'import json, sys; r = json.load(open(sys.argv[1])); p = r["progress"]; steps = int(float(sys.argv[2]) * p["steps_per_minute"]) // 1000 * 1000; per_step = p["tokens"] / p["steps"]; print("PLAN_STEPS", steps, "tokens per step", round(per_step), "passes", round(steps * per_step / r["corpus"]["segments"], 2))' \
  $OWN/pretrained-uniref50/sample-<run>/own-encoder.json TRAINING_MINUTES
```

`WALL_MINUTES` is each job's limit: 120 minus three times the pilot's load and tail
(load 5 minutes and tail 2 give 99); the plan takes about `PLAN_STEPS /
(steps_per_minute * WALL_MINUTES)` jobs, and one more for the held-out losses and the
saves. `MEM` is the pilot's `host_peak_gb` times 1.5 (the draw workers' own pages are
a few megabytes each). Submit the same command again after each job: exit 4 means
stopped (the state is saved every 20 minutes, at `WALL_MINUTES` and at the time
limit's SIGTERM, and the job submitted again takes the next step of the same plan),
exit 0 that the plan is spent and the record final. Exit 143 is a SIGTERM that came
while the job loaded its corpus or wrote its files, outside the steps: submit the same
command again too, and it resumes from the last saved state (the weights and the
record are written whole, so a killed job never leaves half of either).

```bash
sbatch $GPU -c 16 --mem=MEM -t 02:00:00 $JOBS/own_encoder_bank.sh $PY $CODE $SAMPLE \
  lexico-93k $OWN/pretrained-uniref50 $REV train uniref50 PLAN_STEPS WALL_MINUTES
```

`own-encoder.json` names the corpus (`uniref50`, the sample's seed and lists' sha256),
the lexicon's sha256, the plan, every job in `jobs` (its steps, their seconds, the
seconds they waited for their draws) and the held-out curve point by point with the
job that measured it.

## 9. The fine-tune, only if needed (photos' bank)

The members of photos 160, 177, 194 and 211, as the photos' bank read them (each
photo checked against the bank's `prepare.json`):

```bash
$PY - > $OWN/members-160-211.txt <<'EOF'
import hashlib, json
import pyarrow.parquet as pq
bank = "/mnt/home/users/bio_364_csic/fmperez/fscratch/protea-emb/bank"
want = {p["cut_release"]: p["manifest_sha256"] for p in json.load(open(f"{bank}/prepare.json"))["photos"]}
md5s = set()
for cut in (160, 177, 194, 211):
    photo = f"/mnt/home/users/bio_364_csic/fmperez/fscratch/fotos/{cut}/foto-4a052d2-160549"
    assert hashlib.sha256(open(f"{photo}/photo.json", "rb").read()).hexdigest() == want[cut], cut
    members = set(pq.read_table(f"{photo}/members.parquet", columns=["accession"])["accession"].to_pylist())
    for name in ("sequences", "unreviewed_sequences"):
        table = pq.read_table(f"{photo}/{name}.parquet", columns=["accession", "md5"])
        pairs = zip(table["accession"].to_pylist(), table["md5"].to_pylist())
        md5s |= {md5 for accession, md5 in pairs if accession in members}
print("\n".join(sorted(md5s)))
EOF
```

Then a pilot and the fine-tune itself, from the complete pretrained encoder, which
must have read the same lexicon's themes (both cuts are lexico-93k's); its weights are
a configuration of their own, whose record's `initial_encoder` names the pretrained
one and the corpus it was pretrained on. The laboratory's plan was 55 minutes: the
fine-tune's `PLAN_STEPS` is 55 times its pilot's `progress.steps_per_minute`, rounded
down to a thousand (the line of section 8 with `TRAINING_MINUTES` 55), and its
`PILOT_STEPS` a guess of it.

```bash
sbatch $GPU -c 16 --mem=16G -t 00:30:00 $JOBS/own_encoder_bank.sh $PY $CODE $BANK \
  lexico-93k $OWN/fine-tuned-211 $REV sample $OWN/members-160-211.txt PILOT_STEPS 10 $OWN/pretrained-uniref50
sbatch $GPU -c 16 --mem=MEM -t 01:15:00 $JOBS/own_encoder_bank.sh $PY $CODE $BANK \
  lexico-93k $OWN/fine-tuned-211 $REV train $OWN/members-160-211.txt PLAN_STEPS 65 $OWN/pretrained-uniref50
```

## 10. The vectors (photos' bank, either encoder)

One shard first, then the rest; the job that leaves no shard missing writes
`bank-<config>.json`. `ENC` is `$OWN/pretrained-uniref50` or `$OWN/fine-tuned-211`,
`SHA` its `encoder.sha256`.

```bash
sbatch $GPU -c 8 --mem=16G -t 00:15:00 $JOBS/own_encoder_bank.sh $PY $CODE $BANK \
  lexico-93k ENC $REV vectors SHA 0 0
```

Then shards 1 to 156, the rest of the photos' bank, one job at a time. A job stops
starting shards after 55 minutes (`STOP_AFTER`, 3,300 s) and exits 4 when shards are
left: submit the same command again (143, the time limit's signal, the same), and it
skips the shards done. The job that leaves no shard missing writes the manifest and
exits 0, or 3 when it is refused (the reasons are in its `refusals`).

```bash
sbatch $GPU -c 8 --mem=16G -t 01:15:00 $JOBS/own_encoder_bank.sh $PY $CODE $BANK \
  lexico-93k ENC $REV vectors SHA 1 156
```

## 11. Fetch, register and load (the server)

The configuration's id is derived from the weights' sha256; it names the manifest and
the vectors' folder:

```bash
CONFIG=$(PYTHONPATH=$CODE $PY -c 'import sys; from protea.core.own_encoder import configuration_id; print(configuration_id(sys.argv[1]))' SHA)
```

On the server (with the values of the first section and `CONFIG` set in its shell),
fetch the manifest, the vectors and the encoder's training record into the server's
copy of the photos' bank (`SERVER_BANK`), and check that the record is the one the
manifest names (`own_encoder.training_record_sha256`, the two lines must agree):

```bash
rsync -a picasso:$BANK/bank-$CONFIG.json $SERVER_BANK/
rsync -a picasso:$BANK/vectors/$CONFIG/ $SERVER_BANK/vectors/$CONFIG/
rsync -a picasso:ENC/own-encoder.json ./own-encoder.json
sha256sum own-encoder.json
python -c 'import json, sys; print(json.load(open(sys.argv[1]))["own_encoder"]["training_record_sha256"])' $SERVER_BANK/bank-$CONFIG.json
```

Register the configuration (an operator's `POST /embeddings/configs`) with the body
`protea.core.own_encoder.configuration` returns for the weights' sha256 and that
record: backend `own-encoder`, kind `pretrained`, no training release (the encoder
fits no annotation). The platform derives the same id, `CONFIG`.

```bash
python -c 'import json, sys; from protea.core.own_encoder import configuration; r = json.load(open(sys.argv[1])); print(json.dumps(configuration(r["encoder"]["sha256"], r)))' own-encoder.json > configuration.json
```

Then run `load_embedding_bank` with `bank_dir` `SERVER_BANK`, `embedding_config_id`
`CONFIG` and `manifest_sha256` the sha256 of `$SERVER_BANK/bank-$CONFIG.json`. It
verifies the manifest, the configuration's recipe, the photos, every shard and the
population before it writes, then loads shard by shard and can be rerun.

## 12. The 20 % lexicon comparison (two encoders on the nested sample)

Whether lexico-final also gets a full cut (about 63 B200 hours) is decided by two
encoders trained on the nested 20 % sample, one per lexicon, and read downstream: each
writes its vectors over the photos' bank (section 10; the photos' bank holds both
lexicons' cuts, and the vectors pass refuses an encoder of another lexicon's themes) and
the two are read on the toy windows as the literature ladder reads `jepa-segments`
(rung 12b). Their held-out losses are not compared: each encoder predicts its own
lexicon's themes, so the two losses are not on one scale.

The nested sample `$NESTED` (job 3873533, `prepare.json` sha256 `df34aa53...`) holds the
same 2,000 held-out representatives as `$SAMPLE` and 10,724,771 of its training ones:
10,726,771 sequences in 362 shards. lexico-final has cut it (manifest sha256
`7362ec58...`); lexico-93k has cut only `$SAMPLE` (manifest sha256 `23c556c5...`), and
its 20 % training reads that cut, given as `PARENT_BANK_DIR`, the last argument of
`sample` and `train` (after `none`: no pretrained start). The training first checks that
`$NESTED`'s sample is nested in `$SAMPLE`'s: the same release, lines, rule and seed, the
same held-out file, and every training accession in the full training list, streamed
(refused with exit 2, before the encoder's folder is touched, otherwise). It then reads
from the full cut only the nested population's sequences, in the nested population's
own order, and refuses a sequence without a row there: its corpus is the one a lexico-93k
cut of the nested population would give, except that each row comes from the cut of the
full population. The decoder's bytes depend on how sequences are batched (job 3872903),
so a row may differ at rounding level from a cut of the nested population alone; that
asymmetry is part of the comparison. The record names the cut it read in
`lexicon.bank_manifest_sha256` and `uniref50.parent_cut` (the cut's folder and manifest
sha256, `$SAMPLE`'s `prepare.json` sha256 and its sequences), beside the nested sample's
own declaration (`uniref50.training`, `uniref50.prepare_sha256`); the photos' bank its
vectors make copies that block.

```bash
NESTED=/mnt/home/users/bio_364_csic/fmperez/fscratch/protea-emb/uniref50-2022_03-seed0-nested-10724771
sha256sum $SAMPLE/lexicon/lexico-93k/lexicon-bank.json $NESTED/lexicon/lexico-final/lexicon-bank.json
```

The pilots, one per lexicon, as in section 7. Every lexico-93k job start reads the whole
full cut (1,808 shards, about 5 GB) and hashes and streams the full training list (1 GB),
so its pilot's `load_seconds` and `host_peak_gb` are its own:

```bash
sbatch $GPU -c 16 --mem=64G -t 00:45:00 $JOBS/own_encoder_bank.sh $PY $CODE $NESTED \
  lexico-93k $OWN/pretrained-nested-10724771-lexico-93k $REV sample uniref50 PILOT_STEPS 10 none $SAMPLE
sbatch $GPU -c 16 --mem=64G -t 00:45:00 $JOBS/own_encoder_bank.sh $PY $CODE $NESTED \
  lexico-final $OWN/pretrained-nested-10724771-lexico-final $REV sample uniref50 PILOT_STEPS 10
```

Then one `PLAN_STEPS` for both, from the slower pilot's `progress.steps_per_minute` (the
line of section 8), with the same seed and tokens per step: the two encoders take the
same number of steps, each of 8,192 segment tokens, over the same population and the
same held-out sample. A step holds as many proteins as its tokens reach, so how often a
protein is drawn follows its lexicon's segments per protein, and the proteins with a
single segment (which never train) are each lexicon's own; the line of section 8 gives
each corpus's passes. `WALL_MINUTES` and `MEM` come from each encoder's own pilot.

```bash
sbatch $GPU -c 16 --mem=MEM -t 02:00:00 $JOBS/own_encoder_bank.sh $PY $CODE $NESTED \
  lexico-93k $OWN/pretrained-nested-10724771-lexico-93k $REV train uniref50 PLAN_STEPS WALL_MINUTES none $SAMPLE
sbatch $GPU -c 16 --mem=MEM -t 02:00:00 $JOBS/own_encoder_bank.sh $PY $CODE $NESTED \
  lexico-final $OWN/pretrained-nested-10724771-lexico-final $REV train uniref50 PLAN_STEPS WALL_MINUTES
```

Each is submitted again after it stops, as in section 8. Then each encoder's vectors
over the photos' bank (section 10, with its own lexicon's name and `ENC` its folder) and
their registration and load (section 11).

## 13. The residue variants (one A100 per pilot)

A training names a declared variant as the last argument of `train` or `sample`, after
`INITIAL_ENCODER_DIR` and `PARENT_BANK_DIR` (each the word `none` when absent):

- `segments`: the laboratory's arm (the default; its records state no variant);
- `segments-with-residues`: each segment's token adds a summary of its own residues, one
  contiguous span of a visible segment's residues is hidden from the context side (always
  in a one-segment protein, so every protein trains), and a bank vector is the mean over
  all of a protein's segments, read in runs of 64;
- `segments-with-residues-and-spread`: the same, with a variance hinge (weight 0.1) and a
  covariance penalty (weight 0.004) on each step's protein vectors and a target momentum
  rising from 0.996 to 0.999.

A residue variant reads every sequence's residues from the `sequences.parquet` of the
population its cut was made over (about 15.2 GB of codes for the full UniRef50 sample, in
one buffer the draw workers share), checked once against the cut manifest. The vectors
pass reads them from the photos' bank. Each held-out point records the probe's spread,
participation ratio, mean unit vector norm and repeated share in `metrics.jsonl`.

    sbatch -p gpu_partition --gres=gpu:1 --constraint=a100 -c 16 --mem=64G -t 00:30:00 \
      own_encoder_bank.sh PY CODE SAMPLE lexico-93k OUT REV sample uniref50 PLAN_STEPS 10 \
      none none segments-with-residues

## 14. Hard negatives for the homologous pairs (one B200)

The variant `segments-with-residues-learned-summary-and-homologous-pairs-and-hard-negatives`
continues a complete `segments-with-residues-learned-summary-and-homologous-pairs` encoder,
every weight loaded (it refuses to start without one), with the same plan, and adds to the
pairs' contrastive loss the hard negatives mined for its pairs file. An anchor is a side of a
pair whose identity band starts at 0.5, and its partners are the other sides of its pairs of
those bands. Its negatives are up to four sequences cut into exactly its theme sequence that
no known search joins to the anchor or to any partner, and whose global identity to each of
them is below 0.3. The band is the pair search's local identity (MMseqs2's `fident`) and the
ceiling the platform's global alignment (`compute_nw`): two measures, so a pair of the 0.5
band is not always above 0.3 in global identity. An anchor with a partner outside the
population (a UniRef50 side, whose sequence the mining does not read) gets none. Each step's
pairs of those bands draw up to two negatives from the union of their sides' (each one once),
so every negative a pair draws was checked against both of its sides.

The negatives are mined where the platform runs, since the aligner (parasail) is not on the
compute nodes. The member list and at least one further search are required. The run below
took 322 s on eight processes of the desktop (7 GB at its peak) and wrote the parquet and its
record (the rule, every input's sha256, the counts and the code's revision) side by side:

```bash
python -m protea.core.own_encoder.hard_negative_mining \
  --pairs pairs-photo-211-members-and-uniref50-10000.parquet \
  --bank PHOTOS_BANK --lexicon lexico-93k --members photo-211-members.md5 \
  --homologs HOMOLOGY_TABLE_211/hits.parquet --workers 8 \
  --out hard-negatives-clear-of-both-sides-of-pairs-photo-211-members-and-uniref50-10000.parquet
```

Of the 360,618 anchors, 4,116 have a partner outside the population. The file holds 440,146
negatives of 130,111 anchors (95,661 with all four), at a median global identity of 0.161 to
their anchor. Among the candidates below 0.3 to their anchor, a known pair joined 60,658 to a
partner and 19,388 reached 0.3 to one (5,461,703 distinct alignments to a partner), so none
of them was kept. The same command with six processes writes the same file.

Both files then go beside the pairs file on the cluster. A training refuses a parquet that is
not the file its record describes, and one mined by another rule, for another pairs file,
other bands or another lexicon's cut, or without a member list or a further search:

```bash
rsync -a hard-negatives-clear-of-both-sides-of-pairs-photo-211-members-and-uniref50-10000.parquet \
  hard-negatives-clear-of-both-sides-of-pairs-photo-211-members-and-uniref50-10000.json \
  picasso:/mnt/home/users/bio_364_csic/fmperez/fscratch/protea-emb/homolog-pairs/
```

With the values of the first section, the start (`START`, the complete summary-and-pairs
encoder's folder), the pairs, their pair bank (the photos' bank, as the start had) and the
negatives:

```bash
START=$OWN/segments-with-residues-learned-summary-and-homologous-pairs-from-longer-segments-with-residues-138000-21500
PAIRS=/mnt/home/users/bio_364_csic/fmperez/fscratch/protea-emb/homolog-pairs/pairs-photo-211-members-and-uniref50-10000.parquet
HARD=${PAIRS%/*}/hard-negatives-clear-of-both-sides-of-pairs-photo-211-members-and-uniref50-10000.parquet
VARIANT=segments-with-residues-learned-summary-and-homologous-pairs-and-hard-negatives
OUT=$OWN/$VARIANT-clear-of-both-sides-from-summary-and-pairs-21500   # the start: a summary-and-pairs encoder of 21,500 steps
```

An earlier mining checked each negative against its anchor alone
(`hard-negatives-of-pairs-photo-211-members-and-uniref50-10000`); the encoder refined with it
is in `$OWN/$VARIANT-from-summary-and-pairs-21500`. That record names no `checked_against`,
so a training of a later revision refuses the file: a job of that training is submitted again
with the `$CODE` and `$REV` it started with.

The pilot, ten minutes of the start's plan of 21,500 steps (section 7 reads its record):

```bash
sbatch $GPU -c 16 --mem=64G -t 00:30:00 $JOBS/own_encoder_bank.sh $PY $CODE $SAMPLE \
  lexico-93k $OUT $REV sample uniref50 21500 10 $START none $VARIANT $PAIRS $BANK $HARD
```

The training is the start's whole plan, 21,500 steps, and never fewer: the learning rate's
and the target's momentum's schedules follow the plan. The start's own plan took 5,174 s of
steps on an A100 (249.3 steps a minute), its load 219 s, and its host peak was 29.5 GB, so
one job of 100 minutes is expected to hold it. When the pilot's
`progress.steps_per_minute` times 95 is below 21,500, give the job more time (a longer `-t`,
with `WALL_MINUTES`, here 100, still 20 minutes under it), or let it stop for time (exit 4)
and submit the same command again by hand: it resumes the same plan at its next step (no
dependency chain).

```bash
sbatch $GPU -c 16 --mem=64G -t 02:00:00 $JOBS/own_encoder_bank.sh $PY $CODE $SAMPLE \
  lexico-93k $OUT $REV train uniref50 21500 100 $START none $VARIANT $PAIRS $BANK $HARD
```

The record's `hard_negatives` block names the file, its sha256, its mining record and what
was read (`usable`, `anchors_with_a_usable_negative`, `eligible_pairs_with_a_negative`,
`negatives_not_found`); every 50th step's line of `metrics.jsonl` gives its
`hard_negatives` and `hard_negative_gap` beside `pair_top1`, the top-1 among the pairs alone,
as the start's. A control that separates the negatives from the extra steps continues the
start with the pairs alone for the same plan: the same two commands without `$HARD`, after

```bash
VARIANT=segments-with-residues-learned-summary-and-homologous-pairs
OUT=$OWN/$VARIANT-from-summary-and-pairs-21500   # the variant may continue an encoder of its own
```

It reads no negatives, so one control serves every mining. Then the vectors of each encoder,
one job (the start's 157 shards took 197 s on an A100 at a 1.8 GB peak), and sections 10 and
11 with `ENC=$OUT`:

```bash
sbatch $GPU -c 8 --mem=24G -t 00:20:00 $JOBS/own_encoder_bank.sh $PY $CODE $BANK \
  lexico-93k $OUT $REV vectors SHA 0 156
```
