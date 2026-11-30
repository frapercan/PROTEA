// What a prediction set was produced with, as GET /receipts/prediction-set/{id} says it.
//
// The receipt joins the set's own record to the names behind its identifiers:
// the embedding configuration a neighbour search read, or the method row that
// produced the set (ADR-D60), the donors it could read and the run that wrote it.
// A field the record does not carry comes back null and is shown as not recorded.

import type { PanelArm } from "@/lib/windowPanel";

export type Receipt = {
  prediction_set_id: string;
  has_receipt: boolean;
  /** The embedding configuration the set's search read; every field null for a method's set. */
  model: { name?: string | null; display_name: string | null; family: string | null; pooling: string | null; max_length: number | null };
  /** The method row that produced the set; null for a neighbour search and for sets older than methods. */
  method?: {
    id: string;
    family: string | null;
    code: string | null;
    instance_release: number | null;
    runtime: string | null;
    explains: boolean | null;
  } | null;
  search: {
    /** The set's limit per entry: the neighbours its search returned. A method's set records its own cap here. */
    neighbours: number | null;
    /**
     * What a scored set read of them, as its scoring recorded it: the first
     * `max_k_position` neighbours or the first `max_sequence_rank` distinct
     * sequences, and donors at most `max_distance` away. Null for a set that was
     * not scored, which read what its search returned; absent on older receipts.
     */
    scoring_depth?: {
      max_k_position?: number | null;
      max_sequence_rank?: number | null;
      max_distance?: number | null;
    } | null;
    metric: string | null;
    backend: string | null;
    distance_threshold: number | null;
    aspect_separated: boolean | null;
    /** Whether the query was excluded from its own neighbourhood; absent on older receipts. */
    exclude_self_neighbour?: boolean | null;
    /** The rule it left by, when the run named one; absent when the run left it to the flag. */
    self_exclusion?: string | null;
    /** The space the search ran in: the transform and the statistics row that defines it.
     *  Absent when it ran in the configuration's own space, as on every older receipt. */
    search_space?: PanelArm["search_space"];
  };
  donors: {
    bank_release: string | null;
    bank_published_at: string | null;
    regime: string;
    evidence_codes: string[] | null;
    /** The declared set of photo members the donors were restricted to; absent on older receipts. */
    donor_set_id?: string | null;
    /** The evidence channels a donation could come through; absent on older receipts. */
    evidence_channels?: string[] | null;
  };
  /** What the nearest-neighbour arm sweep declared on the job (its step, window and scorer); null without one. */
  campaign: { rung: string | null; window: string | null; scorer: string | null } | null;
  run: {
    /**
     * False on evidence of a partial run, true on evidence of a whole one, null
     * when the record cannot tell (no job is linked, for one: unattributed,
     * which is not unfinished). A set derived from another (a scored set, an
     * applied calibration) is as complete as the runs it was derived from.
     */
    finished: boolean | null;
    /** The job the answer rests on: the first that stopped short, else the set's own. */
    status: string | null;
    batches_done: number | null;
    batches_total: number | null;
    /** Its child jobs, and how many succeeded; absent on older receipts. */
    child_jobs?: number | null;
    child_jobs_succeeded?: number | null;
    job_id?: string | null;
    /** The set that job wrote: this set, or one this set was derived from. */
    prediction_set_id?: string | null;
  };
  job_id: string | null;
};

/** Whether the set came from a neighbour search, whose receipt names a model and a search. */
export function searchedNeighbours(r: Receipt): boolean {
  return !!(r.model.name ?? r.model.display_name);
}

/** Whether the receipt records a donor policy of its own: a donor set, channels or evidence codes. */
export function recordsDonorPolicy(r: Receipt): boolean {
  return !!(r.donors.donor_set_id || r.donors.evidence_channels?.length || r.donors.evidence_codes?.length);
}
