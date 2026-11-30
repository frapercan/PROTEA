// The nineteen arms of the literature ladder's first toy reading (stage S4, rungs 0 to 2b),
// as GET /v1/annotations/evaluation-sets/{id}/summary answered for the toy window 211 -> 227
// (evaluation set 25beb57a) on the development store on 2026-11-30. Each arm is named, in the
// comment above it, by the key the ladder's driver gave it (stages/s4_native_rungs.py, ARMS).
//
// The fields every one of them shares (no model, no scoring, no depth, read raw, fitted at
// its instance 211 and clean on the window) are written once, in `toyArm`; the cells are left
// out, since these arms are here for their names.

import type { PanelArm, SummaryResult } from "@/lib/windowPanel";

const REVIEWED_EXPERIMENTAL = { id: "371d7011-2c95-46ee-8b2c-bcccff3e99a9", name: "donors-reviewed-experimental-211-f697f6a9a9f8" };
const LEVEL_1 = { id: "111f2936-26bb-4914-aa99-98e2190a1ee7", name: "donors-level-1-experimental-211-68b541f2bc58" };
const LEVEL_2 = { id: "8032b6c4-59c0-4959-ac79-42b09400e6dd", name: "donors-level-2-experimental-or-reviewed-211-0192360d19e0" };
const LEVEL_3 = { id: "85d3d4db-9609-4f64-b85a-bc4a818e9155", name: "donors-level-3-plus-curated-inference-211-d0f54daf2399" };
const RECIPE_CHANNELS = ["truth", "curated", "phylogenetic", "orthology_electronic", "reviewed_field_electronic"];
/** A homology transfer leaves the target out of its own hits by accession. */
const BY_ACCESSION = { exclude_self: true, self_exclusion: "accession" };

function toyArm(id: string, predictionSetId: string, method: string, arm: Partial<PanelArm> = {}): SummaryResult {
  return {
    id,
    created_at: null,
    prediction_set_id: predictionSetId,
    job_id: null,
    arm: {
      model: null,
      embedding_config_id: null,
      scoring: null,
      method,
      depth: null,
      exclude_self: null,
      self_exclusion: null,
      donors: null,
      donor_set: null,
      evidence_channels: null,
      search_space: null,
      reading: "raw",
      leak: "clean",
      training_release: 211,
      ...arm,
    },
    cells: {},
    strata: null,
  };
}

export const LADDER_TOY_ARMS: SummaryResult[] = [
  // term-frequency-direct-reviewed-experimental
  toyArm("45aefbac-245c-4ffa-9945-35f191cd1381", "01649eb5-6cb2-4e90-bdd1-1792aa0676a3", "term-frequency-direct-reviewed-experimental-211"),
  // term-frequency-propagated
  toyArm("a3a756cf-7957-4cc4-9915-58e253407eec", "0dedb905-2779-41f4-a31b-076a56556b74", "term-frequency-propagated-reviewed-experimental-211"),
  // own-annotations-literal
  toyArm("39703c84-f579-4574-9911-78afc4f7c2a0", "bd358271-de50-4613-8d17-672237d2ae1c", "own-annotations-nonexp-lafa-211"),
  // own-annotations-recipe
  toyArm("03800bd7-2396-4ad8-a257-01912ef84af3", "c03b67da-c523-4a24-8537-9a8e0a39bbee", "own-annotations-recipe-channels-lafa-211"),
  // top-hit-identity-lafa-donors
  toyArm("1cd3cacb-8034-4cdb-9a5c-76b05d2b128f", "2914b65d-f169-4cf8-8244-530bb22ea5ca", "homology-top-hit-211", { ...BY_ACCESSION, donor_set: REVIEWED_EXPERIMENTAL, evidence_channels: ["truth"] }),
  // top-hit-identity-cafa5-donors
  toyArm("fa384f08-1550-444e-8c6d-582e32410bec", "219df4d8-8b8f-43a5-be82-270aa8ceead6", "homology-top-hit-211", { ...BY_ACCESSION, donor_set: LEVEL_1, evidence_channels: ["truth"] }),
  // homology-s1-level-1-truth
  toyArm("ad86f0f5-6076-4a6b-a4d8-cf6d196a730d", "848997a8-0f2b-456d-a10d-cf0ab590685d", "homology-bits-211", { ...BY_ACCESSION, donor_set: LEVEL_1, evidence_channels: ["truth"] }),
  // homology-s2-level-1-truth
  toyArm("ca27e009-020e-44c8-bf95-6e5190924cbc", "32942122-fdb3-426a-91c6-79657a90436e", "homology-bits-identity-211", { ...BY_ACCESSION, donor_set: LEVEL_1, evidence_channels: ["truth"] }),
  // homology-s2-same-aspect-level-1-truth
  toyArm("a5e95a77-1f99-488a-91a0-d379267d9e64", "aee361bb-f099-421b-97cf-00f7fccae540", "homology-bits-identity-same-aspect-211", { ...BY_ACCESSION, donor_set: LEVEL_1, evidence_channels: ["truth"] }),
  // homology-s2-top-100-level-1-truth
  toyArm("17b34971-329a-4f1c-84f8-610aeb98d8c8", "177847cd-cb90-43d7-9eab-05ae5ae9a844", "homology-bits-identity-top-100-211", { ...BY_ACCESSION, donor_set: LEVEL_1, evidence_channels: ["truth"] }),
  // homology-s2-level-1-recipe-channels
  toyArm("6864a338-9568-4745-80d2-4466cd519bc0", "166625c6-e24e-4f23-ab68-5e121b5ccdcf", "homology-bits-identity-211", { ...BY_ACCESSION, donor_set: LEVEL_1, evidence_channels: RECIPE_CHANNELS }),
  // homology-s2-level-2-recipe-channels
  toyArm("46c8d4f9-3d9d-4140-8694-924098ca3f51", "5b561d01-e0ff-46d0-84bc-d3cae505a2ca", "homology-bits-identity-211", { ...BY_ACCESSION, donor_set: LEVEL_2, evidence_channels: RECIPE_CHANNELS }),
  // homology-s2-level-3-recipe-channels
  toyArm("71052813-e7f7-49a6-acfa-855e2a7278d9", "de0bd9ec-c614-4cac-b3de-60f77fac377b", "homology-bits-identity-211", { ...BY_ACCESSION, donor_set: LEVEL_3, evidence_channels: RECIPE_CHANNELS }),
  // homology-s2-toy-recipe
  toyArm("8c9c55ac-2ff9-4f0b-b0b7-e01bd00ab6a5", "38db30d7-583a-49a0-b3c8-b294f8e39cc5", "homology-bits-identity-211", { ...BY_ACCESSION, evidence_channels: RECIPE_CHANNELS }),
  // homology-s2-channel-truth
  toyArm("028a9f96-6cd3-459f-966c-4100874e6b54", "e4371403-503a-4982-b3e3-a61042fa47b9", "homology-bits-identity-211", { ...BY_ACCESSION, evidence_channels: ["truth"] }),
  // homology-s2-channel-curated
  toyArm("2e41f1f5-60cc-4dd5-ac7a-14513329cd6b", "13bf24db-5a8d-43b6-93fa-26e176373bc4", "homology-bits-identity-211", { ...BY_ACCESSION, evidence_channels: ["curated"] }),
  // homology-s2-channel-phylogenetic
  toyArm("6b9a3c27-4387-4313-a14b-0f65d036d5da", "86916877-fdf7-41b8-92c4-616173a0cab2", "homology-bits-identity-211", { ...BY_ACCESSION, evidence_channels: ["phylogenetic"] }),
  // homology-s2-channel-orthology-electronic
  toyArm("1034eb35-96ab-46b5-a021-afa7dcad20f2", "53a7bbb2-32e0-436b-80ae-15a937f35df9", "homology-bits-identity-211", { ...BY_ACCESSION, evidence_channels: ["orthology_electronic"] }),
  // homology-s2-channel-reviewed-field-electronic
  toyArm("44d17a00-155c-4922-ad78-7c32529f3b4a", "f00ddb36-60e3-48fa-bd00-f11442893c01", "homology-bits-identity-211", { ...BY_ACCESSION, evidence_channels: ["reviewed_field_electronic"] }),
];
