// A compact row (a native method's score, read from prediction_score) has no
// neighbour: its ref_protein_accession is null. Nothing names one for it, and it is
// not counted as a donor.

import { render } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

vi.mock("next-intl", () => ({
  useLocale: () => "en",
  useTranslations: () => {
    const t = (key: string) => key;
    (t as unknown as { rich: unknown }).rich = (key: string) => key;
    return t;
  },
}));

vi.mock("next/link", () => ({
  default: ({ href, children }: { href: string; children?: React.ReactNode }) => (
    <a href={href}>{children}</a>
  ),
}));

import { PredictionTable } from "@/app/[locale]/instrument/functional-annotation/[id]/page";
import type { Prediction } from "@/lib/api";
import { donorsOf } from "@/lib/donorSimilarity";

const compact = {
  go_id: "GO:0003674",
  name: "molecular_function",
  aspect: "F",
  distance: null,
  ref_protein_accession: null,
  qualifier: null,
  evidence_code: null,
  identity_nw: null,
  identity_sw: null,
  method_score: 0.42,
  score: 0.42,
  explanation: null,
  explained_by: null,
  explanation_status: "not available: no explainer for this kind",
} as unknown as Prediction;

describe("a compact row", () => {
  it("is not a donor", () => {
    expect(donorsOf([compact])).toEqual([]);
  });

  it("renders without naming a neighbour", () => {
    const { container } = render(<PredictionTable preds={[compact]} knownByGoId={new Map()} />);
    expect(container.textContent ?? "").not.toContain("null");
  });
});
