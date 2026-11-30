"use client";

// The rung of the literature ladder a paired comparison was declared to belong to.
//
// compare_paired_panels records the declaration it was given before the read
// (protea.core.ladder_declaration): the rung, the role the comparison plays in
// it, the label that tells it from its siblings, and, where they apply, the
// stack version and the pick it confirms. The window page printed none of it, so
// a comparison of the ladder read as any other pair of arms. The chip names the
// rung as the semantic model does (its position, and its label from the `model`
// namespace, generated from the model), the role, the
// method axis the two arms were held to differ in, and the family of the rung's
// method; whether the role's verdict can adopt anything is said in its tooltip.

import { useTranslations } from "next-intl";
import { LADDER_STATUS } from "@/lib/ladderStatus";
import { ADOPTION_ROLES, COMPARISON_ROLES, inWords, type PairedComparison } from "@/lib/pairedComparison";

export function LadderDeclarationChip({ comparison }: { comparison: PairedComparison }) {
  const t = useTranslations("evaluation.paired");
  const tModel = useTranslations("model");
  const declared = comparison.ladder_declaration;
  if (!declared) return null;
  const rung = LADDER_STATUS.rungs.find((r) => r.concept === declared.rung);
  const name = rung ? tModel(rung.concept) : inWords(declared.rung);
  const role = declared.role ?? "";
  const roleWords = (COMPARISON_ROLES as readonly string[]).includes(role) ? t(`roles.${role}`) : inWords(role);
  const adopts = (ADOPTION_ROLES as readonly string[]).includes(role);
  const axis = comparison.method_axis;
  return (
    <span
      className="inline-flex max-w-full flex-wrap items-center gap-x-2 gap-y-0.5 rounded-md border border-indigo-200 bg-indigo-50 px-2 py-0.5 font-sans text-[10px] leading-snug text-indigo-950"
      title={adopts ? t("chip.adopts") : t("chip.decidesNothing")}
      data-testid="ladder-declaration"
    >
      <b>{rung ? t("chip.rung", { position: rung.position, name }) : name}</b>
      <span>
        {roleWords}
        {declared.label ? `: ${inWords(declared.label)}` : ""}
      </span>
      {declared.stack_version != null ? (
        <span>{t("chip.stackVersion", { version: declared.stack_version })}</span>
      ) : null}
      {axis ? (
        <span className="text-indigo-800">
          {axis.length ? t("chip.axis", { fields: axis.join(", ") }) : t("chip.heldStill")}
        </span>
      ) : null}
      {rung?.family ? <span className="text-indigo-800">{t("chip.family", { family: rung.family })}</span> : null}
    </span>
  );
}
