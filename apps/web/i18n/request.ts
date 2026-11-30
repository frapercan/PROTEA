import { getRequestConfig } from "next-intl/server";
import { routing } from "./routing";

export default getRequestConfig(async ({ requestLocale }) => {
  let locale = await requestLocale;
  if (!locale || !routing.locales.includes(locale as any)) {
    locale = routing.defaultLocale;
  }
  // The semantic model's labels, generated per locale from the platform's pinned copy
  // (scripts/build_model_labels.py), join the catalogue as the `model` namespace: a
  // concept's label is `model.<concept id>`.
  const catalogue = (await import(`../messages/${locale}.json`)).default;
  const model = (await import(`../messages/model/${locale}.json`)).default;
  return {
    locale,
    messages: { ...catalogue, model },
  };
});
