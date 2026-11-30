/**
 * Whether this browser has read and accepted the usage policy.
 *
 * One key and one event, shared by the notice (components/UsagePolicyModal.tsx)
 * and the annotation form, which takes the acceptance when a sequence is
 * submitted: the notice hides as soon as either records it. Storage can be
 * unavailable (a private window, blocked site data), so every access is guarded
 * and a failure reads as "not accepted", which only means the notice shows.
 */

/** Kept from the forced gate this notice replaces, so a visitor who accepted it is not asked again. */
export const POLICY_STORAGE_KEY = "protea_policy_accepted_v2";

/** Fired on the window when the policy is accepted anywhere on the page. */
export const POLICY_ACCEPTED_EVENT = "protea:usage-policy-accepted";

export function policyAccepted(): boolean {
  try {
    return Boolean(window.localStorage.getItem(POLICY_STORAGE_KEY));
  } catch {
    return false;
  }
}

export function acceptPolicy(): void {
  try {
    window.localStorage.setItem(POLICY_STORAGE_KEY, "1");
  } catch {
    // Not stored; the notice will show again on the next visit, which is harmless.
  }
  window.dispatchEvent(new Event(POLICY_ACCEPTED_EVENT));
}
