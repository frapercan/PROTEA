// A new API key carries the role the admin page's dialog gave it.
//
// Found by the production session on 2026-11-30: the dialog offered viewer,
// operator and admin, but `createApiKey` left the role out of the request and
// the server's body had no field for it, so every key was born viewer and could
// not launch jobs, while the dialog's reveal printed the role that had been
// asked for. The dialog now sends the role and shows the one the server
// answers with; a role the server refuses leaves no key and says why.
//
// The server is a stubbed `fetch`, so what is checked is the request as it
// leaves the browser. Translations come from the real catalogue with a
// throwing `onError`, so a key the dialog asks for and the catalogue lacks
// fails here.

import { fireEvent, render, screen } from "@testing-library/react";
import { NextIntlClientProvider } from "next-intl";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import messages from "@/messages/en.json";
import { NewApiKeyDialog } from "@/components/NewApiKeyDialog";

type ReceivedRequest = { url: string; method: string; body: Record<string, unknown> };

const KEY_ID = "6f1c1f4e-2b7a-4f0e-9a51-3c2d1e0f9b8a";

/** Stub the server: record every request and answer with `status` and `answer(body)`. */
function serverAnswering(status: number, answer: (body: Record<string, unknown>) => unknown) {
  const received: ReceivedRequest[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: RequestInfo | URL, init?: RequestInit) => {
      const body = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
      received.push({ url: String(url), method: (init?.method ?? "GET").toUpperCase(), body });
      return new Response(JSON.stringify(answer(body)), {
        status,
        headers: { "Content-Type": status < 400 ? "application/json" : "application/problem+json" },
      });
    }),
  );
  return received;
}

/** The server's answer to a key it created: the role it stored, viewer when none was sent. */
function created(body: Record<string, unknown>) {
  return {
    id: KEY_ID,
    prefix: "abcdefgh",
    name: body.name,
    role: body.role ?? "viewer",
    key: "abcdefgh-the-rest-of-the-secret",
    created_at: "2026-11-30T05:00:00+00:00",
    revoked_at: null,
    last_used_at: null,
  };
}

function renderDialog() {
  const onMinted = vi.fn();
  render(
    <NextIntlClientProvider
      locale="en"
      messages={messages}
      onError={(e) => {
        throw e;
      }}
    >
      <NewApiKeyDialog open onClose={() => {}} onMinted={onMinted} />
    </NextIntlClientProvider>,
  );
  return onMinted;
}

/** Fill the name, pick a role by its label when one is given, and submit. */
function mint(name: string, roleLabel?: string) {
  fireEvent.change(screen.getByLabelText(/^Name/), { target: { value: name } });
  if (roleLabel) fireEvent.click(screen.getByRole("radio", { name: new RegExp(`^${roleLabel}`) }));
  fireEvent.click(screen.getByRole("button", { name: "Mint key" }));
}

/** The role the reveal prints next to the new key. */
function revealedRole(): string | null | undefined {
  return screen.getByText("Role", { selector: "dt" }).nextElementSibling?.textContent;
}

beforeEach(() => {
  vi.stubEnv("NEXT_PUBLIC_API_URL", "http://api.test");
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
});

describe("a new API key from the admin page", () => {
  it("is requested with the role the dialog chose, and shows the role the server gave it", async () => {
    const received = serverAnswering(201, created);
    const onMinted = renderDialog();

    mint("lab-runner", "Operator");

    await screen.findByText("Copy your new key");
    expect(received).toEqual([
      {
        url: "http://api.test/auth/api-keys",
        method: "POST",
        body: { name: "lab-runner", role: "operator" },
      },
    ]);
    expect(revealedRole()).toBe("operator");
    expect(onMinted).toHaveBeenCalledWith({ id: KEY_ID, name: "lab-runner", role: "operator" });
  });

  it("is requested as a viewer when no other role is chosen", async () => {
    const received = serverAnswering(201, created);
    renderDialog();

    mint("dashboard-reader");

    await screen.findByText("Copy your new key");
    expect(received.map((r) => r.body)).toEqual([{ name: "dashboard-reader", role: "viewer" }]);
    expect(revealedRole()).toBe("viewer");
  });

  it("shows no key, and says why, when the server refuses the role", async () => {
    serverAnswering(403, () => ({
      type: "/problems/forbidden",
      title: "Forbidden",
      status: 403,
      detail: "role 'operator' is insufficient (requires 'admin')",
    }));
    const onMinted = renderDialog();

    mint("lab-runner", "Admin");

    expect(await screen.findByText(/not permitted to do this/)).toBeInTheDocument();
    expect(screen.queryByText("Copy your new key")).toBeNull();
    expect(onMinted).not.toHaveBeenCalled();
  });
});
