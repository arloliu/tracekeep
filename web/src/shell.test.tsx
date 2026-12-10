import { Code, ConnectError } from "@connectrpc/connect";
import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, expect, test, vi } from "vitest";

import { whenUnauthenticated } from "@/auth";
import { formatTime } from "@/time";
import { json, renderApp, stubFetch, viewer } from "@/test/render";

beforeEach(() => {
  localStorage.clear();
});

test("signed out, the sign-in page starts a login returning to the page", async () => {
  stubFetch({ "/auth/me": () => new Response("not signed in", { status: 401 }) });
  renderApp("/records?equipment=T-1");
  const link = await screen.findByRole("link", { name: "Sign in" });
  expect(link).toHaveAttribute("href", "/auth/login?return=%2Frecords%3Fequipment%3DT-1");
});

test("a host without sign-in says so, with nothing to sign in to", async () => {
  stubFetch({ "/auth/me": () => new Response("not found", { status: 404 }) });
  renderApp("/");
  expect(await screen.findByText("People's sign-in is not configured on this host.")).toBeInTheDocument();
  expect(screen.queryByRole("link", { name: "Sign in" })).not.toBeInTheDocument();
});

test("navigation shows what the roles admit", async () => {
  stubFetch({ "/auth/me": () => json({ subject: "bob", roles: ["exporter"], expiry: "2099-01-01T00:00:00Z" }) });
  renderApp("/");
  expect(await screen.findByRole("link", { name: "Exports" })).toBeInTheDocument();
  expect(screen.queryByRole("link", { name: "Records" })).not.toBeInTheDocument();
  expect(screen.getByText("This page needs the viewer role. Ask an administrator to grant it.")).toBeInTheDocument();
});

test("sign-out posts to /auth/logout and shows the sign-in page", async () => {
  const calls = stubFetch({ "/auth/logout": () => new Response(null, { status: 204 }) });
  renderApp("/");
  await userEvent.click(await screen.findByRole("button", { name: "Sign out" }));
  expect(await screen.findByRole("link", { name: "Sign in" })).toBeInTheDocument();
  expect(calls).toContainEqual({ url: "/auth/logout", method: "POST" });
});

test("an operation answering unauthenticated returns to the sign-in page", async () => {
  let signedIn = true;
  stubFetch({ "/auth/me": () => (signedIn ? json({ subject: "alice", roles: ["viewer"], expiry: "2099-01-01T00:00:00Z" }) : new Response(null, { status: 401 })) });
  const { client } = renderApp("/");
  await screen.findByRole("button", { name: "Sign out" });
  signedIn = false;
  whenUnauthenticated(client, new ConnectError("session", Code.Unauthenticated));
  expect(await screen.findByRole("link", { name: "Sign in" })).toBeInTheDocument();
  whenUnauthenticated(client, new ConnectError("roles", Code.PermissionDenied)); // no effect beyond the page's own note
});

test("a session reaching its expiry returns to the sign-in page", async () => {
  let me = 0;
  stubFetch({
    "/auth/me": () =>
      ++me === 1 ? json({ subject: "alice", roles: ["viewer"], expiry: new Date(Date.now() + 50).toISOString() }) : new Response(null, { status: 401 }),
  });
  renderApp("/");
  await screen.findByRole("button", { name: "Sign out" });
  await waitFor(() => expect(screen.getByRole("link", { name: "Sign in" })).toBeInTheDocument());
});

test("the zone switch shows UTC and is remembered", async () => {
  stubFetch();
  renderApp("/");
  const zone = await screen.findByRole("group", { name: "Time zone" });
  expect(within(zone).getByRole("button", { name: /^Local \([+-]\d\d:\d\d\)$/ })).toHaveAttribute("aria-pressed", "true");
  await userEvent.click(within(zone).getByRole("button", { name: "UTC" }));
  expect(within(zone).getByRole("button", { name: "UTC" })).toHaveAttribute("aria-pressed", "true");
  expect(localStorage.getItem("tracekeep.zone")).toBe("utc");
  const d = new Date(Date.UTC(2026, 9, 31, 1, 2, 3, 45));
  expect(formatTime(d, "utc")).toBe("2026-10-31 01:02:03.045 UTC");
  expect(formatTime(d, "local")).toMatch(/^2026-10-3\d \d\d:02:03\.045 [+-]\d\d:\d\d$/);
});

test("a session far from its expiry is not asked again", async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  const calls = stubFetch();
  renderApp("/");
  await screen.findByRole("button", { name: "Sign out" });
  await vi.advanceTimersByTimeAsync(24 * 3_600_000);
  expect(calls.filter((c) => c.url === "/auth/me")).toHaveLength(1);
  vi.useRealTimers();
});

test("a session no role maps is signed in and admitted to nothing", async () => {
  stubFetch({ "/auth/me": () => json({ subject: "carol", roles: null, expiry: "2099-01-01T00:00:00Z" }) });
  renderApp("/");
  expect(await screen.findByText("This page needs the viewer role. Ask an administrator to grant it.")).toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Sign out" })).toBeInTheDocument();
  expect(screen.queryByRole("link", { name: "Records" })).not.toBeInTheDocument();
});

test.each([403, 401, 502])("a sign-out answered %i says so and keeps the page signed in", async (status) => {
  stubFetch({ "/auth/logout": () => new Response("refused", { status }) });
  renderApp("/");
  await userEvent.click(await screen.findByRole("button", { name: "Sign out" }));
  expect(await screen.findByRole("alert")).toHaveTextContent(`Sign-out failed (${String(status)}); you are still signed in.`);
  expect(screen.queryByRole("link", { name: "Sign in" })).not.toBeInTheDocument();
});

const href = (name: string) => new URL(screen.getByRole("link", { name }).getAttribute("href") ?? "", "https://h");

test("the header's links keep the equipment, the series and the window, the records link the records' own filters too", async () => {
  stubFetch();
  renderApp("/records?equipment=T-1&devices=%5B%22eq-a%22%5D&last=6h&messages=%5B%22S6F11%22%5D&capture=c-1");
  await screen.findByRole("link", { name: "Browser" });
  const browser = href("Browser");
  expect(browser.pathname).toBe("/");
  expect(Object.fromEntries(browser.searchParams)).toEqual({ equipment: "T-1", devices: '["eq-a"]', last: "6h" });
  expect(Object.fromEntries(href("tracekeep").searchParams)).toEqual({ equipment: "T-1", devices: '["eq-a"]', last: "6h" });
  expect(Object.fromEntries(href("Records").searchParams)).toEqual({ equipment: "T-1", devices: '["eq-a"]', last: "6h", messages: '["S6F11"]', capture: "c-1" });
});

test("a page without a selection, such as the exports, keeps the last one for the header's links", async () => {
  stubFetch({ "/auth/me": () => json({ ...viewer, roles: ["viewer", "exporter"] }) });
  const { router } = renderApp("/records?equipment=T-1&last=6h&messages=%5B%22S6F11%22%5D");
  await screen.findByRole("link", { name: "Exports" });
  await router.navigate({ to: "/" });
  await router.navigate({ to: "/exports" });
  await waitFor(() => { expect(router.state.location.pathname).toBe("/exports"); });
  expect(Object.fromEntries(href("Browser").searchParams)).toEqual({ equipment: "T-1", last: "6h" });
  expect(Object.fromEntries(href("Records").searchParams)).toEqual({ equipment: "T-1", last: "6h", messages: '["S6F11"]' });
  // Another equipment chosen drops the records' filters, which were the other's.
  await router.navigate({ to: "/", search: { equipment: "T-2" } });
  await router.navigate({ to: "/exports" });
  await waitFor(() => { expect(router.state.location.pathname).toBe("/exports"); });
  expect(Object.fromEntries(href("Records").searchParams)).toEqual({ equipment: "T-2" });
  // Coming back to the first equipment does not bring its old filters back.
  await router.navigate({ to: "/", search: { equipment: "T-1", last: "6h" } });
  await router.navigate({ to: "/exports" });
  await waitFor(() => { expect(router.state.location.pathname).toBe("/exports"); });
  expect(Object.fromEntries(href("Records").searchParams)).toEqual({ equipment: "T-1", last: "6h" });
});
