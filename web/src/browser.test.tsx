
import type { MessageInitShape } from "@bufbuild/protobuf";
import { timestampDate, timestampFromDate } from "@bufbuild/protobuf/wkt";
import { Code, ConnectError, type ConnectRouter } from "@connectrpc/connect";
import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, test, vi } from "vitest";

import { thinningText } from "@/browser";
import { MachineService, type DeviceSchema, type ListCapturesRequest, type ListDevicesRequest, type ListPacksRequest } from "@/gen/tracekeep/v1/machine_pb";
import { recentEquipment, validateSelector, windowOf } from "@/selector";
import { renderApp, stubFetch } from "@/test/render";
import { inputValue } from "@/time";

const capID = "0192f1a0-0000-7000-8000-000000000001";
const hour0 = new Date("2026-10-31T08:00:00Z");
const ts = (iso: string) => timestampFromDate(new Date(iso));

// asked records the requests the fake machine API received.
interface Asked {
  devices: ListDevicesRequest[];
  captures: ListCapturesRequest[];
  packs: ListPacksRequest[];
}

const twoDevices: MessageInitShape<typeof DeviceSchema>[] = [
  { name: "eq-a", source: "gw-a", openCaptures: 1n, overlap: true, lastRecord: ts("2026-10-31T08:30:00Z"), gap: false },
  { name: "eq-b", source: "gw-a", openCaptures: 0n },
];

function machine(asked: Asked, devices = twoDevices) {
  return (r: ConnectRouter) =>
    r.service(MachineService, {
      listDevices(req) {
        asked.devices.push(req);
        return { devices };
      },
      listCaptures(req) {
        asked.captures.push(req);
        return {
          captures: [
            {
              captureId: capID, state: "open", device: "eq-a", source: "gw-a", origin: ts("2026-10-31T07:00:00Z"),
              thinning: [{ stream: 6n, function: 11n, source: "every 10", keepEveryN: 10n }],
              unregistered: [{ end: ts("2026-10-31T07:00:00Z") }],
            },
          ],
        };
      },
      listPacks(req) {
        asked.packs.push(req);
        return {
          hours: [
            { hour: timestampFromDate(hour0), scopes: [{ captureId: capID, state: "sealed", packs: [{ packId: "p1", ranges: [{ seqFrom: 1n, seqTo: 40n }] }] }] },
            { hour: timestampFromDate(new Date(hour0.getTime() + 3_600_000)), noData: true, spanned: true },
            { hour: timestampFromDate(new Date(hour0.getTime() + 7_200_000)), evicted: [capID] },
          ],
          captures: [
            {
              capture: { captureId: capID, state: "open", device: "eq-a", source: "gw-a" },
              completeness: { frontier: 40n, gaps: [{ seqFrom: 12n, seqTo: 14n, start: ts("2026-10-31T08:10:00Z"), end: ts("2026-10-31T08:11:00Z") }], unknownTailFrom: 41n },
            },
          ],
        };
      },
    });
}

const fresh = (): Asked => ({ devices: [], captures: [], packs: [] });

beforeEach(() => {
  localStorage.clear();
  localStorage.setItem("tracekeep.zone", "utc");
  stubFetch();
});

test("an equipment ID typed opens its devices over the last hour and is remembered", async () => {
  const asked = fresh();
  const { router } = renderApp("/", machine(asked));
  await userEvent.type(await screen.findByLabelText("Equipment ID"), "T-1");
  const before = Date.now();
  await userEvent.click(screen.getByRole("button", { name: "Open" }));
  expect(await screen.findByRole("checkbox", { name: "Device eq-a" })).toBeInTheDocument();
  expect(router.state.location.search).toEqual({ equipment: "T-1", last: "1h" });
  const sel = asked.devices[0]?.selector;
  expect(sel?.equipmentId).toBe("T-1");
  expect(sel?.devices).toEqual([]);
  const span = Number((sel?.to?.seconds ?? 0n) - (sel?.from?.seconds ?? 0n));
  expect(span).toBe(3600);
  expect(Number(sel?.to?.seconds ?? 0n) * 1000).toBeGreaterThanOrEqual(Math.floor(before / 1000) * 1000);
  expect(recentEquipment()).toEqual(["T-1"]);
  expect(localStorage.getItem("tracekeep.equipment")).toBe('["T-1"]');
  expect(screen.getByText("overlap")).toBeInTheDocument();
  expect(asked.captures).toHaveLength(0); // no device or source selected yet
});

test("selecting a device lists its captures and their completeness by hour, with links into the records", async () => {
  const asked = fresh();
  const { router } = renderApp("/?equipment=T-1&last=6h", machine(asked));
  await userEvent.click(await screen.findByRole("checkbox", { name: "Device eq-a" }));
  await waitFor(() => { expect(router.state.location.search.devices).toEqual(["eq-a"]); });
  expect(await screen.findAllByTitle(capID)).toHaveLength(3); // its row, its completeness and its hours column, by its first eight characters
  expect(screen.getAllByRole("button", { name: `Copy ${capID}` })).toHaveLength(2);
  const sel = asked.captures[0]?.selector;
  expect(sel?.devices).toEqual(["eq-a"]);
  expect(sel?.sources).toEqual([]); // every source
  expect(Number((sel?.to?.seconds ?? 0n) - (sel?.from?.seconds ?? 0n))).toBe(6 * 3600);
  expect(asked.packs[0]?.selector?.devices).toEqual(["eq-a"]);

  expect(screen.getByText("S6F11 every 10")).toBeInTheDocument();
  expect(screen.getByText("open", { selector: "span" })).toBeInTheDocument(); // the unregistered interval's open start

  const records = screen.getByRole("link", { name: `Records of ${capID}` });
  const url = new URL(records.getAttribute("href") ?? "", "https://h");
  expect(url.pathname).toBe("/records");
  expect(validateSelector(Object.fromEntries([...url.searchParams].map(([k, v]) => [k, k === "devices" || k === "sources" ? JSON.parse(v) as unknown : v])))).toEqual({
    equipment: "T-1", devices: ["eq-a"], sources: ["gw-a"], capture: capID, from: sel?.from && timestampDate(sel.from).toISOString(), to: sel?.to && timestampDate(sel.to).toISOString(),
  });

  const hours = await screen.findByRole("table", { name: "Hours" });
  const first = within(hours).getByRole("link", { name: /2026-10-31 08:00:00.000 UTC/ });
  const hourURL = new URL(first.getAttribute("href") ?? "", "https://h");
  expect(hourURL.searchParams.get("from")).toBe("2026-10-31T08:00:00.000Z");
  expect(hourURL.searchParams.get("to")).toBe("2026-10-31T09:00:00.000Z");
  expect(hourURL.searchParams.get("capture")).toBeNull();
  expect(within(hours).getByText(/1 pack, seqs 1–40/)).toBeInTheDocument();
  expect(within(hours).getByText("no data within a capture's span")).toBeInTheDocument();
  expect(within(hours).getByText("evicted")).toBeInTheDocument();
  expect(screen.getByText(/seqs 12–14/)).toBeInTheDocument(); // the gap
  expect(screen.getByText("from seq 41")).toBeInTheDocument(); // the unknown tail
  // A capture's verdict comes first, what is missing before what is there, which is folded away.
  expect(screen.getByText("gaps 1 · unknown tail from seq 41")).toBeInTheDocument();
  expect(screen.getByText("What is there: frontier")).toBeInTheDocument();
  // A capture's cell links to that capture's records of the hour.
  const cellURL = new URL(within(hours).getByRole("link", { name: `Records of ${capID} in the hour` }).getAttribute("href") ?? "", "https://h");
  expect([cellURL.searchParams.get("capture"), cellURL.searchParams.get("from"), cellURL.searchParams.get("to")]).toEqual([capID, "2026-10-31T08:00:00.000Z", "2026-10-31T09:00:00.000Z"]);
  // Issues only leaves the hours with no data within a span and evicted, not the sealed one.
  await userEvent.click(screen.getByRole("checkbox", { name: /Hours with issues only/ }));
  expect(within(hours).getAllByRole("row")).toHaveLength(3); // the header and two hours
  expect(within(hours).queryByText(/1 pack, seqs 1–40/)).not.toBeInTheDocument();
  expect(screen.getByText("(2 of 3 shown)")).toBeInTheDocument();
});

// covered are the series rows the selection covers, as [device, source].
const covered = () =>
  within(screen.getByRole("table", { name: "Series" }))
    .getAllByRole("row")
    .filter((r) => within(r).queryByText("selected"))
    .map((r) => within(r).getAllByRole("cell").slice(1, 3).map((c) => c.textContent));

test("devices and sources are filtered independently, as the selector intersects them", async () => {
  const asked = fresh();
  const rows = [{ name: "eqp", source: "a" }, { name: "eqp", source: "b" }, { name: "tlp", source: "a" }, { name: "tlp", source: "b" }];
  const { router } = renderApp("/?equipment=T-1", machine(asked, rows));
  await userEvent.click(await screen.findByRole("checkbox", { name: "Device eqp" }));
  await userEvent.click(screen.getByRole("checkbox", { name: "Source b" }));
  await waitFor(() => { expect(router.state.location.search).toMatchObject({ devices: ["eqp"], sources: ["b"] }); });
  expect(covered()).toEqual([["eqp", "b"]]);
  await waitFor(() => { expect(asked.captures.at(-1)?.selector).toMatchObject({ devices: ["eqp"], sources: ["b"] }); });
  await waitFor(() => { expect(asked.packs.at(-1)?.selector).toMatchObject({ devices: ["eqp"], sources: ["b"] }); });

  await userEvent.click(screen.getByRole("checkbox", { name: "Device tlp" }));
  await waitFor(() => { expect(router.state.location.search).toMatchObject({ devices: ["eqp", "tlp"], sources: ["b"] }); });
  expect(covered()).toEqual([["eqp", "b"], ["tlp", "b"]]);
  await waitFor(() => { expect(asked.captures.at(-1)?.selector).toMatchObject({ devices: ["eqp", "tlp"], sources: ["b"] }); });
  await waitFor(() => { expect(asked.packs.at(-1)?.selector).toMatchObject({ devices: ["eqp", "tlp"], sources: ["b"] }); });

  await userEvent.click(screen.getByRole("checkbox", { name: "Device eqp" }));
  await waitFor(() => { expect(router.state.location.search).toMatchObject({ devices: ["tlp"], sources: ["b"] }); });
  expect(covered()).toEqual([["tlp", "b"]]);
  await waitFor(() => { expect(asked.captures.at(-1)?.selector).toMatchObject({ devices: ["tlp"], sources: ["b"] }); });
  expect(screen.getByRole("checkbox", { name: "Device eqp" })).not.toBeChecked();
  expect(screen.getByRole("checkbox", { name: "Source a" })).not.toBeChecked();

  await userEvent.click(screen.getByRole("checkbox", { name: "Device tlp" }));
  await waitFor(() => { expect(router.state.location.search.devices).toBeUndefined(); });
  expect(covered()).toEqual([["eqp", "b"], ["tlp", "b"]]); // no device named: every device
  await waitFor(() => { expect(asked.captures.at(-1)?.selector).toMatchObject({ devices: [], sources: ["b"] }); });
});

test("a method selects its series' sources, and a log series is marked reconstructed, claiming no coverage", async () => {
  const asked = fresh();
  const rows = [
    { name: "eqp", source: "gw", captureMethod: "raw-stream" },
    { name: "eqp", source: "feed-a", captureMethod: "log" },
    { name: "lp1", source: "feed-a", captureMethod: "log" },
    { name: "lp1", source: "feed-b", captureMethod: "log" },
  ];
  const { router } = renderApp("/?equipment=T-1", machine(asked, rows));
  await userEvent.click(await screen.findByRole("checkbox", { name: "Method log" }));
  await waitFor(() => { expect(router.state.location.search).toMatchObject({ sources: ["feed-a", "feed-b"] }); });
  expect(covered()).toEqual([["eqp", "feed-a"], ["lp1", "feed-a"], ["lp1", "feed-b"]]);
  expect(screen.getByRole("checkbox", { name: "Method raw-stream" })).not.toBeChecked();
  const badges = within(screen.getByRole("table", { name: "Series" })).getAllByText("log · reconstructed");
  expect(badges).toHaveLength(3);
  expect(badges[0]).toHaveAttribute("title", expect.stringMatching(/claims no coverage/));

  await userEvent.click(screen.getByRole("checkbox", { name: "Source feed-b" }));
  expect(screen.getByRole("checkbox", { name: "Method log" })).not.toBeChecked();
  await userEvent.click(screen.getByRole("checkbox", { name: "Method log" }));
  await waitFor(() => { expect(router.state.location.search).toMatchObject({ sources: ["feed-a", "feed-b"] }); });
  await userEvent.click(screen.getByRole("checkbox", { name: "Method log" }));
  await waitFor(() => { expect(router.state.location.search.sources).toBeUndefined(); });
});

test("a series is told apart by its device and source whatever they hold", async () => {
  const error = vi.spyOn(console, "error");
  renderApp("/?equipment=T-1&sources=%5B%22c%22%2C%22b%7Cc%22%5D", machine(fresh(), [{ name: "a|b", source: "c" }, { name: "a", source: "b|c" }]));
  await screen.findByRole("checkbox", { name: "Device a|b" });
  expect(covered()).toEqual([["a|b", "c"], ["a", "b|c"]]);
  expect(error.mock.calls.flat().join(" ")).not.toMatch(/same key/);
  error.mockRestore();
});

test("a custom window is read in the chosen zone, and from must come before to", async () => {
  const asked = fresh();
  const { router } = renderApp("/", machine(asked));
  await userEvent.type(await screen.findByLabelText("Equipment ID"), "T-1");
  const from = screen.getByLabelText("From");
  const to = screen.getByLabelText("To");
  await userEvent.clear(from);
  await userEvent.type(from, "2026-10-31T09:00");
  await userEvent.clear(to);
  await userEvent.type(to, "2026-10-31T08:00");
  await userEvent.click(screen.getByRole("button", { name: "Open" }));
  expect(screen.getByRole("alert")).toHaveTextContent("From must be a time before to.");
  expect(asked.devices).toHaveLength(0);
  await userEvent.clear(to);
  await userEvent.type(to, "2026-10-31T10:30");
  await userEvent.click(screen.getByRole("button", { name: "Open" }));
  await screen.findByRole("checkbox", { name: "Device eq-a" });
  expect(router.state.location.search).toEqual({ equipment: "T-1", from: "2026-10-31T09:00:00.000Z", to: "2026-10-31T10:30:00.000Z" });
  expect(asked.devices[0]?.selector?.from?.seconds).toBe(BigInt(Date.parse("2026-10-31T09:00:00Z") / 1000));
});

test("a preset applies when chosen, and from and to show its window", async () => {
  const asked = fresh();
  const { router } = renderApp("/?equipment=T-1&last=1h", machine(asked));
  await screen.findByRole("checkbox", { name: "Device eq-a" });
  await userEvent.click(screen.getByRole("button", { name: "24 h" }));
  await waitFor(() => { expect(router.state.location.search).toEqual({ equipment: "T-1", last: "24h" }); });
  const shown = (s: bigint | undefined) => new Date(Number(s ?? 0n) * 1000).toISOString().slice(0, 19);
  // A render between the new window and the new preset may ask first; the last request is the window shown.
  await waitFor(() => {
    const sel = asked.devices.at(-1)?.selector;
    expect(sel?.from?.seconds).toBe((sel?.to?.seconds ?? 0n) - 24n * 3600n);
    expect(screen.getByLabelText("From")).toHaveValue(shown(sel?.from?.seconds));
    expect(screen.getByLabelText("To")).toHaveValue(shown(sel?.to?.seconds));
  });
  expect(screen.getByRole("button", { name: "24 h" })).toHaveAttribute("aria-pressed", "true");
});

test("opening keeps a window's milliseconds", async () => {
  const asked = fresh();
  const { router } = renderApp("/?equipment=T-1&from=2026-10-31T08%3A00%3A00.250Z&to=2026-10-31T09%3A15%3A47.800Z", machine(asked));
  await screen.findByRole("checkbox", { name: "Device eq-a" });
  await userEvent.click(screen.getByRole("button", { name: "Open" }));
  await waitFor(() => { expect(asked.devices.length).toBeGreaterThan(1); });
  expect(router.state.location.search).toEqual({ equipment: "T-1", from: "2026-10-31T08:00:00.250Z", to: "2026-10-31T09:15:47.800Z" });
  expect(asked.devices.at(-1)?.selector?.to).toMatchObject({ nanos: 800_000_000 });
});

test("a recent equipment opens in the chosen window", async () => {
  localStorage.setItem("tracekeep.equipment", '["T-9"]');
  const { router } = renderApp("/?equipment=T-1&from=2026-10-31T08%3A00%3A00.250Z&to=2026-10-31T09%3A15%3A47.800Z", machine(fresh()));
  await userEvent.click(await screen.findByRole("button", { name: "T-9" }));
  await waitFor(() => { expect(router.state.location.search.equipment).toBe("T-9"); });
  expect(router.state.location.search).toEqual({ equipment: "T-9", from: "2026-10-31T08:00:00.250Z", to: "2026-10-31T09:15:47.800Z" });
});

test("switching the zone keeps an edit not yet opened, shown in the new zone", async () => {
  renderApp("/", machine(fresh()));
  const from = await screen.findByLabelText("From");
  await userEvent.clear(from);
  await userEvent.type(from, "2026-10-31T09:00:05");
  await userEvent.click(screen.getByRole("button", { name: /^Local/ }));
  expect(screen.getByLabelText("From")).toHaveValue(inputValue(new Date("2026-10-31T09:00:05Z"), "local"));
  await userEvent.click(screen.getByRole("button", { name: "UTC" }));
  expect(screen.getByLabelText("From")).toHaveValue("2026-10-31T09:00:05");
});

test("an equipment with one series selects it by itself", async () => {
  const asked = fresh();
  const { router } = renderApp("/?equipment=T-1&last=6h", machine(asked, [{ name: "eqp", source: "gw" }]));
  await waitFor(() => { expect(router.state.location.search).toMatchObject({ devices: ["eqp"], sources: ["gw"] }); });
  await waitFor(() => { expect(asked.captures.at(-1)?.selector).toMatchObject({ devices: ["eqp"], sources: ["gw"] }); });
  // Deselected, it stays deselected.
  await userEvent.click(screen.getByRole("button", { name: "Series eqp gw" }));
  await waitFor(() => { expect(router.state.location.search.devices).toBeUndefined(); });
  await new Promise((r) => setTimeout(r, 50));
  expect(router.state.location.search.devices).toBeUndefined();
  expect(screen.getByRole("button", { name: "Series eqp gw" })).toHaveAttribute("aria-pressed", "false");
});

test("a series' row selects that series alone, and again selects none", async () => {
  const asked = fresh();
  const { router } = renderApp("/?equipment=T-1&devices=%5B%22eq-a%22%5D", machine(asked));
  await userEvent.click(await screen.findByRole("button", { name: "Series eq-b gw-a" }));
  await waitFor(() => { expect(router.state.location.search).toMatchObject({ devices: ["eq-b"], sources: ["gw-a"] }); });
  expect(screen.getByRole("button", { name: "Series eq-b gw-a" })).toHaveAttribute("aria-pressed", "true");
  await userEvent.click(screen.getByRole("button", { name: "Series eq-b gw-a" }));
  await waitFor(() => { expect(router.state.location.search.devices).toBeUndefined(); });
  expect(router.state.location.search.sources).toBeUndefined();
  // Any cell of the row selects it.
  await userEvent.click(within(screen.getByRole("table", { name: "Series" })).getAllByText("gw-a")[1]);
  await waitFor(() => { expect(router.state.location.search.devices).toEqual(["eq-b"]); });
});

test("View records opens the selection's records in the window shown", async () => {
  const asked = fresh();
  renderApp("/?equipment=T-1&devices=%5B%22eq-a%22%5D&from=2026-10-31T08%3A00%3A00.250Z&to=2026-10-31T09%3A00%3A00.000Z", machine(asked));
  const link = await screen.findByRole("link", { name: "View records" });
  const url = new URL(link.getAttribute("href") ?? "", "https://h");
  expect(url.pathname).toBe("/records");
  expect(Object.fromEntries(url.searchParams)).toEqual({ equipment: "T-1", devices: '["eq-a"]', from: "2026-10-31T08:00:00.250Z", to: "2026-10-31T09:00:00.000Z" });
});

test("the equipment field completes from the equipment the catalog lists", async () => {
  const { container } = renderApp("/", (r) => {
    r.service(MachineService, { listEquipment: () => ({ equipment: [{ equipmentId: "T-7", lastRecord: ts("2026-10-31T08:30:00Z") }, { equipmentId: "T-3" }] }) });
  });
  const field = await screen.findByLabelText("Equipment ID");
  const list = field.getAttribute("list") ?? "";
  await waitFor(() => { expect([...container.querySelectorAll(`datalist[id="${list}"] option`)].map((o) => o.getAttribute("value"))).toEqual(["T-7", "T-3"]); });
});

test("an operation the roles do not admit says so where its result would be", async () => {
  renderApp("/?equipment=T-1", (r) =>
    r.service(MachineService, {
      listDevices() {
        throw new ConnectError("roles", Code.PermissionDenied);
      },
    }),
  );
  expect(await screen.findByText("Your account lacks the role this needs. Ask an administrator to grant it.")).toBeInTheDocument();
});

describe("the selector in the URL", () => {
  test("keeps what it understands and drops the rest", () => {
    expect(validateSelector({ equipment: 123, devices: "eq-a", sources: "gw-a", last: "2h", from: "nope", to: "2026-10-31T00:00:00Z", junk: 1 })).toEqual({ equipment: "123", devices: ["eq-a"], sources: ["gw-a"] });
    expect(validateSelector({ equipment: "T", from: "2026-10-31T01:00:00Z", to: "2026-10-31T00:00:00Z", last: "24h" })).toEqual({ equipment: "T", last: "24h" });
    expect(validateSelector({ devices: ["a", "a", 7], sources: ["s", "s"] })).toEqual({ devices: ["a", "7"], sources: ["s"] });
    expect(validateSelector({ equipment: "T", last: "constructor" })).toEqual({ equipment: "T" }); // no inherited name is a preset
  });

  test("a preset ends at now, and from and to win", () => {
    const now = Date.parse("2026-10-31T12:00:00Z");
    expect(windowOf({ last: "7d" }, now).from.toISOString()).toBe("2026-10-24T12:00:00.000Z");
    expect(windowOf({}, now).from.toISOString()).toBe("2026-10-31T11:00:00.000Z");
    expect(windowOf({ last: "1h", from: "2026-10-30T00:00:00.000Z", to: "2026-10-30T01:00:00.000Z" }, now).to.toISOString()).toBe("2026-10-30T01:00:00.000Z");
  });

  test("a thinning names its sampling rule, or its source when that does not parse", () => {
    expect(thinningText({ stream: 1n, function: 3n, source: "every 500ms", keepIntervalMs: 500n } as never)).toBe("S1F3 every 500 ms");
    expect(thinningText({ stream: 1n, function: 3n, source: "odd" } as never)).toBe("S1F3 odd");
  });
});
