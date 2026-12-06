import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { timestampFromDate } from "@bufbuild/protobuf/wkt";
import { Code, ConnectError, type ConnectRouter, type HandlerContext, type ServiceImpl } from "@connectrpc/connect";
import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, test, vi } from "vitest";

import {
  CaptureStartSchema,
  MachineService,
  type FindTransactionRequest,
  type QueryRecordsRequest,
  type QueryRecordsResponseSchema,
  type RecordItemSchema,
} from "@/gen/tracekeep/v1/machine_pb";
import { summary } from "@/records";
import { validateRecords } from "@/selector";
import { inputValue } from "@/time";
import { json, renderApp, stubFetch } from "@/test/render";

type Batch = MessageInitShape<typeof QueryRecordsResponseSchema>;
type Item = MessageInitShape<typeof RecordItemSchema>;

const capID = "0192f1a0-0000-7000-8000-000000000001";
const hour = timestampFromDate(new Date("2026-10-31T08:00:00Z"));
const window = "from=2026-10-31T08%3A00%3A00.000Z&to=2026-10-31T09%3A00%3A00.000Z";

const start = (truncated = false): Item => ({
  item: { case: "capture", value: { capture: { captureId: capID, device: "eq-a", source: "gw-a", state: "open" }, completeness: { gaps: [{ seqFrom: 5n, seqTo: 6n }] }, completenessTruncated: truncated } },
});
const record = (seq: bigint, extra: object = {}): Item => ({
  item: {
    case: "record",
    value: {
      hour, seq, time: timestampFromDate(new Date(Date.parse("2026-10-31T08:00:00Z") + Number(seq) * 1000)), kind: "data", direction: "to_host",
      header: { stream: 6, function: 11, w: true, systemBytes: new Uint8Array([0, 0, 0, Number(seq)]) }, sml: `<L [0]> /* seq ${String(seq)} */`, ...extra,
    },
  },
});

// stream answers QueryRecords from answer, recording each request.
function stream(asked: QueryRecordsRequest[], answer: (req: QueryRecordsRequest, ctx: HandlerContext) => Iterable<Batch> | AsyncIterable<Batch>, also: Partial<ServiceImpl<typeof MachineService>> = {}) {
  return (r: ConnectRouter) => {
    r.service(MachineService, {
      listDevices: () => ({ devices: [] }),
      ...also,
      queryRecords(req, ctx) {
        asked.push(req);
        return each(answer(req, ctx));
      },
    });
  };
}

const drain = () => new Promise((r) => setTimeout(r, 0));

async function* each(batches: Iterable<Batch> | AsyncIterable<Batch>) {
  for await (const b of batches) yield b;
}

beforeEach(() => {
  localStorage.clear();
  localStorage.setItem("tracekeep.zone", "utc");
  stubFetch();
});

test("the stream fills one list with the records and the markers, the URL's predicates asked", async () => {
  const asked: QueryRecordsRequest[] = [];
  renderApp(
    `/records?equipment=T-1&devices=%5B%22eq-a%22%5D&sources=%5B%22gw-a%22%5D&capture=${capID}&${window}&messages=%5B%22S6F11%22%5D&dir=to_host&kinds=%5B%22data%22%5D&events=true&seqFrom=%2210%22&seqTo=%2218446744073709551615%22`,
    stream(asked, function* () {
      yield { items: [start(true), record(1n)], cursor: "c1" };
      yield {
        items: [record(2n, { conflict: true }), { item: { case: "incomplete", value: { hour, reason: "corrupt", seqFrom: 3n, seqTo: 4n, detail: "a block" } } }, { item: { case: "unknownTail", value: { from: 3n, open: true } } }],
        cursor: "c2",
        end: { records: 2n, incomplete: true },
      };
    }),
  );
  expect(await screen.findByText(/2 records in the list/)).toBeInTheDocument();
  const req = asked[0];
  expect(req.selector?.equipmentId).toBe("T-1");
  expect(req.selector?.captureId).toBe(capID);
  expect(req.selector?.devices).toEqual(["eq-a"]);
  expect(req.selector?.sources).toEqual(["gw-a"]);
  expect(req.messages).toEqual(["S6F11"]);
  expect(req.direction).toBe("to_host");
  expect(req.kinds).toEqual(["data"]);
  expect(req.includeTransportEvents).toBe(true);
  expect(req.seqFrom).toBe(10n);
  expect(req.seqTo).toBe(18446744073709551615n);
  expect(req.cursor).toBe("");

  const list = screen.getByRole("list", { name: "Records" });
  expect(within(list).getByText(/gaps 1/)).toBeInTheDocument();
  expect(within(list).getByText("conflict")).toBeInTheDocument();
  expect(within(list).getByText(/Incomplete: corrupt \(hour 2026-10-31T08Z, seqs 3–4\): a block/)).toBeInTheDocument();
  expect(within(list).getByText("Unknown tail from seq 3; the capture is still open")).toBeInTheDocument();
  expect(screen.getByText("incomplete")).toBeInTheDocument();
  // A truncated completeness links to the browser, which lists it whole.
  const whole = within(list).getByRole("link", { name: "the browser has it whole" });
  const url = new URL(whole.getAttribute("href") ?? "", "https://h");
  expect(url.pathname).toBe("/");
  expect(url.searchParams.get("equipment")).toBe("T-1");
  expect(url.searchParams.get("devices")).toBe('["eq-a"]');
  expect(url.searchParams.get("sources")).toBe('["gw-a"]'); // the capture's own source
  expect(url.searchParams.get("from")).toBe("2026-10-31T08:00:00.000Z");
  expect(screen.queryByRole("button", { name: "Next page" })).not.toBeInTheDocument();
  expect(screen.queryByRole("button", { name: "Continue" })).not.toBeInTheDocument();
});

test("a selected record shows its header, SML, holders and transaction, looked up in its capture", async () => {
  const asked: QueryRecordsRequest[] = [];
  const looked: FindTransactionRequest[] = [];
  renderApp(
    `/records?equipment=T-1&${window}`,
    stream(
      asked,
      function* () {
        yield {
          items: [start(), record(7n, { conflict: true, holders: [{ packId: "pack-1", state: "staged" }], smlTruncated: true }), record(8n, { sml: "", smlError: "bad item length", header: { stream: 6, function: 12, systemBytes: new Uint8Array([0, 0, 0, 7]) } })],
          cursor: "c1",
          end: { records: 2n },
        };
      },
      {
        findTransaction(req) {
          looked.push(req);
          return {
            outcome: "matched", windowEnd: 9n, hours: [hour],
            records: [
              { record: { seq: 7n, kind: "data", direction: "to_host", header: { stream: 6, function: 11, w: true } }, roles: ["primary"], inWindow: false },
              { record: { seq: 9n, kind: "data", direction: "to_equipment", header: { stream: 6, function: 12 } }, roles: ["closing"], inWindow: false },
            ],
            gaps: [{ reason: "evicted", seq: 9n }, { reason: "open-window", hours: [hour], detail: "no record read in the hours scheduled bounds the window" }],
          };
        },
      },
    ),
  );
  const list = await screen.findByRole("list", { name: "Records" });
  await userEvent.click(await within(list).findByRole("button", { name: "Seq 7" }));
  const panel = screen.getByRole("complementary", { name: "Selected" });
  expect(within(panel).getByText("Seq 7")).toBeInTheDocument();
  expect(within(panel).getByText("S6F11 W")).toBeInTheDocument();
  expect(within(panel).getByText("00000007")).toBeInTheDocument();
  expect(within(panel).getByText("<L [0]> /* seq 7 */")).toBeInTheDocument();
  expect(within(panel).getByText("The SML was cut at 64 KiB.")).toBeInTheDocument();
  expect(within(panel).getByText("pack-1 (staged)")).toBeInTheDocument();
  expect(await within(panel).findByText("matched")).toBeInTheDocument();
  // The primary is never inside its own reply window, so it carries no such note; a record past the window does.
  expect(within(panel).getByText(/— primary$/)).toBeInTheDocument();
  expect(within(panel).getByText(/closing \(outside the reply window\)/)).toBeInTheDocument();
  expect(within(panel).getByText(/Gap: evicted, seq 9/)).toBeInTheDocument();
  const open = within(panel).getByText(/Gap: open-window/);
  expect(within(open).getByRole("time")).toHaveAttribute("datetime", "2026-10-31T08:00:00.000Z");
  expect(open).toHaveTextContent(/: no record read in the hours scheduled bounds the window$/);
  expect(looked[0]?.captureId).toBe(capID);
  expect(looked[0]?.seq).toBe(7n);
  expect(looked[0]?.hour?.seconds).toBe(hour.seconds);

  const lookups = looked.length;
  await userEvent.click(within(list).getByRole("button", { name: "Seq 8" }));
  const reply = screen.getByRole("complementary", { name: "Selected" });
  expect(await within(reply).findByText("The body does not render: bad item length")).toBeInTheDocument();
  expect(looked).toHaveLength(lookups);
  // Its primary is loaded: the reply selects it, and the primary's transaction selects a loaded record, not one the list lacks.
  await userEvent.click(within(reply).getByRole("button", { name: "seq 7" }));
  const primary = screen.getByRole("complementary", { name: "Selected" });
  expect(within(primary).getByRole("heading", { name: "Seq 7" })).toBeInTheDocument();
  const tx = await within(primary).findByRole("list", { name: "Transaction records" });
  expect(within(tx).getByRole("button", { name: "seq 7" })).toBeInTheDocument();
  expect(within(tx).queryByRole("button", { name: "seq 9" })).not.toBeInTheDocument();
});

test("a reply whose primary is not loaded searches its system bytes in its capture, and the search asks QueryRecords for them", async () => {
  const asked: QueryRecordsRequest[] = [];
  renderApp(
    `/records?equipment=T-1&${window}&messages=%5B%22S6F12%22%5D`,
    stream(asked, function* () {
      yield { items: [start(), record(8n, { header: { stream: 6, function: 12, systemBytes: new Uint8Array([0, 0, 0, 7]) } })], end: { records: 1n } };
    }),
  );
  await userEvent.click(await screen.findByRole("button", { name: "Seq 8" }));
  const link = within(screen.getByRole("complementary", { name: "Selected" })).getByRole("link", { name: "the records of system bytes 00000007" });
  const url = new URL(link.getAttribute("href") ?? "", "https://h");
  expect(url.searchParams.get("sb")).toBe("00000007");
  expect(url.searchParams.get("capture")).toBe(capID);
  expect(url.searchParams.get("messages")).toBeNull();
  await userEvent.click(link);
  await waitFor(() => { expect(asked).toHaveLength(2); });
  expect(Array.from(asked[1].systemBytes ?? [])).toEqual([0, 0, 0, 7]);
  expect(asked[1].messages).toEqual([]);
  // The filter bar holds them under Advanced, kept by an Apply and refused unless eight hex digits.
  const sb = await screen.findByLabelText("System bytes");
  expect(sb).toHaveValue("00000007");
  await userEvent.clear(sb);
  await userEvent.type(sb, "0000007");
  await userEvent.click(screen.getByRole("button", { name: "Apply" }));
  expect(screen.getByText(/System bytes are eight hex digits\./)).toBeInTheDocument();
  await userEvent.type(sb, "A");
  await userEvent.click(screen.getByRole("button", { name: "Apply" }));
  await waitFor(() => { expect(asked).toHaveLength(3); });
  expect(Array.from(asked[2].systemBytes ?? [])).toEqual([0, 0, 0, 0x7a]);
});

test("a selected record's context reads 50 seqs either side in its capture, or a minute either side", async () => {
  renderApp(`/records?equipment=T-1&${window}&dir=%22to_host%22`, stream([], function* () { yield { items: [start(), record(7n)], end: { records: 1n } }; }));
  await userEvent.click(await screen.findByRole("button", { name: "Seq 7" }));
  const panel = screen.getByRole("complementary", { name: "Selected" });
  const seqs = new URL(within(panel).getByRole("link", { name: "50 seqs either side" }).getAttribute("href") ?? "", "https://h");
  expect([seqs.searchParams.get("capture"), seqs.searchParams.get("seqFrom"), seqs.searchParams.get("seqTo"), seqs.searchParams.get("dir")]).toEqual([capID, '"0"', '"57"', null]);
  const minute = new URL(within(panel).getByRole("link", { name: "A minute either side" }).getAttribute("href") ?? "", "https://h");
  expect([minute.searchParams.get("from"), minute.searchParams.get("to"), minute.searchParams.get("capture")]).toEqual(["2026-10-31T07:59:07.000Z", "2026-10-31T08:01:07.000Z", null]);
  // Both read the record's own series, not every series the page reads.
  expect([minute.searchParams.get("devices"), minute.searchParams.get("sources"), seqs.searchParams.get("devices")]).toEqual(['["eq-a"]', '["gw-a"]', '["eq-a"]']);
});

test("the keys move the selection and Esc closes it; the list has a header and a row's date shows where it changes", async () => {
  renderApp(`/records?equipment=T-1&${window}`, stream([], function* () { yield { items: [start(), record(7n), record(8n)], end: { records: 2n } }; }));
  const list = await screen.findByRole("list", { name: "Records" });
  expect(screen.getByText("Dir")).toBeInTheDocument();
  const times = within(list).getAllByRole("time").map((t) => t.textContent);
  expect(times[0]).toMatch(/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:07\.000$/);
  expect(times[1]).toMatch(/^\d{2}:\d{2}:08\.000$/);
  await userEvent.click(within(list).getByRole("button", { name: "Seq 7" }));
  const heading = () => within(screen.getByRole("complementary", { name: "Selected" })).getByRole("heading", { level: 3 }).textContent;
  await userEvent.keyboard("{ArrowDown}");
  expect(heading()).toBe("Seq 8");
  await userEvent.keyboard("{ArrowDown}");
  expect(heading()).toBe("Seq 8");
  await userEvent.keyboard("{ArrowUp}{ArrowUp}");
  expect(heading()).toMatch(/^Capture /);
  await userEvent.keyboard("{Escape}");
  expect(screen.queryByRole("complementary", { name: "Selected" })).not.toBeInTheDocument();
  await userEvent.click(within(list).getByRole("button", { name: "Seq 8" }));
  await userEvent.click(screen.getByRole("button", { name: "Close" }));
  expect(screen.queryByRole("complementary", { name: "Selected" })).not.toBeInTheDocument();
});

test("a quick find selects the loaded records that match, without asking the server", async () => {
  const asked: QueryRecordsRequest[] = [];
  renderApp(`/records?equipment=T-1&${window}`, stream(asked, function* () { yield { items: [start(), record(7n), record(8n), record(9n), record(128n, { sml: "<B 0x00>" })], end: { records: 4n } }; }));
  await screen.findByRole("button", { name: "Seq 128" });
  await userEvent.type(screen.getByLabelText("Find in the loaded records"), "/* seq 8");
  expect(screen.getByText(/^1 match in the 4 loaded records/)).toBeInTheDocument();
  await userEvent.click(screen.getByRole("button", { name: "Next match" }));
  expect(within(screen.getByRole("complementary", { name: "Selected" })).getByRole("heading", { level: 3 })).toHaveTextContent("Seq 8");
  await userEvent.clear(screen.getByLabelText("Find in the loaded records"));
  await userEvent.type(screen.getByLabelText("Find in the loaded records"), "00000009");
  await userEvent.click(screen.getByRole("button", { name: "Previous match" }));
  expect(within(screen.getByRole("complementary", { name: "Selected" })).getByRole("heading", { level: 3 })).toHaveTextContent("Seq 9");
  // A seq matches by its digits, as the rest does by its text.
  await userEvent.clear(screen.getByLabelText("Find in the loaded records"));
  await userEvent.type(screen.getByLabelText("Find in the loaded records"), "28");
  await userEvent.click(screen.getByRole("button", { name: "Next match" }));
  expect(within(screen.getByRole("complementary", { name: "Selected" })).getByRole("heading", { level: 3 })).toHaveTextContent("Seq 128");
  expect(asked).toHaveLength(1);
});

test("stopping a stream keeps what it read and offers to continue", async () => {
  const asked: QueryRecordsRequest[] = [];
  renderApp(
    `/records?equipment=T-1&${window}`,
    stream(asked, async function* (_req, ctx) {
      yield { items: [start(), record(7n)], cursor: "c1" };
      await new Promise((_, reject) => { ctx.signal.addEventListener("abort", () => { reject(new Error("aborted")); }); });
    }),
  );
  await screen.findByRole("button", { name: "Seq 7" });
  await userEvent.click(screen.getByRole("button", { name: "Stop" }));
  expect(screen.getByText("Stopped after 1 record in the list.")).toBeInTheDocument();
  expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Seq 7" })).toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Continue" })).toBeInTheDocument();
});

test("a limit's cursor offers the next page, whose items join the same list", async () => {
  const asked: QueryRecordsRequest[] = [];
  renderApp(
    `/records?equipment=T-1&${window}`,
    stream(asked, function* (req) {
      if (req.cursor === "") {
        yield { items: [start(), record(1n)], cursor: "c1", end: { records: 1n, cursor: "page-2" } };
      } else {
        yield { items: [record(2n)], cursor: "c2", end: { records: 1n } };
      }
    }),
  );
  await userEvent.click(await screen.findByRole("button", { name: "Next page" }));
  expect(await screen.findByText(/^2 records in the list/)).toBeInTheDocument();
  expect(asked.map((r) => r.cursor)).toEqual(["", "page-2"]);
  expect(asked[1]?.selector?.from).toEqual(asked[0]?.selector?.from); // the cursor continues the same selector
  const list = screen.getByRole("list", { name: "Records" });
  expect(within(list).getAllByRole("listitem")).toHaveLength(3);
});

test("an interrupted stream keeps its items, says the code, and continues from the last batch's cursor", async () => {
  const asked: QueryRecordsRequest[] = [];
  renderApp(
    `/records?equipment=T-1&${window}`,
    stream(asked, function* (req) {
      if (req.cursor === "") {
        yield { items: [start(), record(1n)], cursor: "c1" };
        yield { items: [record(2n)], cursor: "c2" };
        throw new ConnectError("the store failed", Code.Unavailable);
      }
      yield { items: [record(3n)], cursor: "c3", end: { records: 1n } };
    }),
  );
  expect(await screen.findByText("Interrupted after 2 records in the list.")).toBeInTheDocument();
  expect(screen.getByRole("alert")).toHaveTextContent("The service could not be reached. Try again in a moment.Unavailable: the store failed");
  await userEvent.click(screen.getByRole("button", { name: "Continue" }));
  expect(await screen.findByText(/^3 records in the list/)).toBeInTheDocument();
  expect(asked.map((r) => r.cursor)).toEqual(["", "c2"]);
  expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  // The capture's gap came before the interruption; the continuation's end, counting only its own items, does not unsay it.
  expect(screen.getByText("incomplete")).toBeInTheDocument();
});

test("a completeness cut to fit keeps the list incomplete across a continuation", async () => {
  const asked: QueryRecordsRequest[] = [];
  const cutStart: Item = { item: { case: "capture", value: { capture: { captureId: capID, device: "eq-a", state: "open" }, completeness: {}, completenessTruncated: true } } };
  renderApp(
    `/records?equipment=T-1&${window}`,
    stream(asked, function* (req) {
      if (req.cursor === "") {
        yield { items: [cutStart, record(1n)], cursor: "c1" };
        throw new ConnectError("the store failed", Code.Unavailable);
      }
      yield { items: [record(2n)], cursor: "c2", end: { records: 1n } };
    }),
  );
  await userEvent.click(await screen.findByRole("button", { name: "Continue" }));
  expect(await screen.findByText(/^2 records in the list/)).toBeInTheDocument();
  expect(screen.getByText("incomplete")).toBeInTheDocument();
});

test("a stream that stops without its end is interrupted too", async () => {
  renderApp(
    `/records?equipment=T-1&${window}`,
    stream([], function* () {
      yield { items: [start(), record(1n)], cursor: "c1" };
    }),
  );
  expect(await screen.findByText("Interrupted after 1 record in the list.")).toBeInTheDocument();
});

test("changing a filter cancels the stream, which is not shown as a failure", async () => {
  const asked: QueryRecordsRequest[] = [];
  let aborted = false;
  let release: () => void = () => undefined;
  const released = new Promise<void>((resolve) => { release = resolve; });
  const { router } = renderApp(
    `/records?equipment=T-1&${window}`,
    stream(asked, async function* (req, ctx) {
      if (req.selector?.equipmentId === "T-1") {
        yield { items: [start(), record(1n)], cursor: "c1" };
        await new Promise((_, reject) => {
          ctx.signal.addEventListener("abort", () => {
            aborted = true;
            reject(new ConnectError("canceled", Code.Canceled));
          });
        });
      }
      yield { items: [record(9n)], cursor: "x" };
      await released;
      yield { items: [], cursor: "x", end: { records: 1n } };
    }),
  );
  expect(await screen.findByText("Reading… 1 record in the list.")).toBeInTheDocument();
  void router.navigate({ to: "/records", search: (s) => ({ ...s, equipment: "T-2" }) });
  await waitFor(() => { expect(aborted).toBe(true); });
  await waitFor(() => { expect(asked.map((r) => r.selector?.equipmentId)).toEqual(["T-1", "T-2"]); });
  await drain(); // the old stream's rejection reaches its catch by microtasks, all run before the next task
  expect(screen.getByText("Reading… 1 record in the list.")).toBeInTheDocument();
  expect(screen.queryByText(/Interrupted/)).not.toBeInTheDocument();
  release();
  expect(await screen.findByText(/^1 record in the list; complete/)).toBeInTheDocument();
});

test("a preset's window is fixed when the page opens, so the stream starts once", async () => {
  const asked: QueryRecordsRequest[] = [];
  renderApp(
    "/records?equipment=T-1&last=6h",
    stream(asked, function* () {
      yield { items: [start(), record(1n)], cursor: "c1", end: { records: 1n } };
    }),
  );
  expect(await screen.findByText(/^1 record in the list/)).toBeInTheDocument();
  // The page renders again; a new request would reset the list in that render, before any request.
  await userEvent.click(screen.getByRole("button", { name: /^Local/ }));
  expect(screen.getByText(/^1 record in the list/)).toBeInTheDocument();
  expect(asked).toHaveLength(1);
  const sel = asked[0]?.selector;
  expect(Number((sel?.to?.seconds ?? 0n) - (sel?.from?.seconds ?? 0n))).toBe(6 * 3600);
});

test("a stream answering unauthenticated returns to the sign-in page", async () => {
  let me = 0;
  stubFetch({ "/auth/me": () => (++me === 1 ? json({ subject: "alice", roles: ["viewer"], expiry: "2099-01-01T00:00:00Z" }) : new Response(null, { status: 401 })) });
  renderApp(
    `/records?equipment=T-1&${window}`,
    stream([], function* () {
      yield* [];
      throw new ConnectError("session", Code.Unauthenticated);
    }),
  );
  expect(await screen.findByRole("link", { name: "Sign in" })).toBeInTheDocument();
});

test("a long list renders only the rows in view", async () => {
  const items = [start(), ...Array.from({ length: 2000 }, (_, i) => record(BigInt(i + 1)))];
  renderApp(
    `/records?equipment=T-1&${window}`,
    stream([], function* () {
      yield { items, cursor: "c", end: { records: 2000n } };
    }),
  );
  expect(await screen.findByText(/^2000 records in the list/)).toBeInTheDocument();
  const rows = within(screen.getByRole("list", { name: "Records" })).getAllByRole("listitem");
  expect(rows.length).toBeGreaterThan(15);
  expect(rows.length).toBeLessThan(60);
});

test("the filter bar refuses a seq range without a capture", async () => {
  const asked: QueryRecordsRequest[] = [];
  renderApp(`/records?equipment=T-1&${window}`, stream(asked, function* () {
    yield { items: [], cursor: "", end: { records: 0n } };
  }));
  await screen.findByText(/^0 records in the list/);
  await userEvent.type(screen.getByLabelText("Seq from"), "5");
  await userEvent.click(screen.getByRole("button", { name: "Apply" }));
  expect(screen.getByRole("alert")).toHaveTextContent("A seq range needs a capture.");
  expect(asked).toHaveLength(1);
});

test("the filter bar keeps the selection's devices and sources byte for byte, unchecking only what is unchecked", async () => {
  const asked: QueryRecordsRequest[] = [];
  const devices = encodeURIComponent(JSON.stringify([" eqp ", "tlp"]));
  const sources = encodeURIComponent(JSON.stringify(["gw,a"]));
  const { router } = renderApp(`/records?equipment=T-1&devices=${devices}&sources=${sources}&${window}`, stream(asked, function* () {
    yield { items: [], cursor: "", end: { records: 0n } };
  }));
  await screen.findByText(/^0 records in the list/);
  expect(asked[0]?.selector).toMatchObject({ devices: [" eqp ", "tlp"], sources: ["gw,a"] });
  await userEvent.type(screen.getByLabelText("Messages"), "S6F11");
  await userEvent.click(screen.getByRole("button", { name: "Apply" }));
  await waitFor(() => { expect(router.state.location.search.messages).toEqual(["S6F11"]); });
  expect(router.state.location.search).toMatchObject({ devices: [" eqp ", "tlp"], sources: ["gw,a"] });
  await waitFor(() => { expect(asked.at(-1)?.messages).toEqual(["S6F11"]); });
  expect(asked.at(-1)?.selector).toMatchObject({ devices: [" eqp ", "tlp"], sources: ["gw,a"] });

  await userEvent.click(screen.getByRole("checkbox", { name: "Device tlp" }));
  await userEvent.click(screen.getByRole("button", { name: "Apply" }));
  await waitFor(() => { expect(router.state.location.search.devices).toEqual([" eqp "]); });
  expect(router.state.location.search.sources).toEqual(["gw,a"]);
  await waitFor(() => { expect(asked.at(-1)?.selector).toMatchObject({ devices: [" eqp "], sources: ["gw,a"] }); });

  await userEvent.click(screen.getByRole("checkbox", { name: "Source gw,a" }));
  await userEvent.click(screen.getByRole("button", { name: "Apply" }));
  await waitFor(() => { expect(router.state.location.search.sources).toBeUndefined(); });
  expect(router.state.location.search.devices).toEqual([" eqp "]);
});

test("a window kept to the millisecond survives a filter's Apply", async () => {
  const asked: QueryRecordsRequest[] = [];
  const exact = "from=2026-10-31T08%3A00%3A00.250Z&to=2026-10-31T09%3A15%3A47.800Z";
  const { router } = renderApp(`/records?equipment=T-1&${exact}`, stream(asked, function* () {
    yield { items: [], cursor: "", end: { records: 0n } };
  }));
  await screen.findByText(/^0 records in the list/);
  expect(screen.getByLabelText("To")).toHaveValue("2026-10-31T09:15:47");
  await userEvent.type(screen.getByLabelText("Messages"), "S6F11");
  await userEvent.click(screen.getByRole("button", { name: "Apply" }));
  await waitFor(() => { expect(router.state.location.search.messages).toEqual(["S6F11"]); });
  expect(router.state.location.search).toMatchObject({ from: "2026-10-31T08:00:00.250Z", to: "2026-10-31T09:15:47.800Z" });
  await waitFor(() => { expect(asked).toHaveLength(2); });
  expect(asked[1]?.selector?.to).toMatchObject({ seconds: BigInt(Date.parse("2026-10-31T09:15:47Z") / 1000), nanos: 800_000_000 });

  // An edited bound is read to the second; the other keeps its milliseconds.
  await userEvent.clear(screen.getByLabelText("From"));
  await userEvent.type(screen.getByLabelText("From"), "2026-10-31T08:30:15");
  await userEvent.click(screen.getByRole("button", { name: "Apply" }));
  await waitFor(() => { expect(router.state.location.search.from).toBe("2026-10-31T08:30:15.000Z"); });
  expect(router.state.location.search.to).toBe("2026-10-31T09:15:47.800Z");
});

test("the records page offers the presets and the recent equipment, each applied when chosen", async () => {
  localStorage.setItem("tracekeep.equipment", '["T-9"]');
  const asked: QueryRecordsRequest[] = [];
  const { router } = renderApp(`/records?equipment=T-1&devices=%5B%22eq-a%22%5D&messages=%5B%22S6F11%22%5D&${window}`, stream(asked, function* () {
    yield { items: [], cursor: "", end: { records: 0n } };
  }));
  await screen.findByText(/^0 records in the list/);
  await userEvent.click(screen.getByRole("button", { name: "6 h" }));
  await waitFor(() => { expect(router.state.location.search.last).toBe("6h"); });
  expect(router.state.location.search).toEqual({ equipment: "T-1", devices: ["eq-a"], messages: ["S6F11"], last: "6h" });
  await waitFor(() => { expect(asked).toHaveLength(2); });
  const sel = asked[1]?.selector;
  expect(Number((sel?.to?.seconds ?? 0n) - (sel?.from?.seconds ?? 0n))).toBe(6 * 3600);

  // Another equipment keeps the window and the predicates, not the series of the one it leaves.
  await userEvent.click(screen.getByRole("button", { name: "T-9" }));
  await waitFor(() => { expect(router.state.location.search.equipment).toBe("T-9"); });
  expect(router.state.location.search).toEqual({ equipment: "T-9", messages: ["S6F11"], last: "6h" });
  expect(JSON.parse(localStorage.getItem("tracekeep.equipment") ?? "[]")).toEqual(["T-9", "T-1"]);
});

test("the kinds show what the records hold, transport events added or alone", async () => {
  const asked: QueryRecordsRequest[] = [];
  const { router } = renderApp(`/records?equipment=T-1&${window}`, stream(asked, function* () {
    yield { items: [], cursor: "", end: { records: 0n } };
  }));
  await screen.findByText(/^0 records in the list/);
  // Each Apply opens a new filter bar, so the group is found again.
  const box = (name: string) => within(screen.getByRole("group", { name: "Kinds" })).getByRole("checkbox", { name });
  expect(box("data")).toBeChecked();
  expect(box("control")).toBeChecked();
  expect(box("annotation")).toBeChecked();
  expect(box("transport events")).not.toBeChecked();

  await userEvent.click(box("transport events"));
  await userEvent.click(screen.getByRole("button", { name: "Apply" }));
  await waitFor(() => { expect(router.state.location.search.events).toBe(true); });
  expect(router.state.location.search.kinds).toBeUndefined();

  for (const k of ["data", "control", "annotation"]) await userEvent.click(box(k));
  await userEvent.click(screen.getByRole("button", { name: "Apply" }));
  await waitFor(() => { expect(router.state.location.search.kinds).toEqual(["transport-event"]); });
  expect(router.state.location.search.events).toBeUndefined();
  await waitFor(() => { expect(asked.at(-1)).toMatchObject({ kinds: ["transport-event"], includeTransportEvents: false }); });

  await userEvent.click(box("transport events"));
  await userEvent.click(screen.getByRole("button", { name: "Apply" }));
  expect(screen.getByRole("alert")).toHaveTextContent("Choose a kind.");
});

test("a URL's kinds and transport events show as the kinds they read", async () => {
  renderApp(`/records?equipment=T-1&${window}&kinds=%5B%22data%22%5D&events=true`, stream([], function* () {
    yield { items: [], cursor: "", end: { records: 0n } };
  }));
  const group = await screen.findByRole("group", { name: "Kinds" });
  expect(within(group).getByRole("checkbox", { name: "data" })).toBeChecked();
  expect(within(group).getByRole("checkbox", { name: "control" })).not.toBeChecked();
  expect(within(group).getByRole("checkbox", { name: "transport events" })).toBeChecked();
});

test("a preset chosen again reads anew, and a corrected problem is cleared", async () => {
  const asked: QueryRecordsRequest[] = [];
  renderApp("/records?equipment=T-1&last=6h", stream(asked, function* () {
    yield { items: [], cursor: "", end: { records: 0n } };
  }));
  await screen.findByText(/^0 records in the list/);
  await userEvent.click(screen.getByRole("button", { name: "6 h" }));
  await waitFor(() => { expect(asked).toHaveLength(2); });
  expect(Number(asked[1]?.selector?.to?.seconds ?? 0n)).toBeGreaterThanOrEqual(Number(asked[0]?.selector?.to?.seconds ?? 0n));

  const box = (name: string) => within(screen.getByRole("group", { name: "Kinds" })).getByRole("checkbox", { name });
  for (const k of ["data", "control", "annotation"]) await userEvent.click(box(k));
  await userEvent.click(screen.getByRole("button", { name: "Apply" }));
  expect(screen.getByRole("alert")).toHaveTextContent("Choose a kind.");
  await userEvent.click(box("data"));
  await userEvent.click(box("control"));
  await userEvent.click(box("annotation"));
  await userEvent.click(screen.getByRole("button", { name: "Apply" }));
  await waitFor(() => { expect(asked).toHaveLength(3); });
  expect(screen.queryByRole("alert")).not.toBeInTheDocument();
});

test("switching the zone keeps the filter bar's edits not yet applied", async () => {
  renderApp(`/records?equipment=T-1&${window}`, stream([], function* () {
    yield { items: [], cursor: "", end: { records: 0n } };
  }));
  await screen.findByText(/^0 records in the list/);
  await userEvent.type(screen.getByLabelText("Messages"), "S1F1");
  await userEvent.clear(screen.getByLabelText("From"));
  await userEvent.type(screen.getByLabelText("From"), "2026-10-31T08:20:30");
  await userEvent.click(screen.getByRole("button", { name: /^Local/ }));
  expect(screen.getByLabelText("Messages")).toHaveValue("S1F1");
  expect(screen.getByLabelText("From")).toHaveValue(inputValue(new Date("2026-10-31T08:20:30Z"), "local"));
});

test("the filter bar picks devices and sources from the equipment's series", async () => {
  const asked: QueryRecordsRequest[] = [];
  const listed: unknown[] = [];
  const { router } = renderApp(`/records?equipment=T-1&${window}`, stream(asked, function* () {
    yield { items: [], cursor: "", end: { records: 0n } };
  }, {
    listDevices(req) {
      listed.push(req.selector);
      return { devices: [{ name: "eq-a", source: "gw-a" }, { name: "eq-b", source: "gw-a" }] };
    },
  }));
  await userEvent.click(await screen.findByRole("checkbox", { name: "Device eq-b" }));
  await userEvent.click(screen.getByRole("checkbox", { name: "Source gw-a" }));
  await userEvent.click(screen.getByRole("button", { name: "Apply" }));
  await waitFor(() => { expect(router.state.location.search).toMatchObject({ devices: ["eq-b"], sources: ["gw-a"] }); });
  expect(listed[0]).toMatchObject({ equipmentId: "T-1", devices: [], sources: [] });

  // Another equipment typed leaves the series of the one it replaces.
  await userEvent.clear(screen.getByLabelText("Equipment ID"));
  await userEvent.type(screen.getByLabelText("Equipment ID"), "T-2");
  await userEvent.click(screen.getByRole("button", { name: "Apply" }));
  await waitFor(() => { expect(router.state.location.search.equipment).toBe("T-2"); });
  expect(router.state.location.search.devices).toBeUndefined();
  expect(router.state.location.search.sources).toBeUndefined();
});

test("the capture and the seq range sit under Advanced, which says what it holds", async () => {
  renderApp(`/records?equipment=T-1&capture=${capID}&seqFrom=%2210%22&${window}`, stream([], function* () {
    yield { items: [], cursor: "", end: { records: 0n } };
  }));
  const advanced = await screen.findByRole("group", { name: /^Advanced/ });
  expect(advanced).toHaveAttribute("open");
  expect(within(advanced).getByText(/capture 0192f1a0…, seqs 10–/)).toBeInTheDocument();
  expect(within(advanced).getByLabelText("Capture")).toHaveValue(capID);
  expect(within(advanced).getByLabelText("Seq from")).toHaveValue("10");
});

describe("a capture's summary", () => {
  const begin = (value: object) => create(CaptureStartSchema, value);
  test("claims no more than its completeness knows", () => {
    expect(summary(begin({ capture: { captureMethod: "raw-stream" }, completeness: { frontier: 9n } }))).toBe("no known gap");
    expect(summary(begin({ completeness: { gaps: [{ seqFrom: 1n, seqTo: 2n }], unknownTailFrom: 41n } }))).toBe("gaps 1 · unknown tail from seq 41");
    expect(summary(begin({ completeness: {}, completenessTruncated: true }))).toBe("completeness cut to fit");
    expect(summary(begin({ capture: { captureMethod: "log" }, completeness: {} }))).toBe("reconstructed from a log, no coverage claimed");
    expect(summary(begin({}))).toBe("no completeness");
  });
});

describe("the records' search", () => {
  test("keeps the predicates it understands, seqs only with a capture", () => {
    expect(validateRecords({ equipment: "T", messages: "S1F1", dir: "sideways", kinds: ["data", "bogus"], events: "true", seqFrom: "5" })).toEqual({
      equipment: "T", messages: ["S1F1"], kinds: ["data"], events: true,
    });
    expect(validateRecords({ capture: "c", seqFrom: 5, seqTo: "18446744073709551616" })).toEqual({ capture: "c", seqFrom: "5" });
  });
});

test("the series picker says why ListDevices failed, keeping the URL's series", async () => {
  renderApp(
    `/records?equipment=T-1&${window}&devices=%5B%22eq-a%22%5D`,
    stream([], function* () { yield { items: [], end: { records: 0n } }; }, {
      listDevices() {
        throw new ConnectError("no", Code.PermissionDenied);
      },
    }),
  );
  expect(await screen.findByText("Your account lacks the role this needs. Ask an administrator to grant it.")).toBeInTheDocument();
  expect(screen.getByRole("checkbox", { name: "Device eq-a" })).toBeChecked();
});

test("a record's link is copied, reading that record alone in its capture", async () => {
  const writeText = vi.fn(() => Promise.resolve());
  Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });
  renderApp(`/records?equipment=T-1&${window}`, stream([], function* () { yield { items: [start(), record(7n)], end: { records: 1n } }; }));
  await userEvent.click(await screen.findByRole("button", { name: "Seq 7" }));
  await userEvent.click(screen.getByRole("button", { name: "Copy link to this record" }));
  expect(await screen.findByText("Copied")).toBeInTheDocument();
  const url = new URL(String(writeText.mock.calls[0]?.[0 as never]));
  expect(url.pathname).toBe("/records");
  expect([url.searchParams.get("capture"), url.searchParams.get("seqFrom"), url.searchParams.get("seqTo"), url.searchParams.get("devices")]).toEqual([capID, '"7"', '"7"', '["eq-a"]']);
});

test("without a clipboard, a record's link is offered to follow or copy by hand", async () => {
  Object.defineProperty(navigator, "clipboard", { value: undefined, configurable: true });
  renderApp(`/records?equipment=T-1&${window}`, stream([], function* () { yield { items: [start(), record(7n)], end: { records: 1n } }; }));
  await userEvent.click(await screen.findByRole("button", { name: "Seq 7" }));
  await userEvent.click(screen.getByRole("button", { name: "Copy link to this record" }));
  const link = await screen.findByRole("link", { name: "this link" });
  expect(new URL(link.getAttribute("href") ?? "").searchParams.get("seqFrom")).toBe('"7"');
  await userEvent.click(screen.getByRole("button", { name: `Copy ${capID}` }));
  expect(await screen.findByText("copy failed; select the title")).toBeInTheDocument();
});
