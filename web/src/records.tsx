import { timestampDate } from "@bufbuild/protobuf/wkt";
import { Code } from "@connectrpc/connect";
import { useQuery } from "@tanstack/react-query";
import { Link, useNavigate, useRouter, useSearch } from "@tanstack/react-router";
import { useVirtualizer } from "@tanstack/react-virtual";
import { useEffect, useMemo, useRef, useState, type ReactNode, type SyntheticEvent } from "react";

import { useMachine } from "@/api";
import { facts, Method, seqs, verdict } from "@/browser";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { ErrorNote } from "@/errors";
import { copyText, ShortId } from "@/id";
import { ExportLink } from "@/exports";
import type { CaptureStart, HSMSHeader, Incomplete, Record as TkRecord, UnknownTail } from "@/gen/tracekeep/v1/machine_pb";
import { cn } from "@/lib/utils";
import { directions, hexBytes, kindsRead, kindsSearch, predicatesOf, rememberEquipment, selectorOf, validateRecords, windowOf, type Kind, type RecordsSearch, type Window } from "@/selector";
import { useRecordStream, type RecordsRequest, type Row, type Stream } from "@/stream";
import { formatTime, Time, TimeOfDay, useZone } from "@/time";
import { draftOf, readDraft, RecentEquipment, WindowFields, type Draft } from "@/window";

// Records is the records page (api.md §10.3 *Pages*): a filter bar, QueryRecords streamed into a virtualized list,
// and the selected item's panel.
export function Records() {
  const search = useSearch({ from: "/records" });
  // Each search applied reads from its own moment: a cursor continues only the selector that issued it,
  // and the search applied again unchanged, a preset chosen again, reads anew.
  const [applied, setApplied] = useState(0);
  return <RecordsOf key={`${JSON.stringify(search)}|${String(applied)}`} search={search} onReapply={() => { setApplied((n) => n + 1); }} />;
}

function RecordsOf({ search, onReapply }: { search: RecordsSearch; onReapply: () => void }) {
  // A preset's window ends when the page reads the search, and holds while the search does.
  const [now] = useState(() => Date.now());
  const w = useMemo(() => windowOf(search, now), [search, now]);
  const req = useMemo(() => (search.equipment === undefined ? undefined : requestOf(search, w)), [search, w]);
  return (
    <div className="flex h-full flex-col gap-3">
      <FilterBar search={search} w={w} onReapply={onReapply} />
      {req === undefined ? (
        <p className="text-muted-foreground">Choose equipment to read its records.</p>
      ) : (
        <RecordList req={req} search={search} w={w} />
      )}
    </div>
  );
}

// requestOf is search's QueryRecords request over w.
export function requestOf(s: RecordsSearch, w: Window): RecordsRequest {
  return {
    selector: selectorOf(s, w),
    ...predicatesOf(s),
    seqFrom: s.seqFrom === undefined ? undefined : BigInt(s.seqFrom),
    seqTo: s.seqTo === undefined ? undefined : BigInt(s.seqTo),
    systemBytes: s.sb === undefined ? undefined : hexBytes(s.sb),
  };
}

const split = (v: string) =>
  v
    .split(",")
    .map((x) => x.trim())
    .filter((x) => x !== "");

// kindLabels name the kinds as the filter bar shows them, transport events last.
const kindLabels: [Kind, string][] = [["data", "data"], ["control", "control"], ["annotation", "annotation"], ["transport-event", "transport events"]];

function FilterBar({ search, w, onReapply }: { search: RecordsSearch; w: Window; onReapply: () => void }) {
  const navigate = useNavigate({ from: "/records" });
  const machine = useMachine();
  // The series to pick from are the applied equipment's in the applied window.
  const series = useQuery({
    queryKey: ["records", "devices", search.equipment, w.from.toISOString(), w.to.toISOString()],
    enabled: search.equipment !== undefined,
    queryFn: async ({ signal }) => (await machine.listDevices({ selector: selectorOf({ equipment: search.equipment }, w) }, { signal })).devices,
  });
  const [draft, setDraft] = useState(() => draftOf(search, w));
  const [f, setF] = useState({
    devices: search.devices ?? [],
    sources: search.sources ?? [],
    capture: search.capture ?? "",
    messages: (search.messages ?? []).join(", "),
    dir: search.dir ?? "",
    kinds: kindsRead(search),
    seqFrom: search.seqFrom ?? "",
    seqTo: search.seqTo ?? "",
    sb: search.sb ?? "",
  });
  const [problem, setProblem] = useState("");
  const set = (k: keyof typeof f) => (e: { target: { value: string } }) => {
    setF({ ...f, [k]: e.target.value });
  };

  const apply = (d: Draft, given: typeof f) => {
    const read = readDraft(d);
    // Another equipment keeps the window and the predicates, and leaves the series and the capture of the one it replaces.
    const g = read.equipment === (search.equipment ?? "") ? given : { ...given, devices: [], sources: [], capture: "", seqFrom: "", seqTo: "", sb: "" };
    setDraft(d);
    setF(g);
    const problems = [
      ...read.problems,
      g.kinds.length === 0 && "Choose a kind.",
      (g.seqFrom !== "" || g.seqTo !== "") && g.capture.trim() === "" && "A seq range needs a capture.",
      [g.seqFrom, g.seqTo].some((x) => x !== "" && !/^\d+$/.test(x)) && "A seq is a whole number.",
      g.sb.trim() !== "" && !/^[0-9a-fA-F]{8}$/.test(g.sb.trim()) && "System bytes are eight hex digits.",
      g.seqFrom !== "" && g.seqTo !== "" && /^\d+$/.test(g.seqFrom) && /^\d+$/.test(g.seqTo) && BigInt(g.seqFrom) > BigInt(g.seqTo) && "The seq range is reversed.",
    ].filter((p): p is string => typeof p === "string");
    if (problems.length > 0) {
      setProblem(problems.join(" "));
      return;
    }
    setProblem("");
    rememberEquipment(read.equipment);
    const messages = split(g.messages).map((m) => m.toUpperCase());
    const next: RecordsSearch = {
      equipment: read.equipment,
      devices: g.devices.length > 0 ? g.devices : undefined,
      sources: g.sources.length > 0 ? g.sources : undefined,
      capture: g.capture.trim() || undefined,
      ...read.window,
      messages: messages.length > 0 ? messages : undefined,
      dir: g.dir === "" ? undefined : (g.dir as RecordsSearch["dir"]),
      ...kindsSearch(g.kinds),
      seqFrom: g.seqFrom || undefined,
      seqTo: g.seqTo || undefined,
      sb: g.sb.trim().toLowerCase() || undefined,
    };
    // The router keeps an unchanged search as it is, so the page is told to read it again.
    if (JSON.stringify(validateRecords(next as Record<string, unknown>)) === JSON.stringify(search)) onReapply();
    else void navigate({ search: next });
  };
  const submit = (e: SyntheticEvent) => {
    e.preventDefault();
    apply(draft, f);
  };

  const field = (label: string, input: ReactNode) => (
    <label className="grid gap-1 text-sm">
      {label}
      {input}
    </label>
  );
  // Devices and sources are kept byte for byte, never retyped: a name may hold spaces or commas.
  // A filter's choices are the series' names, and any the URL selects that no series has, so it can be cleared.
  const names = (k: "devices" | "sources", label: string, every: string) => {
    const all = [...new Set([...(series.data ?? []).map((x) => (k === "devices" ? x.name : x.source)), ...f[k]])];
    return (
      <fieldset className="grid gap-1 text-sm">
        <legend className="mb-1">{label}s</legend>
        <div className="flex min-h-9 flex-wrap items-center gap-3">
          {all.length === 0 && <span className="text-muted-foreground">{every}</span>}
          {all.map((n) => (
            <label key={n} className="flex items-center gap-1 whitespace-pre">
              <input
                type="checkbox"
                aria-label={`${label} ${n}`}
                checked={f[k].includes(n)}
                onChange={() => { setF({ ...f, [k]: f[k].includes(n) ? f[k].filter((x) => x !== n) : [...f[k], n] }); }}
              />
              {n}
            </label>
          ))}
        </div>
      </fieldset>
    );
  };
  const advanced = [
    f.capture.trim() !== "" && `capture ${f.capture.trim().slice(0, 8)}…`,
    (f.seqFrom !== "" || f.seqTo !== "") && `seqs ${f.seqFrom}–${f.seqTo}`,
    f.sb.trim() !== "" && `system bytes ${f.sb.trim()}`,
  ].filter((x): x is string => typeof x === "string");
  return (
    <form onSubmit={submit} className="space-y-2" aria-label="Filters">
      <div className="flex flex-wrap items-end gap-x-3 gap-y-2">
        <WindowFields draft={draft} onChange={setDraft} onApply={(d) => { apply(d, f); }} />
        {names("devices", "Device", "every device")}
        {names("sources", "Source", "every source")}
        {field("Messages", <Input className="w-56" placeholder="S6F11, S2F*" value={f.messages} onChange={set("messages")} />)}
        {field(
          "Direction",
          <select className="h-9 rounded-md border border-input bg-transparent px-2 text-sm" value={f.dir} onChange={set("dir")}>
            <option value="">both</option>
            {directions.map((d) => (
              <option key={d} value={d}>{d}</option>
            ))}
          </select>,
        )}
        <fieldset className="grid gap-1 text-sm">
          <legend className="mb-1">Kinds</legend>
          <div className="flex h-9 items-center gap-3">
            {kindLabels.map(([k, label]) => (
              <label key={k} className="flex items-center gap-1">
                <input
                  type="checkbox"
                  checked={f.kinds.includes(k)}
                  onChange={() => {
                    setF({ ...f, kinds: f.kinds.includes(k) ? f.kinds.filter((x) => x !== k) : [...f.kinds, k] });
                  }}
                />
                {label}
              </label>
            ))}
          </div>
        </fieldset>
        <Button type="submit">Apply</Button>
        <RecentEquipment onPick={(equipment) => { apply({ ...draft, equipment }, f); }} />
      </div>
      {series.isError && <ErrorNote error={series.error} />}
      <details open={advanced.length > 0} aria-label={advanced.length > 0 ? `Advanced: ${advanced.join(", ")}` : "Advanced"} className="text-sm">
        <summary className="cursor-pointer text-muted-foreground">
          Advanced{advanced.length > 0 && ` · ${advanced.join(", ")}`}
        </summary>
        <div className="mt-2 flex flex-wrap items-end gap-3">
          {field("Capture", <Input className="w-80 font-mono text-xs" value={f.capture} onChange={set("capture")} />)}
          {field("Seq from", <Input className="w-28" inputMode="numeric" value={f.seqFrom} onChange={set("seqFrom")} />)}
          {field("Seq to", <Input className="w-28" inputMode="numeric" value={f.seqTo} onChange={set("seqTo")} />)}
          {field("System bytes", <Input className="w-28 font-mono text-xs" placeholder="hex" value={f.sb} onChange={set("sb")} />)}
        </div>
      </details>
      {problem !== "" && <p role="alert" className="text-sm text-destructive">{problem}</p>}
    </form>
  );
}

const hex = (b: Uint8Array) => Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
const message = (h: HSMSHeader) => `S${String(h.stream)}F${String(h.function)}${h.w ? " W" : ""}`;

// summary sums up what a capture's start knows of its records in the window (verdict).
export const summary = (start: CaptureStart) => verdict(start.completeness, start.capture?.captureMethod ?? "", start.completenessTruncated);

const recordHeight = 32;
const markerHeight = 52;

// matches tells whether a loaded record holds find: in its SML, its system bytes in hex, or as its seq.
function matches(row: Row, find: string): boolean {
  const it = row.item.item;
  if (it.case !== "record" || find === "") return false;
  const r = it.value;
  const f = find.toLowerCase();
  return r.sml.toLowerCase().includes(f) || (r.header !== undefined && hex(r.header.systemBytes).includes(f)) || String(r.seq).includes(find);
}

function RecordList({ req, search, w }: { req: RecordsRequest; search: RecordsSearch; w: Window }) {
  const { stream, more, stop } = useRecordStream(req);
  const [picked, setPicked] = useState<{ rows: Row[]; index: number } | undefined>();
  const [find, setFind] = useState("");
  // A selection belongs to the list it was made in; a new stream clears it.
  const selected = picked && stream.rows[picked.index] === picked.rows[picked.index] ? picked.index : undefined;
  const scroller = useRef<HTMLDivElement>(null);
  // eslint-disable-next-line react-hooks/incompatible-library -- the build runs no React Compiler to skip it
  const v = useVirtualizer({
    count: stream.rows.length,
    getScrollElement: () => scroller.current,
    estimateSize: (i) => (stream.rows[i]?.item.item.case === "record" ? recordHeight : markerHeight),
    overscan: 10,
  });
  const select = (i: number | undefined) => {
    setPicked(i === undefined ? undefined : { rows: stream.rows, index: i });
    if (i !== undefined) v.scrollToIndex(i, { align: "auto" });
  };
  // While a row is selected, ↑ and ↓ move to the row before or after it, and Esc closes its panel; a field keeps its keys.
  const keys = useRef<(e: KeyboardEvent) => void>(undefined);
  keys.current = (e: KeyboardEvent) => {
    if (selected === undefined || e.target instanceof HTMLInputElement || e.target instanceof HTMLSelectElement || e.target instanceof HTMLTextAreaElement) return;
    const to = e.key === "ArrowDown" ? selected + 1 : e.key === "ArrowUp" ? selected - 1 : undefined;
    if (e.key === "Escape") select(undefined);
    else if (to !== undefined && to >= 0 && to < stream.rows.length) {
      e.preventDefault();
      select(to);
    }
  };
  useEffect(() => {
    const on = (e: KeyboardEvent) => { keys.current?.(e); };
    window.addEventListener("keydown", on);
    return () => { window.removeEventListener("keydown", on); };
  }, []);
  const found = useMemo(() => stream.rows.flatMap((row, i) => (matches(row, find.trim()) ? [i] : [])), [stream.rows, find]);
  const step = (dir: 1 | -1) => {
    const from = selected ?? (dir === 1 ? -1 : stream.rows.length);
    select(dir === 1 ? (found.find((i) => i > from) ?? found[0]) : (found.findLast((i) => i < from) ?? found.at(-1)));
  };
  const records = stream.rows.filter((r) => r.item.item.case === "record").length;
  const { zone } = useZone();
  const dayOf = (row: Row | undefined) => {
    const it = row?.item.item;
    return it?.case === "record" && it.value.time ? formatTime(timestampDate(it.value.time), zone).slice(0, 10) : undefined;
  };
  return (
    // The list fills what the filters leave of the page, and the panel beside it scrolls on its own.
    <div className="flex min-h-80 flex-1 gap-4">
      <div className="flex min-w-0 flex-1 flex-col gap-2">
        <div className="flex flex-wrap items-center gap-2 text-sm">
          <label className="flex items-center gap-2">
            Find in the loaded records
            <Input className="h-8 w-56" placeholder="SML text, system bytes, seq" value={find} onChange={(e) => { setFind(e.target.value); }} />
          </label>
          <Button size="sm" variant="outline" aria-label="Previous match" title="Previous match" disabled={found.length === 0} onClick={() => { step(-1); }}>↑</Button>
          <Button size="sm" variant="outline" aria-label="Next match" title="Next match" disabled={found.length === 0} onClick={() => { step(1); }}>↓</Button>
          {find.trim() !== "" && (
            <span className="text-muted-foreground">
              {found.length === 0 ? "No match" : `${String(found.length)} ${found.length === 1 ? "match" : "matches"}`} in the {String(records)} loaded records; the server is not searched.
            </span>
          )}
          <span className="ml-auto">
            <ExportLink search={search} from={w.from} to={w.to} />
          </span>
        </div>
        <div className="flex min-h-0 flex-1 flex-col overflow-hidden rounded-md border">
          <div aria-hidden className="flex items-center gap-3 border-b bg-muted/50 px-2 py-1 font-mono text-xs text-muted-foreground">
            {columns.map(([label, width]) => <span key={label} className={cn("shrink-0", width)}>{label}</span>)}
          </div>
          <div ref={scroller} data-scroller="" className="min-h-0 flex-1 overflow-auto" role="list" aria-label="Records">
            <div className="relative w-full" style={{ height: v.getTotalSize() }}>
              {v.getVirtualItems().map((vi) => {
                const row = stream.rows[vi.index];
                return (
                  <div key={vi.key} role="listitem" className="absolute left-0 w-full" style={{ height: vi.size, transform: `translateY(${String(vi.start)}px)` }}>
                    <RowView row={row} day={dayOf(stream.rows[vi.index - 1]) !== dayOf(row)} w={w} search={search} selected={selected === vi.index} onSelect={() => { select(vi.index); }} />
                  </div>
                );
              })}
            </div>
          </div>
        </div>
        <StreamEnd stream={stream} records={records} more={more} stop={stop} />
      </div>
      {selected !== undefined && stream.rows[selected] && (
        <aside className="w-[30rem] max-w-[45%] shrink-0 space-y-3 overflow-auto rounded-md border p-3 text-sm" aria-label="Selected">
          <div className="flex items-center justify-between gap-2">
            <span className="text-xs text-muted-foreground">↑ ↓ move · Esc closes</span>
            <Button size="sm" variant="ghost" aria-label="Close" onClick={() => { select(undefined); }}>×</Button>
          </div>
          <Panel row={stream.rows[selected]} rows={stream.rows} index={selected} select={select} search={search} w={w} />
        </aside>
      )}
    </div>
  );
}

function StreamEnd({ stream, records, more, stop }: { stream: Stream; records: number; more: (cursor: string) => void; stop: () => void }) {
  const said = `${String(records)} ${records === 1 ? "record" : "records"} in the list`;
  if (stream.status === "streaming") {
    return (
      <div className="flex items-center gap-3 text-sm text-muted-foreground">
        <p>Reading… {said}.</p>
        <Button size="sm" variant="outline" onClick={stop}>Stop</Button>
      </div>
    );
  }
  if (stream.status === "interrupted") {
    const code = stream.error?.code ?? Code.Unknown;
    const final = code === Code.InvalidArgument || code === Code.PermissionDenied || code === Code.Unauthenticated;
    return (
      <div className="space-y-2">
        {code === Code.Canceled ? (
          <p className="text-sm font-medium">Stopped after {said}.</p>
        ) : (
          <>
            <p className="text-sm font-medium text-destructive">Interrupted after {said}.</p>
            <ErrorNote error={stream.error} />
          </>
        )}
        {!final && (
          <Button size="sm" variant="outline" onClick={() => { more(stream.cursor); }}>
            Continue
          </Button>
        )}
      </div>
    );
  }
  const end = stream.end;
  return (
    <div className="flex items-center gap-3 text-sm">
      <p>
        {said}{end && end.records !== BigInt(records) && ` (${String(end.records)} in the last page)`}
        {stream.incomplete ? <>; <Badge variant="warn">incomplete</Badge></> : "; complete."}
      </p>
      {end && end.cursor !== "" && (
        <Button size="sm" variant="outline" onClick={() => { more(end.cursor); }}>
          Next page
        </Button>
      )}
    </div>
  );
}

function RowView({ row, day, w, search, selected, onSelect }: { row: Row; day: boolean; w: Window; search: RecordsSearch; selected: boolean; onSelect: () => void }) {
  const it = row.item.item;
  const pick = (children: ReactNode, className?: string, label?: string) => (
    <button type="button" aria-label={label} aria-pressed={selected} onClick={onSelect} className={cn("flex h-full w-full items-center gap-3 px-2 text-left text-sm hover:bg-muted/50", selected && "bg-muted", className)}>
      {children}
    </button>
  );
  switch (it.case) {
    case "record":
      return pick(<RecordLine r={it.value} day={day} />, "font-mono text-xs", `Seq ${String(it.value.seq)}`);
    case "capture":
      return (
        <div className="flex h-full items-center border-y bg-secondary/60">
          {pick(
            <span className="min-w-0 truncate">
              Capture <ShortId id={it.value.capture?.captureId ?? ""} copy={false} /> · {it.value.capture?.device} · {it.value.capture?.source} · {it.value.capture?.state} — {summary(it.value)}
            </span>,
          )}
          {it.value.completenessTruncated && <TruncatedNote start={it.value} w={w} search={search} />}
        </div>
      );
    case "withheld":
      return pick(<span className="text-warn">{withheldText}</span>);
    case "incomplete":
      return pick(<span className="truncate text-warn">Incomplete: {incompleteText(it.value)}</span>);
    case "unknownTail":
      return pick(<span className="text-muted-foreground">{tailText(it.value)}</span>);
    default:
      return null;
  }
}

const withheldText = "Withheld: the capture's configuration has no policy, so none of its records follow.";
const tailText = (t: UnknownTail) => `Unknown tail${t.from !== undefined ? ` from seq ${String(t.from)}` : ""}${t.open ? "; the capture is still open" : ""}`;

function TruncatedNote({ start, w, search }: { start: CaptureStart; w: Window; search: RecordsSearch }) {
  return (
    <span className="shrink-0 px-2 text-xs">
      <Link
        to="/"
        search={{
          equipment: search.equipment,
          devices: start.capture ? [start.capture.device] : search.devices,
          sources: start.capture ? [start.capture.source] : search.sources,
          from: w.from.toISOString(),
          to: w.to.toISOString(),
        }}
        className="text-primary underline-offset-4 hover:underline"
      >
        the browser has it whole
      </Link>
    </span>
  );
}

function incompleteText(x: Incomplete): string {
  const where = [x.hour && `hour ${timestampDate(x.hour).toISOString().slice(0, 13)}Z`, seqs(x.seqFrom, x.seqTo)].filter(Boolean).join(", ");
  return `${x.reason}${where && ` (${where})`}${x.detail && `: ${x.detail}`}`;
}

// columns head the record list: a record's time of day, its date where it changes, seq, direction, message, system bytes and SML.
const columns: [string, string][] = [["Time", "w-44"], ["Seq", "w-16 text-right"], ["Dir", "w-10"], ["Message", "w-20"], ["System bytes", "w-20"], ["SML", "flex-1"]];
const arrows: Record<string, string> = { to_host: "E→H", to_equipment: "H→E" };
// channels colour the two directions as a scope's two channels, so a primary and its reply read as a pair.
const channels: Record<string, string> = { to_host: "text-to-host", to_equipment: "text-to-equipment" };

function RecordLine({ r, day }: { r: TkRecord; day: boolean }) {
  return (
    <>
      <span className="w-44 shrink-0"><TimeOfDay ts={r.time} withDate={day} /></span>
      <span className="w-16 shrink-0 text-right">{String(r.seq)}</span>
      <span className={cn("w-10 shrink-0 font-medium", channels[r.direction])} title={r.direction}>{arrows[r.direction] ?? r.direction}</span>
      <span className="w-20 shrink-0">{r.header && r.kind === "data" ? message(r.header) : r.kind}</span>
      <span className="w-20 shrink-0">{r.header ? hex(r.header.systemBytes) : ""}</span>
      <span className="min-w-0 flex-1 truncate text-muted-foreground">{r.kind === "data" ? r.sml.slice(0, 300).replace(/\s+/g, " ") : ""}</span>
      <span className="flex shrink-0 gap-1">
        {r.conflict && <Badge variant="destructive">conflict</Badge>}
        {r.excluded && <Badge variant="warn">excluded</Badge>}
        {r.unobserved && <Badge variant="secondary">unobserved</Badge>}
      </span>
    </>
  );
}

function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="contents">
      <dt className="text-muted-foreground">{label}</dt>
      <dd>{children}</dd>
    </div>
  );
}

// Loaded is what a record's panel needs of the list it is in: its rows, its index, the way to select another, and the search that read them.
interface Loaded {
  rows: Row[];
  index: number;
  select: (i: number) => void;
  search: RecordsSearch;
  w: Window;
}

function Panel({ row, ...loaded }: { row: Row } & Loaded) {
  const it = row.item.item;
  switch (it.case) {
    case "record":
      return <RecordPanel r={it.value} capture={row.capture} {...loaded} />;
    case "capture": {
      const c = it.value.capture;
      return (
        <>
          <h3 className="font-semibold">Capture <ShortId id={c?.captureId ?? ""} /></h3>
          <dl className="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1">
            <Field label="Device">{c?.device}</Field>
            <Field label="Source">{c?.source}</Field>
            <Field label="Method"><Method method={c?.captureMethod ?? ""} /></Field>
            <Field label="State">{c?.state}</Field>
            <Field label="Origin"><Time ts={c?.origin} /></Field>
            <Field label="Last record"><Time ts={c?.lastRecord} /></Field>
            {it.value.completeness &&
              facts(it.value.completeness)
                .filter(([, items]) => items.length > 0)
                .map(([label, items]) => <Field key={label} label={label}>{items.map((x, i) => <div key={i}>{x}</div>)}</Field>)}
          </dl>
          {it.value.completenessTruncated && <p className="text-warn">The completeness was cut to fit a message; the browser gives it whole.</p>}
        </>
      );
    }
    case "incomplete":
      return (
        <>
          <h3 className="font-semibold">Incomplete</h3>
          <p>{incompleteText(it.value)}</p>
          {it.value.packs.length > 0 && (
            <ul className="font-mono text-xs">
              {it.value.packs.map((p) => <li key={p}>{p}</li>)}
              {it.value.morePacks > 0 && <li>and {it.value.morePacks} more</li>}
            </ul>
          )}
        </>
      );
    case "withheld":
      return <p>{withheldText}</p>;
    case "unknownTail":
      return <p>{tailText(it.value)}</p>;
    default:
      return null;
  }
}

// recordAt is the index of the loaded record of capture at seq, if any.
const recordAt = (rows: Row[], capture: string, seq: bigint) =>
  rows.findIndex((row) => row.capture === capture && row.item.item.case === "record" && row.item.item.value.seq === seq);

// primaryOf is the index of the loaded primary a reply answers, the nearest before it of its capture, epoch, session and system bytes
// whose message is the reply's stream and the function before it; -1 when none is loaded.
export function primaryOf(rows: Row[], index: number): number {
  const at = rows[index];
  const reply = at.item.item.case === "record" ? at.item.item.value : undefined;
  const h = reply?.header;
  if (!reply || !h || h.function === 0) return -1;
  for (let i = index - 1; i >= 0; i--) {
    const it = rows[i].item.item;
    const p = it.case === "record" ? it.value : undefined;
    const ph = p?.header;
    if (p && ph && rows[i].capture === at.capture && p.kind === "data" && p.epoch === reply.epoch && ph.sessionId === h.sessionId &&
      hex(ph.systemBytes) === hex(h.systemBytes) && ph.stream === h.stream && ph.function === h.function - 1) return i;
  }
  return -1;
}

const linkClass = "text-primary underline-offset-4 hover:underline";

function RecordPanel({ r, capture, rows, index, select, search, w }: { r: TkRecord; capture: string } & Loaded) {
  const around = (ms: number) => new Date((r.time ? timestampDate(r.time).getTime() : 0) + ms).toISOString();
  // The context is the record's own series, named by its capture's start, which the list always holds before it.
  const start = rows.find((x) => x.capture === capture && x.item.item.case === "capture")?.item.item;
  const own = start?.case === "capture" ? start.value.capture : undefined;
  const series = { equipment: search.equipment, devices: own ? [own.device] : search.devices, sources: own ? [own.source] : search.sources };
  return (
    <>
      <h3 className="font-semibold">Seq {String(r.seq)}</h3>
      <dl className="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1">
        <Field label="Capture"><ShortId id={capture} /></Field>
        <Field label="Time"><Time ts={r.time} /></Field>
        <Field label="Hour"><Time ts={r.hour} /></Field>
        <Field label="Epoch">{r.epoch}</Field>
        <Field label="Kind">{r.kind}</Field>
        <Field label="Direction">{r.direction}</Field>
        {r.header && (
          <>
            {r.kind === "data" && <Field label="Message">{message(r.header)}</Field>}
            <Field label="Session id">{r.header.sessionId}</Field>
            <Field label="System bytes"><span className="font-mono">{hex(r.header.systemBytes)}</span></Field>
          </>
        )}
        <Field label="Flags">{[r.conflict && "conflict", r.excluded && "excluded", r.unobserved && "unobserved"].filter(Boolean).join(", ") || "—"}</Field>
      </dl>
      {r.holders.length > 0 && (
        <section>
          <h4 className="font-medium">Holders</h4>
          <ul className="font-mono text-xs">
            {r.holders.map((h) => <li key={h.packId}>{h.packId} ({h.state})</li>)}
          </ul>
        </section>
      )}
      {r.kind === "data" && (
        <section className="space-y-1">
          <h4 className="font-medium">SML</h4>
          {r.smlError !== "" ? (
            <p className="text-destructive">The body does not render: {r.smlError}</p>
          ) : (
            <pre className="max-h-80 overflow-auto rounded bg-muted p-2 text-xs whitespace-pre-wrap">{r.sml}</pre>
          )}
          {r.smlTruncated && <p className="text-warn">The SML was cut at 64 KiB.</p>}
        </section>
      )}
      {r.kind === "data" && r.hour && r.header && (r.header.function % 2 === 1 ? (
        <Transaction capture={capture} r={r} rows={rows} select={select} />
      ) : (
        <Reply rows={rows} index={index} select={select} search={search} w={w} capture={capture} systemBytes={hex(r.header.systemBytes)} />
      ))}
      <section className="space-y-1">
        <h4 className="font-medium">Context</h4>
        <p className="flex flex-wrap gap-x-4">
          <Link className={linkClass} to="/records" search={{ ...series, from: w.from.toISOString(), to: w.to.toISOString(), capture, seqFrom: String(r.seq > 50n ? r.seq - 50n : 0n), seqTo: String(r.seq + 50n) }}>
            50 seqs either side
          </Link>
          {r.time && (
            <Link className={linkClass} to="/records" search={{ ...series, from: around(-60_000), to: around(60_000) }}>
              A minute either side
            </Link>
          )}
        </p>
        <p className="text-xs text-muted-foreground">Either reads every message and direction of the series; the seqs within the window.</p>
      </section>
      <CopyLink search={{ ...series, from: w.from.toISOString(), to: w.to.toISOString(), capture, seqFrom: String(r.seq), seqTo: String(r.seq) }} />
    </>
  );
}

// CopyLink copies the address of a page that reads this record alone: its capture, its seq and the window.
function CopyLink({ search }: { search: RecordsSearch }) {
  const router = useRouter();
  const [copied, setCopied] = useState<boolean | undefined>();
  const href = new URL(router.buildLocation({ to: "/records", search }).href, window.location.origin).href;
  const copy = async () => { setCopied(await copyText(href)); };
  return (
    <p className="flex items-center gap-2">
      <Button size="sm" variant="outline" onClick={() => { void copy(); }}>Copy link to this record</Button>
      {copied !== undefined && (
        <span className="text-muted-foreground" role="status">
          {copied ? "Copied" : <>The browser gave no clipboard; <a className={linkClass} href={href}>this link</a> is the record's.</>}
        </span>
      )}
    </p>
  );
}

// Reply tells a reply's primary: selected when it is loaded, else searched by the reply's system bytes in its capture and the window.
function Reply({ rows, index, select, search, w, capture, systemBytes }: Omit<Loaded, "search"> & { search: RecordsSearch; capture: string; systemBytes: string }) {
  const p = primaryOf(rows, index);
  const it = p >= 0 ? rows[p].item.item : undefined;
  return (
    <section className="space-y-1">
      <h4 className="font-medium">Transaction</h4>
      {it?.case === "record" ? (
        <p>
          A reply to{" "}
          <button type="button" className={linkClass} onClick={() => { select(p); }}>
            seq {String(it.value.seq)}
          </button>
          , its primary; the primary's panel looks the transaction up.
        </p>
      ) : (
        <p>
          A reply whose primary is not in the list:{" "}
          <Link className={linkClass} to="/records" search={{ equipment: search.equipment, devices: search.devices, sources: search.sources, from: w.from.toISOString(), to: w.to.toISOString(), capture, sb: systemBytes }}>
            the records of system bytes {systemBytes}
          </Link>
          .
        </p>
      )}
    </section>
  );
}

function Transaction({ capture, r, rows, select }: { capture: string; r: TkRecord; rows: Row[]; select: (i: number) => void }) {
  const machine = useMachine();
  const hourISO = r.hour ? timestampDate(r.hour).toISOString() : "";
  const q = useQuery({
    queryKey: ["transaction", capture, String(r.seq), hourISO],
    queryFn: async ({ signal }) => await machine.findTransaction({ captureId: capture, seq: r.seq, hour: r.hour }, { signal }),
  });
  return (
    <section className="space-y-1">
      <h4 className="font-medium">Transaction</h4>
      {q.isPending ? (
        <p className="text-muted-foreground">Looking it up…</p>
      ) : q.isError ? (
        <ErrorNote error={q.error} />
      ) : (
        <>
          <p>
            Outcome: <Badge variant={q.data.outcome === "matched" ? "ok" : "warn"}>{q.data.outcome}</Badge>
            {q.data.windowEnd !== undefined && ` · the reply window ends at seq ${String(q.data.windowEnd)}`}
            {` · ${String(q.data.hours.length)} ${q.data.hours.length === 1 ? "hour" : "hours"} searched`}
          </p>
          <ul aria-label="Transaction records" className="space-y-0.5 font-mono text-xs">
            {q.data.records.map((t, i) => {
              const seq = t.record?.seq ?? 0n;
              const at = recordAt(rows, capture, seq);
              const said = `seq ${String(seq)}`;
              return (
                <li key={i}>
                  {at >= 0 ? <button type="button" className={linkClass} onClick={() => { select(at); }}>{said}</button> : said}{" "}
                  {t.record?.header ? message(t.record.header) : t.record?.kind} {t.record?.direction} — {t.roles.join(", ")}
                  {t.valid && " ✓"}
                  {!t.inWindow && !t.roles.includes("primary") && " (outside the reply window)"}
                </li>
              );
            })}
          </ul>
          {q.data.gaps.map((g, i) => (
            <p key={i} className="text-warn">
              Gap: {g.reason}
              {g.hours.map((h, j) => (
                <span key={j}>
                  {j === 0 ? ", hours " : ", "}
                  <Time ts={h} />
                </span>
              ))}
              {g.packId !== undefined && `, pack ${g.packId}`}{g.seq !== undefined && `, seq ${String(g.seq)}`}{g.detail && `: ${g.detail}`}
            </p>
          ))}
          {q.data.conflicts.map((c) => (
            <p key={String(c.seq)} className="text-destructive">
              Conflict at seq {String(c.seq)}: {c.versions.map((v) => v.packIds.join(" + ")).join(" vs ")}
            </p>
          ))}
          {q.data.unreadable.map((u) => (
            <p key={u.packId} className="text-destructive">Unreadable pack {u.packId}: {u.error}</p>
          ))}
        </>
      )}
    </section>
  );
}
