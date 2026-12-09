import type { Timestamp } from "@bufbuild/protobuf/wkt";
import { timestampDate } from "@bufbuild/protobuf/wkt";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate, useSearch } from "@tanstack/react-router";
import { useEffect, useRef, useState, type ReactNode, type SyntheticEvent } from "react";

import { useMachine } from "@/api";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { ErrorNote } from "@/errors";
import { ShortId } from "@/id";
import { ExportLink } from "@/exports";
import type { Capture, Completeness, Device, Hour, Thinning } from "@/gen/tracekeep/v1/machine_pb";
import { rememberEquipment, selectorOf, windowOf, type SelectorSearch, type Window } from "@/selector";
import { Time } from "@/time";
import { draftOf, readDraft, RecentEquipment, WindowFields, type Draft } from "@/window";

const hour = 3_600_000;

// Browser is the browser page (api.md §10.3 *Pages*): equipment and a window, its series (device and source),
// and the selected series' captures with each capture's completeness hour by hour.
export function Browser() {
  const search = useSearch({ from: "/" });
  const client = useQueryClient();
  // A preset's window ends at the time the page opened it, so its queries keep their keys until it is opened again.
  const [now, setNow] = useState(() => Date.now());
  const w = windowOf(search, now);
  const reopen = () => {
    setNow(Date.now());
    void client.invalidateQueries({ queryKey: ["browser"] });
  };
  return (
    <div className="space-y-8">
      <EquipmentForm key={JSON.stringify([search.equipment, search.last, search.from, search.to, now])} search={search} w={w} onOpen={reopen} />
      {search.equipment === undefined ? (
        <p className="text-muted-foreground">Type an equipment ID to browse its devices.</p>
      ) : (
        <>
          <div className="flex items-center gap-4">
            <Button asChild size="sm">
              <Link
                to="/records"
                search={{ equipment: search.equipment, devices: search.devices, sources: search.sources, from: w.from.toISOString(), to: w.to.toISOString() }}
              >
                View records
              </Link>
            </Button>
            <ExportLink search={search} from={w.from} to={w.to} />
          </div>
          <Devices search={search} w={w} />
          {search.devices === undefined && search.sources === undefined ? (
            <p className="text-muted-foreground">Select devices or sources to list their captures.</p>
          ) : (
            <>
              <Captures search={search} w={w} />
              <CompletenessByHour search={search} w={w} />
            </>
          )}
        </>
      )}
    </div>
  );
}

function EquipmentForm({ search, w, onOpen }: { search: SelectorSearch; w: Window; onOpen: () => void }) {
  const navigate = useNavigate({ from: "/" });
  const [draft, setDraft] = useState(() => draftOf(search, w));
  const [problem, setProblem] = useState("");

  const open = (d: Draft) => {
    setDraft(d);
    const { equipment, window, problems } = readDraft(d);
    if (problems.length > 0) {
      setProblem(problems.join(" "));
      return;
    }
    rememberEquipment(equipment);
    onOpen();
    const same = equipment === search.equipment;
    void navigate({ search: { equipment, devices: same ? search.devices : undefined, sources: same ? search.sources : undefined, ...window } });
  };
  const submit = (e: SyntheticEvent) => {
    e.preventDefault();
    open(draft);
  };

  return (
    <form onSubmit={submit} className="space-y-3">
      <div className="flex flex-wrap items-end gap-3">
        <WindowFields draft={draft} onChange={setDraft} onApply={(d) => { if (d.equipment.trim() === "") setDraft(d); else open(d); }} />
        <Button type="submit">Open</Button>
      </div>
      {problem !== "" && <p role="alert" className="text-sm text-destructive">{problem}</p>}
      <RecentEquipment onPick={(t) => { open({ ...draft, equipment: t }); }} />
    </form>
  );
}

// keyOf is a query's key from its selector's parts; a Timestamp holds a bigint, which a key cannot.
function keyOf(op: string, s: SelectorSearch, w: Window) {
  return ["browser", op, s.equipment, s.devices, s.sources, w.from.toISOString(), w.to.toISOString()];
}

function Section({ title, children }: { title: string; children: ReactNode }) {
  return (
    <section className="space-y-2">
      <h2 className="text-base font-semibold">{title}</h2>
      {children}
    </section>
  );
}

function Flag({ on, label }: { on: boolean; label: string }) {
  return on ? <Badge variant="warn">{label}</Badge> : <span className="text-muted-foreground">—</span>;
}

// Method names a capture's or series' method; a log capture is reconstructed from the host program's log and claims no coverage (logfeed.md §15.8).
export function Method({ method }: { method: string }) {
  if (method === "log") {
    return <Badge variant="outline" title="Reconstructed from the host program's log: it claims no coverage, and what the log lacks is missing unsaid">log · reconstructed</Badge>;
  }
  return <span>{method === "" ? "—" : method}</span>;
}

function Devices({ search, w }: { search: SelectorSearch; w: Window }) {
  const machine = useMachine();
  const navigate = useNavigate({ from: "/" });
  const q = useQuery({
    queryKey: keyOf("devices", { equipment: search.equipment }, w),
    queryFn: async ({ signal }) => (await machine.listDevices({ selector: selectorOf({ equipment: search.equipment }, w) }, { signal })).devices,
  });
  // A row is a series; the selector intersects its devices and sources, an empty list admitting all, so a row is covered when both lists admit it.
  const picked = search.devices !== undefined || search.sources !== undefined;
  const covered = (d: Device) => picked && (search.devices ?? [d.name]).includes(d.name) && (search.sources ?? [d.source]).includes(d.source);
  // An equipment with one series selects it by itself, once for its window: nothing else could be chosen, and a deselection stays.
  const only = q.data?.length === 1 ? q.data[0] : undefined;
  const auto = useRef<string>(undefined);
  const autoKey = JSON.stringify([search.equipment, w.from.toISOString(), w.to.toISOString()]);
  useEffect(() => {
    if (!only || auto.current === autoKey) return;
    auto.current = autoKey;
    if (!picked) void navigate({ search: (prev) => ({ ...prev, devices: [only.name], sources: [only.source] }), replace: true });
  }, [only, picked, navigate, autoKey]);
  // A series' row selects that series alone, and selects none when it is the selection already.
  const pick = (d: Device) => {
    const alone = search.devices?.length === 1 && search.devices[0] === d.name && search.sources?.length === 1 && search.sources[0] === d.source;
    void navigate({ search: (prev) => ({ ...prev, devices: alone ? undefined : [d.name], sources: alone ? undefined : [d.source] }) });
  };
  const toggle = (k: "devices" | "sources", v: string) => {
    const xs = search[k] ?? [];
    const next = xs.includes(v) ? xs.filter((x) => x !== v) : [...xs, v];
    void navigate({ search: (prev) => ({ ...prev, [k]: next.length > 0 ? next : undefined }) });
  };
  // A method selects the sources of its series, a source being one recorder deployment of one method.
  const sourcesOf = (m: string) => [...new Set(q.data?.filter((d) => d.captureMethod === m).map((d) => d.source))];
  const methodOn = (m: string) => sourcesOf(m).every((x) => (search.sources ?? []).includes(x));
  const toggleMethod = (m: string) => {
    const ms = sourcesOf(m);
    const xs = search.sources ?? [];
    const next = methodOn(m) ? xs.filter((x) => !ms.includes(x)) : [...new Set([...xs, ...ms])];
    void navigate({ search: (prev) => ({ ...prev, sources: next.length > 0 ? next : undefined }) });
  };
  // A filter's choices are the rows' names, and any the URL selects that no row has, so it can be cleared.
  const filter = (k: "devices" | "sources", label: string, names: string[]) => (
    <fieldset className="flex flex-wrap items-center gap-3 text-sm">
      <legend className="mb-1 font-medium">{label}s</legend>
      {[...new Set([...names, ...(search[k] ?? [])])].map((n) => (
        <label key={n} className="flex items-center gap-1 whitespace-pre">
          <input type="checkbox" aria-label={`${label} ${n}`} checked={(search[k] ?? []).includes(n)} onChange={() => { toggle(k, n); }} />
          {n}
        </label>
      ))}
    </fieldset>
  );
  return (
    <Section title="Devices">
      {q.isPending ? (
        <p className="text-muted-foreground">Loading…</p>
      ) : q.isError ? (
        <ErrorNote error={q.error} />
      ) : q.data.length === 0 ? (
        <p className="text-muted-foreground">The equipment has no device with a capture in the window.</p>
      ) : (
        <>
          <div className="flex flex-wrap gap-x-10 gap-y-3">
          {filter("devices", "Device", q.data.map((d) => d.name))}
          {filter("sources", "Source", q.data.map((d) => d.source))}
          <fieldset className="flex flex-wrap items-center gap-3 text-sm">
            <legend className="mb-1 font-medium">Methods</legend>
            {[...new Set(q.data.map((d) => d.captureMethod).filter((m) => m !== ""))].map((m) => (
              <label key={m} className="flex items-center gap-1">
                <input type="checkbox" aria-label={`Method ${m}`} checked={methodOn(m)} onChange={() => { toggleMethod(m); }} />
                {m}
              </label>
            ))}
          </fieldset>
          </div>
          <Table aria-label="Series">
            <TableHeader>
              <TableRow>
                <TableHead />
                <TableHead>Device</TableHead>
                <TableHead>Source</TableHead>
                <TableHead>Method</TableHead>
                <TableHead>Endpoint</TableHead>
                <TableHead>Device id</TableHead>
                <TableHead>Open captures</TableHead>
                <TableHead>Overlap</TableHead>
                <TableHead>Last record</TableHead>
                <TableHead>Gap</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {q.data.map((d) => (
                // The whole row selects its series; its button is the row's keyboard control, its click the row's.
                <TableRow key={JSON.stringify([d.name, d.source])} data-state={covered(d) ? "selected" : undefined} className="cursor-pointer" onClick={() => { pick(d); }}>
                  <TableCell>{covered(d) && <Badge variant="secondary">selected</Badge>}</TableCell>
                  <TableCell className="font-medium whitespace-pre">
                    <button
                      type="button"
                      aria-label={`Series ${d.name} ${d.source}`}
                      aria-pressed={search.devices?.length === 1 && search.devices[0] === d.name && search.sources?.length === 1 && search.sources[0] === d.source}
                      className="text-left underline-offset-4 hover:underline"
                    >
                      {d.name}
                    </button>
                  </TableCell>
                  <TableCell className="whitespace-pre">{d.source}</TableCell>
                  <TableCell><Method method={d.captureMethod} /></TableCell>
                  <TableCell>{d.equipmentEndpoint ?? "—"}</TableCell>
                  <TableCell>{d.deviceId === undefined ? "—" : String(d.deviceId)}</TableCell>
                  <TableCell>{String(d.openCaptures)}</TableCell>
                  <TableCell><Flag on={d.overlap} label="overlap" /></TableCell>
                  <TableCell><Time ts={d.lastRecord} /></TableCell>
                  <TableCell><Flag on={d.gap} label="gap" /></TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </>
      )}
    </Section>
  );
}

// thinningText names a thinned stream and function with its sampling rule, or its source when that does not parse.
export function thinningText(t: Thinning): string {
  const sf = `S${String(t.stream)}F${String(t.function)}`;
  if (t.keepEveryN !== undefined) return `${sf} every ${String(t.keepEveryN)}`;
  if (t.keepIntervalMs !== undefined) return `${sf} every ${String(t.keepIntervalMs)} ms`;
  return `${sf} ${t.source}`;
}

export function Interval({ start, end }: { start: Timestamp | undefined; end: Timestamp | undefined }) {
  return (
    <span>
      {start === undefined ? "open" : <Time ts={start} />} – <Time ts={end} />
    </span>
  );
}

function Captures({ search, w }: { search: SelectorSearch; w: Window }) {
  const machine = useMachine();
  const q = useQuery({
    queryKey: keyOf("captures", search, w),
    queryFn: async ({ signal }) => (await machine.listCaptures({ selector: selectorOf({ equipment: search.equipment, devices: search.devices, sources: search.sources }, w) }, { signal })).captures,
  });
  return (
    <Section title="Captures">
      {q.isPending ? (
        <p className="text-muted-foreground">Loading…</p>
      ) : q.isError ? (
        <ErrorNote error={q.error} />
      ) : q.data.length === 0 ? (
        <p className="text-muted-foreground">No capture of the selected devices meets the window.</p>
      ) : (
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Capture</TableHead>
              <TableHead>Device</TableHead>
              <TableHead>Source</TableHead>
              <TableHead>Method</TableHead>
              <TableHead>State</TableHead>
              <TableHead>Origin</TableHead>
              <TableHead>Last record</TableHead>
              <TableHead>Overlap</TableHead>
              <TableHead>Thinning</TableHead>
              <TableHead>Unregistered</TableHead>
              <TableHead />
            </TableRow>
          </TableHeader>
          <TableBody>
            {q.data.map((c) => (
              <TableRow key={c.captureId}>
                <TableCell><ShortId id={c.captureId} /></TableCell>
                <TableCell>{c.device}</TableCell>
                <TableCell>{c.source}</TableCell>
                <TableCell><Method method={c.captureMethod} /></TableCell>
                <TableCell><Badge variant="secondary">{c.state}</Badge></TableCell>
                <TableCell><Time ts={c.origin} /></TableCell>
                <TableCell><Time ts={c.lastRecord} /></TableCell>
                <TableCell><Flag on={c.overlap} label="overlap" /></TableCell>
                <TableCell>{c.thinning.length === 0 ? "—" : c.thinning.map((t) => <div key={`${String(t.stream)}/${String(t.function)}`} title={t.source}>{thinningText(t)}</div>)}</TableCell>
                <TableCell>
                  {c.unregistered.length === 0 ? "—" : c.unregistered.map((u, i) => <div key={i}><Interval start={u.start} end={u.end} /></div>)}
                </TableCell>
                <TableCell>
                  <RecordsLink search={search} capture={c} from={w.from} to={w.to}>Records</RecordsLink>
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}
    </Section>
  );
}

// RecordsLink opens the records of the selected series, or of one capture, between from and to.
function RecordsLink({ search, capture, from, to, label, children }: { search: SelectorSearch; capture?: Capture; from: Date; to: Date; label?: string; children: ReactNode }) {
  return (
    <Link
      aria-label={label ?? (capture ? `Records of ${capture.captureId}` : undefined)}
      to="/records"
      search={{
        equipment: search.equipment,
        devices: capture ? [capture.device] : search.devices,
        sources: capture ? [capture.source] : search.sources,
        capture: capture?.captureId,
        from: from.toISOString(),
        to: to.toISOString(),
      }}
      className="text-primary underline-offset-4 hover:underline"
    >
      {children}
    </Link>
  );
}

export const seqs = (a: bigint | undefined, b: bigint | undefined) =>
  a === undefined || b === undefined ? "" : a === b ? `seq ${String(a)}` : `seqs ${String(a)}–${String(b)}`;

// verdict sums up what a capture's completeness knows of its records in the window, and claims no more:
// what is missing, a completeness cut to fit, and a log capture's lack of a coverage claim, else that no gap is known.
export function verdict(c: Completeness | undefined, method: string, truncated: boolean): string {
  const parts = c
    ? facts(c)
        .filter(([label, items]) => items.length > 0 && !healthy.has(label) && label !== "Unknown tail")
        .map(([label, items]) => `${label.toLowerCase()} ${String(items.length)}`)
    : [];
  if (c?.unknownTailFrom !== undefined) parts.push(`unknown tail from seq ${String(c.unknownTailFrom)}`);
  if (truncated) parts.push("completeness cut to fit");
  if (method === "log") parts.push("reconstructed from a log, no coverage claimed");
  if (parts.length > 0) return parts.join(" · ");
  return c ? noGap : "no completeness";
}

const noGap = "no known gap";
// healthy are the facts that say what is there rather than what is missing.
const healthy = new Set(["Frontier", "Retained"]);

// facts are a capture's completeness as labelled lists, the empty ones left out.
export function facts(c: Completeness): [string, ReactNode[]][] {
  return [
    ["Frontier", c.frontier === undefined ? [] : [`seq ${String(c.frontier)}`]],
    ["Retained", c.retained.map((r) => <>{seqs(r.seqFrom, r.seqTo)}, <Interval start={r.from} end={r.to} /></>)],
    ["Evicted", c.evicted.map((r) => <>{seqs(r.seqFrom, r.seqTo)}{r.from && <>, <Interval start={r.from} end={r.to} /></>}</>)],
    ["Deferred", c.deferred.map((d) => <>seq {String(d.seq)} at <Time ts={d.time} />, {d.state}</>)],
    ["Gaps", c.gaps.map((g) => <>{seqs(g.seqFrom, g.seqTo)}, {g.openStart ? "from the origin" : <Time ts={g.start} />} – <Time ts={g.end} /></>)],
    ["Declared losses", c.losses.map((l) => <>{seqs(l.seqFrom, l.seqTo) || "a pack's coverage"}{l.from && <>, <Interval start={l.from} end={l.to} /></>}{l.actionId !== "" && `, action ${l.actionId}`}</>)],
    ["Crash gaps", c.crashGaps.map((g) => <Interval start={g.start} end={g.end} />)],
    ["Conflicts", c.conflicts.map((x) => <>{seqs(x.seqFrom, x.seqTo)}, {x.state}</>)],
    ["Unknown tail", c.unknownTailFrom === undefined ? [] : [`from seq ${String(c.unknownTailFrom)}`]],
  ];
}

// Cell is one capture's part of an hour: its scope, with a link to the capture's records of the hour, or its ranges retention evicted.
function Cell({ h, capture, search, start }: { h: Hour; capture: Capture; search: SelectorSearch; start: Date | undefined }) {
  const captureId = capture.captureId;
  const s = h.scopes.find((x) => x.captureId === captureId);
  if (s) {
    const ranges = s.packs.flatMap((p) => p.ranges);
    const lo = ranges.reduce<bigint | undefined>((m, r) => (m === undefined || r.seqFrom < m ? r.seqFrom : m), undefined);
    const hi = ranges.reduce<bigint | undefined>((m, r) => (m === undefined || r.seqTo > m ? r.seqTo : m), undefined);
    return (
      <span>
        <Badge variant="secondary">{s.state}</Badge> {s.packs.length} {s.packs.length === 1 ? "pack" : "packs"}{lo !== undefined && `, ${seqs(lo, hi)}`}
        {start && (
          <>
            {" · "}
            <RecordsLink search={search} capture={capture} from={start} to={new Date(start.getTime() + hour)} label={`Records of ${captureId} in the hour`}>
              records
            </RecordsLink>
          </>
        )}
      </span>
    );
  }
  if (h.evicted.includes(captureId)) return <Badge variant="warn">evicted</Badge>;
  return <span className="text-muted-foreground">—</span>;
}

// hasIssue tells whether an hour lacks records it should hold: evicted, parked or lost, or none within a capture's span.
const hasIssue = (h: Hour) => h.evicted.length > 0 || h.deferred.length > 0 || h.losses.length > 0 || (h.noData && h.spanned);

// hourNotes are what an hour without scopes holds instead: parked seqs, declared losses, or no data.
function hourNotes(h: Hour): string {
  const notes: string[] = [];
  if (h.deferred.length > 0) notes.push(`${h.deferred.length} deferred`);
  if (h.losses.length > 0) notes.push(`${h.losses.length} declared ${h.losses.length === 1 ? "loss" : "losses"}`);
  if (h.noData) notes.push(h.spanned ? "no data within a capture's span" : "no data");
  return notes.join(", ");
}

function CompletenessByHour({ search, w }: { search: SelectorSearch; w: Window }) {
  const machine = useMachine();
  const [issuesOnly, setIssuesOnly] = useState(false);
  const q = useQuery({
    queryKey: keyOf("packs", search, w),
    queryFn: async ({ signal }) => await machine.listPacks({ selector: selectorOf({ equipment: search.equipment, devices: search.devices, sources: search.sources }, w) }, { signal }),
  });
  if (q.isPending) return <Section title="Completeness"><p className="text-muted-foreground">Loading…</p></Section>;
  if (q.isError) return <Section title="Completeness"><ErrorNote error={q.error} /></Section>;
  const caps = q.data.captures.flatMap((c) => (c.capture && c.completeness ? [{ capture: c.capture, completeness: c.completeness }] : []));
  const shown = issuesOnly ? q.data.hours.filter(hasIssue) : q.data.hours;
  const list = (fs: [string, ReactNode[]][]) => (
    <dl className="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1">
      {fs.map(([label, items]) => (
        <div key={label} className="contents">
          <dt className="text-muted-foreground">{label}</dt>
          <dd>{items.map((it, i) => <div key={i}>{it}</div>)}</dd>
        </div>
      ))}
    </dl>
  );
  return (
    <Section title="Completeness">
      {caps.map(({ capture, completeness }) => {
        // ListPacks gives a completeness whole, never cut to fit.
        const v = verdict(completeness, capture.captureMethod, false);
        const fs = facts(completeness).filter(([, items]) => items.length > 0);
        const there = fs.filter(([label]) => healthy.has(label));
        return (
          <div key={capture.captureId} className="space-y-2 rounded-md border p-3 text-sm">
            <p className="font-medium">
              <ShortId id={capture.captureId} /> · {capture.device} · {capture.source}{" "}
              <Badge variant={v === noGap ? "ok" : "warn"}>{v}</Badge>
            </p>
            {list(fs.filter(([label]) => !healthy.has(label)))}
            {there.length > 0 && (
              <details>
                <summary className="cursor-pointer text-muted-foreground">What is there: {there.map(([label]) => label.toLowerCase()).join(" and ")}</summary>
                {list(there)}
              </details>
            )}
          </div>
        );
      })}
      <label className="flex items-center gap-2 text-sm">
        <input type="checkbox" checked={issuesOnly} onChange={(e) => { setIssuesOnly(e.target.checked); }} />
        Hours with issues only
        <span className="text-muted-foreground">({String(shown.length)} of {String(q.data.hours.length)} shown)</span>
      </label>
      <Table aria-label="Hours">
        <TableHeader>
          <TableRow>
            <TableHead>Hour</TableHead>
            {caps.map(({ capture }) => (
              <TableHead key={capture.captureId} className="font-mono text-xs" title={capture.captureId}>
                {capture.captureId.slice(0, 8)} · {capture.device} · {capture.source}
              </TableHead>
            ))}
            <TableHead>Notes</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {shown.map((h) => {
            const start = h.hour ? timestampDate(h.hour) : undefined;
            return (
              <TableRow key={start?.toISOString()}>
                <TableCell>
                  {start ? (
                    <RecordsLink search={search} from={start} to={new Date(start.getTime() + hour)}>
                      <Time ts={h.hour} />
                    </RecordsLink>
                  ) : "—"}
                </TableCell>
                {caps.map(({ capture }) => <TableCell key={capture.captureId}><Cell h={h} capture={capture} search={search} start={start} /></TableCell>)}
                <TableCell>{hourNotes(h)}</TableCell>
              </TableRow>
            );
          })}
        </TableBody>
      </Table>
    </Section>
  );
}
