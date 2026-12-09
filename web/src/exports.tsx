import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate, useParams, useSearch } from "@tanstack/react-router";
import { useState } from "react";

import { useMachine } from "@/api";
import { can } from "@/auth";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { ErrorNote } from "@/errors";
import type { ExportJob, Selector } from "@/gen/tracekeep/v1/machine_pb";
import { useMe } from "@/me";
import { hasPredicates, predicatesOf, selectorOf, windowOf, type RecordsSearch } from "@/selector";
import { Time } from "@/time";

// ended are the states a job leaves no more; expired is a done job too near its deadline for a URL.
const ended = new Set(["done", "failed", "cancelled", "expired"]);

// download opens a bundle's URL; tests replace it, since jsdom navigates nowhere.
export const download = { open: (url: string) => { window.location.assign(url); } };

const size = (n: bigint | undefined) => {
  if (n === undefined) return "—";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let v = Number(n);
  let u = 0;
  while (v >= 1024 && u < units.length - 1) {
    v /= 1024;
    u++;
  }
  return `${u === 0 ? String(v) : v.toFixed(1)} ${units[u] ?? "B"}`;
};

function StateBadge({ state }: { state: string }) {
  const variant = state === "done" ? "ok" : state === "failed" || state === "expired" ? "destructive" : state === "cancelled" ? "outline" : "secondary";
  return <Badge variant={variant}>{state}</Badge>;
}

// SelectorText says what a selector selects and over which window.
function SelectorText({ sel }: { sel: Selector | undefined }) {
  if (!sel) return <span className="text-muted-foreground">—</span>;
  return (
    <span>
      {sel.equipmentId} · {sel.devices.length > 0 ? sel.devices.join(", ") : "every device"} · {sel.sources.length > 0 ? sel.sources.join(", ") : "every source"}
      {sel.captureId !== undefined && <> · capture <span className="font-mono text-xs">{sel.captureId}</span></>}
      <br />
      <Time ts={sel.from} /> – <Time ts={sel.to} />
    </span>
  );
}

// ExportLink starts a new export of a page's selector and window, with the records page's predicates, for a principal whose roles admit exports.
export function ExportLink({ search, from, to }: { search: RecordsSearch; from: Date; to: Date }) {
  const me = useMe();
  if (!can.export(me) || search.equipment === undefined) return null;
  return (
    <Link
      to="/exports/new"
      search={{
        equipment: search.equipment, devices: search.devices, sources: search.sources, capture: search.capture, from: from.toISOString(), to: to.toISOString(),
        messages: search.messages, dir: search.dir, kinds: search.kinds, events: search.events, seqFrom: search.seqFrom, seqTo: search.seqTo, sb: search.sb,
      }}
      className="text-sm text-primary underline-offset-4 hover:underline"
    >
      Export this selection…
    </Link>
  );
}

// Download asks GetExport again when chosen and opens the URL its answer carries, so no URL that expired while a page stayed open is offered;
// onAnswer takes an answer in another state, expired say.
function Download({ jobId, label, onAnswer }: { jobId: string; label?: string; onAnswer: (j: ExportJob) => void }) {
  const machine = useMachine();
  const fetchURL = useMutation({
    mutationFn: async () => await machine.getExport({ jobId }),
    onSuccess: (j) => {
      onAnswer(j);
      if (j.state === "done" && j.url !== "") download.open(j.url);
    },
  });
  return (
    <>
      <Button size="sm" aria-label={label} disabled={fetchURL.isPending} onClick={() => { fetchURL.mutate(); }}>
        Download
      </Button>
      {fetchURL.isError && <ErrorNote error={fetchURL.error} />}
    </>
  );
}

// Exports lists the principal's jobs, newest first, asking again every 2 s while one has not ended.
export function Exports() {
  const machine = useMachine();
  const q = useQuery({
    queryKey: ["exports"],
    queryFn: async ({ signal }) => (await machine.listExports({}, { signal })).jobs,
    refetchInterval: (query) => (query.state.data?.some((j) => !ended.has(j.state)) ? 2000 : false),
  });
  return (
    <div className="space-y-4">
      <h2 className="text-base font-semibold">Exports</h2>
      {q.isPending ? (
        <p className="text-muted-foreground">Loading…</p>
      ) : q.isError ? (
        <ErrorNote error={q.error} />
      ) : q.data.length === 0 ? (
        <p className="rounded-xl border border-dashed p-10 text-center text-muted-foreground">No export yet; start one from the browser or the records.</p>
      ) : (
        <JobTable jobs={q.data} />
      )}
    </div>
  );
}

function JobTable({ jobs }: { jobs: ExportJob[] }) {
  const client = useQueryClient();
  return (
    <div className="rounded-xl border bg-card px-2">
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead>Job</TableHead>
          <TableHead>State</TableHead>
          <TableHead>Kind</TableHead>
          <TableHead>Selection</TableHead>
          <TableHead>Created</TableHead>
          <TableHead>Ended</TableHead>
          <TableHead>Size</TableHead>
          <TableHead />
        </TableRow>
      </TableHeader>
      <TableBody>
        {jobs.map((j) => (
          <TableRow key={j.jobId}>
            <TableCell>
              <Link to="/exports/$jobId" params={{ jobId: j.jobId }} className="font-mono text-xs text-primary underline-offset-4 hover:underline">
                {j.jobId}
              </Link>
            </TableCell>
            <TableCell>
              <StateBadge state={j.state} />
              {j.reason !== "" && <div className="text-xs text-muted-foreground">{j.reason}</div>}
            </TableCell>
            <TableCell>{j.kind}</TableCell>
            <TableCell><SelectorText sel={j.selector} /></TableCell>
            <TableCell><Time ts={j.created} /></TableCell>
            <TableCell><Time ts={j.ended} /></TableCell>
            <TableCell>{size(j.size)}</TableCell>
            <TableCell>
              {j.state === "done" && <Download jobId={j.jobId} label={`Download ${j.jobId}`} onAnswer={(a) => { if (a.state !== "done") void client.invalidateQueries({ queryKey: ["exports"] }); }} />}
            </TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
    </div>
  );
}

function PredicatesText({ p }: { p: ReturnType<typeof predicatesOf> }) {
  const parts = [
    p.messages.length > 0 ? `messages ${p.messages.join(", ")}` : "every message",
    p.direction !== "" ? p.direction : "both directions",
    `kinds ${(p.kinds.length > 0 ? p.kinds : ["data", "control", "annotation"]).join(", ")}`,
  ];
  if (p.includeTransportEvents) parts.push("with transport events");
  return <span>{parts.join(" · ")}</span>;
}

type Kind = "filtered" | "canonical";

// NewExport confirms the selector and window a page passed before StartExport:
// kind canonical, or, with the records page's predicates, filtered by them unless canonical is chosen.
// A new search is a new confirmation, its kind and preset resolved again.
export function NewExport() {
  const search = useSearch({ from: "/exports/new" });
  return <ConfirmExport key={JSON.stringify(search)} search={search} />;
}

function ConfirmExport({ search }: { search: RecordsSearch }) {
  const machine = useMachine();
  const navigate = useNavigate();
  const client = useQueryClient();
  // A preset is resolved once, so the job exports the window confirmed.
  const [now] = useState(() => Date.now());
  const sel = search.equipment === undefined ? undefined : selectorOf(search, windowOf(search, now));
  const predicates = hasPredicates(search) ? predicatesOf(search) : undefined;
  const [kind, setKind] = useState<Kind>(predicates === undefined ? "canonical" : "filtered");
  const start = useMutation({
    // A canonical export takes no predicate, which the server refuses.
    mutationFn: async (s: Selector) =>
      (await machine.startExport(kind === "filtered" && predicates !== undefined ? { selector: s, kind, ...predicates } : { selector: s, kind: "canonical" })).jobId,
    onSuccess: (jobId) => {
      void client.invalidateQueries({ queryKey: ["exports"] });
      void navigate({ to: "/exports/$jobId", params: { jobId } });
    },
  });
  if (sel === undefined) return <p className="text-muted-foreground">Start an export from the browser or the records, which pass it their selection.</p>;
  return (
    <div className="max-w-2xl space-y-4 rounded-xl border bg-card p-6">
      <h2 className="text-base font-semibold">Export</h2>
      <p className="text-sm">
        <SelectorText sel={sel} />
      </p>
      {predicates !== undefined && (
        <fieldset className="space-y-1 text-sm">
          <legend className="font-medium">Kind</legend>
          {(["filtered", "canonical"] as const).map((k) => (
            <label key={k} className="flex items-center gap-2">
              <input type="radio" name="kind" value={k} checked={kind === k} onChange={() => { setKind(k); }} />
              {k === "filtered" ? <span>Filtered: <PredicatesText p={predicates} /></span> : "Canonical: the whole hours, without the predicates"}
            </label>
          ))}
        </fieldset>
      )}
      {kind === "canonical" ? (
        <p className="text-sm text-muted-foreground">The bundle holds the masked packs of every selected capture's hours in the window, with their manifest.</p>
      ) : (
        <p className="text-sm text-muted-foreground">
          The bundle holds each selected capture's records in the window that match, as JSONL with their manifest, not canonical packs.
          tracepack's filter differs from the records list: SxF* admits a record whose function is available, and an unobserved record whose header matches is exported.
        </p>
      )}
      {(search.seqFrom !== undefined || search.seqTo !== undefined) && (
        <p className="text-sm text-muted-foreground">The records page's seq range is not applied: an export takes none.</p>
      )}
      {search.sb !== undefined && (
        <p className="text-sm text-muted-foreground">The records page's system bytes are not applied: an export takes none.</p>
      )}
      {start.isError && <ErrorNote error={start.error} />}
      <Button disabled={start.isPending} onClick={() => { start.mutate(sel); }}>
        {kind === "canonical" ? "Export whole-hour packs" : "Export matching records (JSONL)"}
      </Button>
    </div>
  );
}

// ExportPage follows one job, asking GetExport every 2 s until it ends.
export function ExportPage() {
  const { jobId } = useParams({ from: "/exports/$jobId" });
  const machine = useMachine();
  const client = useQueryClient();
  const key = ["exports", jobId];
  const q = useQuery({
    queryKey: key,
    queryFn: async ({ signal }) => await machine.getExport({ jobId }, { signal }),
    refetchInterval: (query) => (query.state.data && ended.has(query.state.data.state) ? false : 2000),
  });
  const cancel = useMutation({
    mutationFn: async () => await machine.cancelExport({ jobId }),
    onSettled: () => client.invalidateQueries({ queryKey: key }),
  });
  if (q.isPending) return <p className="text-muted-foreground">Loading…</p>;
  if (q.isError) return <ErrorNote error={q.error} />;
  const j: ExportJob = q.data;
  return (
    <div className="max-w-2xl space-y-4 rounded-xl border bg-card p-6">
      <h2 className="text-base font-semibold">
        Export <span className="font-mono text-sm">{j.jobId}</span> <StateBadge state={j.state} />
      </h2>
      <dl className="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1 text-sm">
        <dt className="text-muted-foreground">Kind</dt>
        <dd>{j.kind}</dd>
        <dt className="text-muted-foreground">Selection</dt>
        <dd><SelectorText sel={j.selector} /></dd>
        <dt className="text-muted-foreground">Created</dt>
        <dd><Time ts={j.created} /></dd>
        <dt className="text-muted-foreground">Ended</dt>
        <dd><Time ts={j.ended} /></dd>
        <dt className="text-muted-foreground">Attempts</dt>
        <dd>{String(j.attempts)}</dd>
        <dt className="text-muted-foreground">Size</dt>
        <dd>{size(j.size)}</dd>
        {j.deadline && (
          <>
            <dt className="text-muted-foreground">Kept until</dt>
            <dd><Time ts={j.deadline} /></dd>
          </>
        )}
        {j.reason !== "" && (
          <>
            <dt className="text-muted-foreground">Reason</dt>
            <dd>{j.reason}</dd>
          </>
        )}
      </dl>
      {!ended.has(j.state) && (
        <Button variant="outline" disabled={cancel.isPending} onClick={() => { cancel.mutate(); }}>
          Cancel
        </Button>
      )}
      {cancel.isError && <ErrorNote error={cancel.error} />}
      {j.state === "done" && <Download jobId={j.jobId} onAnswer={(a) => { client.setQueryData(key, a); }} />}
      {j.state === "expired" && <p className="text-sm text-destructive">The bundle can no longer be downloaded.</p>}
    </div>
  );
}
