import { create } from "@bufbuild/protobuf";
import { timestampFromDate } from "@bufbuild/protobuf/wkt";

import { SelectorSchema, type Selector } from "@/gen/tracekeep/v1/machine_pb";

// presets are the browser's windows ending now (api.md §10.3 *Pages*).
export const presets = { "1h": 3_600_000, "6h": 6 * 3_600_000, "24h": 24 * 3_600_000, "7d": 7 * 24 * 3_600_000 } as const;
export type Preset = keyof typeof presets;
export const presetLabels: Record<Preset, string> = { "1h": "Last hour", "6h": "6 h", "24h": "24 h", "7d": "7 days" };

// SelectorSearch is a page's selector and window in its URL: a preset ending now, or from and to as ISO times.
export interface SelectorSearch {
  equipment?: string;
  devices?: string[];
  sources?: string[];
  capture?: string;
  last?: Preset;
  from?: string;
  to?: string;
}

export interface Window {
  from: Date;
  to: Date;
}

// scalar reads a search value the router may have parsed as JSON (equipment named 123 arrives as a number).
function scalar(v: unknown): string | undefined {
  if (typeof v === "string") return v === "" ? undefined : v;
  if (typeof v === "number" || typeof v === "boolean") return String(v);
  return undefined;
}

function time(v: unknown): string | undefined {
  const s = scalar(v);
  return s !== undefined && !Number.isNaN(Date.parse(s)) ? new Date(s).toISOString() : undefined;
}

const list = (v: unknown) => (Array.isArray(v) ? v : v === undefined ? [] : [v]).map(scalar).filter((s): s is string => s !== undefined);

// validateSelector keeps the search parameters a selector understands and drops the rest.
export function validateSelector(search: Record<string, unknown>): SelectorSearch {
  const out: SelectorSearch = {};
  const equipment = scalar(search.equipment);
  if (equipment !== undefined) out.equipment = equipment;
  const devices = list(search.devices);
  if (devices.length > 0) out.devices = [...new Set(devices)];
  const sources = list(search.sources);
  if (sources.length > 0) out.sources = [...new Set(sources)];
  const capture = scalar(search.capture);
  if (capture !== undefined) out.capture = capture;
  const from = time(search.from);
  const to = time(search.to);
  if (from !== undefined && to !== undefined && Date.parse(from) < Date.parse(to)) {
    out.from = from;
    out.to = to;
  } else {
    const last = scalar(search.last);
    if (last !== undefined && Object.hasOwn(presets, last)) out.last = last as Preset;
  }
  return out;
}

// selectionOf is s's equipment, series and window, which the header's links keep from page to page; a capture is a page's own filter.
export function selectionOf(s: SelectorSearch): SelectorSearch {
  return { equipment: s.equipment, devices: s.devices, sources: s.sources, last: s.last, from: s.from, to: s.to };
}

// windowOf is the search's window: its from and to, or its preset (the last hour by default) ending at now.
export function windowOf(s: SelectorSearch, now: number): Window {
  if (s.from !== undefined && s.to !== undefined) return { from: new Date(s.from), to: new Date(s.to) };
  return { from: new Date(now - presets[s.last ?? "1h"]), to: new Date(now) };
}

// selectorOf is the operations' selector for s over w.
export function selectorOf(s: SelectorSearch, w: Window): Selector {
  return create(SelectorSchema, {
    equipmentId: s.equipment ?? "",
    devices: s.devices ?? [],
    sources: s.sources ?? [],
    captureId: s.capture,
    from: timestampFromDate(w.from),
    to: timestampFromDate(w.to),
  });
}

const recentKey = "tracekeep.equipment";
const recentMax = 8;

// recentEquipment is the equipment the browser opened last, newest first; no operation lists equipment.
export function recentEquipment(): string[] {
  try {
    const v: unknown = JSON.parse(localStorage.getItem(recentKey) ?? "[]");
    return Array.isArray(v) ? v.filter((t): t is string => typeof t === "string").slice(0, recentMax) : [];
  } catch {
    return [];
  }
}

export function rememberEquipment(equipment: string) {
  localStorage.setItem(recentKey, JSON.stringify([equipment, ...recentEquipment().filter((e) => e !== equipment)].slice(0, recentMax)));
}

export const kinds = ["data", "control", "transport-event", "annotation"] as const;
export type Kind = (typeof kinds)[number];
const plainKinds: Kind[] = ["data", "control", "annotation"];
export const directions = ["to_host", "to_equipment"] as const;

// RecordsSearch adds QueryRecords' predicates to the selector (api.md §10.1 *QueryRecords*);
// seqs stay decimal strings, since a uint64 above 2^53 is no JSON number.
export interface RecordsSearch extends SelectorSearch {
  messages?: string[];
  dir?: (typeof directions)[number];
  kinds?: Kind[];
  events?: boolean;
  seqFrom?: string;
  seqTo?: string;
  // sb is the system bytes, eight lowercase hex digits, of the records asked for (T-81).
  sb?: string;
}

// predicatesOf is s's QueryRecords record predicates, as the records page asks them and a filtered export takes them (T-77); a seq range is not one.
export function predicatesOf(s: RecordsSearch) {
  return { messages: s.messages ?? [], direction: s.dir ?? "", kinds: s.kinds ?? [], includeTransportEvents: s.events ?? false };
}

// hasPredicates says whether s names any record predicate.
export const hasPredicates = (s: RecordsSearch) => s.messages !== undefined || s.dir !== undefined || s.kinds !== undefined || s.events === true;

const seq = (v: unknown) => {
  const s = scalar(v);
  return s !== undefined && /^\d{1,20}$/.test(s) && BigInt(s) < 2n ** 64n ? BigInt(s).toString() : undefined;
};

// validateRecords keeps the selector and the predicates the records page understands; seqs only with a capture, as the server asks.
export function validateRecords(search: Record<string, unknown>): RecordsSearch {
  const out: RecordsSearch = validateSelector(search);
  const messages = list(search.messages);
  if (messages.length > 0) out.messages = messages;
  const dir = scalar(search.dir);
  if (directions.some((d) => d === dir)) out.dir = dir as RecordsSearch["dir"];
  const ks = list(search.kinds).filter((k): k is (typeof kinds)[number] => kinds.some((x) => x === k));
  if (ks.length > 0) out.kinds = [...new Set(ks)];
  if (search.events === true || search.events === "true") out.events = true;
  const sb = scalar(search.sb)?.toLowerCase();
  if (sb !== undefined && /^[0-9a-f]{8}$/.test(sb)) out.sb = sb;
  if (out.capture !== undefined) {
    const from = seq(search.seqFrom);
    const to = seq(search.seqTo);
    if (from !== undefined) out.seqFrom = from;
    if (to !== undefined) out.seqTo = to;
  }
  return out;
}

// kindsRead are the kinds s's records hold, as QueryRecords reads its kinds and include_transport_events (api.md §10.1):
// data, control and annotation when none is named, and transport events when included or named.
export function kindsRead(s: RecordsSearch): Kind[] {
  const ks = s.kinds ?? plainKinds;
  return kinds.filter((k) => ks.includes(k) || (k === "transport-event" && s.events === true));
}

// kindsSearch is the kinds and transport events a search names to read ks, none when ks are the kinds read by default.
export function kindsSearch(ks: Kind[]): Pick<RecordsSearch, "kinds" | "events"> {
  const read = kinds.filter((k) => ks.includes(k));
  if (plainKinds.every((k) => read.includes(k))) return { kinds: undefined, events: read.includes("transport-event") || undefined };
  return { kinds: read, events: undefined };
}

// hexBytes is hex's bytes; hex is an even count of hex digits.
export const hexBytes = (hex: string) => Uint8Array.from(hex.match(/../g) ?? [], (b) => parseInt(b, 16));
