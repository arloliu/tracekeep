import { useQuery } from "@tanstack/react-query";
import { useId } from "react";

import { useMachine } from "@/api";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { presetLabels, presets, recentEquipment, windowOf, type Preset, type SelectorSearch, type Window } from "@/selector";
import { fromInput, inputValue, useZone } from "@/time";

// Draft is the equipment and window a form holds before it is applied:
// the window's bounds stay the dates they came as, to the millisecond, until the user edits one, which is read to the second.
export interface Draft {
  equipment: string;
  last: Preset | "custom";
  from?: Date;
  to?: Date;
}

export type WindowSearch = Pick<SelectorSearch, "last" | "from" | "to">;

// draftOf is a page's equipment and window as its form starts them.
export function draftOf(s: SelectorSearch, w: Window): Draft {
  return { equipment: s.equipment ?? "", last: s.from !== undefined ? "custom" : (s.last ?? "1h"), from: w.from, to: w.to };
}

// readDraft is d's equipment and window for the URL, and the problems that stop it.
export function readDraft(d: Draft): { equipment: string; window: WindowSearch; problems: string[] } {
  const equipment = d.equipment.trim();
  const problems: string[] = [];
  if (equipment === "") problems.push("Type an equipment ID.");
  if (d.last !== "custom") return { equipment, window: { last: d.last }, problems };
  if (d.from === undefined || d.to === undefined || d.from >= d.to) {
    problems.push("From must be a time before to.");
    return { equipment, window: {}, problems };
  }
  return { equipment, window: { from: d.from.toISOString(), to: d.to.toISOString() }, problems };
}

// WindowFields are the equipment ID, the presets and from and to, shared by the browser's and the records' forms (api.md §10.3 *Pages*).
// A preset is applied as it is chosen, by onApply, and from and to show its window; the zone converts them in place.
export function WindowFields({ draft, onChange, onApply }: { draft: Draft; onChange: (d: Draft) => void; onApply: (d: Draft) => void }) {
  const { zone } = useZone();
  const machine = useMachine();
  const ids = useId();
  // The equipment the catalog lists completes the field; a failure leaves it a plain field.
  const listed = useQuery({ queryKey: ["equipment"], queryFn: async ({ signal }) => (await machine.listEquipment({}, { signal })).equipment, staleTime: 60_000 });
  const bound = (k: "from" | "to", label: string) => (
    <label className="grid gap-1 text-sm">
      {label}
      <Input
        type="datetime-local"
        step="1"
        className="w-auto tabular-nums"
        value={draft[k] === undefined ? "" : inputValue(draft[k], zone)}
        onChange={(e) => { onChange({ ...draft, last: "custom", [k]: fromInput(e.target.value, zone) }); }}
      />
    </label>
  );
  return (
    <>
      <label className="grid gap-1 text-sm">
        Equipment ID
        <Input className="w-48" list={ids} autoComplete="off" value={draft.equipment} onChange={(e) => { onChange({ ...draft, equipment: e.target.value }); }} />
      </label>
      <datalist id={ids}>
        {listed.data?.map((e) => <option key={e.equipmentId} value={e.equipmentId} />)}
      </datalist>
      <div role="group" aria-label="Window" className="flex gap-1">
        {(Object.keys(presets) as Preset[]).map((p) => (
          <Button
            key={p}
            type="button"
            size="sm"
            variant={draft.last === p ? "default" : "outline"}
            aria-pressed={draft.last === p}
            onClick={() => { onApply({ ...draft, last: p, ...windowOf({ last: p }, Date.now()) }); }}
          >
            {presetLabels[p]}
          </Button>
        ))}
      </div>
      {bound("from", "From")}
      {bound("to", "To")}
    </>
  );
}

// RecentEquipment offers the equipment IDs recently opened, each opened in the form's window by onPick.
export function RecentEquipment({ onPick }: { onPick: (equipment: string) => void }) {
  const recent = recentEquipment();
  if (recent.length === 0) return null;
  return (
    <p className="flex flex-wrap items-center gap-2 text-sm text-muted-foreground">
      Recent:
      {recent.map((t) => (
        <Button key={t} type="button" size="sm" variant="ghost" onClick={() => { onPick(t); }}>
          {t}
        </Button>
      ))}
    </p>
  );
}
