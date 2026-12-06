# Web UI rework

Status: active (2026-12-06) — the owner's decisions of 2026-12-06 (T-81); phase 0 in progress

The pages in `web/src/` mirror the machine API's operations rather than an engineer's questions (T-81).
This plan reworks them around the common queries, in the owner's order:
find traffic in a window, read a command's transaction, see a hit's context, judge completeness, export.
The design goes to `docs/specs/tracekeep/api.md` §10.3 and §10.1, the rationale to the decision log;
this plan orders the work.
It comes of three code reviews of the frontend on 2026-12-06 and their consolidation (kept outside the repository).

## Phases

| Phase | Work | State |
|---|---|---|
| 0 — correctness | one window control and equipment field for the browser and the records, and the defects below fixed in it | in-progress |
| 1 — find traffic | the header's links keep the selection; the browser's **View records** and clickable series, one series selected by itself; the records page's device and source picker and advanced filters; `ListEquipment` for the equipment field's completion, its own pull request | pending |
| 2 — read traces | the record list's column header, direction, time of day and SML preview; the inspector's keys and close; a transaction's records linked, a reply's loaded primary found, else a search by its system bytes; context around a record; a quick find over the loaded rows; stopping a stream; `QueryRecords`' `system_bytes` predicate, its own pull request | pending |
| 3 — completeness and export | a verdict per capture before its detail, hours with issues only, a capture's hour linked; the export confirmation naming what the bundle holds; the export list polling, its failures' reasons and a done job's download | pending |
| 4 — visual language and copy | the pages' wording an operator's, errors saying what to do; styled checkboxes, radios and selects; a palette chosen by the owner from two or three prototypes, fonts served by the API (the CSP admits no other) | pending |

Each phase is one pull request, except the two operations, each its own;
each changes `api.md` §10.3 with the code.

## Phase 0 — correctness

The browser's and the records page's forms each hold a window, a preset or from and to, in code of their own;
one control replaces both, and the defects below are fixed once, in it.

- **One window control**: the browser's presets on the records page too, and the equipment IDs recently opened on both.
  A preset applies when chosen and the from and to fields show its window;
  a recently opened equipment keeps the chosen window instead of the last hour.
- **The window survives Apply**: from and to are kept to the millisecond unless the user edits them, and are edited to the second.
  Today `inputValue` cuts a window to the minute and every submit reads it back, so a filter's change drops the window's last seconds.
- **The time zone keeps the forms' edits**: the zone leaves the forms' keys and their fields convert in place;
  the header's switch shows both choices, the local one with its offset.
- **A capture's summary claims no more than it knows**: it leads with gaps, the unknown tail, a truncated completeness and a log capture's lack of a coverage claim,
  and a clean one says no gap is known, from the fields `CaptureStart` already carries.
- **Warnings are legible**: the warn badge and text meet WCAG AA contrast.
- **The kinds read as they filter**: one labelled group whose unset state shows data, control and annotation;
  including transport events is told apart from selecting their kind alone.
- **The unused dark theme goes**: `index.css`'s `.dark` block, which nothing sets.

Tests: `browser.test.tsx` and `records.test.tsx` gain a window with fractional seconds kept through Apply and a zone switch that keeps an edit;
the assertions on preset buttons, the kinds and the zone switch's text change with them.
