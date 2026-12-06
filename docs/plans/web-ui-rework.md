# Web UI rework

Status: active (2026-12-06) — the owner's decisions of 2026-12-06 (T-81); phase 4 done (#161); every phase done

The pages in `web/src/` mirror the machine API's operations rather than an engineer's questions (T-81).
This plan reworks them around the common queries, in the owner's order:
find traffic in a window, read a command's transaction, see a hit's context, judge completeness, export.
The design goes to `docs/specs/tracekeep/api.md` §10.3 and §10.1, the rationale to the decision log;
this plan orders the work.
It comes of three code reviews of the frontend on 2026-12-06 and their consolidation (kept outside the repository).

## Phases

| Phase | Work | State |
|---|---|---|
| 0 — correctness | one window control and equipment field for the browser and the records, and the window's defects fixed in it | done (#155) |
| 1 — find traffic | the header's links keep the selection; the browser's **View records** and clickable series, one series selected by itself; the records page's device and source picker and advanced filters; `ListEquipment` for the equipment field's completion, its own pull request (#156) | done (#158) |
| 2 — read traces | the record list's column header, direction, time of day and SML preview; the inspector's keys and close; a transaction's records linked, a reply's loaded primary found, else a search by its system bytes; context around a record; a quick find over the loaded rows; stopping a stream; `QueryRecords`' `system_bytes` predicate, its own pull request (#157) | done (#159) |
| 3 — completeness and export | a verdict per capture before its detail, hours with issues only, a capture's hour linked; the export confirmation naming what the bundle holds; the export list polling, its failures' reasons and a done job's download | done (#160) |
| 4 — visual language and copy | the pages' wording an operator's, errors saying what to do; styled checkboxes, radios and selects; a palette chosen by the owner from two or three prototypes, fonts served by the API (the CSP admits no other) | done (#161) |

Each phase is one pull request, except the two operations, each its own;
each changes `api.md` §10.3 with the code.
