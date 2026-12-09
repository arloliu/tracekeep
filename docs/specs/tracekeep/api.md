# tracekeep — API, auth and frontend

Status: draft (2026-10-25) — split from seed v21

Covers the machine API and its operations, authentication and roles for people and services, and the embedded frontend.
From seed v21 §10.1–§10.3; section numbers are the seed's, and [README.md](README.md) maps each to its file.
Read before touching `proto/`, `internal/api`, `internal/auth` or `web/`.

## Interface

Non-normative summary of what a caller must know.
The sections below are authoritative; a disagreement is a defect in this summary.
Contract changes go through proposals, which the subject [README.md](README.md) lists.

- **Contract**: protobuf served by connect-go, gRPC for Go clients and JSON over HTTP for the browser, from one definition (§10.1).
- **Operations**: `ListDevices`, `ListEquipment`, `ListCaptures`, `ListPacks`, `ListScopeChanges`, `PackURL`, `QueryRecords`, `FindTransaction`, `StartExport` with `GetExport`, `ListExports` and `CancelExport`, `Restore`, `Digest`, admin (§10.1 table).
- **Selector**: reads name (`equipment_id`, devices, sources, window), a device being a unit of the equipment and a source the deployment that recorded it;
  omitting the devices or the sources selects all of them (§10.1 *Selector*).
- **`PackURL`**: a download URL that expires before its object can be deleted, or `pack-superseded`; it makes the VE service a privileged reader of packs (T-5).
- **Downloads**: a presigned URL where the store presigns, otherwise a URL on the API carrying a signed download token;
  either is issued only after the role check, expires before its object's deletion deadline minus a margin, and serves ranged reads (§10.1 *Downloads*).
- **Exports**: an asynchronous job producing a bundle with one JSONL file per source pack, by that pack's `format_minor`;
  a filtered `.tpk` is not offered (§10.1).
- **People**: OIDC authorization code with PKCE in a backend-for-frontend, on the IdP of `auth.oidc`, optional;
  an encrypted session cookie any replica validates, admitted on the browser's operations only, behind an `Origin` check (§10.2 *People's sign-in*).
- **Services**: OAuth2 client credentials validated against the IdP's JWKS, or mTLS in the cluster;
  startup never blocks on the IdP (§10.2).
- **Roles**: `pack-reader`, `scorer`, `viewer`, `exporter`, `restorer`, `admin`, granted separately (§10.2).
- **Frontend**: `web/`, a Vite, React and TypeScript application built into the binary and served at `/`; the first pages are the equipment and time browser, the record viewer and export;
  `tracekeep dev` runs a test IdP so people sign in under it too (§10.3).
- **Records**: `QueryRecords` streams masked records with their SML, capture by capture and hour by hour, each capture with its completeness, unknown tail, withholding and unreadable parts,
  in batches capped in encoded bytes, up to a limit, resumable by a cursor;
  `FindTransaction` answers tracepack's lookup over the same read set (§10.1 *Records*).
- **Gate**: connect-go's overhead against plain gRPC is measured before the API is implemented (T-7).

## 10. API, auth and frontend (requirements 5 and 6)

### 10.1 Machine API first

The VE service is the main client, so the contract is protobuf served by connect-go:
gRPC for Go clients, JSON over HTTP for the browser, one definition.

| Operation | Answers |
|---|---|
| `ListDevices(selector)` | per series: its device and its source, its captures' `capture_method`, `equipment_endpoint`, `device_id`, how many captures are open, whether any captures overlap (§7.3 *Overlap*), the last record time, whether the window holds a gap |
| `ListEquipment()` | every equipment with an admitted capture in the catalog and its last record time, the latest of its captures' highest-seq records, newest first and one without a record last; it takes no selector and serves the pages' equipment field (T-81) |
| `ListCaptures(selector)` | captures with state, device, source, `capture_method`, `vantage` and `source_dialect` (a log capture's, `logfeed.md` §15.8), `recorder_instance_id`, `previous_capture_id`, unregistered intervals and the `overlap` flag (§7.3), thinning parameters (each entry's stream, function and `source`, with `keep_every_n` and `keep_interval_ms` when its `source` parses as `producer.md` §4.6's convention, T-47), processing configuration ids |
| `ListPacks(selector)` | per hour and scope: state, revision, packs with their ranges, gaps with time intervals, deferred seqs, declared losses with their action ids, crash gaps, conflicts, unknown tail, `no-data` hours (§7.3) — LS-10 |
| `ListScopeChanges(after seq, selector)` | `scope_events` (`created`, `settled`, `reopened`, `conflict`, `terminated`, `excluded`, `unmergeable`) after a cursor, paginated, with the epoch — LS-11; one global cursor, returning only the selected equipment's, devices' and sources' events |
| `PackURL(pack_id)` | a download URL (expiry clamped to the object's deadline, or `pack-superseded`, *Downloads* below) so the VE reads packs with tracepack's own reader; this makes the VE service a privileged reader of packs that hold ciphertext in place (§13) |
| `QueryRecords(selector, predicates)` | streamed masked records with their SML, capture by capture and hour by hour, each capture opened with its completeness in the window and closed with its unknown tail, withheld captures and unreadable parts in the stream where they fall; the predicates below (*Records* below) |
| `FindTransaction(capture, seq, hour)` | tracepack's lookup of the transaction of the record at (capture, seq) in hour, over the read set of each hour it reads: its outcome, its records with their roles and SML, and what it could not read (*Records* below) |
| `StartExport(selector, kind)`, with its job's `GetExport`, `ListExports` and `CancelExport` (*Exports* below) | an asynchronous job producing a **bundle** (tar) under `exports/`, fetched by a download URL (*Downloads* below): one JSONL file **per source pack**, `tracepack-jsonl/1`, `/2` or `/3` by that pack's `format_minor` 0, 1 or 2 (G5-233, G5-270), plus `manifest.json` naming packs, captures, hours, each pack's incompleteness from its read, conflicts, and the filter. `kind=canonical` uses the canonical exporter unfiltered; `kind=filtered` writes the same record schema with the filter applied, by tracepack's filtered exporter (T-48, T-77), and is declared non-canonical in the manifest. A filtered `.tpk` is an extract, a v1.0 non-goal, and is not offered. The compactor deletes a cancelled or failed job's attempts, and a completed bundle at the end of its retention (default 24 h, T-33) |
| `Restore(capture, seq, hour)`, `Digest(digest_key_id, inputs)` | `masking-keys.md` §9; `Restore` returns a record only when every non-excluded copy of `(capture, seq)` is equal, in any hour, the hour naming one that holds a copy (otherwise not found); differing versions are refused as a conflict, an acknowledged one included, and none is selectable (T-42); `Digest` digests a list of inputs under one digest key id (T-44) |
| admin | policies, processing configurations, key ids (no material), retention, thinning status (tracekeep keeps no holds, T-4); until these are typed operations, §10.4's `policy`, `config` and `key` commands serve them through `Admin(words)` |
| `Admin(words)` | the `tracekeep admin` command those words name, run by the `api` process, its JSON result returned: the transport of §10.4's commands while that process holds a SQLite catalog |

**Admin over the API.**
A running service holds its SQLite catalog alone (§7.4), so `tracekeep admin` or `tracekeep status` finding it held sends the command's words to that service's `AdminService.Admin`,
which runs the same command there and returns the JSON the command prints.
It checks the `admin` role and audits the command as every admin command is audited, the actor being the principal's subject;
the CLI's `--actor` names the actor of the direct path only.
A usage error answers `invalid_argument` and any other failure of the command `failed_precondition`, each with its text,
except a failed audit write, which answers `internal` wherever the catalog wrote it (alone or inside the command's transaction), and a client gone, which answers as *A client gone* below states.
A command that only reads writes its audit row after it ran, alone, under a deadline of 1 s within the request's own, as every standalone audit of a request is (T-55): past it the command's result is not returned.
The CLI authenticates with the configuration's static token that holds `admin` (`auth.static`, its flag on),
reaching the service at `api.public_url` and trusting its certificate (`api.tls_cert_file`) beside the system's roots;
without such a token it refuses and says so.
The typed admin operations of the table above wait for a later phase, with the admin page (T-48).

**Selector.**
A reader names the series it wants by `equipment_id`, devices and sources (`producer.md` §4.5):
a device is a unit of the equipment, the gateway's configured `eqp-hsms` device name, and a source the deployment that recorded it.
`ListDevices`, `ListCaptures`, `ListPacks`, `QueryRecords`, `StartExport` and `ListScopeChanges` take one selector:

```json
{
  "equipment_id": "T1",
  "devices": ["eqp"],
  "sources": ["gateway-a"],
  "from": "2026-10-25T08:00:00Z",
  "to": "2026-10-25T10:00:00Z"
}
```

- `equipment_id` is required; `devices` omitted means every device of the equipment, `sources` omitted every source;
  `capture_id` remains for an exact choice; devices, sources and the capture intersect.
- Every result that names a capture names its device and its source, so two sources recording one device are told apart.
  A host log feed's captures are read like any other, their source telling them apart; no `capture_method` is left out by default (T-60).
- A window that spans several captures of a series is answered across all of them;
  results mark each capture boundary, gap and unknown tail where it falls,
  so a reader can tell "no traffic" from "data missing".
  Overlapping captures of one series are returned side by side, each with its own completeness, never interleaved (§7.3 *Overlap*).
- The selector is refused as invalid without an `equipment_id`, with an empty or reversed window, or naming more than 1,000 devices or more than 1,000 sources;
  `ListPacks` also refuses a window of more than 8,784 hours, a leap year (§7.3).
- `ListScopeChanges` filters its events by the equipment, the devices, the sources and the capture, not by the window:
  a cursor follows every change of the selected series, whatever hour it lands in.

**Wire.**
The service is `tracekeep.v1.MachineService` in `proto/tracekeep/v1`, its messages the catalog's read results field for field (§7.3):
times are `google.protobuf.Timestamp` (RFC 3339 in JSON, as the selector above), hours their start, ids the canonical text of a UUID, seqs `uint64`, and a time or a seq the catalog may lack is a field with presence.
Every handler has response compression off: connect's default gzip costs a pack listing and a record stream several times their transfer (T-7).
`ListScopeChanges` answers at most its request's limit, 1,000 when the limit is 0; a limit above 10,000 is refused.
A refused request carries a Connect code:

| Code | When |
|---|---|
| `unauthenticated` | no credential, or one auth refuses (§10.2 *Failures*, every reason but `forbidden`) |
| `permission_denied` | `forbidden`: no role of the principal admits the operation |
| `invalid_argument` | a selector, a cursor or a pack id that does not parse or breaks the bounds above, a `ListScopeChanges` limit above 10,000, a request that does not decode, a `Restore` or `FindTransaction` hour that is not an hour start, a `QueryRecords` predicate or cursor *Records* refuses, or a `Digest` input its checks refuse (`masking-keys.md` §9), naming the input's index |
| `unimplemented` | an admin command on a process that runs none |
| `not_found` | an export job that is not the principal's or does not exist; a `PackURL` of a pack the catalog does not know, an evicted one included: eviction deletes its hour's rows (`compactor.md` §8.3); a `Restore` whose hour holds no copy of the record; a `FindTransaction` of a capture the catalog does not know |
| `permission_denied` (exports) | an export operation by a principal with an empty subject |
| `failed_precondition` | `pack-superseded`, with the error detail `tracekeep.v1.PackSuperseded` naming the pack; a `Restore` of differing versions, with the detail `tracekeep.v1.RecordConflict`, or of a record that is not restorable; a key refused (`masking-keys.md` §9 *Failures*); a `FindTransaction` of a withheld capture, or of a record that is not a transaction's primary and that nothing read explains; a `CancelExport` of a job that has ended |
| `unavailable` | a `PackURL` before the compactor's first retention record, when no deadline exists (`compactor.md` §8.3), any read the catalog fails, a key unavailable, a copy of a record whose object cannot be read, a pack `FindTransaction` finds missing or the store cannot read, or a download URL that could not be made (a presigning or a download token's failure, for `PackURL` and an export's fetch), each while the request's own context lives, a dependency's own deadline included; the client retries |
| `canceled`, `deadline_exceeded` | an `unavailable` or `unknown` answer given once the request's own context was cancelled or passed its deadline, in the order of *A client gone* below |
| `data_loss` | a `FindTransaction` pack that does not open as a pack of the capture (corrupt, not a pack, an unsupported format, another capture's), which a retry cannot cure |
| `resource_exhausted` | a `Digest` beyond its principal's rate limit, a request message above 16 MiB, refused before it is decoded, or a record read beyond the replica's concurrent reads, a `FindTransaction` hour beyond its pack bound, or tracepack's read limit in a lookup (*Records* below); an export whose selection passes the export bounds (*Exports* below); a `Restore` whose copies pass its bound, or whose comparison passes `api.records.held_bytes` or meets tracepack's read limit (`masking-keys.md` §9) |
| `internal` | an audit row that could not be written, on `MachineService` and `AdminService` alike; nothing is returned |

`Restore` answers the original payload with the record's time and kind; `Digest` answers each input's digest in order with the key id.
Neither original nor digest appears in an error, a log line or an audit row;
a request that does not decode is refused with one fixed message, which quotes none of its bytes.

**A client gone.**
A request's code is decided once, where its handler returns, in this order:
a refusal tracekeep decides keeps its code, a `QueryRecords` send that made no progress (`deadline_exceeded`, *Records* below) included;
an audit failure stays `internal`;
otherwise an `unavailable` or `unknown` answer given once the request's own context has ended becomes `canceled` or `deadline_exceeded` by that context,
its outcome `cancelled` where the operation counts outcomes, and it is counted but never logged as a failure;
a dependency's own deadline leaves the request's context live, and its answer stays `unavailable`.
`Restore` and `Digest` decide before they count their outcome, and every other operation is decided as it returns, so the code, the outcome and the log agree.
A request cut by its replica's stop is counted and logged as `canceled`; its client, whose connection closes, receives nothing.

**What an answer says.**
An `unavailable` or `internal` answer of a `MachineService` operation carries a fixed message naming what failed (the catalog, the store, a key provider, the audit), never an error's text;
the cause is logged once, by the log rule of `operations.md` §10.4 *Logs*.
tracekeep's own refusals (a bound, an hour, a pack id, the details `PackSuperseded` and `RecordConflict`) keep their text,
and an hour a refusal names is written in RFC 3339, never as an epoch hour.
`AdminService` answers its operator, who reads the operator's log, so its answer may carry what that log may (a catalog's cause included) and never what it may not (*Admin over the API* above).

Every issued `PackURL` appends an `audit_log` row naming the principal's subject, the capture, the pack and the URL's expiry, never the URL:
the VE service reads packs that hold ciphertext in place (T-5), one row per URL issued.
The audit row a request writes alone (`PackURL`'s, `Digest`'s, `Restore`'s, an export URL's, an operator read's) is written under a deadline of 1 s within the request's own,
so a writer held by ingest delays the answer by at most that; past it the request answers `internal` and returns no URL, digest, payload or result (T-55).

**Record predicates of `QueryRecords`.**

```json
{
  "selector": { "equipment_id": "T1", "capture_id": "0192f7a4-5c1e-7d3a-9b2e-4f6a8c0d1e2f", "from": "...", "to": "..." },
  "messages": ["S6F11", "S5F1", "S2F*"],
  "direction": "to_host",
  "kinds": ["data"],
  "include_transport_events": false,
  "seq_from": 1200,
  "seq_to": 1800,
  "system_bytes": "AAAAKg==",
  "limit": 5000,
  "cursor": "..."
}
```

- `messages` takes `SxFy`, with `*` for any function, instead of separate stream and function fields;
  a stream or function above 255, or any other form, is refused as invalid.
- `direction` is `to_host` (sent by the equipment) or `to_equipment`,
  named for the equipment's side the records are observed on (`producer.md` §4.1).
- `kinds` selects among data, control, transport-event and annotation records ([FMT] record header `kind`);
  transport events are excluded unless asked for, by `include_transport_events` or by naming the kind.
- `seq_from` and `seq_to`, inclusive, require the selector's `capture_id`, since seqs are a capture's, and select producer seqs, so the close record is outside any range;
  a reversed range is refused.
- `system_bytes`, four bytes as on the wire (base64 in JSON), selects the data and control records whose HSMS header carries them available, an unobserved record never,
  so a reply's primary is found by its transaction's system bytes (T-81); any other length is refused.
  `StartExport` does not take it.
- `limit` counts records only, 5,000 when 0; a limit above 50,000 is refused.
- `cursor` is the token a previous answer of the same selector and predicates returned;
  one that does not parse, or that another selector or other predicates issued, is refused.
- Filtering on payload content (a CEID, an ALID) is left for a later version.
  Records are ordered by capture, hour and seq (*Records* below), so the earlier `order` predicate is not offered.

**Records.**
`QueryRecords` and `FindTransaction` read masked packs only (T-48): the read set of each capture and hour (`catalog.md` §7.3),
never a pack's clear original, which `Restore` alone returns.
Outside `tracekeep dev`, a capture the read set names withheld streams no record and a `FindTransaction` of it is refused; under `tracekeep dev` nothing is withheld.
Every read set a read reads is checked, so a resumed stream, whatever its cursor says, reads no withheld capture's pack.
A read decodes each processing configuration it meets once (T-56): its read sets' configuration ids are still checked every time, and a missing one still withholds,
but the content of an id already decoded in the same RPC is not decoded again, since a configuration is immutable (`rollouts.md` §6.4) and its decode resolves no key;
a decode that failed or was cancelled is never remembered, and nothing is remembered past the RPC.

- **Order**: the selected captures in the order of their origin, then capture id;
  each capture's hours of the window in order, read when the stream reaches them;
  each hour's records in seq order, every version of a seq together.
  Captures are never interleaved, so overlapping captures of a device are answered side by side, each with its own markers (§7.3 *Overlap*).
  An hour is a record's UTC hour (tracepack's), so after a backward clock step a record can follow a higher seq of an earlier hour;
  the order is hour first, then seq, and says so rather than reordering across hours.
- **One merge per cluster**: an hour's read set is split into clusters of packs whose **envelopes** overlap, read in envelope order,
  each one merge of tracepack's in its per-capture seq order,
  so identical copies of a seq collapse to one and differing versions are each streamed, flagged as a conflict.
  A pack's envelope runs from the lowest to the highest seq of its ranges,
  and for an archive or a close pack, which may hold the close sentinel that ranges never name (§7.3), on to the sentinel;
  a pack without ranges, a close pack's usual form, has the sentinel alone,
  so a close record always reads after every producer seq of its hour, and an archive and the segments registered after it share a cluster.
  Overlapping captures are separate merges, since neither of tracepack's merge orders keeps captures apart.
- **Filters**: the window, the kinds and the direction are tracepack's filter.
  The `messages` list, the seq range and `system_bytes` are applied by tracekeep to each record the merge yields, the list as one or-ed predicate from the record's HSMS header;
  only a list of exact `SxFy` entries alone may also be passed to tracepack's filter, since tracepack would refuse a record a wildcard entry admits.
  An unobserved record (thinned by the producer) carries no message and matches no `messages` entry;
  otherwise it is streamed and flagged unobserved.
- **Items**: a record carries its seq, time, epoch, kind, direction, HSMS header (session id, stream, function, W bit, system bytes) when it has one,
  its flags (conflict, excluded, unobserved), its masked payload, and, for a data record, its SML (point 4 of T-48).
  A producer record is flagged excluded when no `staged` pack of its read set holds its seq, by the ranges the read set carries,
  and a close record when no `staged` archive or close pack is in its read set;
  a conflict's versions are flagged by the conflict, whose packs and their states the item names.
  The SML is go-secs' rendering of the decoded SECS-II body as valid UTF-8, each byte that is not (a JIS8 string's, say) written as U+FFFD, the masked payload keeping the bytes;
  a text above 64 KiB is cut at the last character boundary below it and flagged truncated;
  a body that does not decode, or a rendering that fails, carries the error's text instead, and the record is streamed all the same.
- **Markers**: `capture` opens each capture with its `ListCaptures` fields and its **completeness** (§7.3) as far as it meets the window:
  each gap, evicted run, deferred seq and declared loss whose seqs or time interval meet the window, in seq order, an entry without a seq last,
  so a client places each by its seqs and times, wherever the stream's own order would put it.
  A completeness that would take a message past its size is cut to fit and flagged truncated; `ListPacks` gives it whole.
  `withheld` follows `capture` for a withheld capture, and no record of it follows, only its `unknown_tail`.
  `incomplete` stands where a read stopped, naming the reason, the packs (at most 100, the rest counted) and the seq or time span the stream lacks:
  an object gone, a corrupt block, a crash gap or a footer error that tracepack reports, tracepack's read limit or a block above its limit, a cluster above the reader bound below, or an hour retention evicted, before its read or during it.
  Its detail never names an object key, which a store's errors quote, and neither does a read's error;
  a store that fails a read, even while a pack is opened, fails the stream as `unavailable`, never reads as a corrupt pack.
  `unknown_tail` closes each capture with the seq the frontier leaves unknown and whether the capture is still open.
- **Batches**: each stream message holds items until their encoding in the stream's codec, binary or JSON (payloads in base64), reaches 128 KiB less a kilobyte for its cursor and end, the measurement of T-7;
  a message never splits the versions of one seq, and a seq's versions larger than the cap travel alone.
  Each message carries the cursor after its last item.
- **The end**: the last message is `end`, with the number of records streamed, whether any `incomplete` marker or completeness entry was streamed,
  and, when the limit stopped the stream, the cursor to continue from.
  The limit stops the stream only between seqs, so the versions of its last seq may take it past the limit.
  A stream that stops without `end` was cut short:
  an error after partial output ends it with its code, and the client continues from the last cursor it received.
- **The cursor** names the digest of the selector, its sources included, and of the predicates, the capture, and either its start or the hour and the last seq streamed, all its versions included;
  it resumes after that seq, or at the capture's start, its markers again, so a merge, which keeps every seq, never moves it.
  On resumption a registration of a later hour, or above the cursor's seq in its hour, is read;
  one at or below it, a new version of the cursor's own seq included, is not, and a client re-queries for it.
- **The snapshot**: each (capture, hour) read set is read from one catalog snapshot when the stream reaches it, and its cluster's packs are opened when the cluster starts.
  An object found gone, at its open or during the merge, re-reads that hour's read set once and reads it again from the hour's last seq streamed, skipping every seq at or below it, so nothing streamed twice;
  gone again, or the hour's scope evicted, the rest of the hour is reported `incomplete`.
  A merged input usually still serves for the deletion delay (`compactor.md` §8.3), but a stream's length is not bounded by it, so the re-read is what a reader relies on.
- **Bounds**: a replica serves at most `api.records.max_reads` reads at once, `QueryRecords` streams, `FindTransaction` lookups and `Restore`s together (default 8), refusing one more as `resource_exhausted` before reading (T-52).
  A `QueryRecords` stream whose client takes less than 16 KiB of it within `api.records.send_timeout` (default 1 min) is ended as `deadline_exceeded`, its read slot and memory freed;
  a client that keeps reading at least that is never ended by it, however long the stream, and resumes an ended one from its last cursor.
  A `QueryRecords` merge opens at most `api.records.max_readers` packs (default 16), and a cluster above that is not read and is reported `incomplete`;
  a `FindTransaction` lookup passes an hour's whole read set, and an hour of more than `api.records.max_lookup_packs` packs (default 64) is refused as `resource_exhausted`, naming the hour.
  A merge holds at most about `api.records.held_bytes` of blocks (default 64 MiB, tracepack's `MaxHeldBytes`, which a block may overrun by an eighth), a lookup also its state (tracepack's `MaxStateBytes`, 64 MiB),
  and each open pack its window, up to 4 MiB, and its decoded metadata, whose raw size tracepack's budget caps at 64 MiB (T-45).
  These are counts and tracepack's own budgets, not a ceiling on a read's heap; a replica's memory is sized by `max_reads` times them.
  Segments of one hour rarely overlap in seq, so an hour left unmergeable (T-45) splits into small clusters.
- **`FindTransaction(capture, seq, hour)`** runs tracepack's lookup with a pack source answering each hour it asks for with that hour's read set, opened when asked;
  the objects behind an hour close when the lookup asks for the next hour or returns, tracepack's release rule, the readers staying referenced until it returns;
  it reads at most tracepack's default of two hours.
  It answers the outcome (matched, ambiguous or not found), the transaction's key, each record read with tracepack's roles (the primary, a candidate reply, a possible reply, a same-key or possible primary, a closing or outcome record), whether it is in the window and a valid match, its flags and SML as above,
  the hours searched, and each gap, conflict and unreadable pack tracepack reports, the gap of a window no record read bounds naming the hours scheduled.
  A withheld capture, or a record that is not a primary and that nothing read explains, is refused as `failed_precondition`;
  tracepack's read limit is refused as `resource_exhausted`, and an object that cannot be read as `unavailable`.
  A capture the catalog does not know is `not_found`;
  a pack that does not open as a pack of the capture (corrupt, not a pack, an unsupported format, another capture's) is `data_loss`, which a retry cannot cure, logged as an error;
  a pack missing, or one the store cannot read, its deadline included, stays `unavailable`.

**Exports.**
`StartExport(selector, kind)`, `GetExport(job)`, `ListExports()` and `CancelExport(job)` serve the export job of the table above, each checking `exporter`.
A job belongs to its **owner**, the principal's `Via` and subject together (an mTLS identity, a static token's subject, a service token's `sub`, a person's `sub`),
so two credential sources never share a job, and a principal with an empty subject is refused every export operation as `permission_denied`;
only the owner reads, lists or cancels a job, and another's answers `not_found`.

- **Start**: `kind` is `canonical` or `filtered` (T-77).
  A filtered export takes `QueryRecords`' record predicates, `messages`, `direction`, `kinds` and `include_transport_events`, checked as `QueryRecords` checks them, at most 64 messages, and no seq range;
  a canonical one takes none, and a predicate on it is `invalid_argument`.
  A job whose stored request no longer parses fails, never retried.
  The filter is tracepack's (`tracepack-jsonl.md` §10), so it differs from `QueryRecords`' in two ways:
  `SxF*` stands for the stream's 256 functions, so it admits a record whose function is available, where `QueryRecords` needs only the stream;
  and an unobserved record whose header matches is exported, where `QueryRecords` leaves it out of a message predicate.
  The selector is checked as `ListPacks` checks it, its window at most `exports.max_hours` (default 744, a month).
  The read sets of the selected captures' hours are counted from one snapshot, and a selection above `exports.max_packs` packs (default 10,000) or `exports.max_bytes` of pack objects (default 10 GiB) is refused as `resource_exhausted`;
  otherwise the job is created `queued`, an `audit_log` row names the owner, the job and the selector, and its id is answered.
- **Leases**: a job's lease and every comparison with it are the catalog's clock, as the compactor lease's are (`compactor.md` §8.1), never a replica's.
  A worker claims a `queued` job, or a `running` one whose lease has passed, by compare-and-set:
  `running`, `fence + 1`, its replica as holder, a lease of `exports.lease` (default 1 min), `attempts + 1`;
  a job that has had `exports.max_attempts` attempts (default 3) is `failed` instead of claimed.
  Every later step of the attempt (renewal, intent, completion, failure) requires the job `running` at its fence **with its lease not passed**,
  so an attempt whose lease lapsed can change nothing even before another claims the job.
  The worker renews every third of the lease; a renewal refused, or not made before the lease passes, ends the attempt, its put cancelled.
  Each `api` replica runs at most `exports.max_running` attempts at once (default 1).
- **The bundle** is built under `exports.work_dir`, one directory an attempt, removed when the attempt ends however it ends, and any left by a crash removed when the replica's workers start:
  for each selected capture, by origin then id, and each hour of the window, the hour's read set (`catalog.md` §7.3), withheld captures checked at every read set as `QueryRecords` checks them, each configuration decoded once an attempt and never shared between attempts;
  the **hour is the unit of retry**: its packs are exported one at a time, each by tracepack's exporter, whole or filtered, into a file of its own, `tracepack-jsonl/1`, `/2` or `/3` by its `format_minor`,
  and only once every pack of the hour is exported are the hour's files added to the tar, as `packs/<capture>/<hour>/<pack_id>.jsonl`;
  an object found gone discards the hour's files and exports the hour again from its read set read again, once, as a merge in between may have replaced its packs;
  gone again, the hour's packs are left out and named in the manifest. An exporter's error on the pack's own bytes (tracepack's error of a corrupt or unreadable pack) discards that pack's partial file; its pack is left out and named.
  A store's failure to read a pack, its deadline included, fails the attempt instead, so a later attempt under a new fence exports it, and the failed attempt can complete nothing (T-52).
  So does a failure of the attempt's own work files, a pack's file or the tar (its creation, a write, a seek, a sync, its close, a full disk):
  no pack is left out for it, and no reason names a local path (T-53).
  Only the pack's own bytes (corrupt, not a pack, an unsupported format, a read limit) leave a pack out.
  A read set without a scope whose hour retention evicted, at the first read or the second, puts the hour in the manifest as evicted,
  so the manifest says what the bundle holds, apart from the completeness the capture had when the bundle began.
  The bounds hold over what is read: the packs and object bytes the attempt actually exports, an hour read again included, are counted, and passing `exports.max_packs` or `exports.max_bytes` fails the job;
  so does a work directory past `exports.max_bundle_bytes` (default 32 GiB), the JSONL being larger than its packs.
  `manifest.json` comes last: the kind, `canonical` or `filtered`; the job and the selector; a filtered export's predicates, its kinds resolved; `bundle_built_at`, the time it was written;
  each capture with its device, its source and its completeness in the window as `QueryRecords` opens a capture, read when the bundle reached the capture, its conflicts (`suspect`, `confirmed`, `acknowledged`) included whichever hour holds the other version;
  each capture's hours the bundle holds, and those it does not, evicted or left out;
  the withheld captures; each pack with its capture, hour, role, state, `format_minor`, schema, file and its read's incompleteness (tracepack's defects and footer errors); and the packs left out, with their reason.
  A canonical export writes its packs whole, so a pack's file holds records outside the window, which the manifest says.
  A filtered one writes each pack's header line unchanged, every redaction entry with it, then the canonical lines of the records within the window, clamped to the hour, that the filter admits, in order;
  a pack none of whose records is admitted still has its file and its manifest entry, and its incompleteness covers only the blocks the filter read.
  A bundle holds masked packs only, so no clear body: the JSONL carries each payload in base64 and each transport-event or annotation body by name,
  which the tests check on the unpacked JSONL, every base64 field decoded (payloads, header extensions, annotation bodies, redaction entries), against every baseline carrier, with an unmasked control.
- **No key**: no error, manifest entry, metric label or log line of an export names an object key, a store's errors made keyless as the records reader makes them (`Keyless`);
  *Downloads*, `PackURL` and `Restore` follow the same rule, their store and presigning errors made keyless, `Restore` opening its copies through the records reader,
  and the compactor's export cleanup names a job and a fence, never a key, its failed delete logged with its cause made keyless.
- **The upload**: each attempt puts its own key, `exports/<job_id>/<fence>.tar`, never reused.
  Before the put, an `export_objects` row names the key in state `intended` with its **put deadline**, the catalog's now plus `exports.put_timeout` (default 10 min), in a transaction under the attempt's guard, else the attempt ends and puts nothing;
  the put runs under a context ending at that deadline, and a put stopped so leaves nothing visible (`storage.md` §5.2), so no object appears after the deadline.
- **Completion**: one transaction, under the attempt's guard, finds the attempt's `export_objects` row `intended` and makes it `bundle`, and makes the job `done` with the key and size, the end time,
  and the bundle's **deadline**, the end plus `exports.retention` (default 24 h), fixed then;
  a later change of the retention never moves it, so it never shortens what an issued URL was promised.
  A guard that fails, the row no longer `intended` included, ends the attempt, and its object is left to the cleanup.
- **Cancel**: a compare-and-set from `queued` or `running` to `cancelled`, audited; a `done`, `failed` or `cancelled` job is refused as `failed_precondition`.
  Cancel and completion are compare-and-sets of the same job row, so exactly one wins.
- **Failure**: a selection past the bounds, or an error no attempt can cure, makes the job `failed` with a reason that names no key;
  any other error ends the attempt, and the lease's expiry starts the next.
- **Fetch**: `GetExport` and `ListExports` answer each job's state, attempts, times, size and reason,
  and `GetExport` for a `done` job a download URL issued as *Downloads* below issues one, its deadline the bundle's, each URL audited as a `PackURL` is.
  A `done` job whose deadline leaves less than the floor answers the state `expired` and no URL, derived at the answer, never stored, and is counted with `download_urls_refused_total`:
  the refusal *Downloads* calls `pack-superseded`, which a bundle, never replaced, answers as `expired`.
  A URL that could not be made answers as `PackURL`'s does, `unavailable` while the request lives (*A client gone* above).
- **Cleanup** is the compactor's, under its lease (`compactor.md` §8.3), and no `api` replica deletes an export object:
  an `export_objects` row still `intended` once its put deadline plus twice the clock skew (2 min) has passed is first made `deleting` by compare-and-set, which a completion can then never find `intended`,
  and only then is its object deleted and its row;
  a `bundle` row once its job's deadline plus twice the skew has passed is made `deleting` likewise, then its object and its row are deleted;
  a job is deleted only once it has no `export_objects` row left: a `done` one past its deadline, a `failed` or `cancelled` one once `exports.retention` has passed since it ended,
  so an attempt whose deletion keeps failing keeps its job, and the cleanup retries it.
  A crash after `deleting` leaves a row the next cycle finishes: deleting an absent object is no error.
  A bundle download the API serves ends at its token's expiry plus the margin, at most the bundle's deadline, so no read the API serves outlives the object;
  a presigned URL is the store's, refused by the store after its expiry, which is the deadline minus the margin.

| Crash or race | Durable | Finished by | A reader sees |
|---|---|---|---|
| after the claim, before the intent | the job `running` at fence f | the lease's expiry: the next attempt, fence f + 1 | `running` |
| after the intent, before or during the put | the row `intended` | the lease's expiry: the next attempt; the cleanup, after the put deadline, marks the row `deleting` and deletes its object, if any | `running` |
| after the put, before completion | the object and its row `intended` | the next attempt; the cleanup as above | `running` |
| an attempt whose lease lapsed, still putting | its row `intended`, its put bounded by the deadline | its completion fails on the lease; the cleanup after the deadline | `running`, then the next attempt's state |
| a completion stalled past the put deadline, the cleanup selecting its row | whichever made the row `bundle` or `deleting` first | the loser fails its guard: a lost completion ends the attempt, a lost cleanup skips the row | `done`, or the next attempt |
| cancel and completion together | whichever compare-and-set committed | the loser's attempt object, the cleanup | `cancelled` or `done` |
| the cleanup, after `deleting` | the row `deleting` | the next cleanup cycle | nothing of the object |
| an earlier attempt's object failing to delete, its job's bundle expiring | the earlier attempt's row, the job | the cleanup, every cycle, until the row is gone; then the job | nothing: the job is past its deadline |
| retention evicting an hour after the bundle opened its capture | the eviction | the bundle's read of the hour, which finds no scope | the hour in the manifest as evicted |
| retention shortened after completion | the fixed deadline | the cleanup at that deadline | the bundle until its deadline |
| a replica restarting | its attempts' leases | their expiry; the replica's workers remove its stale work directories | `running`, then the next attempt's state |

The VE service's configuration names (`equipment_id`, device) pairs, and sources where several record one device;
it lists packs, follows scope changes and fetches `PackURL`s through the selector,
and needs no knowledge of capture ids beyond what `ListPacks` returns.

**Downloads.**
`PackURL` and an export's fetch return a download URL that never outlives its object (T-33).
Each object has a **deadline**, the earliest time it may be deleted:
for every pack, the time retention may first evict its hour (hour end plus the retention period in force, read from the catalog by the one function of §8.3), `staged` and `excluded` packs included,
and for a merged input the earlier of that and its own merge's `merges.delete_at`, `merges.at` + D fixed at the commit (§8.3);
for a completed export bundle, the end of its retention.
The URL expires at the earlier of now plus its lifetime and the deadline minus a margin (default 2 min) that covers clock skew and a read in flight:
a download the API serves ends at its token's expiry plus the margin, so a read in flight never outlives the deadline.
When that leaves less than a floor (default 1 min), issuance is refused with `pack-superseded`:
the client re-lists, and a merged input's archive is listed in its place, so the VE client handles `pack-superseded` by re-listing.
D stays above the lifetime, so a URL issued before a merge is untouched by the merge's deletion,
and a later change of the retention period never shortens what an issued URL was promised (§8.3).
Where the store presigns and `storage.presign` is on (`storage.md` §5.2 *Downloads*), the URL is a presigned GET of the object;
otherwise it is a URL on the API itself carrying a download token, and the API serves the object:

- The token is issued only after the issuing operation's role check (`pack-reader` for `PackURL`, `exporter` for an export);
  it names exactly one object key and an expiry, and authorizes nothing else.
- It is signed with the download-token key, a key purpose of its own (`masking-keys.md` §9),
  so any replica validates it without shared state;
  it carries the key id it was signed with, and rotation follows `masking-keys.md` §9's rule for session and download keys.
  Its form is one URL-safe string holding a form version, the key id, the object key and the expiry in Unix seconds,
  authenticated together by an HMAC-SHA-256 under the key id's material;
  a validator checks the key id against the accepted ones before it resolves the key, and compares the MAC in constant time.
- A request after the expiry is refused;
  the expiry is computed as for a presigned URL,
  so an object outlives every token issued for it as it outlives every presigned URL.
- The API answers `HEAD` and ranged `GET` (`Range`, `206 Partial Content`) as S3 does, reading through `ObjectStore.Open`'s `io.ReaderAt`,
  so tracepack's reader works over either kind of URL unchanged.
- Its answers carry `Content-Disposition: attachment` with a file name, a pack's the last element of its key and a bundle's `<job_id>-<fence>.tar` from the last two of `exports/<job_id>/<fence>.tar`,
  and a strong `ETag`, the quoted hex of the first 16 bytes of the key's SHA-256: an opaque digest of an identity never reused (`storage.md` §5.2),
  so `If-None-Match` and `If-Range` are answered as S3 answers them.
  No `Last-Modified` is sent, since the store's interface gives none, and no header carries the token or any part of the key but the file name.
- A request whose own context ends (its client gone) is answered nothing more, logs no failure and is counted under the status 499.
  The download's own budget (its token's expiry plus the margin) ending, or the store failing, while the client is there,
  answers 502 and logs one keyless line if no header has been sent;
  once the status is sent, it ends the transfer short of its length, which the client sees as a cut body, logs one keyless line and is counted under the status sent.
  The object is closed in every case.
- A download URL, presigned or not, is a bearer credential until it expires and is never logged.
- A URL on the API is `<api.public_url>/download/<token>`, the token in the path;
  its responses carry `Cache-Control: no-store` and `Referrer-Policy: no-referrer`, and the server logs neither the path nor the token.
- With presigning on, the `api` role presigns a GET of a key that does not exist at start and fetches it:
  not-found means the store accepts the signature, and any other answer fails the start with the advice to turn `storage.presign` off,
  since every URL it issued would be refused.
- The `api` role is ready once its listener is bound and the catalog answers.

### 10.2 Auth

- **People**: OIDC authorization code with PKCE, handled by the `api` role as a backend-for-frontend (*People's sign-in* below).
  The session is an **encrypted, authenticated cookie** (a `session` key from the `keys` module, `masking-keys.md` §9, rotated by its rule there) holding subject, roles and expiry,
  so any replica validates it without shared state;
  roles map from an ID token claim in configuration.
- **Services** (the VE generation service, the scorer): OAuth2 client credentials from the same IdP, validated against its JWKS;
  mTLS is the in-cluster alternative.
  A request is authenticated by one credential, chosen before any is checked:
  a client certificate the TLS handshake verified, when mTLS is configured;
  otherwise its `Authorization` header, when it has one;
  otherwise its session cookie, when people's sign-in is configured.
  A chosen credential that is refused refuses the request: no other credential is tried.
  - A **service token** is a compact JWS whose header names a `kid` and an `alg` among RS256, RS384, RS512, PS256, PS384, PS512, ES256, ES384 and ES512;
    `none`, a symmetric `alg` and a missing `kid` are refused.
    Its `iss` is the configured issuer, its `aud` holds the configured audience, and its `exp` is required;
    `exp`, `nbf` and `iat` are checked with a leeway (default 1 min, the clock skew of T-33).
    Its subject is `sub`; its roles are the values of a configured claim (default `roles`, a string or a list of strings),
    each mapped to roles by configuration, an unmapped value granting none.
  - An **mTLS principal** is the client certificate verified against the configured client CA:
    its identity is the certificate's first URI name, else its first DNS name,
    mapped to roles by configuration, an unmapped identity granting none.
    The client CA, like the API's own certificate and key, is read again when its file changes,
    so a renewal needs no restart;
    a change that does not load keeps the previous material.
- **IdP outage**: discovery and JWKS are fetched when first needed, cached with a TTL and refreshed in the background before it ends;
  startup never blocks on the IdP;
  an unknown `kid` triggers one refresh, then rejection;
  existing sessions and cached keys keep working until expiry; new logins fail.
  Exactly:
  discovery reads `<issuer>/.well-known/openid-configuration`, whose `issuer` must equal the configured one, for its `jwks_uri`,
  both fetched over https only, every redirect included, trusting the system's roots and the certificates of `auth.oidc.ca_file` when it is set;
  a JWKS holding no usable public signing key is a failed fetch, which leaves the keys cached before it;
  discovery and the JWKS are cached with a TTL (default 1 h), never fetched at start:
  a request that finds none cached waits on a fetch;
  a request that finds them cached past half their TTL is answered from the cache and starts one fetch in the background (T-53);
  one fetch is in flight at a time, run under the verifier's own context, never a request's,
  and a request that must wait, a cold or an unknown-`kid` one, shares the one in flight;
  fetches start at least a minimum interval apart (default 10 s), so neither an outage nor a flood of unknown `kid`s drives the IdP harder;
  an unknown `kid` refreshes once when the interval allows and is then rejected;
  cached keys verify until their TTL ends, a failed fetch never extending it, and with none the request is rejected as `idp-unavailable`.
  A failed fetch is logged with fields the verifier builds (the endpoint's scheme, host and path, an HTTP status by its number, a class: `unreachable`, `timeout`, `status`, `malformed`),
  never the error's text, which can hold a URL's query or user information.
  The verifier's `Close`, which the API calls on every exit once the verifier is built, cancels the fetch in flight, waits for it to end, and starts none after.
  The **static-token provider** for a standalone host without an IdP is an explicit flag and is never activated by a failure:
  with the flag on, a bearer token is compared in constant time with each configured static token, read by reference, which names its subject and roles;
  with it off, none is consulted, whatever the IdP's state.
  It is a service credential: people's sign-in never accepts it, so a host where people sign in names an IdP (T-48).
- **Roles**: `pack-reader` (PackURL), `pack-reader` or `viewer` (ListDevices, ListEquipment, ListCaptures, ListPacks, ListScopeChanges, T-41), `viewer` (QueryRecords, FindTransaction), `scorer` (Digest), `exporter` (StartExport, GetExport, ListExports, CancelExport), `restorer`, `admin`, separately granted;
  `ListPacks` is the completeness view the browser shows, and grants no download, which `PackURL` alone issues.
  Each operation names the roles any one of which admits it, `admin` alone admitting admin;
  a principal holding none of them, and any operation the table does not name, is refused as `forbidden`.
  A download served by the API checks its token, not a role (§10.1 *Downloads*).
- **Failures** count in `auth_failures_total{reason}` (`operations.md` §10.4), one reason per refused request:
  `missing` (no credential), `malformed`, `alg`, `unknown-kid`, `signature`, `issuer`, `audience`, `expired`, `not-yet-valid`,
  `idp-unavailable`, `certificate` (an mTLS identity the configuration does not name), `static` (a bearer token that matches no static token while no IdP is configured),
  `forbidden`, `download` (a download token refused),
  and for people: `session` (a session cookie that does not decode, names a key id not accepted, does not verify or has expired),
  `session-scope` (a session cookie on an operation a cookie does not admit), `csrf` (a cookie-borne request whose method or `Origin` the check refuses),
  `login` (a callback without a valid login cookie, with another state, or with the IdP's error), `exchange` (the token endpoint's refusal or no answer within its deadline)
  and `nonce` (an ID token whose nonce is not the login's);
  an ID token's other refusals take the service token's reasons.
  The reason is logged with the subject when one is known, never with the credential.

**People's sign-in.**
It is configured by `auth.people.client_id` and needs `auth.oidc.issuer`, `api.public_url` (https) and a `keys.session` key: people sign in at the IdP that issues service tokens, with a client of their own.
An ID token never passes as a service token: the client id differs from `auth.oidc.audience`, which the configuration refuses otherwise,
and a service token whose `aud` holds the client id is refused as `audience`.
Its cookies are `Secure`, so it needs the API served over TLS; `tracekeep dev` serves TLS and runs a test IdP for it (§10.3 *Development*).
Without a client id, the routes below answer not found, no cookie is read, and people have no way in.
Every answer under `/auth/` carries `Cache-Control: no-store`, and the callback's also `Referrer-Policy: no-referrer`, since its URL holds the code and the state.

- **Discovery** is the service-token verifier's (*IdP outage* above), which reads `authorization_endpoint` and `token_endpoint` beside `jwks_uri`,
  each https, under the same fetch rules and cache;
  a document without either is a failed fetch for a login,
  and a login or a callback with neither cached and no fetch allowed or succeeding answers `idp-unavailable`.
  An ID token is verified against the same cached keys, an unknown `kid` refreshing them under the same rules.
- **`GET /auth/login?return=<path>`** starts a login and changes no server state:
  it draws a PKCE verifier, a state and a nonce, 32 random bytes each, base64url;
  sets the login cookie holding them, the return path and its expiry (`auth.people.login_lifetime`, default 10 min);
  and redirects (302) to the authorization endpoint with `response_type=code`, the client id, the redirect URL `<api.public_url>/auth/callback`,
  the scopes (`auth.people.scopes`, default `openid`, which is always sent), the state, the nonce and the S256 challenge.
  The return path, once decoded from the query, is kept only when it is a path on this origin:
  printable ASCII without a space, a `\` or any control, starting with one `/` not followed by another, and parsing as a URL with no scheme and no host;
  otherwise it is `/`, and the `Location` the callback sends is that checked path, never a value rebuilt from it.
  If discovery cannot be had (above), the login answers 503 with a fixed page, refused as `idp-unavailable`.
  A forged login cannot sign a browser in: the callback needs that browser's own login cookie and state.
- **`GET /auth/callback?code=…&state=…`** finishes it.
  Every answer clears the login cookie.
  It refuses as `login` a request without a valid login cookie (absent, refused like a session cookie, or expired), with a state other than the cookie's (compared in constant time), or carrying the IdP's `error`;
  then it exchanges the code at the token endpoint, a POST of `grant_type=authorization_code`, the code, the redirect URL and the verifier,
  the client authenticated by HTTP Basic with its id and its secret (`auth.people.client_secret_ref`, read by reference),
  over https, bounded by `auth.people.exchange_timeout` (default 10 s), its refusal, non-JSON answer or timeout refused as `exchange`;
  then it verifies the answer's `id_token`, sets the session cookie and redirects (303) to the return path.
  A refusal answers a fixed page: 400 for `login` and the ID token's refusals, 502 for `exchange`, 503 for `idp-unavailable`.
  A code is consumed once: the callback clears the login cookie, and the IdP refuses a second exchange of its code,
  so of two callbacks carrying one code, on one replica or two, at most one signs in.
  An authorization request the browser repeats (two tabs of one login) can bring two codes for the one login cookie, each a sign-in of the same person and nobody else's.
  The access and refresh tokens are discarded: nothing tracekeep serves needs them, and a session ends at its expiry, when the person signs in again.
- **The ID token** is a compact JWS checked as a service token is (`alg`, `kid`, signature, `iss`, `exp` required, `nbf` and `iat`, the leeway),
  except that its `aud` must hold the client id, an `azp` must be the client id and is required when `aud` holds more than one value,
  its `nonce` must be the login cookie's, and its `sub` must not be empty.
  Its roles are the values of `auth.people.roles_claim` (default `groups`, a string or a list of strings), each mapped by `auth.people.roles`, an unmapped value granting none;
  a person with no role signs in and is refused every operation as `forbidden`.
- **`POST /auth/logout`** clears the session cookie (204) after the `Origin` check below; it ends nothing at the IdP.
  A cookie cannot be revoked before its expiry, so `auth.people.session_lifetime` (default 8 h) bounds what a stolen one is worth.
- **`GET /auth/me`** answers the signed-in principal (subject, roles, the session's expiry) as JSON, or 401 without a valid session cookie; it is how the frontend learns who is signed in.
- **Cookies**: `__Host-tk_login` and `__Host-tk_session`, each `Secure`, `HttpOnly`, `SameSite=Lax`, `Path=/` and without `Domain`;
  `Lax` lets the IdP's top-level redirect back carry the login cookie, and keeps the session cookie off every cross-site subrequest.
  A value is base64url (no padding) of a form version, the purpose (login or session), the key id, a 12-byte nonce and the AES-256-GCM sealing of the payload,
  the nonce drawn afresh from the system's cryptographic randomness at every sealing, never a counter, so replicas sharing a key never repeat one;
  random 12-byte nonces keep GCM within its bound for 2^32 sealings under one key, far above the logins and sign-ins a session key id issues before its rotation,
  the version, purpose and key id being the additional data, so a login cookie never passes as a session cookie, nor one key id's cookie as another's.
  The AES key is derived from the session key id's material by HKDF-SHA-256 with the purpose in its info, one key per purpose.
  A session's payload holds the subject, roles, issue time and expiry; a login's, the verifier, state, nonce, return path and expiry.
  A value longer than 4,096 bytes is refused before it is decoded;
  a sign-in whose cookie would be longer is refused as `login`, which a role claim with too many values causes.
  A validator checks the form version, the purpose, then the key id against the accepted ones before it resolves the key,
  then opens the sealing, then the expiry, allowing the clock tolerance of `auth.oidc.leeway`.
- **What a cookie admits**: a request authenticated by its session cookie is admitted only
  as a `POST` whose `Origin` is `api.public_url`'s origin (scheme, host and port), so a cross-site page can neither send it nor read its answer, else `csrf`;
  and only on the operations the browser uses: `ListDevices`, `ListEquipment`, `ListCaptures`, `ListPacks`, `ListScopeChanges`, `QueryRecords`, `FindTransaction`, `StartExport`, `GetExport`, `ListExports` and `CancelExport`, else `session-scope`.
  `PackURL`, `Restore`, `Digest` and `Admin` never admit a cookie.
  The role check follows, as for every principal; the principal's `Via` is `session`.
  `/download/` checks its token and never reads a cookie (§10.1 *Downloads*);
  `/auth/login`, `/auth/callback` and `/auth/me` are GETs that change no server state, and `/auth/logout` is a POST under the `Origin` check.
- **Nothing secret is written**: no code, verifier, state, nonce, token, client secret or cookie value appears in a log line, a metric label or an error;
  the state, the nonce and the challenge leave only in the authorization redirect, and a cookie value only in its `Set-Cookie`.
  The callback's error page is fixed text naming the reason, never the IdP's `error_description`.
- **Counting**: `logins_total{step=start,callback,outcome=ok,refused,unavailable}` counts every login started and every callback answered (`operations.md` §10.4); a refusal also counts its reason in `auth_failures_total`.

### 10.3 Frontend

`web/` is a single-page application:
Vite builds it, React and TypeScript write it,
TanStack Router routes it with typed search parameters, TanStack Query reads the unary operations and TanStack Virtual draws the long lists,
and shadcn/ui's components, copied into `web/src/components/ui/`, are styled with Tailwind CSS v4 (T-49).
Its client is connect-web over the Connect protocol with JSON,
generated by `protoc-gen-es` from the same protos into `web/src/gen/`, which `make proto` writes and git tracks, as it does the Go.
npm installs it from a tracked `package-lock.json`, and `mise.toml` pins Node.
No page needs a server of its own: the build is static files the `api` role serves.

**Embedding.**
The Go package `github.com/arloliu/tracekeep/web`, in `web/`, embeds the frontend by build tag:
built with `-tags webdist` it embeds `web/dist`, which `make web` writes and git ignores,
and without the tag it embeds `web/fallback/index.html`, tracked, a page saying the frontend was not built and how to build it.
So the Go build needs no Node, and `GOWORK=off make ci` stays green on a checkout without it;
a build with the tag and no `web/dist` fails to compile, which is how a release refuses to ship the fallback:
`make build` runs `make web` and builds the binary with the tag, and the release binary and the image are built that way (4.5).
The service's `go.mod` ignores `web/node_modules`, so `./...` never enters it.

**Serving.**
The `api` role serves the frontend at every path its other routes do not claim:
the services' paths (`/tracekeep.v1.MachineService/`, `/tracekeep.v1.AdminService/`), `/auth/` and `/download/` keep their handlers,
and an unclean path is still not found, never redirected;
a path under `/tracekeep.v1.` that names no service is not found, as before, whatever its method;
these routes are matched before the frontend's, so none of them answers 405 or `index.html`.
- Only `GET` and `HEAD` are served; any other method answers 405 with `Allow: GET, HEAD`.
- A path naming a file of the build answers it with its content type.
  Files under `/assets/`, whose names Vite derives from their content, carry `Cache-Control: public, max-age=31536000, immutable`;
  every other file, `index.html` and the fallback included, carries `Cache-Control: no-cache`.
- A path naming no file answers `index.html` with 200, so a reload or a shared link reaches the page its route names;
  under `/assets/` it is not found instead, so a missing script is never answered with HTML.
- Every answer carries `Content-Security-Policy: default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'`,
  `X-Content-Type-Options: nosniff` and `Referrer-Policy: same-origin`;
  `style-src` admits inline styles because the components position overlays with style attributes, and no inline script is ever needed.
- The files are public: they hold no data, and loading them needs no credential;
  every datum the pages show comes from an operation the authenticator checks.
  The request metrics count the operations, not these files.

**Sign-in in the pages.**
At load the application asks `GET /auth/me`:
200 shows the pages for the principal's roles;
401 shows a sign-in page whose one button opens `/auth/login?return=<the current path and query>`;
404, a host without people's sign-in, shows a page saying so, with nothing to sign in to.
An operation answering `unauthenticated`, such as a session that expired while a page was open, returns to the sign-in page keeping the return path;
`permission_denied` shows, where the operation's result would be, that the principal's roles lack the one it needs, and to ask an administrator for it;
any other failure says, where it can, what to do (try again, narrow the window, correct the request), followed by the server's message.
Sign-out is a same-origin `POST /auth/logout`, then the sign-in page.
Navigation shows what the roles admit: the browser and the records with `viewer`, exports with `exporter`;
the server checks every operation regardless.
The pages call only the operations a cookie admits (§10.2), so they never issue a pack's download, which `PackURL` alone does;
an export's bundle is the one download they offer.

**Look.**
The pages speak an operator's words, in one light palette (T-81): an instrument panel's white and graphite green,
the two directions a scope's two channels (equipment to host teal, host to equipment plum), so a primary and its reply read as a pair;
every text colour is at least 4.5:1 on what it is drawn on (WCAG AA).
The type is Atkinson Hyperlegible, and JetBrains Mono for data; both are bundled and served by the API, the only origin the CSP admits, their licences beside them under `/licenses/`.
A button's keyboard focus is an opaque ring in the primary colour, a field's its border in it.
Checkboxes and radios stay native controls, drawn in the palette.
A capture's ID shows its first eight characters, the whole one its title, with a button copying it whole.
The mark is the two channels as a pair of arrows, a primary going out and its reply coming back.
The sign-in page, and the pages shown before it (loading, the service's refusals, sign-in not configured), are one card under the mark, centred in the window;
the signed-in pages are a header and the page below it, both centred within a width a wide screen leaves margins beside.
The records page fills the window below the header: its filters wrap in one block, the list takes the height they leave, and the selected record's panel scrolls by itself.
`tracekeep dev`'s test IdP page wears the same palette in the system's fonts, its CSP admitting no other, and says it is for development only.

**Pages.**
Every page keeps its state in its URL's search parameters, so a link names what it shows,
and shows times in the browser's zone with their offset, or in UTC, by a switch naming both, the local one with its offset, which the browser remembers;
it sends them as timestamps.
The browser's and the records' forms share one equipment and window control (T-81):
a preset applies as it is chosen, and from and to show its window;
from and to keep a window to the millisecond until the user edits one, which is read to the second;
the zone's switch converts what a form holds in place, applied or not;
and an equipment recently opened opens in the window chosen.
The equipment field completes from `ListEquipment`, newest first, and works as a plain field when that fails.
The header's links to the browser and the records keep the equipment, series and window last chosen since sign-in, through pages without them such as the exports;
the records link also keeps the records page's own filters while that selection holds, and drops them when another equipment, series or window is chosen.
- **Browser** (`/`): an equipment ID, typed (the equipment IDs recently opened are remembered by the browser under `tracekeep.equipment`, on either page, beside the completion), and a window, by preset (last hour, 6 h, 24 h, 7 days) or from and to.
  `ListDevices` lists the equipment's series, one row per (device, source), with their open captures, overlap, last record and gap;
  devices and sources are filtered independently, as the selector's lists are, in the URL's `equipment`, `devices` and `sources` parameters, and selecting them lists their captures (`ListCaptures`: state, origin, last record, overlap, thinning, unregistered intervals)
  and each capture's completeness hour by hour (`ListPacks`: retained, evicted, deferred, gaps, declared losses, crash gaps, conflicts, the unknown tail, hours with no data).
  A series' row selects that series alone, and selects none when it is the selection already; an equipment with one series selects it by itself.
  **View records** opens the selection's records in the window shown, beside the export of the selection.
  A capture opens its records in the window, and an hour its records in that hour, each capture's cell of the hour that capture's records of it.
  Each capture's completeness opens with a verdict, the same sum as the records' (*Records* below) or that no gap is known,
  then what is missing, with the frontier and the retained ranges, what is there, folded away;
  the hours can be narrowed to those with issues: evicted, deferred, declared lost, or without data within a capture's span.
- **Records** (`/records`): the equipment and window control, the selector's series and capture, and `QueryRecords`' predicates (messages, direction, kinds, a capture's seq range, system bytes) as a filter bar.
  The kinds are one group showing the kinds the records hold, as §10.1 reads `kinds` and `include_transport_events`:
  data, control and annotation when none is named, and transport events added to them or alone.
  The devices and sources are picked from the applied equipment's series in the applied window (`ListDevices`), with any the URL names that none has;
  another equipment, typed or recent, leaves the series, the capture, the seq range and the system bytes of the one it replaces.
  The capture, the seq range and the system bytes, eight hex digits, sit under **Advanced**, open and naming them when any is set.
  Each search applied reads from its own moment, so a preset's window ends when it is applied, and a search applied again unchanged reads anew.
  The stream's items fill a virtualized list under a column header as they arrive:
  a record's row holds its time of day in the chosen zone, its date where the date changes, seq, direction as an arrow (equipment to host or host to equipment),
  `SxFy` and W-bit or the kind of a record without one, system bytes, the start of its SML and the conflict, excluded and unobserved flags,
  and a marker's row spans the list: a capture's start with its completeness summed up, withheld, incomplete with its reason and hour, the unknown tail.
  The sum claims no more than the start knows: what is missing, the unknown tail, a completeness cut to fit and a log capture's lack of a coverage claim,
  and otherwise that no gap is known.
  Selecting a record shows its header, its SML as the server rendered it (with `sml_truncated` and `sml_error` said), a conflict's holders,
  and its transaction by `FindTransaction`: the outcome, each record with its roles, the gaps, the conflicts and the unreadable packs,
  a record the list holds selected from it.
  A reply selects its primary when the list holds it, the nearest before it of its capture, epoch, session, system bytes and stream with the function before the reply's;
  else it links to the records of its system bytes in its capture and the window (`system_bytes`, §10.1), which the URL keeps as `sb`.
  A record's context links to the 50 seqs either side of it in its capture and the window, and to a minute either side of it in the series, neither with the predicates.
  A record's panel copies a link to a page that reads it alone: its series, its capture, its seq as the range, and the window.
  While a row is selected, ↑ and ↓ select the row before or after it and Esc closes the panel, which a close button also does; a field keeps its keys.
  A quick find selects, in turn, the loaded records whose SML, system bytes or seq hold its text, and says it searches the loaded records only.
  A stream that reads offers to stop: stopped, it keeps the items that came and offers to continue as an interrupted one does, without an error.
  The end says how many records came and whether the answer is incomplete; a limit's cursor offers the next page, whose items join the same list.
  A stream that fails before its end keeps the items that came, marked interrupted with the error's code,
  and offers to continue from the cursor of the last batch received, into the same list;
  changing a filter or leaving the page cancels the stream, which is not shown as a failure.
  A cursor stays in the page and never in its URL, so every record in the list follows its capture's start, which names the capture `FindTransaction` needs.
  A capture's start whose completeness was truncated says so and links to the browser, where `ListPacks` gives it whole.
- **Exports** (`/exports`): the principal's jobs by `ListExports`, newest first, with state and a failure's reason, kind, window and selector, created, ended and size,
  asked again every 2 s while a job has not ended, and a done job's download in its row;
  a job's page (`/exports/<job id>`) polls `GetExport` every 2 s while the job has not ended, and cancels it by `CancelExport`.
  A done job's download, in the list or on its page, asks `GetExport` again when it is chosen and opens the URL that answer carries, so the page never offers a URL that expired while it stayed open;
  an answer in state `expired` says the bundle can no longer be downloaded.
  A new job starts from the browser's or the records' selector and window, confirmed on `/exports/new` before `StartExport`:
  kind `canonical`, or, from the records with predicates, kind `filtered` by them, preselected, or `canonical` without them (T-79);
  the page says a filtered bundle is JSONL and not canonical, that tracepack's filter differs from the records list, and that a seq range or system bytes are not applied,
  and its button names what the bundle holds: whole-hour packs, or the matching records as JSONL.
  The list and a job's page show the job's kind.
The restore and admin pages come later (T-48).

**Development.**
`tracekeep dev` serves the API over TLS and runs a test IdP of its own (T-49), so people sign in under it as they do in production:
- Every address dev serves and its public URL name `localhost`, `127.0.0.1` or `::1`, the names its certificate holds, and dev refuses to start otherwise:
  its test IdP signs in whoever asks, with the roles they choose, so it must never be reachable from another host.
- Dev binds the API's and the IdP's listeners before it configures the service,
  so a port 0 (`--api 127.0.0.1:0`, `--idp 127.0.0.1:0`, as tests use) resolves to the bound port in the issuer, the redirect URL and `api.public_url`;
  both listeners close with dev.
- Its certificate is self-signed for `localhost`, `127.0.0.1` and `::1`, ECDSA P-256, generated once under its directory (`tls/cert.pem`, `tls/key.pem`, mode 0600 for the key) and generated again when it has expired.
  The browser trusts it by an exception or by importing it.
- The test IdP listens on its own address (`--idp`, default `127.0.0.1:8444`) with the same certificate, its issuer `https://<that address>`;
  the service reads it as `auth.oidc.issuer` with `auth.oidc.ca_file` the certificate, and a people client and a `keys.session` key dev generates.
  Its authorization page asks for a subject and roles (default `dev`, with `viewer` and `exporter`) and signs that person in, nobody's password involved;
  its token endpoint takes the authorization code once, within 1 min, with the PKCE verifier and the client's secret,
  and answers an ES256 ID token whose header names its `kid` and whose claims are those §10.2 checks: `iss`, `aud` the client id, `sub`, `nonce`, `iat`, `exp` and the roles claim.
  It accepts the one client and redirect URL dev configured, and nothing else.
  It is the `internal/devidp` package, which only `tracekeep dev` and tests import; no other command can start it.
- `api.public_url` is the API's own `https://` address, or `--public-url`:
  for frontend development, Vite's server, which serves over https with dev's certificate,
  proxies `/auth/`, `/download/` (ranged `GET` and `HEAD` included) and the services' paths to the Go server, trusting the same certificate,
  so the cookies, the `Origin` check, the callback and the download URLs hold unchanged.
- The static token stays dev's service credential for machine clients, and the browser never uses it.
