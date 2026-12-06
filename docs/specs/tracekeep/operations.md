# tracekeep — operations

Status: draft (2026-10-31) — split from seed v21; §10.4 gained the shipped alert rules and their runbook sections (phase 4.5)

Covers the admin commands, the runbook's shape, the tunables, metrics, health and logs;
the source the runbook and configuration guides are written from.
From seed v21 §10.4; section numbers are the seed's, and [README.md](README.md) maps each to its file.
Read before adding an admin command, an alert, a metric or a tunable, or writing `docs/guides/runbook.md` or `docs/guides/configuration.md`.

## Interface

Non-normative summary of what a caller must know.
The sections below are authoritative; a disagreement is a defect in this summary.
Contract changes go through proposals, which the subject [README.md](README.md) lists.

- **Admin commands**: `tracekeep admin …`, every one audited (§10.4 table).
- **Runbook**: one section per named incident, each with its alert, metric, recovery command and terminal alternative, shipped as `docs/guides/runbook.md`.
- **Tunables**: one table in `docs/guides/configuration.md`, with defaults and the consequence of moving each;
  the defaults are T-12 in `tracekeep-decisions.md`.
- **Metrics**: `tracekeep_` and `tracepub_` prefixes;
  `equipment_id` is a label, `capture_id` never is, except on one info gauge per producer.
- **Health**: `/healthz`, `/readyz`, and `tracekeep status` per equipment.
- **Alerts**: the Helm chart's rules, each linked to its runbook section (§10.4).
- **Logs**: one structured line per state change, never one per record.

### 10.4 Operations: admin commands, runbook, metrics

**Admin commands** (`tracekeep admin …`, every one audited):

| Command | For |
|---|---|
| `capture terminate <id>` | the operator action of G5-251 and of every `open incident` row of §6.1: terminates the capture's deferred and parked messages, writes every unresolved parked version `terminated`, the declared losses, the audit row and a **termination order** with the traffic stream's `LastSeq` as cut-off for originals never parked (§6.1 *operator termination*); the acknowledgements follow at each message's next delivery; for a `pending` capture it ends the messages and leaves the placeholder row and its version resolutions in place; refused for a log capture (`logfeed.md` §15.8); audited |
| `capture close <id>` | force a close intent now instead of waiting for I; a request the compactor executes at its next cycle (T-41); refused for a log capture |
| `capture stop <id>` | a log capture's stop, written by its converter at its next flush, or at once when no converter holds its lease group (`logfeed.md` §15.11, T-60); refused for any other capture; audited |
| `scope merge <capture> <hour>` | re-run a merge after an operator resolved its inputs, an `unmergeable` scope's included; a request the compactor executes at its next cycle (T-41, T-45) |
| `conflict acknowledge <capture> <seq>` | closes the incident; the scope stays unmerged for its lifetime (readers take the union and report the conflict, exports flag it, retention evicts it on time); a merge over differing versions is impossible by [STO §4], so no command promises one |
| `scope exclude-input <pack>` | sets the pack `excluded` under the capture-row serialization, bumps the scope's revision and emits an event, so the next merge snapshot (which takes `staged` packs only) leaves it out; it stays readable and is never deleted by the merge relation; audited |
| `policy list` | the stored redaction policies (`masking-keys.md` §9): id, version, hash, rule counts and when each was stored |
| `policy show <policy_id> <version>` | a stored policy's canonical form |
| `config stage <digest key id> <encryption key id> [--policy <file>]` | stores the policy (the embedded baseline without `--policy`), resolves both key ids, which binds them, both required since a pack masked at write encrypts, and stages the configuration of this binary's classifier and frame limit with the policy and the key ids' fingerprints (`rollouts.md` §6.4); the file is read by the process that runs the command; refused outside `dev` for a policy lacking a baseline rule, for another body under a stored id and version, and for a key id undeclared, declared with another kind or not matching its binding; audited |
| `config list` | every processing configuration: id, state (staged, active, retired), classifier, frame limit, policy and key ids |
| `config activate <config_id>` | activates a staged processing configuration under the membership serialization (`rollouts.md` §6.4); nothing else, neither a start nor loading it, activates one; an active one is unchanged; refused for an unknown or retired one, and, in a release whose ingest does not mask, for one naming a policy; audited |
| `key verify <key_id>` | re-resolves a key and compares its fingerprint with the binding, for the `key-binding-mismatch` incident |
| `parked list` / `parked terminate <capture>` | the parking stream (§6.1): `list` shows each version's state, `evicted-hour` included, its messages with their states and its survivor object; `terminate` writes the version `terminated` with the audit row; the messages are acknowledged under it at their next delivery (G5-269) |
| `bus adopt-stream <role>` | the last step of the stop-the-world replacement procedure of §6.1: allocates the new incarnation, marks the retired one's copy rows `lost` and its termination orders `spent`; refuses to run while any tracekeep lease is live; audited |
| `capture show <id>` | the capture's versions, copies, survivors and termination orders with their states |
| `object list --unattributed` / `object list --survivors` | the objects the reconciler leaves to the operator: those without the SDK's metadata, and survivors with their evicted hour and bytes |
| `config list --blocking-retirement` | the captures that keep a configuration alive (§6.4) |
| `scan ordering <from> <to> [--equipment <id>]` | the pilot's measure of T-75: every wire capture meeting the window, every equipment's or one's, its packs read in seq order within each hour; a row per equipment and hour counts the host's W-bit data primaries, the records marked ordering-uncertain, those that are a primary whose own reply is the record just before it (inbound data without the W-bit, of the same session, stream and System Bytes, timed not before it, by the monotonic clock when both carry it) and the rest; a part it cannot read is listed with its capture, hour and reason, outside every count; a pair whose records fall in different hours counts as the rest; it reads packs for as long as the window takes, so it runs only where the catalog opens directly and the API refuses it; audited |
| `deferred list [--capture]` | what is waiting, since when, why: the unresolved parked versions (`parking`, `parked`, `evicted-hour`) by capture and reason, each group's count and oldest parking time; an indefinite deferral is parked (`ingest.md` §6.1), and a short delay that never parks lives only in ingest's metrics |

**Runbook**: one section per named incident
(`capture-rejected`, `descriptor-conflict`, `claim-conflict`, `write-failure`, `incompatible-configuration`, `seq-conflict`, `beyond-retention`, `capture_fault`, `key-binding-mismatch`, `key-refused`, `cannot-screen`, `damaged-input`, `merge-over-budget`, `parked`, `bus-incarnation-changed`, `unsupported-layout`),
each row of a compact table incident → metric → recovery command → terminal alternative
(for example `cannot-screen`: `cannot_screen_total` → fix the consumer or the policy, then let the parked consumer retry after `parking.redelivery_delay` → `capture terminate`),
each with the alert that raises it, the metric to look at, the admin command that resolves it, and what is lost if it is ignored;
shipped in `docs/guides/runbook.md` and referenced by the alert annotations.

**Tunables**, all in one table in `docs/guides/configuration.md` with their defaults and the consequence of moving each:
F, Q, I, L, D, H, τ, ε, the lane sizes, the key-set cap, the send path's reporting grace (default 5 s) and unawaited-entry bound (default 30 s, T-31), `parking.enabled` (default true; false documents the service-wide stall it allows)
`storage.presign` (default on, T-33), the download URL's lifetime (default 15 min, T-41), margin (default 2 min) and floor (default 1 min), an export bundle's retention (default 24 h) and the export job's bounds, lease and put timeout (`exports.*`, `api.md` §10.1 *Exports*),
people's session lifetime (default 8 h), login lifetime (default 10 min) and token exchange deadline (default 10 s, `api.md` §10.2),
and `parking.redelivery_delay` (default 60 s, the parked consumer's scheduled nak delay;
how soon a termination or a cleared blocker takes effect follows from it only while that consumer is up and has delivery capacity,
and the completion signal is `parked list`, §6.1) (§13 lists the defaults).

**Metrics** (Prometheus names, `tracekeep_` and `tracepub_` prefixes;
`equipment_id` is a label where it is bounded, about 1,500 values, never a device or a source, which would multiply its series;
`capture_id` is never a label except on one info gauge per producer;
everything per capture is served by `tracekeep status` and the admin commands, not by metrics):

| Component | Metrics |
|---|---|
| producer (SDK, through the `Metrics` interface the producer wires to its own registry; every counter and label value it can emit is reported at zero when the publisher starts; `current_capture` is one series per producer: the SDK deletes the previous label set when it rotates) | `records_observed_total{kind,dir}`, `records_published_total`, `records_dropped_total{reason=lane_full,bus_down,publish_failed,claim_failed,capture_fault,after_stop,abandoned}`, `dropped_bytes_total`, `ring_depth`, `ring_bytes`, `reserved_lane_depth`, `publish_ack_seconds` (histogram), `bus_connected`, `capture_rotations_total{reason=start,hotreload,fault,stop,seq_limit}`, `clock_steps_total`, `records_ordering_uncertain_total` (a record observed before its predecessor in its capture, `producer.md` §4.5 and §4.3, T-75), `claim_puts_total{outcome=put,reused,conflict,error}`, `observer_panics_total` (a panic recovered at a callback's entry, `producer.md` §4.3), `log_lines_dropped_total` (a log line the SDK's sink had no room for, or still queued when it stopped), `pending_requests`, `pending_reports_ignored_total{reason=duplicate_progress,duplicate_awaiting,sealed,removed,expired}`, `pending_timeouts_dropped_total{reason=unbound,ambiguous,unattributed}`, `thinned_total`, `thinning_header_mismatches_total` (a registration whose sent frame had another stream or function, `producer.md` §4.6 *Header check*), `ambiguous_total`, `thinning_enabled` (1 while the current capture has a sampling rule and no registration has found the ambiguity set full), `current_capture` (info gauge: `capture_id`, `equipment_id`, `recorder_instance_id`), `preflight_ok` |
| ingest | `messages_total{disposition}`, `deferred_messages{reason}`, `deferred_oldest_age_seconds{reason}`, `quarantined_total`, `segments_total{equipment_id}`, `segment_bytes_total{equipment_id}`, `put_seconds`, `registration_seconds`, `mask_seconds`, `in_progress_acks_total`, `flush_stalls_total` (local file work past its bound, `ingest.md` §6.2), `captures_open{equipment_id}`, `conflicts_total{equipment_id}`, `gap_observations_total{equipment_id}` (a hole first seen at registration; it may be filled later, so it is an event count, not a loss count), `open_gaps{equipment_id}` (gauge: holes currently unfilled), `declared_losses_total{equipment_id}`, `last_declared_loss_timestamp_seconds{equipment_id}`, `captures_with_unknown_tail{equipment_id}` (gauge), `parked_messages{reason}`, `key_binding_mismatches_total`, `cannot_screen_total`, `damaged_inputs`, `stream_backlog_messages`, `stream_backlog_bytes`, `consumer_ack_pending`, `redelivered_total` |
| compact | `cycle_seconds{task=merge,close,delete,retention,reconcile,exports}`, `last_success_timestamp{task}`, `lease_held`, `scopes{state}`, `merges_total{outcome=merged,stale,conflicted,failed,refused}` (`refused` a merge over the reader's metadata budget, which withholds no task's success), `last_merge_timestamp_seconds{outcome}`, `closes_total{trigger}`, `deletions_total`, `tombstones_total`, `orphans_adopted_total`, `orphans_quarantined_total`, `claim_objects`, `claim_object_bytes`, `conflicts_open`, `oldest_unmerged_scope_age_seconds` (of `open` and `reopened` scopes), `retirement_blockers`, `export_jobs{state}`, `export_objects_deleted_total`, `export_cleanup_failures_total` |
| api | request rate, errors and duration per operation, a stream's counted at its end with its code, a download's by its HTTP status, 499 for a client gone (`api.md` §10.1 *Downloads*); `record_reads_in_flight`, `record_reads_refused_total` (`resource_exhausted`), `records_streamed_total`, `record_reads_incomplete_total{reason=gone,corrupt,crash-gap,footer,read-limit,too-many-packs,evicted}`; `exports_total{outcome=done,failed,cancelled}`, `export_bytes_total`; `restores_total{outcome}`, `digests_total{outcome}` (`cancelled` for a client gone, `api.md` §10.1 *A client gone*), `digest_inputs_total`; `auth_failures_total{reason}`, `logins_total{step=start,callback,outcome=ok,refused,unavailable}`; `download_urls_total{kind=presigned,api}`, `download_urls_refused_total` (`pack-superseded`) |
| keys (every role that resolves a key; `kind` the only per-key label, never a key id, a reference or a credential) | `key_resolutions_total{kind,outcome=cached,resolved,unavailable,refused,cancelled}`, `key_last_problem_timestamp_seconds{kind,outcome=refused,unavailable}`, `key_provider_seconds{provider,op=login,renew,read}`, `key_provider_errors_total{provider,reason=unreachable,deadline,auth,missing,malformed,server}`, `key_credential_expiry_timestamp{provider}` (the current token's expiry, for a provider with credentials) |
| catalog | pool usage, transaction retries (`busy`, `deadlock`), migration version; `audit_wait_seconds{engine,outcome=acquired,deadline,canceled,error}`, the wait of a standalone audit write for its connection, from the request to its acquisition or failure (T-55) |

Health: `/healthz` (process) and `/readyz` (catalog reachable, lease state for `compact`, consumer bound for `ingest`; for `api` failing once it starts to stop, before it stops accepting);
`/readyz` names each check that fails, never its error's text, since the metrics listener is unauthenticated,
and after `ingest` the log stage's group streams not ready, configuration names only (`logfeed.md` §15.11);
a role stopped by a signal that drains within its bound exits 0.
`tracekeep status` lists `pending` captures by capture id first, outside any per-equipment grouping
(they have no equipment yet), then prints per equipment the last record time, open captures, deferred messages and backlog;
its JSON names them `equipment`, each with its `equipment_id`.
With the host log feed enabled, its `feed` gives the feed's backlog, each group stream's under `streams` (one that cannot be read carrying its `error` and left out of the sum), and `silent_equipment`, the equipment whose log captures registered a pack within the past day and none for 15 minutes (`logfeed.md` §15.11).
`cmd/tracekeep-sim` names the equipment with `-equipment` and the source with `-source`.
Deferred messages are the equipment's unresolved parked versions, as `deferred list` counts them;
backlog is the traffic stream's messages on the equipment's subjects, whose token after the prefix is the equipment's (tracepack's `bus.Subject`),
and the stream's bytes, which no subject divides, once for all equipment.
The probes of the Helm chart and the systemd unit's checks read these on the metrics listener (`metrics.listen`, default `:9090`), never on the API's port.
With `metrics.pprof` on (default off) the same listener also serves Go's profiles under `/debug/pprof/`; it is refused with an empty `metrics.listen`,
and since the listener is unauthenticated and a profile shows the heap and the command line, it is on only while the listener is reachable by its operators alone (T-54).

The Helm chart ships alert rules (`architecture.md` §3.3), each with its runbook section in `docs/guides/runbook.md` as its `runbook_url` and the metric it reads;
the thresholds are the chart's values, the defaults below.
The ingest gauges of shared state are observed by every ingest replica alike from a snapshot it refreshes:
the stream's backlog from the bus (`source="bus"`), each piece of equipment's open gaps and the parked messages from the catalog (`source="catalog"`);
a rule reads their maximum, never their sum, over the replicas whose own `tracekeep_ingest_refreshed_timestamp_seconds` of that source is less than ten minutes old,
so one replica's stale snapshot neither fires a rule nor is vouched for by another's fresh one.
The deferred messages (`deferred_messages`, `deferred_oldest_age_seconds`) are each replica's own, computed at each scrape from the deliveries it holds,
so a rule reads their maximum across replicas with no freshness condition; a deferral moving to another replica restarts its observed age.
An event (a key refused or unavailable, a merge refused, a declared loss) is read by the time tracekeep stamps on its last occurrence,
which a scrape of the process that stamped it reads whatever the counter's history, a first increment or a reset between two scrapes included, and which an old value never makes recent;
the rules compare it with Prometheus's own clock, so they assume the pods' clocks and Prometheus's are synchronized (NTP), and a stamp a process loses before any scrape reads it is lost with the process;
a gateway's counter is read by its increase, and the SDK reports every counter and label value from zero when its publisher starts, so a reason's first drop after a producer starts is counted;
the chart's gateway rules keep their fallback for a gateway on an older SDK, which reports a reason's counter only from its first drop and so counts that reason from its second.
`TracekeepDeferredOld` keeps the deferral's `reason`, which its runbook section starts from.

| Alert | Fires when | Runbook section |
|---|---|---|
| `TracekeepDeferredOld` | `tracekeep_ingest_deferred_oldest_age_seconds` above an hour on any replica, for any reason | `parked` |
| `TracekeepLayoutUnsupported` | a message of a `Tpk-Layout` this release does not know deferred on any replica for 5 min (`tracekeep_ingest_deferred_messages{reason="unsupported-layout"}`) | `unsupported-layout` |
| `TracekeepBacklogHigh` | `tracekeep_ingest_stream_backlog_bytes` above a threshold (default 10 GiB) for 15 min | `backlog` |
| `TracekeepCompactLeaseLost` | no `compact` replica holds the lease (`tracekeep_compact_lease_held`) for 5 min | `lease-lost` |
| `TracekeepMergeStalled` | the lease holder's merge task (`tracekeep_compact_last_success_timestamp{task="merge"}` of the replica whose `tracekeep_compact_lease_held` is 1, never a standby's) has completed no cycle for two hours, or none since it took the lease two hours ago, each its own rule labelled by `cause`; a cycle that merged nothing counts as completed, and a scope left unmerged shows as `tracekeep_compact_oldest_unmerged_scope_age_seconds` instead | `merge-stalled` |
| `TracekeepMergeRefused` | a merge refused over the metadata budget within the hour (`tracekeep_compact_last_merge_timestamp_seconds{outcome="refused"}`) | `merge-over-budget` |
| `TracekeepGapsGrowing` | `tracekeep_ingest_open_gaps` increasing on a piece of equipment over 30 min, or a seq of it declared lost within them (`tracekeep_ingest_last_declared_loss_timestamp_seconds`), through `alerts.gapsFor` (default 10 min, at least F and a flush: ingest's replicas register one capture's records out of order, a hole each closing within that, `ingest.md` §6.2), which delays a declared loss's alert as long | `gaps-and-losses` |
| `TracekeepKeyRefused` | a key resolution refused within ten minutes (`tracekeep_key_last_problem_timestamp_seconds{outcome="refused"}`) | `key-refused` |
| `TracekeepKeysUnavailable` | key resolutions unavailable through five minutes, each two minutes of them holding one (`tracekeep_key_last_problem_timestamp_seconds{outcome="unavailable"}`) | `keys-unavailable` |

The chart also ships the host log feed's rules, `TracekeepLogFeedSilent`, `TracekeepLogFeedStreamUnreadable`, `TracekeepLogEntryUnreadable` and `TracekeepLogEntriesLate`, whose rows and metrics are in `logfeed.md` §15.11;
with the feed disabled their metrics are never served, so they never fire.

The gateway's rules read the producer's metrics (`tracepub_`), which the gateway serves, not tracekeep;
the chart ships them in a group of their own, off unless the values enable it for a Prometheus that scrapes the gateways too:

| Alert | Fires when | Runbook section |
|---|---|---|
| `TracepubEquipmentSilent` | a producer connected to the bus (`bus_connected` 1) through the last ten minutes with no record published in them (`records_published_total` unchanged, or absent for a producer that never published) | `equipment-silent` |
| `TracepubDropping` | a producer dropping records (`records_dropped_total`, any reason) | `producer-drops` |

The Metrics table's `preflight_ok` is not reported by the SDK yet, so no rule reads it; its alert joins when the SDK reports it.

Logs are structured, one line per state change with `capture_id`, `equipment_id` and `seq` where they apply, never one line per record.
The operator's log may carry a catalog's cause (a driver's text, a host), a bus error's text and a key provider's error with its reference (`masking-keys.md` §9 *Failures*);
it never carries an object key, a store's error text (made keyless by `Keyless`), a URL's query or user information, a token, a password, a secret, a cookie, an authorization code or a clear payload,
whichever error's text would carry it:
a boundary that logs an error whose text may hold such material (a store's, an IdP fetch's, a parking publish's) logs fields it builds itself, never the error's text (T-53).
The service's bus connection logs a loss, a restoration, an asynchronous error and a close with an error, each naming its server with credentials and query removed.
A field holding an object key carries the key, and text the code builds names no key; a claim object's name is its version's capture and seq, which a log names as `capture_id` and `seq` do, so it is no key to hide;
a start's failure printed on stderr is held to the same rule, a URL's error shown by its scheme alone (T-57).
