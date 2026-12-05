package logfeed

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/arloliu/go-secs/tracepack"
	tpbus "github.com/arloliu/go-secs/tracepack/bus"

	"github.com/arloliu/tracekeep/internal/catalog"
	"github.com/arloliu/tracekeep/internal/ingest"
	"github.com/arloliu/tracekeep/internal/metrics"
	"github.com/arloliu/tracekeep/internal/procconfig"
	"github.com/arloliu/tracekeep/internal/store"
	"github.com/arloliu/tracekeep/producer"
)

// Dialect is a log capture's source_dialect, its suffix the field schema's version (logfeed.md §15.6).
const Dialect = "host-sml-feed/1"

// Notes is every log capture's notes: it claims no coverage (logfeed.md §15.1).
const Notes = "a live host log feed's conversion: it claims no byte-exact coverage of the log, and what the pipeline lost shows only as missing records"

// Msg is one delivery of the feed with its acknowledgement handle; a jetstream.Msg is one.
type Msg interface {
	Subject() string
	Data() []byte
	Acker
}

// Acker acknowledges one delivery.
type Acker interface {
	Ack() error
	Nak() error
	InProgress() error
}

// Handled is a delivery whose Handle acknowledges it holding no payload, which the converter keeps once the delivery is decoded (§15.7).
type Handled interface {
	Handle() Acker
}

// ErrGiveUp is an outcome the converter cannot resolve: its caller negatively acknowledges every held message,
// drops the converter and takes its lease again (logfeed.md §15.5 *Taking a lease*).
var ErrGiveUp = errors.New("logfeed: the converter gives up its lease")

// Converter converts one lease group's entries into log captures (logfeed.md §15.5–§15.7).
// It is not safe for concurrent use: one goroutine gives it its deliveries and ticks it.
type Converter struct {
	// Lease is the group's, which every transaction checks; Group is its number.
	Lease catalog.Lease
	Group int

	Catalog *catalog.Catalog
	Store   store.ObjectStore
	// KeyPrefix prefixes every key; WorkDir holds the segments being written; Writer names this writer in their metadata.
	KeyPrefix, WorkDir, Writer string
	// Configs are the processing configurations this replica executes, by id; Bindable admits those a log capture may bind.
	Configs  map[int64]ingest.Config
	Bindable func(configID int64) bool
	Keys     ingest.MaskKeys
	Devices  Devices
	// Flush is F; Reorder the reorder window; Pairing the pairing window; Idle the idle period;
	// AckWait bounds a flush's remote calls, as ingest.ack_wait bounds ingest's (ingest.md §6.2).
	Flush, Reorder, Idle, AckWait time.Duration
	Pairing                       int
	// MaxBatchBytes and MetaBytes make an equipment's flush due once its batches hold that many payload bytes or redaction entries' bytes;
	// zero takes ingest's defaults.
	MaxBatchBytes, MetaBytes int
	// GroupBytes and MaxHeld bound the group (§15.7 *The group's bound*): once its batches hold more payload bytes than GroupBytes,
	// or it holds more deliveries than half of MaxHeld, its consumer's max_ack_pending, its largest equipment flushes first; zero bounds nothing.
	GroupBytes, MaxHeld int
	// HorizonHour returns the oldest hour retention keeps.
	HorizonHour func() int64
	// Groups is G: each of group n's equipment flushes on the wall clock at the times congruent to n×F/G modulo F,
	// whatever flushed it before, so the groups' flushes stay spread over F and each group's stream is swept once a F (§15.7, T-74).
	Groups int
	// Phase, a test seam for the load harness, replaces the group's phase with an equipment's own;
	// with neither, a flush is due F after the previous one.
	Phase   func(equipmentID string) time.Duration
	Now     func() time.Time
	Log     *slog.Logger
	Metrics *metrics.Logfeed

	// register, a test seam, is called in place of the catalog's RegisterLogFlush when set.
	register func(context.Context, catalog.Lease, *catalog.LogFlush) (catalog.PackOutcome, error)

	equipment map[string]*equipmentState

	// mu guards held, every delivery the converter holds unacknowledged, which the heartbeat keeps in progress from its own goroutine.
	mu   sync.Mutex
	held map[Acker]struct{}
}

// handle is an entry's acknowledgement handles: its delivery's and its duplicates'.
type handle struct{ msgs []Acker }

// pend is an entry in its file's window, then, once converted, only its handle, which a redelivery joins until its flush is registered.
type pend struct {
	e         *Entry
	malformed bool
	h         *handle
}

type equipmentState struct {
	id        string
	files     map[fileKey]*fileState
	captures  map[catalog.LogKey]*captureState
	batches   map[batchKey]*batch
	parts     map[batchKey]int
	nextFlush time.Time
	// bytes and meta are the batches' payload bytes and redaction entries' bytes, which make a flush due.
	bytes, meta int
	// counts are the batches' entries by outcome, annotations by kind and unpaired entries by side, counted once their flush registers:
	// a flush given up drops its converter, and its entries, converted again, are counted then.
	counts map[countKey]int
}

type fileKey struct{ source, file string }

// countKey is a metric of the feed and its label's value.
type countKey struct{ metric, label string }

type fileState struct {
	key     catalog.LogFile
	window  *Window[*pend]
	pairer  *Pairer
	replies Replies
	// pends are the entries released and not yet in a batch, by entry: an error before their batch leaves them here, which Abandon returns.
	pends map[*Entry]*pend
	// settled is the watermark registered, high the highest offset an item came out at; released marks the first release.
	settled, high int64
	released      bool
	lastArrival   time.Time
	// successor is the source's next dated file, once its first entry arrived; stopping marks a stop the next flush registers,
	// idle one judged idle, from the watermark idleSince; stopped refuses every later entry.
	successor *fileState
	stopping  bool
	idle      bool
	idleSince int64
	stopped   bool
}

type captureState struct {
	id       tracepack.UUID
	key      catalog.LogKey
	configID int64
	next     uint64
	started  bool
	stopped  bool
	meta     *tracepack.PackMeta
}

// batchKey is a batch's capture and hour, and its part: a batch closes before its records' redaction entries would pass half the reader's metadata budget,
// or its payload ingest's size threshold, and the next of its capture and hour opens (ingest.md §6.2); every part flushes with the equipment.
type batchKey struct {
	capture tracepack.UUID
	hour    int64
	part    int
}

type batch struct {
	c           *captureState
	hour        int64
	records     []tracepack.Record
	redaction   []tracepack.RedactionEntry
	handles     []*handle
	stop        bool
	bytes, meta int
}

// Receive takes one delivery at now (logfeed.md §15.5): an unreadable, beyond-retention or stale entry is acknowledged at once,
// a duplicate joins its held entry, and any other waits in its file's window.
func (c *Converter) Receive(ctx context.Context, m Msg, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err // the lease lost: nothing more is acknowledged
	}
	token := m.Subject()[strings.LastIndexByte(m.Subject(), '.')+1:]
	// An unparsable token is no equipment ID, and never a label: the subject's bytes are the pipeline's.
	equipment, _ := tpbus.ParseEquipmentToken(token)
	if equipment != "" {
		c.Metrics.Arrived(equipment, now)
	}
	e, err := Decode(token, m.Data())
	if errors.Is(err, ErrUnreadable) {
		c.Metrics.Entries(equipment, metrics.OutcomeUnreadable, 1, now)

		return c.ack(ctx, m)
	}
	malformed := errors.Is(err, ErrMalformed)
	if ingest.HourOf(e.UTCNs) < c.HorizonHour() {
		c.Metrics.Entries(e.EquipmentID, metrics.OutcomeBeyondRetention, 1, now)

		return c.ack(ctx, m)
	}
	f, err := c.file(ctx, e, now)
	if err != nil {
		return err
	}
	if f.stopped {
		c.Metrics.Entries(e.EquipmentID, metrics.OutcomeStale, 1, now)

		return c.ack(ctx, m)
	}
	f.lastArrival = now
	if !malformed && e.Kind != KindHeader {
		// Only a header, which may end alone, or a malformed entry becomes an annotation of the message as received (record.go's Build).
		e.Raw = nil
	}
	// Held, the delivery keeps only its acknowledgement: the entry decoded holds what it needs of the payload.
	var a Acker = m
	if h, ok := m.(Handled); ok {
		a = h.Handle()
	}
	p := &pend{e: e, malformed: malformed, h: &handle{msgs: []Acker{a}}}
	switch d, held := f.window.Add(e.At(), now, p); d {
	case Duplicate:
		c.Metrics.Entries(e.EquipmentID, metrics.OutcomeDuplicate, 1, now)
		held.h.msgs = append(held.h.msgs, a)
		c.track(a)
	case Stale:
		c.Metrics.Entries(e.EquipmentID, metrics.OutcomeStale, 1, now)

		return c.ack(ctx, m)
	case Held:
		c.track(a)
	default:
		return fmt.Errorf("logfeed: disposition %d", d)
	}

	return nil
}

// ack acknowledges m unless ctx ended, as it does when the group's lease is lost (logfeed.md §15.4).
func (c *Converter) ack(ctx context.Context, m Acker) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := m.Ack(); err != nil {
		return fmt.Errorf("logfeed: acknowledge: %w", err)
	}
	c.mu.Lock()
	delete(c.held, m)
	c.mu.Unlock()

	return nil
}

func (c *Converter) track(m Acker) {
	c.mu.Lock()
	if c.held == nil {
		c.held = map[Acker]struct{}{}
	}
	c.held[m] = struct{}{}
	c.mu.Unlock()
}

// file is e's file, read from the catalog when first seen; a file of the source dated later becomes the successor of the source's files before it.
func (c *Converter) file(ctx context.Context, e *Entry, now time.Time) (*fileState, error) {
	if c.equipment == nil {
		c.equipment = map[string]*equipmentState{}
	}
	eq := c.equipment[e.EquipmentID]
	if eq == nil {
		eq = &equipmentState{id: e.EquipmentID, files: map[fileKey]*fileState{}, captures: map[catalog.LogKey]*captureState{},
			batches: map[batchKey]*batch{}, parts: map[batchKey]int{}, nextFlush: c.nextFlush(e.EquipmentID, now)}
		c.equipment[e.EquipmentID] = eq
	}
	k := fileKey{source: e.Source, file: e.File}
	if f := eq.files[k]; f != nil {
		return f, nil
	}
	lf := catalog.LogFile{Source: e.Source, EquipmentID: e.EquipmentID, File: e.File}
	st, err := c.Catalog.LogFileState(ctx, lf)
	if err != nil {
		return nil, err
	}
	f := &fileState{key: lf, window: NewWindow[*pend](c.Reorder, st.Watermark), pairer: NewPairer(c.Pairing), pends: map[*Entry]*pend{},
		settled: st.Watermark, high: st.Watermark, stopped: st.Stopped}
	eq.files[k] = f
	eq.linkSuccessors(e.Source)

	return f, nil
}

// linkSuccessors makes each file of source the successor of the one dated before it, whatever order they were first seen in (§15.6 *Boundaries*).
func (eq *equipmentState) linkSuccessors(source string) {
	var same []*fileState
	for k, f := range eq.files {
		if k.source == source {
			same = append(same, f)
		}
	}
	slices.SortFunc(same, func(a, b *fileState) int { return strings.Compare(a.key.File, b.key.File) })
	for i, f := range same {
		f.successor = nil
		if i+1 < len(same) {
			f.successor = same[i+1]
		}
	}
}

// Tick releases what each file's window holds past its wait, pairs and converts it, stops the files due to stop,
// and flushes each equipment whose flush is due (logfeed.md §15.5–§15.7).
func (c *Converter) Tick(ctx context.Context, now time.Time) error {
	requests, err := c.Catalog.LogStopRequests(ctx, c.Group)
	if err != nil {
		return err
	}
	for _, eq := range c.sortedEquipment() {
		files := eq.sortedFiles()
		for _, f := range files {
			if err := c.advance(ctx, eq, f, f.window.Release(now)); err != nil {
				return err
			}
		}
		// Judged once every file released, so a successor's first release this tick stops its predecessor in the same tick.
		for _, f := range files {
			if f.stopped || f.stopping {
				continue
			}
			c.judgeStop(f, now)
			if f.stopping {
				if err := c.advanceAll(ctx, eq, f); err != nil {
					return err
				}
			}
		}
		// An hour's change is no trigger: an earlier hour's batches wait for the equipment's next flush, so its cadence holds across the hour (§15.7).
		due := now.After(eq.nextFlush) || eq.stopDue() || eq.requested(requests) || c.full(eq)
		if due {
			if err := c.flush(ctx, eq, requests); err != nil {
				return err
			}
			eq.nextFlush = c.nextFlush(eq.id, now)
		}
	}

	return c.relieve(ctx, now, requests)
}

// relieve flushes the group's largest equipment, by batched payload bytes, while the group holds past its bound (§15.7 *The group's bound*):
// its batches' memory then follows GroupBytes, whatever the messages' sizes, and its consumer does not stop at max_ack_pending until F.
func (c *Converter) relieve(ctx context.Context, now time.Time, requests []tracepack.UUID) error {
	for {
		bytes := 0
		var largest *equipmentState
		for _, eq := range c.equipment {
			bytes += eq.bytes
			if len(eq.batches) > 0 && (largest == nil || eq.bytes > largest.bytes || eq.bytes == largest.bytes && eq.id < largest.id) {
				largest = eq
			}
		}
		c.mu.Lock()
		held := len(c.held)
		c.mu.Unlock()
		over := c.GroupBytes > 0 && bytes > c.GroupBytes || c.MaxHeld > 0 && 2*held > c.MaxHeld
		if !over || largest == nil {
			return nil
		}
		if err := c.flush(ctx, largest, requests); err != nil {
			return err
		}
		largest.nextFlush = c.nextFlush(largest.id, now)
	}
}

// judgeStop marks f stopping once its successor's first entry has left its window and f's window is empty (§15.6 *Boundaries*),
// or once nothing of it arrived for the idle period.
func (c *Converter) judgeStop(f *fileState, now time.Time) {
	switch {
	case f.successor != nil && f.successor.released && f.window.Held() == 0:
		f.stopping = true
	case now.Sub(f.lastArrival) >= c.Idle && f.window.Held() == 0:
		f.stopping, f.idle, f.idleSince = true, true, f.settled
	default:
	}
}

// advanceAll drains a stopping file: its window, then its pairer, its pending headers ended without a body.
func (c *Converter) advanceAll(ctx context.Context, eq *equipmentState, f *fileState) error {
	if err := c.advance(ctx, eq, f, f.window.Drain()); err != nil {
		return err
	}

	return c.convert(ctx, eq, f, f.pairer.Flush())
}

// advance pairs released entries and converts the items they complete.
func (c *Converter) advance(ctx context.Context, eq *equipmentState, f *fileState, released []*pend) error {
	if len(released) > 0 {
		f.released = true
	}
	for _, p := range released {
		f.pends[p.e] = p
		if err := c.convert(ctx, eq, f, f.pairer.Add(p.e, p.malformed)); err != nil {
			return err
		}
	}

	return nil
}

// convert builds each item's record in its device's capture, admitting the capture at its first item, and batches it;
// an item's entries leave their file's pends only once batched or, for a stopped capture's key, acknowledged.
func (c *Converter) convert(ctx context.Context, eq *equipmentState, f *fileState, items []Item) error {
	for i := range items {
		it := &items[i]
		b, err := Build(it)
		if err != nil {
			return err
		}
		device := f.replies.Device(&c.Devices, it, &b)
		f.replies.Remember(it, &b, device)
		cs, err := c.capture(ctx, eq, f, device, it.Entries()[0])
		if err != nil {
			return err
		}
		var hs []*handle
		for _, e := range it.Entries() {
			hs = append(hs, f.pends[e].h)
		}
		if cs.stopped {
			// A stopped capture's key takes nothing more: its entries are stale (§15.11), and a redelivery of one is stale too.
			c.Metrics.Entries(eq.id, metrics.OutcomeStale, len(it.Entries()), c.Now())
			for _, e := range it.Entries() {
				if err := c.ackAll(ctx, f.pends[e].h); err != nil {
					return err
				}
				f.window.Forget(e.At())
			}
		} else {
			if !cs.started {
				if err := c.add(ctx, eq, cs, boundary(tracepack.BoundaryKindStart, b.Record.TSUTCNs), nil); err != nil {
					return err
				}
				cs.started = true
			}
			if err := c.add(ctx, eq, cs, c.classify(cs, b.Record), hs); err != nil {
				return err
			}
			eq.tally(it, &b)
		}
		for _, e := range it.Entries() {
			f.high = max(f.high, e.At())
			f.pends[e].e = nil // the payload goes; the handle stays for a redelivery to join
			delete(f.pends, e)
		}
	}

	return nil
}

// tally notes item's entries, built as b, and the annotation and unpaired entry it is (§15.11), which eq's next registered flush counts.
func (eq *equipmentState) tally(it *Item, b *Built) {
	if eq.counts == nil {
		eq.counts = map[countKey]int{}
	}
	n := len(it.Entries())
	if b.Record.Kind == tracepack.KindData {
		eq.counts[countKey{"entries", metrics.OutcomeRecord}] += n

		return
	}
	eq.counts[countKey{"entries", metrics.OutcomeAnnotation}] += n
	kind := tracepack.AnnotationKindUnparsedEntry
	if it.Kind == Unclassified || it.Kind == Unrecognised {
		kind = tracepack.AnnotationKindUnrecognisedLine
	}
	eq.counts[countKey{"annotations", kind.String()}]++
	switch {
	case it.Kind == LoneHeader:
		eq.counts[countKey{"unpaired", "header"}]++
	case it.Kind == LoneBody || it.Kind == Encrypted && it.Header == nil:
		eq.counts[countKey{"unpaired", "body"}]++
	default:
	}
}

// counted emits eq's tally, its flush registered.
func (c *Converter) counted(eq *equipmentState) {
	now := c.Now()
	for k, n := range eq.counts {
		switch k.metric {
		case "entries":
			c.Metrics.Entries(eq.id, k.label, n, now)
		case "annotations":
			c.Metrics.Annotations(eq.id, k.label, n)
		default:
			c.Metrics.Unpaired(eq.id, k.label, n)
		}
	}
	eq.counts = nil
}

// classify judges a data record's frame with the capture's classifier: a frame it finds oversized is so recorded,
// one it cannot decode was built from a parse the log writer rejects (§15.5), and any other keeps reconstructed-ok.
func (c *Converter) classify(cs *captureState, r tracepack.Record) tracepack.Record {
	cls := c.Configs[cs.configID].Classifier
	if r.Kind != tracepack.KindData || cls == nil {
		return r
	}
	st, _ := cls.Frame(r.Payload)
	if st == tracepack.DecodeStatusOversized {
		r.DecodeStatus = st
	} else if st != tracepack.DecodeStatusOK && st != tracepack.DecodeStatusOKWithTrailing {
		r.DecodeStatus = tracepack.DecodeStatusBuildRejected
	}

	return r
}

func (c *Converter) ackAll(ctx context.Context, h *handle) error {
	for _, m := range h.msgs {
		if err := c.ack(ctx, m); err != nil {
			return err
		}
	}

	return nil
}

// boundary is a capture-boundary event record of kind at ts.
func boundary(kind tracepack.BoundaryKind, ts int64) tracepack.Record {
	ev := tracepack.TransportEvent{Event: tracepack.EventCaptureBoundary, BoundaryKind: &kind}
	payload, _ := ev.MarshalBinary() // a boundary event always encodes

	return tracepack.Record{TSUTCNs: ts, Kind: tracepack.KindTransportEvent, Dir: tracepack.DirLocal,
		Fidelity: tracepack.FidelityNotApplicable, DecodeStatus: tracepack.DecodeStatusNotApplicable, Payload: payload}
}

// capture is the capture of f's device, admitted on its first item (logfeed.md §15.6): found by its key after a restart,
// with its next seq after its highest; a capture the catalog finds stopped takes nothing more.
func (c *Converter) capture(ctx context.Context, eq *equipmentState, f *fileState, device string, first *Entry) (*captureState, error) {
	key := catalog.LogKey{LogFile: f.key, Device: device}
	if cs := eq.captures[key]; cs != nil {
		return cs, nil
	}
	found, ok, err := c.Catalog.LogCaptureOf(ctx, key)
	if err != nil {
		return nil, err
	}
	meta := c.descriptor(key, first)
	cs := &captureState{key: key, meta: meta}
	if ok {
		// Started once a record of it is registered: one admitted before a crash and never flushed writes its start at seq 0.
		cs.id, cs.configID, cs.started, meta.PreviousCaptureID = found.ID, found.ConfigID, found.HasHighestSeq, found.Previous
		if found.TZ != "" {
			meta.SourceTZ = &found.TZ
		}
		cs.stopped = found.State != catalog.StateOpen
		if found.HasHighestSeq {
			cs.next = uint64(found.HighestSeq) + 1 //nolint:gosec // a stored seq is below 2^63
		}
		if err := c.executable(cs.configID); err != nil {
			return nil, err
		}
		eq.captures[key] = cs

		return cs, nil
	}
	if meta.PreviousCaptureID, err = c.Catalog.LogPredecessor(ctx, key.EquipmentID, meta.RecorderInstanceID, first.UTCNs); err != nil {
		return nil, err
	}
	id := newID(c.Now())
	// No descriptor bytes: a bus descriptor serves bus captures only, and each segment carries the capture's metadata (logfeed.md §15.6).
	d := &catalog.Descriptor{EquipmentID: key.EquipmentID, RecorderInstanceID: meta.RecorderInstanceID, Device: device,
		Source: key.Source, OriginNS: first.UTCNs, PreviousCaptureID: meta.PreviousCaptureID,
		CaptureMethod: tracepack.CaptureMethodLog.String(), Vantage: tracepack.VantageHost.String(), SourceDialect: Dialect, SourceTZ: first.TZ}
	res, err := c.Catalog.AdmitLog(ctx, c.Lease, key, id, d, c.Bindable)
	if errors.Is(err, catalog.ErrNoBindableConfig) || errors.Is(err, catalog.ErrLeaseLost) || errors.Is(err, catalog.ErrFileStopped) {
		// No masking configuration yet, the lease lost, or the file stopped by another holder: the entries wait for a new start.
		return nil, fmt.Errorf("%w: %w", ErrGiveUp, err)
	}
	if err != nil {
		return nil, err
	}
	if res.Found {
		// Another holder admitted the key since the lookup: read it back as found.
		return c.capture(ctx, eq, f, device, first)
	}
	cs.id, cs.configID = res.Capture, res.ConfigID
	if err := c.executable(cs.configID); err != nil {
		return nil, err
	}
	eq.captures[key] = cs

	return cs, nil
}

// executable refuses a capture bound to a configuration this replica does not execute: its records would go unmasked.
func (c *Converter) executable(configID int64) error {
	if _, ok := c.Configs[configID]; !ok {
		return fmt.Errorf("%w: capture bound to configuration %d, which this replica does not execute", ErrGiveUp, configID)
	}

	return nil
}

// newID is a UUIDv7 at now: the time first, so ids sort by creation.
func newID(now time.Time) tracepack.UUID {
	var id tracepack.UUID
	_, _ = rand.Read(id[:])
	ms := uint64(now.UnixMilli()) //nolint:gosec // a time after 1970
	for i := range 6 {
		id[i] = byte(ms >> (40 - 8*i))
	}
	id[6], id[8] = id[6]&0x0f|0x70, id[8]&0x3f|0x80

	return id
}

// descriptor is the capture-level metadata of key's capture, which every segment of it carries (logfeed.md §15.6):
// no HSMS session fields and no capture origin, which a log does not give; its zone first's.
func (c *Converter) descriptor(key catalog.LogKey, first *Entry) *tracepack.PackMeta {
	tz, dialect, notes, name, device := first.TZ, Dialect, Notes, key.Source, key.Device

	return &tracepack.PackMeta{
		EquipmentID: key.EquipmentID, Transport: tracepack.TransportHSMSSS, CaptureMethod: tracepack.CaptureMethodLog, Vantage: tracepack.VantageHost,
		Recorder: "tracekeep", TimeSource: tracepack.TimeSourceSourceLog, SourceTZ: &tz, SourceDialect: &dialect,
		SourceRefs: []string{key.Source + "/" + key.File}, LifecycleCoverage: tracepack.LifecycleCoverageNone, Notes: &notes,
		RecorderInstanceID: producer.RecorderInstanceID(key.EquipmentID, key.Device, key.Source), RecorderInstanceName: &name, Device: &device,
	}
}

// add assigns r its capture's next seq, masks it with the capture's configuration and puts it in its (capture, hour) batch.
func (c *Converter) add(ctx context.Context, eq *equipmentState, cs *captureState, r tracepack.Record, hs []*handle) error {
	if err := c.executable(cs.configID); err != nil {
		return err
	}
	r.Seq = cs.next
	cs.next++
	var entries []tracepack.RedactionEntry
	if cfg := c.Configs[cs.configID]; cfg.Masking != nil {
		masked, red, err := cfg.Masking.Mask(ctx, cs.id, &r, false, c.Keys)
		if err != nil {
			// A record the configuration cannot mask, or keys unavailable: nothing of the group is acknowledged, and its entries return.
			return fmt.Errorf("%w: mask: %w", ErrGiveUp, err)
		}
		r, entries = masked, red
	}
	ch := batchKey{capture: cs.id, hour: ingest.HourOf(r.TSUTCNs)}
	k := ch
	k.part = eq.parts[ch]
	maxBytes, maxMeta := c.limits()
	meta := ingest.RedactionBytes(entries)
	if b := eq.batches[k]; b != nil && len(b.records) > 0 && (b.meta+meta > maxMeta || b.bytes+len(r.Payload) > maxBytes) {
		eq.parts[ch]++
		k.part = eq.parts[ch]
	}
	b := eq.batches[k]
	if b == nil {
		b = &batch{c: cs, hour: k.hour}
		eq.batches[k] = b
	}
	b.records = append(b.records, r)
	b.redaction = append(b.redaction, entries...)
	b.handles = append(b.handles, hs...)
	b.bytes += len(r.Payload)
	b.meta += meta
	eq.bytes += len(r.Payload)
	eq.meta += meta
	if r.Kind == tracepack.KindTransportEvent && isStop(&r) {
		b.stop = true
	}

	return nil
}

func isStop(r *tracepack.Record) bool {
	ev, err := tracepack.UnmarshalTransportEvent(r.Payload)

	return err == nil && ev.Event == tracepack.EventCaptureBoundary && ev.BoundaryKind != nil && *ev.BoundaryKind == tracepack.BoundaryKindStop
}

// limits are a batch's payload bytes and redaction entries' bytes: ingest's size threshold and half the reader's metadata budget (ingest.md §6.2).
func (c *Converter) limits() (maxBytes, maxMeta int) {
	maxBytes, maxMeta = c.MaxBatchBytes, c.MetaBytes
	if maxBytes == 0 {
		maxBytes = 64 << 20
	}
	if maxMeta == 0 {
		maxMeta = ingest.DefaultBatchMetaBytes
	}

	return maxBytes, maxMeta
}

// nextFlush is when an equipment's flush is next due after now: the next time on its phase, or without one F later.
func (c *Converter) nextFlush(equipmentID string, now time.Time) time.Time {
	var phase time.Duration
	switch {
	case c.Flush <= 0:
		return now.Add(c.Flush)
	case c.Phase != nil:
		phase = c.Phase(equipmentID)
	case c.Groups > 0:
		phase = c.Flush * time.Duration(c.Group) / time.Duration(c.Groups)
	default:
		return now.Add(c.Flush)
	}
	f := int64(c.Flush)
	nowNs := now.UnixNano()
	next := nowNs - nowNs%f + (int64(phase)%f+f)%f
	for next <= nowNs {
		next += f
	}

	// From now, so the due time keeps now's monotonic reading: a step of the wall clock delays no flush past F.
	return now.Add(time.Duration(next - nowNs))
}

// full reports eq's batches holding a limit's worth, which makes its flush due.
func (c *Converter) full(eq *equipmentState) bool {
	maxBytes, maxMeta := c.limits()

	return eq.bytes >= maxBytes || eq.meta >= maxMeta
}

// stopDue reports a file of eq that is stopping, which its next flush registers.
func (eq *equipmentState) stopDue() bool {
	for _, f := range eq.files {
		if f.stopping && !f.stopped {
			return true
		}
	}

	return false
}

// requested reports an open capture of eq an operator asked to stop.
func (eq *equipmentState) requested(ids []tracepack.UUID) bool {
	for _, cs := range eq.captures {
		if cs != nil && !cs.stopped && slices.Contains(ids, cs.id) {
			return true
		}
	}

	return false
}

func (c *Converter) sortedEquipment() []*equipmentState {
	return slices.SortedFunc(maps.Values(c.equipment), func(a, b *equipmentState) int { return strings.Compare(a.id, b.id) })
}

func (eq *equipmentState) sortedFiles() []*fileState {
	return slices.SortedFunc(maps.Values(eq.files), func(a, b *fileState) int {
		return strings.Compare(a.key.Source+"/"+a.key.File, b.key.Source+"/"+b.key.File)
	})
}

// flush writes every batch of eq as a segment, with the stops due, puts them and registers them in one transaction,
// then acknowledges every entry they hold (logfeed.md §15.7).
func (c *Converter) flush(ctx context.Context, eq *equipmentState, requests []tracepack.UUID) error {
	if err := c.stops(ctx, eq, requests); err != nil {
		return err
	}
	if c.AckWait > 0 {
		// A flush not registered within ack_wait is given up, as ingest's is (ingest.md §6.2); the local file work is not interrupted.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.AckWait)
		defer cancel()
	}
	if len(eq.batches) == 0 {
		return nil
	}
	keys := slices.SortedFunc(maps.Keys(eq.batches), func(a, b batchKey) int {
		if x := slices.Compare(a.capture[:], b.capture[:]); x != 0 {
			return x
		}
		if a.hour != b.hour {
			return int(a.hour - b.hour)
		}

		return a.part - b.part
	})
	reg := &catalog.LogFlush{HorizonHour: c.HorizonHour(), Files: eq.marks()}
	var written []string
	defer func() {
		for _, p := range written {
			_ = os.Remove(p)
		}
	}()
	for _, k := range keys {
		p, path, err := c.segment(ctx, eq.batches[k])
		if path != "" {
			written = append(written, path)
		}
		if err != nil {
			return err
		}
		reg.Packs = append(reg.Packs, p)
	}
	register := c.Catalog.RegisterLogFlush
	if c.register != nil {
		register = c.register
	}
	out, err := register(ctx, c.Lease, reg)
	if err != nil {
		return fmt.Errorf("%w: register: %w", ErrGiveUp, err)
	}
	if out != catalog.Registered && out != catalog.AlreadyRegistered {
		return fmt.Errorf("%w: register: outcome %d", ErrGiveUp, out)
	}
	// Counted once registered, before the acknowledgements: a failed one leaves the redeliveries stale, never converted again.
	c.counted(eq)
	for _, k := range keys {
		for _, h := range eq.batches[k].handles {
			if err := c.ackAll(ctx, h); err != nil {
				return err
			}
		}
	}
	eq.batches, eq.parts, eq.bytes, eq.meta = map[batchKey]*batch{}, map[batchKey]int{}, 0, 0
	c.settle(eq)

	return nil
}

// marks are what a flush of eq settles of each file: its new watermark, and its stop.
func (eq *equipmentState) marks() []catalog.LogFileMark {
	var out []catalog.LogFileMark
	for _, f := range eq.sortedFiles() {
		if f.high > f.settled || f.stopping && !f.stopped {
			m := catalog.LogFileMark{LogFile: f.key, Watermark: f.high, Stop: f.stopping}
			if f.idle {
				m.IdleSince = &f.idleSince
			}
			out = append(out, m)
		}
	}

	return out
}

// settle records a registered flush in eq's files: their watermarks, their stops, and a stopped, settled file forgotten.
func (c *Converter) settle(eq *equipmentState) {
	for k, f := range eq.files {
		f.settled = max(f.settled, f.high)
		f.window.Settle(f.settled)
		if f.stopping {
			f.stopping, f.stopped = false, true
			f.window.Stop()
		}
		if f.stopped && f.window.Held() == 0 && f.pairer.Waiting() == 0 {
			// A stopped, settled file is forgotten with its captures: a later entry of it reads the file's stop from the catalog.
			delete(eq.files, k)
			for key := range eq.captures {
				if key.Source == k.source && key.File == k.file {
					delete(eq.captures, key)
				}
			}
		}
	}
	if len(eq.files) == 0 {
		delete(c.equipment, eq.id)
	}
}

// stops appends a stop boundary to every open capture of a stopping file and to every capture an operator asked to stop.
func (c *Converter) stops(ctx context.Context, eq *equipmentState, requests []tracepack.UUID) error {
	nowNs := c.Now().UnixNano()
	for _, cs := range eq.captures {
		if cs == nil || cs.stopped || !cs.started {
			continue
		}
		f := eq.files[fileKey{source: cs.key.Source, file: cs.key.File}]
		if (f != nil && f.stopping) || slices.Contains(requests, cs.id) {
			if err := c.add(ctx, eq, cs, boundary(tracepack.BoundaryKindStop, nowNs), nil); err != nil {
				return err
			}
			cs.stopped = true
		}
	}

	return nil
}

// segment writes b as a generation-0 segment and puts it under its staging key; path is its working file, removed by the caller.
func (c *Converter) segment(ctx context.Context, b *batch) (*catalog.Pack, string, error) {
	cfg := c.Configs[b.c.configID]
	meta := *b.c.meta
	interval := uint64(c.Flush.Nanoseconds()) //nolint:gosec // a positive duration
	meta.Writer, meta.PackRole, meta.SeqStart = c.Writer, tracepack.PackRoleSegment, b.records[0].Seq
	meta.PeriodStart, meta.PeriodEnd = b.hour*int64(time.Hour), (b.hour+1)*int64(time.Hour)
	meta.FlushIntervalNs, meta.ScopeGeneration = &interval, new(uint64)
	meta.Classifiers, meta.MaxFrameLens = []string{cfg.Name}, []uint64{cfg.MaxFrameLen}
	if cfg.Policy != nil {
		meta.RedactionPolicy = procconfig.RedactionPolicy(cfg.Policy.ID, cfg.Policy.Version, cfg.DigestKey.ID, cfg.EncryptionKey.ID)
		meta.Redaction = b.redaction
	}
	id := newID(c.Now())
	w, err := os.CreateTemp(c.WorkDir, "logfeed-*.tpk")
	if err != nil {
		return nil, "", err
	}
	defer w.Close()
	facts := tracepack.PackFacts{DurableRecorder: true, AnyClassified: true}
	for i := range b.records {
		if b.records[i].Quality.HasAny(tracepack.QualityRedacted) {
			facts.AnyRedacted = true
		}
		if b.records[i].DecodeStatus == tracepack.DecodeStatusOversized {
			facts.AnyOversized = true
		}
	}
	tw, err := tracepack.NewWriter(w, tracepack.WriterOptions{Meta: &meta, Facts: facts, PackID: id, CaptureID: b.c.id, Sync: w, Now: c.Now})
	if err != nil {
		return nil, w.Name(), fmt.Errorf("%w: writer: %w", ErrGiveUp, err)
	}
	for i := range b.records {
		if err := tw.Append(&b.records[i]); err != nil {
			return nil, w.Name(), fmt.Errorf("%w: append seq %d: %w", ErrGiveUp, b.records[i].Seq, err)
		}
	}
	if _, err := tw.Close(); err != nil {
		return nil, w.Name(), fmt.Errorf("%w: close: %w", ErrGiveUp, err)
	}
	// Every reader's budget: a segment's metadata, footer or block over it is given up as the Writer's own validation is.
	if err := tw.CheckBudgets(tracepack.ReaderOptions{}); err != nil {
		return nil, w.Name(), fmt.Errorf("%w: budgets: %w", ErrGiveUp, err)
	}
	_, formatMinor := tw.FormatVersion()
	minor := int(formatMinor)
	size, err := w.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, w.Name(), err
	}
	first := b.records[0]
	key, err := tracepack.SegmentKey(c.KeyPrefix, b.c.key.EquipmentID, b.c.id, first.Seq, id)
	if err != nil {
		return nil, w.Name(), err
	}
	if _, err := w.Seek(0, io.SeekStart); err != nil {
		return nil, w.Name(), err
	}
	if err := c.Store.Put(ctx, key, w, size); err != nil {
		// An unknown outcome: an object the put may have made is the reconciler's, which deletes a log capture's orphan (§15.8).
		return nil, w.Name(), fmt.Errorf("%w: put: %w", ErrGiveUp, err)
	}

	return &catalog.Pack{
		ID: id, Capture: b.c.id, EquipmentID: b.c.key.EquipmentID, Hour: b.hour, Role: catalog.RoleSegment, Key: key, Size: size,
		SeqStart: first.Seq, FormatMinor: minor, Stop: b.stop, Ranges: runs(b.records),
	}, w.Name(), nil
}

// runs are the exact runs of consecutive seqs records hold, sorted by seq, with each run's endpoint times (catalog.md §7.1 pack_ranges).
func runs(records []tracepack.Record) []catalog.Range {
	var out []catalog.Range
	for _, r := range records {
		if n := len(out); n > 0 && out[n-1].SeqTo+1 == r.Seq {
			out[n-1].SeqTo, out[n-1].TSTo = r.Seq, r.TSUTCNs
			continue
		}
		out = append(out, catalog.Range{SeqFrom: r.Seq, SeqTo: r.Seq, TSFrom: r.TSUTCNs, TSTo: r.TSUTCNs})
	}

	return out
}

// Heartbeat keeps every held delivery in progress, as ingest's heartbeat does (architecture.md §3.1); it may run beside the converter's own goroutine.
func (c *Converter) Heartbeat() {
	c.mu.Lock()
	ms := make([]Acker, 0, len(c.held))
	for m := range c.held {
		ms = append(ms, m)
	}
	c.mu.Unlock()
	for _, m := range ms {
		_ = m.InProgress()
	}
}

// Abandon negatively acknowledges every held delivery, which the stream redelivers, and drops every state: the converter gives up its lease.
func (c *Converter) Abandon() {
	c.mu.Lock()
	held := c.held
	c.held = nil
	c.mu.Unlock()
	for m := range held {
		_ = m.Nak()
	}
	c.equipment = nil
}

// Load restores the open log captures a converter taking its group's lease finds, so their files' idle stops and their stop requests
// are written though no entry of them arrives (logfeed.md §15.5 *Taking a lease*, §15.6); a file's last arrival is its last record's time.
func (c *Converter) Load(opens []catalog.OpenLog) error {
	if c.equipment == nil {
		c.equipment = map[string]*equipmentState{}
	}
	now := c.Now()
	for i := range opens {
		o := &opens[i]
		eq := c.equipment[o.Key.EquipmentID]
		if eq == nil {
			eq = &equipmentState{id: o.Key.EquipmentID, files: map[fileKey]*fileState{}, captures: map[catalog.LogKey]*captureState{},
				batches: map[batchKey]*batch{}, parts: map[batchKey]int{}, nextFlush: c.nextFlush(o.Key.EquipmentID, now)}
			c.equipment[o.Key.EquipmentID] = eq
		}
		k := fileKey{source: o.Key.Source, file: o.Key.File}
		if eq.files[k] == nil {
			eq.files[k] = &fileState{key: o.Key.LogFile, window: NewWindow[*pend](c.Reorder, o.Watermark), pairer: NewPairer(c.Pairing),
				pends: map[*Entry]*pend{}, settled: o.Watermark, high: o.Watermark}
			eq.linkSuccessors(o.Key.Source)
		}
		// A file's last arrival is its most recent capture's last record, whichever device it is.
		if last := time.Unix(0, o.LastNS); last.After(eq.files[k].lastArrival) {
			eq.files[k].lastArrival = last
		}
		if err := c.executable(o.ConfigID); err != nil {
			return err
		}
		meta := c.descriptor(o.Key, &Entry{TZ: o.TZ})
		meta.PreviousCaptureID = o.Previous
		cs := &captureState{id: o.ID, key: o.Key, configID: o.ConfigID, started: o.HasHighestSeq, meta: meta}
		if o.HasHighestSeq {
			cs.next = uint64(o.HighestSeq) + 1 //nolint:gosec // a stored seq is below 2^63
		}
		eq.captures[o.Key] = cs
	}

	return nil
}

// clone is a fresh converter of c's settings under lease l of group n, holding nothing.
func (c *Converter) clone(l catalog.Lease, n int) *Converter {
	return &Converter{
		Lease: l, Group: n, Catalog: c.Catalog, Store: c.Store, KeyPrefix: c.KeyPrefix, WorkDir: c.WorkDir, Writer: c.Writer,
		Configs: c.Configs, Bindable: c.Bindable, Keys: c.Keys, Devices: c.Devices, Flush: c.Flush, Reorder: c.Reorder, Idle: c.Idle,
		AckWait: c.AckWait, Pairing: c.Pairing, MaxBatchBytes: c.MaxBatchBytes, MetaBytes: c.MetaBytes, GroupBytes: c.GroupBytes, MaxHeld: c.MaxHeld,
		HorizonHour: c.HorizonHour, Groups: c.Groups, Phase: c.Phase,
		Now: c.Now, Log: c.Log, Metrics: c.Metrics,
	}
}
