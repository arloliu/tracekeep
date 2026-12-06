package catalog

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"

	"github.com/arloliu/go-secs/tracepack"
)

// Selector names what a read covers (catalog.md §7.3 *Selection*):
// a piece of equipment, optionally its devices and its sources (none means all of them) or one capture, which intersect,
// and the window [From, To) in UTC nanoseconds.
type Selector struct {
	EquipmentID string
	Devices     []string
	Sources     []string
	Capture     *tracepack.UUID
	From, To    int64
}

// maxHours bounds the hours one listing reports: a leap year.
const maxHours = 24 * 366

// maxDevices bounds the devices a selector names, and the sources, each one bound parameter.
const maxDevices = 1000

// ErrInvalidSelector marks a selector or a listing request a read refuses: a caller's error, not the catalog's.
var ErrInvalidSelector = errors.New("catalog: invalid selector")

// check refuses a selector without a piece of equipment, an empty or reversed window, which selects nothing,
// and more devices or more sources than maxDevices.
func (sel Selector) check() error {
	if sel.EquipmentID == "" {
		return fmt.Errorf("%w: no equipment", ErrInvalidSelector)
	}
	if sel.To <= sel.From {
		return fmt.Errorf("%w: the window [%d, %d) is empty", ErrInvalidSelector, sel.From, sel.To)
	}
	if len(sel.Devices) > maxDevices {
		return fmt.Errorf("%w: %d devices, at most %d", ErrInvalidSelector, len(sel.Devices), maxDevices)
	}
	if len(sel.Sources) > maxDevices {
		return fmt.Errorf("%w: %d sources, at most %d", ErrInvalidSelector, len(sel.Sources), maxDevices)
	}

	return nil
}

// where is the SQL condition on the captures table selecting sel's captures (catalog.md §7.3 *Selection*), and its args;
// a statement uses it as a subquery instead of binding the selected captures, whose number has no bound.
func (sel Selector) where() (string, []any) {
	filter, args := sel.filter("", sel.EquipmentID, sel.To, sel.From)

	return `equipment_id = ? AND state IN ` + admittedStates + `
		AND COALESCE(origin_ns, 0) < ? AND (state = 'open' OR COALESCE(highest_seq_ts, origin_ns, 0) >= ?)` + filter, args
}

// filter is the SQL condition on sel's devices, sources and capture for the captures table under prefix, and its args after lead.
func (sel Selector) filter(prefix string, lead ...any) (string, []any) {
	var cond string
	args := lead
	for _, in := range []struct {
		column string
		values []string
	}{{"device", sel.Devices}, {"source", sel.Sources}} {
		if len(in.values) == 0 {
			continue
		}
		cond += ` AND ` + prefix + in.column + ` IN (` + strings.TrimSuffix(strings.Repeat("?, ", len(in.values)), ", ") + `)`
		for _, v := range in.values {
			args = append(args, v)
		}
	}
	if sel.Capture != nil {
		cond += ` AND ` + prefix + `capture_id = ?`
		args = append(args, sel.Capture[:])
	}

	return cond, args
}

// CaptureInfo is one capture as ListCaptures reports it (api.md §10.1).
type CaptureInfo struct {
	ID                 tracepack.UUID
	State              string
	Device             string
	Source             string
	RecorderInstanceID tracepack.UUID
	PreviousCaptureID  *tracepack.UUID
	// OriginNS is the capture's capture_origin_utc_ns, and LastRecordNS the time of its highest seq's record, nil before any.
	OriginNS     int64
	LastRecordNS *int64
	// ConfigID is the processing configuration bound at admission.
	ConfigID *int64
	// Thinning, EquipmentEndpoint and DeviceID are the start descriptor's, each thinning entry with its parsed sampling rule.
	Thinning          []Thinning
	EquipmentEndpoint *string
	DeviceID          *uint64
	// Overlap is set when the span of another capture of the same series meets this one's.
	Overlap bool
	// Unregistered are the capture's unregistered intervals.
	Unregistered []UnregisteredInterval
	// CaptureMethod, Vantage and SourceDialect are the capture's (logfeed.md §15.8);
	// a log capture has no descriptor bytes, so no thinning, endpoint or device ID.
	CaptureMethod, Vantage, SourceDialect string
}

// CaptureRef names a capture and its equipment.
type CaptureRef struct {
	ID          tracepack.UUID
	EquipmentID string
}

// WireCaptures lists the admitted captures whose span meets [from, to), every equipment's or equipment's alone when it is not empty,
// a log capture left out, by equipment, origin and capture id: the captures a recorder observed on the wire (admin scan ordering).
// shortcut: no index serves a window across equipment, so the captures table is scanned; an operator's offline scan, not a request path.
func (c *Catalog) WireCaptures(ctx context.Context, equipment string, from, to int64) ([]CaptureRef, error) {
	if to <= from {
		return nil, fmt.Errorf("catalog: wire captures: %w: the window [%d, %d) is empty", ErrInvalidSelector, from, to)
	}
	query := `SELECT capture_id, equipment_id FROM captures WHERE state IN ` + admittedStates + `
		AND COALESCE(origin_ns, 0) < ? AND (state = 'open' OR COALESCE(highest_seq_ts, origin_ns, 0) >= ?)
		AND COALESCE(capture_method, '') <> ?`
	args := []any{to, from, tracepack.CaptureMethodLog.String()}
	if equipment != "" {
		query += ` AND equipment_id = ?`
		args = append(args, equipment)
	}
	var rows []struct {
		ID          []byte `db:"capture_id"`
		EquipmentID string `db:"equipment_id"`
	}
	if err := c.read.SelectContext(ctx, &rows, query+` ORDER BY equipment_id, origin_ns, capture_id`, args...); err != nil {
		return nil, fmt.Errorf("catalog: wire captures: %w", err)
	}
	out := make([]CaptureRef, len(rows))
	for i, r := range rows {
		out[i] = CaptureRef{ID: tracepack.UUID(r.ID), EquipmentID: r.EquipmentID}
	}

	return out, nil
}

// UnregisteredInterval is time before a capture's origin that no capture of its series accounts for:
// from the latest span end of the earlier captures, or from an unknown start when no admitted capture of its series is its predecessor.
type UnregisteredInterval struct {
	Start *int64
	End   int64
}

// DeviceInfo is one series, a device as one source recorded it, as ListDevices reports it (api.md §10.1).
type DeviceInfo struct {
	Name   string
	Source string
	// EquipmentEndpoint and DeviceID are the latest selected capture's.
	EquipmentEndpoint *string
	DeviceID          *uint64
	// OpenCaptures counts the selected captures still open.
	OpenCaptures int
	// Overlap is set when any selected capture of the series overlaps another.
	Overlap bool
	// LastRecordNS is the latest record time of the selected captures, nil before any.
	LastRecordNS *int64
	// Gap is set when a gap of a selected capture meets the window, an unknown bound counting as meeting it.
	Gap bool
	// CaptureMethod is the latest selected capture's.
	CaptureMethod string
}

// span is the part of a capture's row its span and its recorder's other captures are computed from.
type span struct {
	id       tracepack.UUID
	instance tracepack.UUID
	origin   int64
	last     sql.NullInt64
}

// end is the span's end: the last record's time, or the origin alone before any record.
func (s span) end() int64 {
	if s.last.Valid {
		return s.last.Int64
	}

	return s.origin
}

// ListCaptures lists the captures sel selects with their overlap flags and unregistered intervals against the quiet period q
// (catalog.md §7.3), from one snapshot.
func (c *Catalog) ListCaptures(ctx context.Context, sel Selector, q time.Duration) ([]CaptureInfo, error) {
	if err := sel.check(); err != nil {
		return nil, fmt.Errorf("catalog: list captures: %w", err)
	}
	var out []CaptureInfo
	err := c.snapshot(ctx, func(tx *sqlx.Tx) error {
		var err error
		out, err = c.selectCaptures(ctx, tx, sel, q)

		return err
	})
	if err != nil {
		return nil, fmt.Errorf("catalog: list captures: %w", err)
	}

	return out, nil
}

// ListDevices lists per series, a (device, source), what the captures sel selects report (catalog.md §7.3), from one snapshot.
func (c *Catalog) ListDevices(ctx context.Context, sel Selector, q time.Duration) ([]DeviceInfo, error) {
	if err := sel.check(); err != nil {
		return nil, fmt.Errorf("catalog: list devices: %w", err)
	}
	var out []DeviceInfo
	err := c.snapshot(ctx, func(tx *sqlx.Tx) error {
		caps, err := c.selectCaptures(ctx, tx, sel, q)
		if err != nil {
			return err
		}
		byName := map[seriesKey]*DeviceInfo{}
		latest := map[seriesKey]CaptureInfo{}
		for _, ci := range caps {
			k := keyOf(ci)
			d := byName[k]
			if d == nil {
				d = &DeviceInfo{Name: ci.Device, Source: ci.Source}
				byName[k] = d
			}
			if l, ok := latest[k]; !ok || ci.OriginNS > l.OriginNS {
				latest[k] = ci
				d.EquipmentEndpoint, d.DeviceID, d.CaptureMethod = ci.EquipmentEndpoint, ci.DeviceID, ci.CaptureMethod
			}
			if ci.State == StateOpen {
				d.OpenCaptures++
			}
			d.Overlap = d.Overlap || ci.Overlap
			if ci.LastRecordNS != nil && (d.LastRecordNS == nil || *ci.LastRecordNS > *d.LastRecordNS) {
				d.LastRecordNS = ci.LastRecordNS
			}
		}
		if err := c.deviceGaps(ctx, tx, sel, caps, byName); err != nil {
			return err
		}
		for _, d := range byName {
			out = append(out, *d)
		}

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("catalog: list devices: %w", err)
	}
	slices.SortFunc(out, func(a, b DeviceInfo) int { return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Source, b.Source)) })

	return out, nil
}

// EquipmentInfo is one equipment as ListEquipment reports it (api.md §10.1).
type EquipmentInfo struct {
	ID string
	// LastRecordNS is the time of the latest highest-seq record of its admitted captures, nil before any.
	LastRecordNS *int64
}

// ListEquipment lists every equipment with an admitted capture, its latest record first, one without a record last, then by ID.
func (c *Catalog) ListEquipment(ctx context.Context) ([]EquipmentInfo, error) {
	var rows []struct {
		ID   string        `db:"equipment_id"`
		Last sql.NullInt64 `db:"last_record"`
	}
	err := c.snapshot(ctx, func(tx *sqlx.Tx) error {
		return tx.SelectContext(ctx, &rows, `SELECT equipment_id, MAX(highest_seq_ts) AS last_record
			FROM captures WHERE state IN `+admittedStates+` GROUP BY equipment_id`)
	})
	if err != nil {
		return nil, fmt.Errorf("catalog: list equipment: %w", err)
	}
	out := make([]EquipmentInfo, 0, len(rows))
	for _, r := range rows {
		out = append(out, EquipmentInfo{ID: r.ID, LastRecordNS: nullable(r.Last)})
	}
	// The engines order NULLs apart, so the order is Go's.
	slices.SortFunc(out, func(a, b EquipmentInfo) int {
		switch {
		case a.LastRecordNS == nil && b.LastRecordNS != nil:
			return 1
		case a.LastRecordNS != nil && b.LastRecordNS == nil:
			return -1
		case a.LastRecordNS != nil && *a.LastRecordNS != *b.LastRecordNS:
			return cmp.Compare(*b.LastRecordNS, *a.LastRecordNS)
		}

		return cmp.Compare(a.ID, b.ID)
	})

	return out, nil
}

// seriesKey is a series of the selected equipment as ListDevices groups it.
type seriesKey struct{ device, source string }

func keyOf(ci CaptureInfo) seriesKey { return seriesKey{ci.Device, ci.Source} }

// deviceGaps sets each series' gap from its captures' completeness, ordered by series, read a chunk at a time:
// first every series' first capture, then the others of the series still without a gap meeting sel's window,
// so a series whose first capture has one costs that capture's reads alone, as when each capture was read apart.
func (c *Catalog) deviceGaps(ctx context.Context, tx *sqlx.Tx, sel Selector, caps []CaptureInfo, byName map[seriesKey]*DeviceInfo) error {
	ids := make([]tracepack.UUID, 0, min(len(caps), completenessChunk))
	devs := make([]*DeviceInfo, 0, cap(ids))
	flush := func() error {
		if len(ids) == 0 {
			return nil
		}
		ins, err := c.completenessInputs(ctx, tx, ids)
		if err != nil {
			return err
		}
		for i, d := range devs {
			d.Gap = d.Gap || slices.ContainsFunc(ins[i].classify().Gaps, func(g Gap) bool { return g.meets(sel.From, sel.To) })
		}
		ids, devs = ids[:0], devs[:0]

		return nil
	}
	for _, firsts := range []bool{true, false} {
		for i, ci := range caps {
			if d := byName[keyOf(ci)]; (i == 0 || keyOf(caps[i-1]) != keyOf(ci)) == firsts && !d.Gap {
				ids, devs = append(ids, ci.ID), append(devs, d)
			}
			if len(ids) == completenessChunk {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		if err := flush(); err != nil {
			return err
		}
	}

	return nil
}

// meets reports whether the gap's time interval meets [from, to), a nil bound unbounded;
// an interval running backwards after a clock step meets what lies between its endpoints.
func (g Gap) meets(from, to int64) bool {
	lo, hi := g.Start, g.End
	if lo != nil && hi != nil && *lo > *hi {
		lo, hi = hi, lo
	}

	return (lo == nil || *lo < to) && (hi == nil || *hi > from)
}

// admittedStates are the states of an admitted capture, as SQL.
const admittedStates = `('open', 'stopped', 'closed')`

// selectCaptures reads the captures sel selects, ordered by device, source, origin and id, with their series' other captures.
func (c *Catalog) selectCaptures(ctx context.Context, tx *sqlx.Tx, sel Selector, q time.Duration) ([]CaptureInfo, error) {
	cond, args := sel.where()
	query := `SELECT capture_id, state, device, source, recorder_instance_id, previous_capture_id, origin_ns, highest_seq_ts, config_id, descriptor,
			capture_method, vantage, source_dialect
		FROM captures WHERE ` + cond
	var rows []struct {
		ID         []byte         `db:"capture_id"`
		State      string         `db:"state"`
		Device     sql.NullString `db:"device"`
		Source     sql.NullString `db:"source"`
		Instance   []byte         `db:"recorder_instance_id"`
		Previous   []byte         `db:"previous_capture_id"`
		Origin     sql.NullInt64  `db:"origin_ns"`
		Last       sql.NullInt64  `db:"highest_seq_ts"`
		Config     sql.NullInt64  `db:"config_id"`
		Descriptor []byte         `db:"descriptor"`
		Method     sql.NullString `db:"capture_method"`
		Vantage    sql.NullString `db:"vantage"`
		Dialect    sql.NullString `db:"source_dialect"`
	}
	if err := tx.SelectContext(ctx, &rows, query+` ORDER BY device, source, origin_ns, capture_id`, args...); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	out := make([]CaptureInfo, 0, len(rows))
	spans := make([]span, 0, len(rows))
	for _, r := range rows {
		ci := CaptureInfo{
			ID: tracepack.UUID(r.ID), State: r.State, Device: r.Device.String, Source: r.Source.String, RecorderInstanceID: tracepack.UUID(r.Instance),
			OriginNS: r.Origin.Int64, LastRecordNS: nullable(r.Last), ConfigID: nullable(r.Config),
			CaptureMethod: r.Method.String, Vantage: r.Vantage.String, SourceDialect: r.Dialect.String,
		}
		if r.Previous != nil {
			p := tracepack.UUID(r.Previous)
			ci.PreviousCaptureID = &p
		}
		if r.Descriptor != nil {
			m, err := tracepack.DecodeDescriptor(r.Descriptor)
			if err != nil {
				return nil, fmt.Errorf("the descriptor of admitted capture %s: %w", ci.ID, err)
			}
			ci.Thinning, ci.EquipmentEndpoint, ci.DeviceID = thinningOf(m.Thinning), m.EquipmentEndpoint, m.DeviceID
			// A capture admitted before the method columns existed has them NULL; its descriptor still names them.
			if !r.Method.Valid {
				ci.CaptureMethod, ci.Vantage = m.CaptureMethod.String(), m.Vantage.String()
				if m.SourceDialect != nil {
					ci.SourceDialect = *m.SourceDialect
				}
			}
		}
		out = append(out, ci)
		spans = append(spans, span{id: ci.ID, instance: ci.RecorderInstanceID, origin: ci.OriginNS, last: r.Last})
	}
	peers, err := recorderSpans(ctx, tx, sel)
	if err != nil {
		return nil, err
	}
	known, err := admittedPredecessors(ctx, tx, sel)
	if err != nil {
		return nil, err
	}
	for i := range out {
		ci := &out[i]
		ci.Overlap, ci.Unregistered = relate(spans[i], peers[ci.RecorderInstanceID], int64(q))
		if p := ci.PreviousCaptureID; p != nil && known[*p] != ci.RecorderInstanceID {
			ci.Unregistered = append(ci.Unregistered, UnregisteredInterval{End: ci.OriginNS})
		}
	}

	return out, nil
}

// relate computes self's overlap with its recorder's other captures and the interval before it that none accounts for, past q.
func relate(self span, peers []span, q int64) (bool, []UnregisteredInterval) {
	overlap, earlier := false, false
	var latest int64
	for _, p := range peers {
		if p.id == self.id {
			continue
		}
		if p.origin <= self.end() && self.origin <= p.end() {
			overlap = true
		}
		if p.origin < self.origin && (!earlier || p.end() > latest) {
			earlier, latest = true, p.end()
		}
	}
	// Unsigned, so a separation beyond the int64 range does not wrap.
	if earlier && self.origin > latest && uint64(self.origin)-uint64(latest) > uint64(q) { //nolint:gosec // two's complement difference of ordered values
		start := latest

		return overlap, []UnregisteredInterval{{Start: &start, End: self.origin}}
	}

	return overlap, nil
}

// recorderSpans reads the spans of every admitted capture of sel's equipment and of a recorder instance of a selected capture, keyed by instance.
func recorderSpans(ctx context.Context, tx *sqlx.Tx, sel Selector) (map[tracepack.UUID][]span, error) {
	cond, args := sel.where()
	query := `SELECT capture_id, recorder_instance_id, origin_ns, highest_seq_ts FROM captures
		WHERE equipment_id = ? AND state IN ` + admittedStates + ` AND recorder_instance_id IN (SELECT recorder_instance_id FROM captures WHERE ` + cond + `)`
	var rows []struct {
		ID       []byte        `db:"capture_id"`
		Instance []byte        `db:"recorder_instance_id"`
		Origin   sql.NullInt64 `db:"origin_ns"`
		Last     sql.NullInt64 `db:"highest_seq_ts"`
	}
	if err := tx.SelectContext(ctx, &rows, query, append([]any{sel.EquipmentID}, args...)...); err != nil {
		return nil, err
	}
	out := map[tracepack.UUID][]span{}
	for _, r := range rows {
		s := span{id: tracepack.UUID(r.ID), instance: tracepack.UUID(r.Instance), origin: r.Origin.Int64, last: r.Last}
		out[s.instance] = append(out[s.instance], s)
	}

	return out, nil
}

// admittedPredecessors reports the series of each admitted predecessor the selected captures name,
// so a predecessor of another series is no evidence (catalog.md §7.3).
func admittedPredecessors(ctx context.Context, tx *sqlx.Tx, sel Selector) (map[tracepack.UUID]tracepack.UUID, error) {
	cond, args := sel.where()
	query := `SELECT capture_id, recorder_instance_id FROM captures WHERE state IN ` + admittedStates + `
		AND capture_id IN (SELECT previous_capture_id FROM captures WHERE previous_capture_id IS NOT NULL AND ` + cond + `)`
	var rows []struct {
		ID       []byte `db:"capture_id"`
		Instance []byte `db:"recorder_instance_id"`
	}
	if err := tx.SelectContext(ctx, &rows, query, args...); err != nil {
		return nil, err
	}
	out := make(map[tracepack.UUID]tracepack.UUID, len(rows))
	for _, r := range rows {
		out[tracepack.UUID(r.ID)] = tracepack.UUID(r.Instance)
	}

	return out, nil
}

// Cursor is a position in the change cursor (catalog.md §7.3): every event up to Seq of Epoch has been read.
type Cursor struct {
	Epoch, Seq int64
}

// Listing is what ListPacks returns (catalog.md §7.3).
type Listing struct {
	// Cursor is the watermark and epoch read before the listing, which a client continues ListScopeChanges from.
	Cursor Cursor
	// Hours are the requested hours in order.
	Hours []HourListing
	// Captures are the selected captures, each with its completeness.
	Captures []CaptureListing
}

// HourListing is one requested hour: its scopes, or, with none, what the hour holds instead.
type HourListing struct {
	Hour   int64
	Scopes []ScopeListing
	// Evicted names the captures whose ranges in the hour retention evicted, for an hour with no scope.
	Evicted []tracepack.UUID
	// Deferred and Losses are the parked seqs of an hour with no scope, as their captures' completeness classifies them.
	Deferred []Deferred
	Losses   []DeclaredLoss
	// NoData is set for an hour with no scope that holds nothing else; Spanned then tells whether a selected capture's span meets it.
	NoData, Spanned bool
}

// ScopeListing is one capture's scope of an hour with its packs.
type ScopeListing struct {
	Capture  tracepack.UUID
	State    string
	Revision int64
	Packs    []PackListing
}

// PackListing is one pack of a scope that is not deleted, with its ranges.
type PackListing struct {
	ID          tracepack.UUID
	Role        string
	State       string
	Size        int64
	FormatMinor int
	Ranges      []Range
}

// CaptureListing is a selected capture with its completeness.
type CaptureListing struct {
	CaptureInfo
	Completeness Completeness
}

// ListPacks lists the hours of sel's window (catalog.md §7.3) from one snapshot whose first statement reads the watermark and the epoch,
// so an event committed during the listing lies above the returned cursor.
func (c *Catalog) ListPacks(ctx context.Context, sel Selector, q time.Duration) (Listing, error) {
	if err := sel.check(); err != nil {
		return Listing{}, fmt.Errorf("catalog: list packs: %w", err)
	}
	if n := floorHour(sel.To-1) - floorHour(sel.From) + 1; n > maxHours {
		return Listing{}, fmt.Errorf("%w: %d hours, at most %d", ErrInvalidSelector, n, maxHours)
	}
	var out Listing
	var caps []CaptureInfo
	var ins []completenessInputs
	err := c.snapshot(ctx, func(tx *sqlx.Tx) error {
		err := tx.QueryRowxContext(ctx, `SELECT epoch, value FROM counters WHERE name = 'scope_events'`).Scan(&out.Cursor.Epoch, &out.Cursor.Seq)
		if err != nil {
			return err
		}
		c.hook(hookWatermarkRead)
		if caps, err = c.selectCaptures(ctx, tx, sel, q); err != nil {
			return err
		}
		ids := make([]tracepack.UUID, len(caps))
		for i, ci := range caps {
			ids[i] = ci.ID
		}
		for chunk := range slices.Chunk(ids, completenessChunk) {
			read, err := c.completenessInputs(ctx, tx, chunk)
			if err != nil {
				return err
			}
			ins = append(ins, read...)
		}
		out.Hours, err = listHours(ctx, tx, sel, floorHour(sel.From), floorHour(sel.To-1))

		return err
	})
	if err != nil {
		return Listing{}, fmt.Errorf("catalog: list packs: %w", err)
	}
	// Classified outside the snapshot: the inputs are all read.
	for i, ci := range caps {
		out.Captures = append(out.Captures, CaptureListing{CaptureInfo: ci, Completeness: ins[i].classify()})
	}
	for i := range out.Hours {
		out.Hours[i].fill(out.Captures)
	}

	return out, nil
}

// fill completes an hour with no scope from the captures' completeness: its parked seqs, evicted or not,
// or, holding nothing, no-data with whether a span meets it.
func (hl *HourListing) fill(caps []CaptureListing) {
	if len(hl.Scopes) > 0 {
		return
	}
	for _, cl := range caps {
		for _, d := range cl.Completeness.Deferred {
			if floorHour(d.TS) == hl.Hour {
				hl.Deferred = append(hl.Deferred, d)
			}
		}
		for _, l := range cl.Completeness.Losses {
			if l.ActionID != "" && l.TSFrom != nil && floorHour(*l.TSFrom) == hl.Hour {
				hl.Losses = append(hl.Losses, l)
			}
		}
		// Compared as hours, so the first and last representable hours do not overflow.
		reaches := cl.State == StateOpen
		if !reaches {
			end := cl.OriginNS
			if cl.LastRecordNS != nil {
				end = *cl.LastRecordNS
			}
			reaches = floorHour(end) >= hl.Hour
		}
		hl.Spanned = hl.Spanned || floorHour(cl.OriginNS) <= hl.Hour && reaches
	}
	hl.NoData = len(hl.Evicted) == 0 && len(hl.Deferred) == 0 && len(hl.Losses) == 0
}

// listHours reads the scopes, packs, ranges and evicted hours of sel's captures for the hours first through last.
func listHours(ctx context.Context, tx *sqlx.Tx, sel Selector, first, last int64) ([]HourListing, error) {
	out := make([]HourListing, 0, last-first+1)
	for h := first; h <= last; h++ {
		out = append(out, HourListing{Hour: h})
	}
	cond, selArgs := sel.where()
	selected := ` (SELECT capture_id FROM captures WHERE ` + cond + `)`
	args := append([]any{first, last}, selArgs...)
	at := func(hour int64) *HourListing { return &out[hour-first] }
	var scopes []struct {
		Capture  []byte `db:"capture_id"`
		Hour     int64  `db:"hour"`
		State    string `db:"state"`
		Revision int64  `db:"revision"`
	}
	query := `SELECT capture_id, hour, state, revision FROM scopes WHERE hour BETWEEN ? AND ? AND capture_id IN` + selected
	if err := tx.SelectContext(ctx, &scopes, query+` ORDER BY hour, capture_id`, args...); err != nil {
		return nil, err
	}
	type key struct {
		capture tracepack.UUID
		hour    int64
	}
	index := map[key]int{}
	for _, s := range scopes {
		hl := at(s.Hour)
		index[key{tracepack.UUID(s.Capture), s.Hour}] = len(hl.Scopes)
		hl.Scopes = append(hl.Scopes, ScopeListing{Capture: tracepack.UUID(s.Capture), State: s.State, Revision: s.Revision})
	}
	var packs []struct {
		ID          []byte `db:"pack_id"`
		Capture     []byte `db:"capture_id"`
		Hour        int64  `db:"hour"`
		Role        string `db:"role"`
		State       string `db:"state"`
		Size        int64  `db:"size"`
		FormatMinor int    `db:"format_minor"`
	}
	query = `SELECT k.pack_id, k.capture_id, k.hour, k.role, k.state, k.size, k.format_minor FROM packs k
		WHERE k.state <> 'deleted' AND k.hour BETWEEN ? AND ? AND k.capture_id IN` + selected
	if err := tx.SelectContext(ctx, &packs, query+` ORDER BY hour, capture_id, pack_id`, args...); err != nil {
		return nil, err
	}
	type slot struct {
		hour         int64
		scope, index int
	}
	where := map[tracepack.UUID]slot{}
	for _, p := range packs {
		i, ok := index[key{tracepack.UUID(p.Capture), p.Hour}]
		if !ok {
			continue // a pack's registration creates its scope, and eviction deletes both
		}
		s := &at(p.Hour).Scopes[i]
		where[tracepack.UUID(p.ID)] = slot{hour: p.Hour, scope: i, index: len(s.Packs)}
		s.Packs = append(s.Packs, PackListing{ID: tracepack.UUID(p.ID), Role: p.Role, State: p.State, Size: p.Size, FormatMinor: p.FormatMinor})
	}
	var ranges []struct {
		Pack   []byte `db:"pack_id"`
		From   int64  `db:"seq_from"`
		To     int64  `db:"seq_to"`
		TSFrom int64  `db:"ts_from"`
		TSTo   int64  `db:"ts_to"`
	}
	query = `SELECT r.pack_id, r.seq_from, r.seq_to, r.ts_from, r.ts_to FROM pack_ranges r JOIN packs k ON k.pack_id = r.pack_id
		WHERE k.state <> 'deleted' AND k.hour BETWEEN ? AND ? AND k.capture_id IN` + selected
	if err := tx.SelectContext(ctx, &ranges, query+` ORDER BY r.pack_id, r.seq_from`, args...); err != nil {
		return nil, err
	}
	for _, r := range ranges {
		if w, ok := where[tracepack.UUID(r.Pack)]; ok {
			p := &at(w.hour).Scopes[w.scope].Packs[w.index]
			p.Ranges = append(p.Ranges, Range{SeqFrom: uint64(r.From), SeqTo: uint64(r.To), TSFrom: r.TSFrom, TSTo: r.TSTo}) //nolint:gosec // stored seqs are below 2^63
		}
	}
	var evicted []struct {
		Capture []byte `db:"capture_id"`
		Hour    int64  `db:"hour"`
	}
	query = `SELECT DISTINCT capture_id, hour FROM evicted_ranges WHERE hour BETWEEN ? AND ? AND capture_id IN` + selected
	if err := tx.SelectContext(ctx, &evicted, query+` ORDER BY hour, capture_id`, args...); err != nil {
		return nil, err
	}
	for _, e := range evicted {
		if hl := at(e.Hour); len(hl.Scopes) == 0 {
			hl.Evicted = append(hl.Evicted, tracepack.UUID(e.Capture))
		}
	}

	return out, nil
}

// ScopeEvent is one event of the change cursor (catalog.md §7.3).
type ScopeEvent struct {
	Seq      int64
	Capture  tracepack.UUID
	Hour     int64
	Event    string
	Revision int64
	At       int64
}

// Changes is one page of ListScopeChanges.
type Changes struct {
	Events []ScopeEvent
	// Next is the cursor to continue from.
	Next Cursor
	// Stale is set when the cursor carries another epoch or a pruned seq lies above it:
	// the client re-lists the window from ListPacks and continues from the cursor that listing returns.
	Stale bool
}

// ListScopeChanges returns up to limit events above after whose capture sel's equipment, devices and sources select, in seq order (catalog.md §7.3),
// from one snapshot whose first statement reads the watermark;
// the next cursor is the last event's seq for a full page, else the watermark, so other equipment's events never hold it back.
func (c *Catalog) ListScopeChanges(ctx context.Context, after Cursor, sel Selector, limit int) (Changes, error) {
	if limit <= 0 || len(sel.Devices) > maxDevices || len(sel.Sources) > maxDevices || sel.EquipmentID == "" {
		// The equipment is the caller's text, never quoted.
		return Changes{}, fmt.Errorf("%w: limit %d, %d devices, %d sources: want a positive limit, at most %d devices and sources and a piece of equipment",
			ErrInvalidSelector, limit, len(sel.Devices), len(sel.Sources), maxDevices)
	}
	var out Changes
	err := c.snapshot(ctx, func(tx *sqlx.Tx) error {
		var w Cursor
		var low int64
		err := tx.QueryRowxContext(ctx, `SELECT epoch, value, low_water FROM counters WHERE name = 'scope_events'`).Scan(&w.Epoch, &w.Seq, &low)
		if err != nil {
			return err
		}
		c.hook(hookWatermarkRead)
		if after.Epoch != w.Epoch || after.Seq < low-1 {
			out.Stale = true

			return nil
		}
		query := `SELECT e.seq, e.capture_id, e.hour, e.event, e.revision, e.at FROM scope_events e JOIN captures k ON k.capture_id = e.capture_id
			WHERE e.seq > ? AND e.seq <= ? AND k.equipment_id = ?`
		filter, args := sel.filter("k.", after.Seq, w.Seq, sel.EquipmentID)
		query += filter
		var rows []struct {
			Seq      int64  `db:"seq"`
			Capture  []byte `db:"capture_id"`
			Hour     int64  `db:"hour"`
			Event    string `db:"event"`
			Revision int64  `db:"revision"`
			At       int64  `db:"at"`
		}
		if err := tx.SelectContext(ctx, &rows, query+` ORDER BY e.seq LIMIT ?`, append(args, limit)...); err != nil {
			return err
		}
		for _, r := range rows {
			out.Events = append(out.Events, ScopeEvent{Seq: r.Seq, Capture: tracepack.UUID(r.Capture), Hour: r.Hour, Event: r.Event, Revision: r.Revision, At: r.At})
		}
		out.Next = w
		if len(rows) == limit {
			out.Next.Seq = rows[len(rows)-1].Seq
		}

		return nil
	})
	if err != nil {
		return Changes{}, fmt.Errorf("catalog: list scope changes: %w", err)
	}

	return out, nil
}
