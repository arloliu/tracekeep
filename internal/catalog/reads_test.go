package catalog

import (
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"

	"github.com/arloliu/go-secs/tracepack"
)

const readQ = 15 * time.Minute

// spec describes a capture as its start descriptor states it.
type spec struct {
	instance    tracepack.UUID
	device      string
	source      string
	origin      int64
	previous    *tracepack.UUID
	endpoint    string
	deviceID    uint64
	thinning    []tracepack.Thinning
	equipmentID string
	rejectIt    bool
}

// described admits a capture of equipment T1 (or s.equipmentID) with a real descriptor, as ingest's admission of its start would.
func described(t testing.TB, c *Catalog, s spec) tracepack.UUID {
	t.Helper()
	gate(t, c)
	if s.equipmentID == "" {
		s.equipmentID = "T1"
	}
	if s.device == "" {
		s.device = "eqp"
	}
	if s.source == "" {
		s.source = "test-source"
	}
	b := descriptorBytes(t, s)
	id := newID(t)
	d := &Descriptor{
		Bytes: b, EquipmentID: s.equipmentID, RecorderInstanceID: s.instance, Device: s.device, Source: s.source,
		OriginNS: s.origin, PreviousCaptureID: s.previous,
		CaptureMethod: tracepack.CaptureMethodRawStream.String(), Vantage: tracepack.VantageHost.String(),
	}
	if s.rejectIt {
		if _, err := c.Reject(t.Context(), start(id), b); err != nil {
			t.Fatal(err)
		}

		return id
	}
	if _, err := c.Admit(t.Context(), start(id), d); err != nil {
		t.Fatal(err)
	}

	return id
}

// descriptorBytes encodes the start descriptor s states, one that decodes as a reader decodes it.
func descriptorBytes(t testing.TB, s spec) []byte {
	t.Helper()
	mono, tolerance := int64(0), uint64(time.Second)
	m := &tracepack.PackMeta{
		EquipmentID: s.equipmentID, Transport: tracepack.TransportHSMSSS, CaptureMethod: tracepack.CaptureMethodRawStream,
		Vantage: tracepack.VantageHost, Recorder: "test", TimeSource: tracepack.TimeSourceCaptureClock,
		CaptureOriginUTCNs: &s.origin, CaptureOriginMonoNs: &mono, ClockStepToleranceNs: &tolerance,
		LifecycleCoverage: tracepack.LifecycleCoverageSubscribed, QualityEvaluated: true,
		RecorderInstanceID: s.instance, RecorderInstanceName: &s.source, Device: &s.device, PreviousCaptureID: s.previous,
		Thinning: s.thinning,
	}
	if s.endpoint != "" {
		m.EquipmentEndpoint = &s.endpoint
		m.DeviceID = &s.deviceID
	}
	b, err := tracepack.EncodeDescriptor(m)
	if err != nil {
		t.Fatal(err)
	}

	return b
}

// exec runs a statement on c's write pool, setting up a state the test needs.
func exec(t testing.TB, c *Catalog, query string, args ...any) {
	t.Helper()
	if _, err := c.write.ExecContext(t.Context(), query, args...); err != nil {
		t.Fatal(err)
	}
}

// lastRecord sets the time of capture's last record, its span's end, leaving its seqs and so its completeness alone.
func lastRecord(t *testing.T, c *Catalog, capture tracepack.UUID, ts int64) {
	t.Helper()
	exec(t, c, `UPDATE captures SET highest_seq_ts = ? WHERE capture_id = ?`, ts, capture[:])
}

func listCaptures(t *testing.T, c *Catalog, sel Selector) map[tracepack.UUID]CaptureInfo {
	t.Helper()
	got, err := c.ListCaptures(t.Context(), sel, readQ)
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[tracepack.UUID]CaptureInfo, len(got))
	for _, ci := range got {
		out[ci.ID] = ci
	}

	return out
}

func window(from, to int64) Selector { return Selector{EquipmentID: "T1", From: from, To: to} }

// Overlap comes from the spans of one series' captures, survives a close, and is never computed across series;
// an unregistered interval is reported against the latest span end of every earlier capture, only past Q,
// and for a predecessor the catalog never admitted or one of another series: of two captures naming one admitted predecessor,
// only the one of another series keeps an interval of unknown start (catalog.md §7.3).
func TestListCapturesSpans(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		q := int64(readQ)
		r, other := newID(t), newID(t)
		a := described(t, c, spec{instance: r, origin: 0})
		lastRecord(t, c, a, 100)
		b := described(t, c, spec{instance: r, origin: 50})
		lastRecord(t, c, b, 60)
		atQ := described(t, c, spec{instance: r, origin: 100 + q}) // exactly Q after a's end: no interval, and no record yet
		pastQ := described(t, c, spec{instance: r, origin: 100 + 2*q + 1})
		lastRecord(t, c, pastQ, 100+3*q)
		missing := newID(t)
		orphan := described(t, c, spec{instance: other, origin: 70, previous: &missing})
		lastRecord(t, c, orphan, 80)
		sibling := newID(t)
		named := described(t, c, spec{instance: sibling, origin: 20})
		chained := described(t, c, spec{instance: sibling, origin: 20 + q, previous: &named}) // exactly Q after named's origin
		foreign := described(t, c, spec{instance: newID(t), origin: 10, previous: &named})
		exec(t, c, `UPDATE captures SET state = 'closed' WHERE capture_id = ?`, a[:])

		got := listCaptures(t, c, window(0, 1<<62))
		if len(got) != 8 {
			t.Fatalf("listed %d captures, want 8", len(got))
		}
		for id, want := range map[tracepack.UUID]bool{a: true, b: true, atQ: false, pastQ: false, orphan: false, named: false, chained: false, foreign: false} {
			if got[id].Overlap != want {
				t.Errorf("capture origin %d: overlap %v, want %v", got[id].OriginNS, got[id].Overlap, want)
			}
		}
		for _, id := range []tracepack.UUID{a, b, atQ, named, chained} {
			if u := got[id].Unregistered; len(u) != 0 {
				t.Errorf("capture origin %d: unregistered %+v, want none", got[id].OriginNS, u)
			}
		}
		// pastQ's earlier captures end at 100 (a) and at atQ's origin, which has no record.
		if u := got[pastQ].Unregistered; len(u) != 1 || u[0].Start == nil || *u[0].Start != 100+q || u[0].End != 100+2*q+1 {
			t.Errorf("past Q: unregistered %+v, want from atQ's origin to its own", u)
		}
		if u := got[orphan].Unregistered; len(u) != 1 || u[0].Start != nil || u[0].End != 70 {
			t.Errorf("missing predecessor: unregistered %+v, want an open-started interval to its origin", u)
		}
		if u := got[foreign].Unregistered; len(u) != 1 || u[0].Start != nil || u[0].End != 10 {
			t.Errorf("another series' predecessor: unregistered %+v, want an open-started interval to its origin", u)
		}
		// A same-series predecessor outside the window still counts.
		if u := listCaptures(t, c, window(20+q, 1<<62))[chained].Unregistered; len(u) != 0 {
			t.Errorf("chained, its predecessor outside the window: unregistered %+v, want none", u)
		}
		if got[a].State != StateClosed || got[chained].PreviousCaptureID == nil || *got[chained].PreviousCaptureID != named {
			t.Errorf("state %v, previous %v", got[a].State, got[chained].PreviousCaptureID)
		}
	})
}

// Every read naming a capture names its method, vantage and dialect (logfeed.md §15.8):
// a log capture reads with its own and no thinning, endpoint or device ID, a gateway's with its descriptor's,
// one admitted before the method columns existed with its descriptor's, and ListDevices gives each series its latest capture's method.
func TestReadsNameTheCaptureMethod(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		gw := described(t, c, spec{instance: newID(t), source: "gw", endpoint: "eq-endpoint", deviceID: 7})
		old := described(t, c, spec{instance: newID(t), source: "old", endpoint: "eq-endpoint", deviceID: 7})
		exec(t, c, `UPDATE captures SET capture_method = NULL, vantage = NULL, source_dialect = NULL WHERE capture_id = ?`, old[:])
		lg := admitLog(t, c, logGroup(t, c), "eqp")
		sel := window(0, math.MaxInt64)
		got := listCaptures(t, c, sel)
		for _, id := range []tracepack.UUID{gw, old} {
			if g := got[id]; g.CaptureMethod != "raw-stream" || g.Vantage != "host" || g.SourceDialect != "" || g.EquipmentEndpoint == nil {
				t.Errorf("the gateway's capture %s reads %q %q %q, endpoint %v", g.Source, g.CaptureMethod, g.Vantage, g.SourceDialect, g.EquipmentEndpoint)
			}
		}
		l := got[lg]
		if l.CaptureMethod != "log" || l.Vantage != "host" || l.SourceDialect != "host-sml-feed/1" ||
			l.Thinning != nil || l.EquipmentEndpoint != nil || l.DeviceID != nil {
			t.Errorf("the log capture reads %+v", l)
		}
		devices, err := c.ListDevices(t.Context(), sel, readQ)
		if err != nil {
			t.Fatal(err)
		}
		methods := map[string]string{}
		for _, d := range devices {
			methods[d.Source] = d.CaptureMethod
		}
		if want := map[string]string{"gw": "raw-stream", "old": "raw-stream", "feed-a": "log"}; !maps.Equal(methods, want) {
			t.Errorf("ListDevices' methods by source = %v, want %v", methods, want)
		}
	})
}

// Two devices each recorded by two sources are four series: ListDevices answers one row each, sorted by device then source,
// with that series' own endpoint and last record; captures of one device under two sources never overlap,
// another source's earlier capture never shortens an unregistered interval, and devices and sources intersect (catalog.md §7.3).
func TestTwoSourcesOfOneDeviceAreTwoSeries(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		q := int64(readQ)
		type series struct{ device, source string }
		all := []series{{"eqp", "a"}, {"eqp", "b"}, {"tlp", "a"}, {"tlp", "b"}}
		instances := map[series]tracepack.UUID{}
		for i, sr := range all {
			instances[sr] = newID(t)
			id := described(t, c, spec{
				instance: instances[sr], device: sr.device, source: sr.source, origin: int64(10 * i),
				endpoint: fmt.Sprintf("192.0.2.%d:5000", i+1), deviceID: 1,
			})
			lastRecord(t, c, id, int64(100+i))
		}
		// (eqp, a) is silent past Q after its first capture; (eqp, b)'s capture spans that silence and must not fill it.
		late := described(t, c, spec{instance: instances[all[0]], device: "eqp", source: "a", origin: 100 + 2*q})
		filler := described(t, c, spec{instance: instances[all[1]], device: "eqp", source: "b", origin: 102})
		lastRecord(t, c, filler, 100+2*q-1)

		devices, err := c.ListDevices(t.Context(), window(0, 1<<62), readQ)
		if err != nil {
			t.Fatal(err)
		}
		if len(devices) != 4 {
			t.Fatalf("ListDevices = %d rows, want 4", len(devices))
		}
		for i, d := range devices {
			if d.Name != all[i].device || d.Source != all[i].source {
				t.Errorf("row %d = (%s, %s), want (%s, %s)", i, d.Name, d.Source, all[i].device, all[i].source)
			}
			if d.Overlap {
				t.Errorf("(%s, %s) overlaps, but no series holds two captures at once", d.Name, d.Source)
			}
		}
		if e := devices[2].EquipmentEndpoint; e == nil || *e != "192.0.2.3:5000" {
			t.Errorf("(tlp, a)'s endpoint = %v, want its own", e)
		}
		if l := devices[3].LastRecordNS; l == nil || *l != 103 {
			t.Errorf("(tlp, b)'s last record = %v, want 103", l)
		}

		got := listCaptures(t, c, window(0, 1<<62))
		if u := got[late].Unregistered; len(u) != 1 || u[0].Start == nil || *u[0].Start != 100 || u[0].End != 100+2*q {
			t.Errorf("(eqp, a)'s silence = %+v, want [100, %d), unfilled by (eqp, b)", u, 100+2*q)
		}

		sel := window(0, 1<<62)
		sel.Devices, sel.Sources = []string{"eqp"}, []string{"b"}
		picked, err := c.ListDevices(t.Context(), sel, readQ)
		if err != nil {
			t.Fatal(err)
		}
		if len(picked) != 1 || picked[0].Name != "eqp" || picked[0].Source != "b" {
			t.Errorf("devices [eqp] and sources [b] = %+v, want (eqp, b) alone", picked)
		}
	})
}

// A window selects the admitted captures of the equipment and devices whose span meets it, an open capture's span unbounded.
func TestListCapturesSelection(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		ended := described(t, c, spec{instance: newID(t), origin: 10})
		lastRecord(t, c, ended, 20)
		exec(t, c, `UPDATE captures SET state = 'stopped' WHERE capture_id = ?`, ended[:])
		stillOpen := described(t, c, spec{instance: newID(t), origin: 10})
		lastRecord(t, c, stillOpen, 20)
		late := described(t, c, spec{instance: newID(t), origin: 100})
		other := described(t, c, spec{instance: newID(t), origin: 50, device: "pdf"})
		described(t, c, spec{instance: newID(t), origin: 50, equipmentID: "T2"})
		described(t, c, spec{instance: newID(t), origin: 50, rejectIt: true})
		unknown := newID(t)
		exec(t, c, `INSERT INTO captures (capture_id, state, created_at) VALUES (?, 'pending', 0)`, unknown[:])

		ids := func(sel Selector) []tracepack.UUID {
			got := listCaptures(t, c, sel)
			out := make([]tracepack.UUID, 0, len(got))
			for id := range got {
				out = append(out, id)
			}
			slices.SortFunc(out, compareUUID)

			return out
		}
		sorted := func(us ...tracepack.UUID) []tracepack.UUID { slices.SortFunc(us, compareUUID); return us }
		for name, tc := range map[string]struct {
			sel  Selector
			want []tracepack.UUID
		}{
			"after the stopped one's end": {window(30, 100), sorted(stillOpen, other)},
			"at its end":                  {window(20, 100), sorted(ended, stillOpen, other)},
			"through the late origin":     {window(30, 101), sorted(stillOpen, other, late)},
			"one device":                  {Selector{EquipmentID: "T1", Devices: []string{"pdf"}, From: 0, To: 200}, sorted(other)},
			"one capture":                 {Selector{EquipmentID: "T1", Capture: &late, From: 0, To: 200}, sorted(late)},
		} {
			if got := ids(tc.sel); !slices.Equal(got, tc.want) {
				t.Errorf("%s: %d captures, want %d", name, len(got), len(tc.want))
			}
		}
	})
}

// A capture's listing carries what its descriptor and admission recorded,
// each thinning entry with the sampling rule its source names, when it names one.
func TestListCapturesDescriptor(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		rule := "fdc interval polling by request origin; keep_every_n=60; keep_interval_ms=60000; abnormal=kept"
		thin := []tracepack.Thinning{{Stream: 1, Function: 3, Source: rule}, {Stream: 6, Function: 11, Source: "fdc"}}
		r := newID(t)
		id := described(t, c, spec{instance: r, device: "eqp", origin: 5, thinning: thin})
		got := listCaptures(t, c, window(0, 10))[id]
		if got.Device != "eqp" || got.RecorderInstanceID != r || got.ConfigID == nil || got.State != StateOpen || len(got.Thinning) != 2 {
			t.Fatalf("listing %+v", got)
		}
		if p := got.Thinning[0]; p.Thinning != thin[0] || p.KeepEveryN == nil || *p.KeepEveryN != 60 || p.KeepIntervalMs == nil || *p.KeepIntervalMs != 60000 {
			t.Errorf("the rule's entry %+v", p)
		}
		if p := got.Thinning[1]; p.Thinning != thin[1] || p.KeepEveryN != nil || p.KeepIntervalMs != nil {
			t.Errorf("the free text's entry %+v", p)
		}
	})
}

// A device reports its latest capture's endpoint and device id, its open captures, overlap,
// its last record time and whether a gap's interval meets the window.
func TestListDevices(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		r := newID(t)
		old := described(t, c, spec{instance: r, origin: 0, endpoint: "10.0.0.1:5000", deviceID: 1})
		pack(t, c, old, [2]uint64{0, 3}, [2]uint64{6, 9}) // a gap at 4–5, between the records at 3 and 6
		exec(t, c, `UPDATE captures SET state = 'closed' WHERE capture_id = ?`, old[:])
		newer := described(t, c, spec{instance: r, origin: 8, endpoint: "10.0.0.2:5000", deviceID: 2})
		lastRecord(t, c, newer, 40)
		described(t, c, spec{instance: newID(t), device: "pdf", origin: 1})

		devices := func(from, to int64) map[string]DeviceInfo {
			got, err := c.ListDevices(t.Context(), window(from, to), readQ)
			if err != nil {
				t.Fatal(err)
			}
			out := map[string]DeviceInfo{}
			for _, d := range got {
				out[d.Name] = d
			}

			return out
		}
		got := devices(0, 100)
		eqp := got["eqp"]
		if eqp.EquipmentEndpoint == nil || *eqp.EquipmentEndpoint != "10.0.0.2:5000" || eqp.DeviceID == nil || *eqp.DeviceID != 2 {
			t.Errorf("eqp endpoint %v, device id %v; want the newer capture's", eqp.EquipmentEndpoint, eqp.DeviceID)
		}
		if eqp.OpenCaptures != 1 || !eqp.Overlap || eqp.LastRecordNS == nil || *eqp.LastRecordNS != 40 || !eqp.Gap {
			t.Errorf("eqp %+v", eqp)
		}
		if pdf := got["pdf"]; pdf.OpenCaptures != 1 || pdf.Overlap || pdf.LastRecordNS != nil || pdf.Gap || pdf.EquipmentEndpoint != nil {
			t.Errorf("pdf %+v", pdf)
		}
		// After the gap's later record: the gap no longer meets the window.
		if eqp := devices(7, 100)["eqp"]; eqp.Gap {
			t.Error("a gap ending before the window reported in it")
		}
	})
}

// ListEquipment lists every equipment with an admitted capture and its latest record, newest first and then by ID,
// one without a record yet last; a rejected capture names no equipment, and an empty catalog lists none.
func TestListEquipment(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		if got, err := c.ListEquipment(t.Context()); err != nil || len(got) != 0 {
			t.Fatalf("ListEquipment of an empty catalog = %v, %v", got, err)
		}
		a := described(t, c, spec{instance: newID(t), origin: 1})
		lastRecord(t, c, a, 40)
		b := described(t, c, spec{instance: newID(t), origin: 50})
		lastRecord(t, c, b, 90)
		exec(t, c, `UPDATE captures SET state = 'closed' WHERE capture_id = ?`, b[:])
		described(t, c, spec{instance: newID(t), origin: 2, equipmentID: "T2"})
		described(t, c, spec{instance: newID(t), origin: 3, equipmentID: "T3", rejectIt: true})
		d := described(t, c, spec{instance: newID(t), origin: 4, equipmentID: "T4"})
		lastRecord(t, c, d, 120)
		// A stopped capture counts; a capture without a record beside one with a record leaves the latest record.
		e := described(t, c, spec{instance: newID(t), origin: 5, equipmentID: "T5"})
		lastRecord(t, c, e, 90)
		exec(t, c, `UPDATE captures SET state = 'stopped' WHERE capture_id = ?`, e[:])
		described(t, c, spec{instance: newID(t), origin: 6, equipmentID: "T5"})
		described(t, c, spec{instance: newID(t), origin: 7, equipmentID: "T0"})

		got, err := c.ListEquipment(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		last := func(e EquipmentInfo) int64 {
			if e.LastRecordNS == nil {
				return -1
			}

			return *e.LastRecordNS
		}
		out := make([]string, 0, len(got))
		for _, e := range got {
			out = append(out, fmt.Sprintf("%s@%d", e.ID, last(e)))
		}
		if want := []string{"T4@120", "T1@90", "T5@90", "T0@-1", "T2@-1"}; !slices.Equal(out, want) {
			t.Errorf("ListEquipment = %v, want %v", out, want)
		}
	})
}

// parkedAt writes a version of capture's seq whose record is at ts, in state, as parking would.
func parkedAt(t *testing.T, c *Catalog, capture tracepack.UUID, seq uint64, ts int64, state string) {
	t.Helper()
	var header [44]byte
	binary.LittleEndian.PutUint64(header[:8], seq)
	binary.LittleEndian.PutUint64(header[8:16], uint64(ts)) //nolint:gosec // a test time is positive
	by := sql.NullString{String: "a1", Valid: state == "terminated"}
	exec(t, c, `INSERT INTO parked (capture_id, seq, header, payload_digest, state, reason, hour, terminated_by, parked_at)
		VALUES (?, ?, ?, ?, ?, 'x', ?, ?, 0)`, capture[:], int64(seq), header[:], make([]byte, 32), state, floorHour(ts), by)
}

func listPacks(t *testing.T, c *Catalog, sel Selector) Listing {
	t.Helper()
	got, err := c.ListPacks(t.Context(), sel, readQ)
	if err != nil {
		t.Fatal(err)
	}

	return got
}

// ListPacks reports every requested hour: its scopes with their packs and ranges,
// or, with no scope, evicted, its parked seqs as deferred and declared losses, or no-data with whether a capture spanned it;
// beside them each capture's completeness, and the watermark and epoch read before the listing.
func TestListPacks(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		h := hourNS
		a := described(t, c, spec{instance: newID(t), origin: h(4) + 1})
		p := segment(t, a, 5, 0, 3)
		p.Ranges = []Range{{SeqFrom: 0, SeqTo: 3, TSFrom: h(5), TSTo: h(5) + 3}}
		if out := register(t, c, p, Registration{Evidence: &Evidence{Deliveries: []Identity{*identity(a, 0, 1)}}}); out != Registered {
			t.Fatalf("RegisterPack = %v", out)
		}
		exec(t, c, `INSERT INTO evicted_ranges (capture_id, hour, seq_from, seq_to, ts_from, ts_to) VALUES (?, 6, 4, 5, ?, ?)`, a[:], h(6), h(6)+1)
		parkedAt(t, c, a, 6, h(7)+1, "parked")
		parkedAt(t, c, a, 7, h(7)+2, "terminated")
		parkedAt(t, c, a, 8, h(6)+2, "parked") // in the evicted hour
		exec(t, c, `UPDATE captures SET state = 'stopped', highest_seq_ts = ? WHERE capture_id = ?`, h(7)+2, a[:])
		exec(t, c, `UPDATE counters SET epoch = 3 WHERE name = 'scope_events'`)
		var w int64
		if err := c.read.GetContext(t.Context(), &w, `SELECT value FROM counters WHERE name = 'scope_events'`); err != nil {
			t.Fatal(err)
		}

		got := listPacks(t, c, window(h(3), h(9)))
		if got.Cursor != (Cursor{Epoch: 3, Seq: w}) || w == 0 {
			t.Errorf("cursor %+v, want epoch 3 at watermark %d", got.Cursor, w)
		}
		parked := checkHours(t, got.Hours, a, p)[7]
		if parked.NoData || len(parked.Deferred) != 1 || parked.Deferred[0].Seq != 6 || len(parked.Losses) != 1 || *parked.Losses[0].SeqFrom != 7 ||
			parked.Losses[0].ActionID != "a1" {
			t.Errorf("hour 7: %+v, want seq 6 deferred and seq 7 lost", parked)
		}
		if len(got.Captures) != 1 || got.Captures[0].ID != a || got.Captures[0].Completeness.Frontier != 8 || len(got.Captures[0].Completeness.Evicted) != 1 {
			t.Errorf("captures %+v", got.Captures)
		}
	})
}

// checkHours checks TestListPacks' hours 3 through 8, no-data around the span, a's scope in 5 with p and evicted 6 with its parked seq, and returns them by hour.
func checkHours(t *testing.T, hours []HourListing, a tracepack.UUID, p *Pack) map[int64]HourListing {
	t.Helper()
	if len(hours) != 6 {
		t.Fatalf("%d hours, want 3 through 8", len(hours))
	}
	byHour := map[int64]HourListing{}
	for _, hl := range hours {
		byHour[hl.Hour] = hl
	}
	for hour, spanned := range map[int64]bool{3: false, 4: true, 8: false} {
		if hl := byHour[hour]; !hl.NoData || hl.Spanned != spanned || len(hl.Scopes) != 0 {
			t.Errorf("hour %d: %+v, want no-data, spanned %v", hour, hl, spanned)
		}
	}
	scope := byHour[5]
	if scope.NoData || len(scope.Scopes) != 1 {
		t.Fatalf("hour 5: %+v, want its scope", scope)
	}
	s := scope.Scopes[0]
	if s.Capture != a || s.State != "open" || len(s.Packs) != 1 || s.Packs[0].ID != p.ID || s.Packs[0].State != "staged" ||
		!slices.Equal(s.Packs[0].Ranges, p.Ranges) {
		t.Errorf("hour 5 scope %+v", s)
	}
	if ev := byHour[6]; ev.NoData || !slices.Equal(ev.Evicted, []tracepack.UUID{a}) || len(ev.Deferred) != 1 || ev.Deferred[0].Seq != 8 {
		t.Errorf("hour 6: %+v, want evicted with seq 8 deferred", ev)
	}

	return byHour
}

// staged registers a segment of capture in hour holding seq, which creates the hour's scope and its event.
func staged(t *testing.T, c *Catalog, capture tracepack.UUID, hour int64, seq uint64) {
	t.Helper()
	p := segment(t, capture, hour, seq, seq)
	if out := register(t, c, p, Registration{Evidence: &Evidence{Deliveries: []Identity{*identity(capture, seq, int64(seq)+1)}}}); out != Registered {
		t.Fatalf("RegisterPack = %v", out)
	}
}

func changes(t *testing.T, c *Catalog, after Cursor, sel Selector, limit int) Changes {
	t.Helper()
	got, err := c.ListScopeChanges(t.Context(), after, sel, limit)
	if err != nil {
		t.Fatal(err)
	}

	return got
}

// A page holds the selected equipment's and devices' events above the cursor in seq order;
// its next cursor passes every event it scanned, and a short page ends at the watermark, past other equipment's later events.
func TestListScopeChanges(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		eqp := described(t, c, spec{instance: newID(t), origin: 1})
		pdf := described(t, c, spec{instance: newID(t), origin: 1, device: "pdf"})
		other := described(t, c, spec{instance: newID(t), origin: 1, equipmentID: "T2"})
		staged(t, c, other, 1, 0)
		staged(t, c, eqp, 1, 0)
		staged(t, c, other, 2, 1)
		staged(t, c, pdf, 1, 0)
		staged(t, c, eqp, 2, 1)
		staged(t, c, other, 3, 2)
		var w int64
		if err := c.read.GetContext(t.Context(), &w, `SELECT value FROM counters WHERE name = 'scope_events'`); err != nil {
			t.Fatal(err)
		}

		var seen []ScopeEvent
		cursor := Cursor{}
		for page := 0; ; page++ {
			got := changes(t, c, cursor, Selector{EquipmentID: "T1"}, 2)
			if got.Stale || page > 3 {
				t.Fatalf("page %d: %+v", page, got)
			}
			seen = append(seen, got.Events...)
			if got.Next.Seq <= cursor.Seq && len(got.Events) > 0 {
				t.Fatalf("page %d: next %d did not pass cursor %d", page, got.Next.Seq, cursor.Seq)
			}
			cursor = got.Next
			if len(got.Events) < 2 {
				break
			}
		}
		if cursor != (Cursor{Seq: w}) {
			t.Errorf("final cursor %+v, want the watermark %d past T2's last event", cursor, w)
		}
		want := []tracepack.UUID{eqp, pdf, eqp}
		if len(seen) != len(want) {
			t.Fatalf("%d events, want %d", len(seen), len(want))
		}
		for i, e := range seen {
			if e.Capture != want[i] || e.Event != "created" || (i > 0 && e.Seq <= seen[i-1].Seq) {
				t.Errorf("event %d: %+v", i, e)
			}
		}
		if got := changes(t, c, Cursor{}, Selector{EquipmentID: "T1", Devices: []string{"pdf"}}, 10); len(got.Events) != 1 || got.Events[0].Capture != pdf || got.Next.Seq != w {
			t.Errorf("one device: %+v", got)
		}
	})
}

// A cursor is stale when it carries another epoch or a pruned seq lies above it, and only then.
func TestListScopeChangesStale(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		exec(t, c, `UPDATE counters SET value = 9, low_water = 5, epoch = 2 WHERE name = 'scope_events'`)
		for _, tc := range []struct {
			after Cursor
			stale bool
		}{
			{Cursor{Epoch: 2, Seq: 4}, false}, // every seq below 5 was read
			{Cursor{Epoch: 2, Seq: 3}, true},  // seq 4 was pruned unread
			{Cursor{Epoch: 1, Seq: 9}, true},
			{Cursor{Epoch: 2, Seq: 9}, false},
			{Cursor{Epoch: 2, Seq: 100}, false}, // above the watermark: continued from the watermark, never skipping 10–100
		} {
			got := changes(t, c, tc.after, Selector{EquipmentID: "T1"}, 10)
			if got.Stale != tc.stale {
				t.Errorf("cursor %+v: stale %v, want %v", tc.after, got.Stale, tc.stale)
			}
			if !got.Stale && got.Next != (Cursor{Epoch: 2, Seq: 9}) {
				t.Errorf("cursor %+v: next %+v, want the watermark", tc.after, got.Next)
			}
		}
	})
}

// An empty or reversed window is refused by every windowed read, never answered, even with an open capture whose span is unbounded.
func TestReadsRefuseAnEmptyWindow(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		described(t, c, spec{instance: newID(t), origin: 0})
		noEquipment := window(hourNS(1), hourNS(2))
		noEquipment.EquipmentID = ""
		for _, w := range []Selector{window(hourNS(2), hourNS(2)), window(hourNS(3), hourNS(1)), noEquipment} {
			_, errP := c.ListPacks(t.Context(), w, readQ)
			_, errC := c.ListCaptures(t.Context(), w, readQ)
			_, errD := c.ListDevices(t.Context(), w, readQ)
			if !errors.Is(errP, ErrInvalidSelector) || !errors.Is(errC, ErrInvalidSelector) || !errors.Is(errD, ErrInvalidSelector) {
				t.Errorf("selector %+v: %v, %v, %v; want each refused as invalid", w, errP, errC, errD)
			}
		}
		if _, err := c.ListScopeChanges(t.Context(), Cursor{}, noEquipment, 10); !errors.Is(err, ErrInvalidSelector) {
			t.Errorf("ListScopeChanges without a piece of equipment = %v, want refused as invalid", err)
		}
	})
}

// A gap whose interval runs backwards after a clock step still meets a window between its endpoints.
func TestListDevicesBackwardGap(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		capture := described(t, c, spec{instance: newID(t), origin: 0})
		p := segment(t, capture, 5, 0, 9)
		p.Ranges = []Range{{SeqFrom: 0, SeqTo: 3, TSFrom: 77, TSTo: 80}, {SeqFrom: 6, SeqTo: 9, TSFrom: 20, TSTo: 29}}
		register(t, c, p, Registration{Evidence: &Evidence{}})
		got, err := c.ListDevices(t.Context(), window(30, 70), readQ)
		if err != nil || len(got) != 1 || !got[0].Gap {
			t.Errorf("ListDevices = %+v, %v; want the gap from 80 back to 20 inside [30, 70)", got, err)
		}
	})
}

// The reads bind no list of the selected captures, so a selection beyond SQLite's 32,766 parameters is answered.
func TestReadsOfManyCaptures(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		const n = 33000
		one := described(t, c, spec{instance: newID(t), origin: 1})
		var d []byte
		if err := c.read.GetContext(t.Context(), &d, `SELECT descriptor FROM captures WHERE capture_id = ?`, one[:]); err != nil {
			t.Fatal(err)
		}
		for batch := 0; batch < n; batch += 500 {
			query := `INSERT INTO captures (capture_id, state, descriptor, equipment_id, recorder_instance_id, device, origin_ns, created_at) VALUES `
			args := make([]any, 0, 3*500)
			for i := range 500 {
				id, instance := newID(t), newID(t)
				if i > 0 {
					query += ", "
				}
				query += "(?, 'open', ?, 'T1', ?, 'eqp', 1, 0)"
				args = append(args, id[:], d, instance[:])
			}
			exec(t, c, query, args...)
		}
		sel := window(0, hourNS(1))
		if got, err := c.ListCaptures(t.Context(), sel, readQ); err != nil || len(got) != n+1 {
			t.Fatalf("ListCaptures = %d captures, %v; want %d", len(got), err, n+1)
		}
		err := c.snapshot(t.Context(), func(tx *sqlx.Tx) error {
			_, err := listHours(t.Context(), tx, sel, 0, 0)

			return err
		})
		if err != nil {
			t.Errorf("listHours = %v", err)
		}
	})
}

// Hours and spans at the limits of a UTC nanosecond time compare without overflow:
// an open capture spans the first and the last representable hour,
// and an unregistered interval longer than the int64 range is still reported.
func TestReadsAtTimeLimits(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		described(t, c, spec{instance: newID(t), origin: math.MinInt64, device: "first"})
		described(t, c, spec{instance: newID(t), origin: 0, device: "last"})
		last, first := window(math.MaxInt64-10, math.MaxInt64), window(math.MinInt64, math.MinInt64+10)
		last.Devices, first.Devices = []string{"last"}, []string{"first"}
		for _, w := range []Selector{last, first} {
			got := listPacks(t, c, w)
			if len(got.Hours) != 1 || !got.Hours[0].NoData || !got.Hours[0].Spanned {
				t.Errorf("window [%d, %d): hours %+v, want one no-data hour the open capture spans", w.From, w.To, got.Hours)
			}
		}
		r := newID(t)
		described(t, c, spec{instance: r, origin: -5e18})
		late := described(t, c, spec{instance: r, origin: 5e18})
		got := listCaptures(t, c, window(4e18, 6e18))
		if u := got[late].Unregistered; len(u) != 1 || u[0].Start == nil || *u[0].Start != -5e18 || u[0].End != 5e18 {
			t.Errorf("unregistered %+v, want from the earlier capture's origin to the later one's", u)
		}
	})
}

// A listing spans at most maxHours hours.
func TestListPacksRefusesTooManyHours(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		if _, err := c.ListPacks(t.Context(), window(0, hourNS(maxHours)), readQ); err != nil {
			t.Errorf("maxHours hours: %v", err)
		}
		if _, err := c.ListPacks(t.Context(), window(0, hourNS(maxHours)+1), readQ); err == nil {
			t.Error("maxHours hours and a nanosecond: listed, want refused")
		}
		if _, err := c.ListPacks(t.Context(), window(math.MinInt64, math.MaxInt64), readQ); err == nil {
			t.Error("every representable hour: listed, want refused")
		}
	})
}

// WireCaptures lists every equipment's captures meeting the window, or one equipment's, by equipment and origin, never a log capture's.
func TestWireCaptures(t *testing.T) {
	t.Parallel()
	engines(t, func(t *testing.T, c *Catalog) {
		b1 := described(t, c, spec{instance: newID(t), origin: 50, equipmentID: "T2"})
		lastRecord(t, c, b1, 60)
		a1 := described(t, c, spec{instance: newID(t), origin: 10})
		lastRecord(t, c, a1, 40)
		a2 := described(t, c, spec{instance: newID(t), origin: 30}) // open, no record yet
		before := described(t, c, spec{instance: newID(t), origin: 0})
		lastRecord(t, c, before, 5)
		exec(t, c, `UPDATE captures SET state = 'closed' WHERE capture_id = ?`, before[:])
		described(t, c, spec{instance: newID(t), origin: 100}) // starts at the window's end
		logged := described(t, c, spec{instance: newID(t), origin: 20})
		exec(t, c, `UPDATE captures SET capture_method = ? WHERE capture_id = ?`, tracepack.CaptureMethodLog.String(), logged[:])

		got, err := c.WireCaptures(t.Context(), "", 20, 100)
		want := []CaptureRef{{a1, "T1"}, {a2, "T1"}, {b1, "T2"}}
		if err != nil || !slices.Equal(got, want) {
			t.Errorf("every equipment = %v, %v; want %v", got, err, want)
		}
		if got, err := c.WireCaptures(t.Context(), "T2", 20, 100); err != nil || !slices.Equal(got, want[2:]) {
			t.Errorf("T2 = %v, %v; want %v", got, err, want[2:])
		}
		if _, err := c.WireCaptures(t.Context(), "", 100, 100); !errors.Is(err, ErrInvalidSelector) {
			t.Errorf("an empty window = %v, want ErrInvalidSelector", err)
		}
	})
}
