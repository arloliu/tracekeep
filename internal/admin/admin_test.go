package admin_test

import (
	"bytes"
	"errors"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/arloliu/go-secs/tracepack"
	tpbus "github.com/arloliu/go-secs/tracepack/bus"
	"github.com/arloliu/tracekeep/internal/admin"
	"github.com/arloliu/tracekeep/internal/bus"
	"github.com/arloliu/tracekeep/internal/catalog"
	"github.com/arloliu/tracekeep/internal/catalog/catalogtest"
	"github.com/arloliu/tracekeep/internal/records"
	"github.com/arloliu/tracekeep/internal/store"
	"github.com/arloliu/tracekeep/internal/testbus"
)

var cfg = bus.Config{SubjectPrefix: "tk", ClaimBucket: "tk-claims"}

func setup(t *testing.T, c *catalog.Catalog) (*admin.Admin, jetstream.JetStream, jetstream.Stream) {
	t.Helper()
	nc, err := nats.Connect(testbus.Start(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	traffic, _, err := bus.Ensure(t.Context(), js, cfg)
	if err != nil {
		t.Fatal(err)
	}

	return &admin.Admin{Catalog: c, Bus: js, Config: cfg, Actor: "op"}, js, traffic
}

func identity(capture tracepack.UUID, seq uint64, inc, streamSeq int64) *catalog.Identity {
	return &catalog.Identity{
		Version: catalog.VersionKey{Capture: capture, Seq: seq, Header: [44]byte{byte(seq)}}, Incarnation: inc, StreamSeq: streamSeq, Hour: 1,
	}
}

// capture terminate writes every unresolved version terminated and an order whose cut-off is the traffic stream's last sequence,
// read before the transaction: a publish accepted after that read is new traffic, never covered.
func TestCaptureTerminate(t *testing.T) {
	t.Parallel()
	catalogtest.Engines(t, func(t *testing.T, c *catalog.Catalog) {
		ctx := t.Context()
		a, js, _ := setup(t, c)
		capture := tracepack.UUID{1}
		for range 3 {
			if _, err := js.Publish(ctx, "tk.T1.x", nil); err != nil {
				t.Fatal(err)
			}
		}
		parked := identity(capture, 1, 1, 1)
		if _, err := c.BeginParking(ctx, parked, "unknown-capture", "", 0); err != nil {
			t.Fatal(err)
		}
		res, err := a.CaptureTerminate(ctx, capture)
		if err != nil || res.Terminated != 1 || res.ActionID == "" {
			t.Fatalf("CaptureTerminate = %+v, %v", res, err)
		}
		show, err := a.CaptureShow(ctx, capture)
		if err != nil || len(show.Orders) != 1 || show.Orders[0].CutOff != 3 || show.Orders[0].ActionID != res.ActionID || show.Orders[0].State != "active" {
			t.Fatalf("CaptureShow = %+v, %v; want the order cut off at the last sequence 3", show, err)
		}
		if len(show.Versions) != 1 || show.Versions[0].State != catalog.VersionTerminated || show.Capture.State != catalog.StatePending {
			t.Errorf("CaptureShow = %+v; want the version terminated, the placeholder kept", show)
		}
		inc := show.Orders[0].Incarnation
		ack, err := js.Publish(ctx, "tk.T1.x", nil) // accepted after the cut-off's read
		if err != nil {
			t.Fatal(err)
		}
		for seq, want := range map[int64]catalog.Resolution{3: catalog.CoveredByOrder, int64(ack.Sequence): catalog.Unresolved} { //nolint:gosec // a stream sequence fits
			r, err := c.Resolve(ctx, &identity(capture, 9, inc, seq).Version, inc, seq)
			if err != nil || r != want {
				t.Errorf("a message at stream seq %d = %v, %v; want %v", seq, r, err, want)
			}
		}
	})
}

// parked list shows each version with its messages; parked terminate ends the named ones under one action.
func TestParked(t *testing.T) {
	t.Parallel()
	catalogtest.Engines(t, func(t *testing.T, c *catalog.Catalog) {
		ctx := t.Context()
		a, _, _ := setup(t, c)
		capture := tracepack.UUID{2}
		for seq := uint64(1); seq <= 2; seq++ {
			if _, err := c.BeginParking(ctx, identity(capture, seq, 1, int64(seq)), "unknown-capture", "", 0); err != nil {
				t.Fatal(err)
			}
		}
		vs, err := a.ParkedList(ctx, &capture)
		if err != nil || len(vs) != 2 || len(vs[0].Copies) != 1 {
			t.Fatalf("ParkedList = %+v, %v", vs, err)
		}
		seq := uint64(2)
		res, err := a.ParkedTerminate(ctx, capture, &seq)
		if err != nil || res.Terminated != 1 {
			t.Fatalf("ParkedTerminate = %+v, %v", res, err)
		}
		vs, _ = a.ParkedList(ctx, &capture)
		if vs[0].State != catalog.VersionParking || vs[1].State != catalog.VersionTerminated || vs[1].TerminatedBy != res.ActionID {
			t.Errorf("versions %+v; want seq 2 terminated under %s", vs, res.ActionID)
		}
	})
}

// bus adopt-stream is refused while a lease is live, and otherwise adopts the stream under a new incarnation
// and deletes every consumer of the service the stream still has.
func TestAdoptStream(t *testing.T) {
	t.Parallel()
	catalogtest.Engines(t, func(t *testing.T, c *catalog.Catalog) {
		ctx := t.Context()
		a, _, traffic := setup(t, c)
		old, err := bus.Incarnate(ctx, c, catalog.RoleTraffic, traffic)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bus.Consumer(ctx, traffic, old, bus.ConsumerConfig{AckWait: time.Minute, MaxAckPending: 10}); err != nil {
			t.Fatal(err)
		}
		cfgID, err := c.ActivateConfig(ctx, []byte("x"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Register(ctx, "r", []int64{cfgID}, time.Minute); err != nil {
			t.Fatal(err)
		}
		consumers := func() []string {
			var names []string
			for n := range traffic.ConsumerNames(ctx).Name() {
				names = append(names, n)
			}
			return names
		}
		if _, err := a.AdoptStream(ctx, catalog.RoleTraffic); !errors.Is(err, catalog.ErrLeaseLive) {
			t.Fatalf("AdoptStream with a live lease = %v", err)
		}
		if got := consumers(); !slices.Equal(got, []string{"tk-ingest-1"}) {
			t.Fatalf("consumers %v after a refused adoption, want the old one untouched", got)
		}
		if err := c.Leave(ctx, "r"); err != nil {
			t.Fatal(err)
		}
		inc, err := a.AdoptStream(ctx, catalog.RoleTraffic)
		if err != nil || inc.ID == old.ID {
			t.Fatalf("AdoptStream = %+v, %v", inc, err)
		}
		if got := consumers(); len(got) != 0 {
			t.Errorf("consumers %v after the adoption, want none", got)
		}
		if again, err := bus.Incarnate(ctx, c, catalog.RoleTraffic, traffic); err != nil || again.ID != inc.ID {
			t.Errorf("the stream answers as %+v, %v; want the adopted incarnation", again, err)
		}
	})
}

// gate holds a client's bytes on their way to the server while closed, as a network delays a publish already sent;
// the client's bytes keep being read into it, so a frame split across reads, or behind another frame, is still seen.
type gate struct {
	mu   sync.Mutex
	cond *sync.Cond
	open bool
	// buf holds the bytes read from the client and not yet forwarded; done reports the client gone.
	buf  []byte
	done bool
	// holding is closed once the closed gate holds a publish (PUB or HPUB) frame.
	holding chan struct{}
	once    sync.Once
}

func newGate() *gate {
	g := &gate{open: true, holding: make(chan struct{})}
	g.cond = sync.NewCond(&g.mu)

	return g
}

func (g *gate) set(open bool) {
	g.mu.Lock()
	g.open = open
	g.mu.Unlock()
	g.cond.Broadcast()
}

// push takes bytes read from the client.
func (g *gate) push(b []byte) {
	g.mu.Lock()
	g.buf = append(g.buf, b...)
	if !g.open && bytes.Contains(g.buf, []byte("PUB ")) {
		g.once.Do(func() { close(g.holding) })
	}
	g.mu.Unlock()
	g.cond.Broadcast()
}

// end marks the client gone.
func (g *gate) end() {
	g.mu.Lock()
	g.done = true
	g.mu.Unlock()
	g.cond.Broadcast()
}

// pop returns the bytes to forward once the gate is open, in order; ok is false once the client is gone and nothing remains.
func (g *gate) pop() (b []byte, ok bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for (!g.open || len(g.buf) == 0) && !g.done {
		g.cond.Wait()
	}
	if !g.open || len(g.buf) == 0 {
		return nil, false
	}
	b, g.buf = g.buf, nil

	return b, true
}

func held(g *gate) bool {
	select {
	case <-g.holding:
		return true
	default:
		return false
	}
}

// The gate signals only once the bytes it holds include a publish frame, however the reads split them,
// and forwards everything in order once opened.
func TestGateWaitsForThePublishFrame(t *testing.T) {
	t.Parallel()
	g := newGate()
	g.set(false)
	for _, chunk := range []string{"SUB _INBOX.a 1\r\n", "PU", "B tk.T1.x _INBOX.a.1 0\r\n\r\n"} {
		if held(g) {
			t.Fatalf("holding before %q", chunk)
		}
		g.push([]byte(chunk))
	}
	if !held(g) {
		t.Fatal("not holding once the publish frame arrived")
	}
	got := make(chan []byte)
	go func() {
		b, _ := g.pop()
		got <- b
	}()
	g.set(true)
	if b := <-got; string(b) != "SUB _INBOX.a 1\r\nPUB tk.T1.x _INBOX.a.1 0\r\n\r\n" {
		t.Errorf("forwarded %q, want every held byte in order", b)
	}
}

// proxy listens for one client and relays it to the server at url, its client-to-server bytes through g.
func proxy(t *testing.T, url string, g *gate) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	server := strings.TrimPrefix(url, "nats://")
	go func() {
		client, err := l.Accept()
		if err != nil {
			return
		}
		up, err := net.Dial("tcp", server)
		if err != nil {
			_ = client.Close()
			return
		}
		go func() { _, _ = io.Copy(client, up) }()
		go func() {
			defer g.end()
			buf := make([]byte, 32<<10)
			for {
				n, err := client.Read(buf)
				if n > 0 {
					g.push(buf[:n])
				}
				if err != nil {
					return
				}
			}
		}()
		for {
			b, ok := g.pop()
			if !ok {
				_ = up.Close()
				return
			}
			if _, err := up.Write(b); err != nil {
				return
			}
		}
	}()

	return "nats://" + l.Addr().String()
}

// Checklist 4: a publish sent before capture terminate's fresh Info and accepted after it carries a sequence above the cut-off,
// so the order covers it not, and it is handled as new traffic.
func TestPublishAcceptedAfterTheCutOffRead(t *testing.T) {
	t.Parallel()
	catalogtest.Engines(t, func(t *testing.T, c *catalog.Catalog) {
		ctx := t.Context()
		srv := testbus.StartServer(t, testbus.Options{})
		nc, err := nats.Connect(srv.URL())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(nc.Close)
		js, err := jetstream.New(nc)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := bus.Ensure(ctx, js, cfg); err != nil {
			t.Fatal(err)
		}
		a := &admin.Admin{Catalog: c, Bus: js, Config: cfg, Actor: "op"}
		if _, err := js.Publish(ctx, "tk.T1.x", nil); err != nil {
			t.Fatal(err)
		}

		g := newGate()
		late, err := nats.Connect(proxy(t, srv.URL(), g))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(late.Close)
		ljs, err := jetstream.New(late)
		if err != nil {
			t.Fatal(err)
		}
		g.set(false)
		acked := make(chan *jetstream.PubAck, 1)
		go func() {
			ack, err := ljs.Publish(ctx, "tk.T1.x", nil) // sent now, held on its way to the server
			if err != nil {
				t.Error(err)
			}
			acked <- ack
		}()
		<-g.holding // the publish has left the client and waits on its way
		capture := tracepack.UUID{3}
		res, err := a.CaptureTerminate(ctx, capture)
		if err != nil {
			t.Fatal(err)
		}
		g.set(true)
		ack := <-acked
		show, err := a.CaptureShow(ctx, capture)
		if err != nil || len(show.Orders) != 1 || show.Orders[0].ActionID != res.ActionID {
			t.Fatalf("CaptureShow = %+v, %v", show, err)
		}
		o := show.Orders[0]
		if ack == nil || int64(ack.Sequence) <= o.CutOff { //nolint:gosec // a stream sequence fits
			t.Fatalf("the held publish was accepted at %+v, at or below the cut-off %d", ack, o.CutOff)
		}
		seq := int64(ack.Sequence) //nolint:gosec // a stream sequence fits
		if r, err := c.Resolve(ctx, &identity(capture, 9, o.Incarnation, seq).Version, o.Incarnation, seq); err != nil || r != catalog.Unresolved {
			t.Errorf("the held publish's message = %v, %v; want new traffic", r, err)
		}
	})
}

// survivorAndStray leaves c a survivor, tk-claims/x.6 of hour 1, 70 bytes, and an unattributed object, tk-claims/upload.bin.
func survivorAndStray(t *testing.T, c *catalog.Catalog) {
	t.Helper()
	ctx := t.Context()
	lease, ok, err := c.TakeLease(ctx, "compactor/2", "w", time.Hour)
	if err != nil || !ok {
		t.Fatalf("TakeLease = %v, %v", ok, err)
	}
	if _, err := c.ActivateConfig(ctx, []byte("config")); err != nil {
		t.Fatal(err)
	}
	capture := tracepack.UUID{3}
	d := &catalog.Descriptor{Bytes: []byte("d"), EquipmentID: "T1", RecorderInstanceID: tracepack.UUID{4}, Device: "eqp", OriginNS: 1}
	if _, err := c.Admit(ctx, identity(capture, 0, 1, 1), d); err != nil {
		t.Fatal(err)
	}
	parked := identity(capture, 6, 1, 6)
	if _, err := c.BeginParking(ctx, parked, "claim-conflict", "tk-claims/x.6", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AdvanceParked(ctx, &parked.Version); err != nil {
		t.Fatal(err)
	}
	objs := []catalog.Listed{
		{Key: "tk-claims/x.6", Size: 70, Attr: &catalog.ClaimObject{Capture: capture, Seq: 6, Hour: 1}},
		{Key: "tk-claims/upload.bin", Size: 3},
	}
	if _, err := c.RecordListing(ctx, lease, objs, 5); err != nil {
		t.Fatal(err)
	}
	now := int64(3 * time.Hour)
	if _, err := c.RecordRetention(ctx, lease, time.Hour, time.Hour, now); err != nil {
		t.Fatal(err)
	}
	if ev, err := c.EvictHour(ctx, lease, catalog.Scope{Capture: capture, Hour: 1}, now); err != nil || ev.Survivors != 1 {
		t.Fatalf("EvictHour = %+v, %v", ev, err)
	}
}

// object list shows the survivors an eviction kept, with their evicted hour and size, and the unattributed objects.
func TestObjectList(t *testing.T) {
	t.Parallel()
	catalogtest.Engines(t, func(t *testing.T, c *catalog.Catalog) {
		ctx := t.Context()
		a, _, _ := setup(t, c)
		survivorAndStray(t, c)
		got, err := a.ObjectList(ctx, true, false)
		if err != nil || len(got.Survivors) != 1 || len(got.Unattributed) != 0 {
			t.Fatalf("object list --survivors = %+v, %v", got, err)
		}
		if s := got.Survivors[0]; s.Key != "tk-claims/x.6" || s.Size != 70 || s.EvictedHour == nil || *s.EvictedHour != 1 {
			t.Errorf("survivor = %+v, want its key, size and evicted hour", s)
		}
		got, err = a.ObjectList(ctx, false, true)
		if err != nil || len(got.Survivors) != 0 || len(got.Unattributed) != 1 || got.Unattributed[0].Key != "tk-claims/upload.bin" {
			t.Errorf("object list --unattributed = %+v, %v", got, err)
		}
		if got, err = a.ObjectList(ctx, false, false); err != nil || len(got.Survivors) != 1 || len(got.Unattributed) != 1 {
			t.Errorf("object list = %+v, %v, want both", got, err)
		}
	})
}

// status lists the pending captures by id first, then each piece of equipment with its open captures, deferred versions
// and the backlog on its subjects, and the stream's whole backlog; deferred list groups what waits by capture and reason.
func TestStatusAndDeferredList(t *testing.T) {
	t.Parallel()
	catalogtest.Engines(t, func(t *testing.T, c *catalog.Catalog) {
		ctx := t.Context()
		a, js, _ := setup(t, c)
		admittedCapture := tracepack.UUID{9}
		if _, err := c.ActivateConfig(ctx, []byte("config")); err != nil {
			t.Fatal(err)
		}
		d := &catalog.Descriptor{Bytes: []byte("d"), EquipmentID: "T1", RecorderInstanceID: tracepack.UUID{4}, Device: "eqp", OriginNS: 1}
		if _, err := c.Admit(ctx, identity(admittedCapture, 0, 1, 1), d); err != nil {
			t.Fatal(err)
		}
		pending := tracepack.UUID{8}
		if _, err := c.BeginParking(ctx, identity(pending, 1, 1, 2), "unknown-capture", "", 0); err != nil {
			t.Fatal(err)
		}
		t1, err := tpbus.Subject("tk", "T1", admittedCapture)
		if err != nil {
			t.Fatal(err)
		}
		t2, err := tpbus.Subject("tk", "T2", tracepack.UUID{7})
		if err != nil {
			t.Fatal(err)
		}
		for _, subject := range []string{t1, t1, t2} {
			if _, err := js.Publish(ctx, subject, nil); err != nil {
				t.Fatal(err)
			}
		}
		st, err := a.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(st.Pending) != 1 || st.Pending[0].Capture != pending.String() {
			t.Errorf("pending = %+v", st.Pending)
		}
		if len(st.Equipment) != 1 || st.Equipment[0].EquipmentID != "T1" || st.Equipment[0].OpenCaptures != 1 || st.Equipment[0].Backlog != 2 {
			t.Errorf("equipment = %+v, want T1 with its open capture and two messages of backlog", st.Equipment)
		}
		if st.BacklogMessages != 3 || st.BacklogBytes == 0 {
			t.Errorf("the stream's backlog = %d messages, %d bytes; want all three", st.BacklogMessages, st.BacklogBytes)
		}
	})
}

// deferred list groups what waits by capture and reason, and --capture names one capture.
func TestDeferredListByCapture(t *testing.T) {
	t.Parallel()
	catalogtest.Engines(t, func(t *testing.T, c *catalog.Catalog) {
		ctx := t.Context()
		a, _, _ := setup(t, c)
		pending := tracepack.UUID{8}
		if _, err := c.BeginParking(ctx, identity(pending, 1, 1, 2), "unknown-capture", "", 0); err != nil {
			t.Fatal(err)
		}
		other := tracepack.UUID{6}
		if _, err := c.BeginParking(ctx, identity(other, 1, 1, 3), "unknown-capture", "", 0); err != nil {
			t.Fatal(err)
		}
		groups, err := a.DeferredList(ctx, nil)
		if err != nil || len(groups) != 2 {
			t.Errorf("DeferredList = %+v, %v; want a group per pending capture", groups, err)
		}
		// The words tracekeep admin takes, --capture naming one capture.
		out, err := admin.Run(ctx, a, []string{"deferred", "list", "--capture", pending.String()})
		only, ok := out.([]admin.Deferred)
		if err != nil || !ok || len(only) != 1 || only[0].Capture != pending.String() || only[0].Reason != "unknown-capture" || only[0].Count != 1 {
			t.Errorf("deferred list --capture = %+v, %v", out, err)
		}
	})
}

// Every command is audited: one that only reads by a row its run writes, naming the actor and the words,
// and a read whose row cannot be written answers nothing.
func TestReadCommandsAudited(t *testing.T) {
	t.Parallel()
	catalogtest.Engines(t, func(t *testing.T, c *catalog.Catalog) {
		ctx := t.Context()
		a, _, _ := setup(t, c)
		a.Actor = "reader-op"
		capture := tracepack.UUID{0x33}
		if _, err := c.BeginParking(ctx, identity(capture, 1, 1, 1), "unknown-capture", "", 0); err != nil { // a capture to show
			t.Fatal(err)
		}
		for _, words := range [][]string{
			{"status"}, {"deferred", "list"}, {"parked", "list"}, {"object", "list"}, {"capture", "show", capture.String()},
		} {
			if _, err := admin.Run(ctx, a, words); err != nil {
				t.Fatalf("%v: %v", words, err)
			}
		}
		rows, err := c.AuditByActor(ctx, "reader-op")
		if err != nil || len(rows) != 5 {
			t.Fatalf("audit = %+v, %v; want a row per read", rows, err)
		}
		if last := rows[4]; last.Action != "capture show" || last.Capture == nil || *last.Capture != capture || !strings.Contains(last.Detail, capture.String()) {
			t.Errorf("capture show's row = %+v", last)
		}
		// The audit row cannot be written while the read still works: on SQLite with the writer's pool closed,
		// on MariaDB, whose pools are one, with an actor too long for its column.
		if c.Engine() == catalog.EngineSQLite {
			write, _ := c.Pools()
			if err := write.Close(); err != nil {
				t.Fatal(err)
			}
		} else {
			a.Actor = strings.Repeat("x", 300)
		}
		if out, err := admin.Run(ctx, a, []string{"parked", "list"}); err == nil || !strings.Contains(err.Error(), "audit") || out != nil {
			t.Errorf("parked list with its audit row refused = %v, %v; want the audit's error and no answer", out, err)
		}
		if _, err := admin.Run(ctx, a, []string{"parked list"}); !errors.Is(err, admin.ErrUsage) {
			t.Errorf("parked list as one word = %v, want a usage error", err)
		}
	})
}

// scan ordering reads every equipment's wire captures, or one's, reports a pack it cannot read with its capture, and is audited;
// its arguments are checked before anything is read, and its refusals never quote them.
func TestScanOrderingThroughRun(t *testing.T) {
	t.Parallel()
	catalogtest.Engines(t, func(t *testing.T, c *catalog.Catalog) {
		ctx := t.Context()
		ids := catalogtest.SeedFleet(t, c, 2, 1, 1) // segments registered, their objects never put: each read finds them gone
		a := &admin.Admin{Catalog: c, Actor: "scan-op", Records: &records.Reader{Catalog: c, Store: store.NewMem(), MaxReaders: 16}}
		from := time.Unix(0, catalogtest.FleetOrigin).UTC()
		window := []string{"scan", "ordering", from.Format(time.RFC3339), from.Add(time.Hour).Format(time.RFC3339)}
		out, err := admin.Run(ctx, a, window)
		scan, ok := out.(admin.OrderingScan)
		if err != nil || !ok || scan.Captures != 2 || len(scan.Rows) != 0 || len(scan.Incomplete) != 2 ||
			scan.Incomplete[0].Capture != ids[0] || scan.Incomplete[0].Reason != records.ReasonGone {
			t.Fatalf("scan = %+v, %v; want two captures, each's hour gone", out, err)
		}
		out, err = admin.Run(ctx, a, append(window, "--equipment", catalogtest.FleetEquipment(1)))
		if scan, ok := out.(admin.OrderingScan); err != nil || !ok || scan.Captures != 1 || scan.Incomplete[0].Capture != ids[1] {
			t.Errorf("one equipment's scan = %+v, %v; want its capture alone", out, err)
		}
		if rows, err := c.AuditByActor(ctx, "scan-op"); err != nil || len(rows) != 2 || rows[0].Action != "scan ordering" {
			t.Errorf("audit = %+v, %v; want a row per scan", rows, err)
		}
		const secret = "operator-typed-secret"
		for _, words := range [][]string{
			{"scan", "ordering"},
			{"scan", "ordering", secret, window[3]},
			{"scan", "ordering", window[3], window[2]},
			{"scan", "ordering", window[2], window[3], "--equipment"},
			{"scan", "ordering", window[2], window[3], "--equipment", ""},
			{"scan", "ordering", window[2], window[3], "--device", secret},
		} {
			if _, err := admin.Run(ctx, a, words); !errors.Is(err, admin.ErrUsage) || strings.Contains(err.Error(), secret) {
				t.Errorf("%q = %v, want a usage error quoting none of it", words, err)
			}
		}
		a.Records = nil
		if _, err := admin.Run(ctx, a, window); err == nil || errors.Is(err, admin.ErrUsage) {
			t.Errorf("a scan without a records reader = %v, want refused", err)
		}
	})
}

// wireFrame is an HSMS data frame of session 1, stream 1 and function f, its System Bytes sb, with the W-bit when w.
func wireFrame(seq uint64, ts int64, dir tracepack.Dir, f byte, w bool, sb byte) tracepack.Record {
	s := byte(1)
	if w {
		s |= 0x80
	}
	r := tracepack.Record{
		Seq: seq, TSUTCNs: ts, Kind: tracepack.KindData, Dir: dir, Fidelity: tracepack.FidelityWireExact,
		Payload: []byte{0, 0, 0, 10, 0, 1, s, f, 0, 0, 0, 0, 0, sb},
	}
	r.SetCapturedFieldValidity()

	return r
}

// A pack written and registered as ingest would is read back and classified:
// a primary marked after its own reply is reply-first, a marked primary after another exchange is another cause.
func TestScanOrderingReadsAPack(t *testing.T) {
	t.Parallel()
	catalogtest.Engines(t, func(t *testing.T, c *catalog.Catalog) {
		ctx := t.Context()
		id := catalogtest.SeedFleet(t, c, 1, 1, 0)[0]
		at := catalogtest.FleetOrigin
		h2e, e2h := tracepack.DirHostToEquipment, tracepack.DirEquipmentToHost
		recs := []tracepack.Record{
			wireFrame(0, at+50, e2h, 2, false, 7), // S1F2 read before its S1F1's write returned, by the monotonic clock; the wall clock stepped
			wireFrame(1, at+100, h2e, 1, true, 7),
			wireFrame(2, at+300, e2h, 2, false, 8),
			wireFrame(3, at+250, h2e, 1, true, 9), // marked, but the reply before it is another exchange's
			wireFrame(4, at+400, e2h, 2, false, 9),
		}
		recs[0].MonoNs, recs[0].MonoPresent, recs[1].MonoNs, recs[1].MonoPresent = 150, true, 100, true
		recs[1].Quality, recs[3].Quality = tracepack.QualityOrderingUncertain, tracepack.QualityOrderingUncertain
		origin, mono, tolerance, interval, name := at, int64(0), uint64(time.Second), uint64(5*time.Minute), "eqp"
		hour := at / int64(time.Hour)
		m := &tracepack.PackMeta{
			EquipmentID: catalogtest.FleetEquipment(0), Transport: tracepack.TransportHSMSSS, CaptureMethod: tracepack.CaptureMethodRawStream,
			Vantage: tracepack.VantageHost, Recorder: "test", Writer: "test", TimeSource: tracepack.TimeSourceCaptureClock,
			CaptureOriginUTCNs: &origin, CaptureOriginMonoNs: &mono, ClockStepToleranceNs: &tolerance,
			LifecycleCoverage: tracepack.LifecycleCoverageSubscribed, QualityEvaluated: true,
			RecorderInstanceID: tracepack.UUID{9}, RecorderInstanceName: &name,
			PackRole: tracepack.PackRoleSegment, PeriodStart: hour * int64(time.Hour), PeriodEnd: (hour + 1) * int64(time.Hour),
			FlushIntervalNs: &interval, ScopeGeneration: new(uint64),
		}
		pack := tracepack.UUID{0xb1}
		var buf bytes.Buffer
		tw, err := tracepack.NewWriter(&buf, tracepack.WriterOptions{Meta: m, Facts: tracepack.PackFacts{DurableRecorder: true}, PackID: pack, CaptureID: id})
		if err != nil {
			t.Fatal(err)
		}
		for i := range recs {
			if err := tw.Append(&recs[i]); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := tw.Close(); err != nil {
			t.Fatal(err)
		}
		st := store.NewMem()
		p := &catalog.Pack{
			ID: pack, Capture: id, EquipmentID: m.EquipmentID, Hour: hour, Role: catalog.RoleSegment, Key: "staging/" + pack.String(),
			Size: int64(buf.Len()), FormatMinor: 1, Ranges: []catalog.Range{{SeqFrom: 0, SeqTo: 4, TSFrom: at + 50, TSTo: at + 400}},
		}
		if err := st.Put(ctx, p.Key, bytes.NewReader(buf.Bytes()), p.Size); err != nil {
			t.Fatal(err)
		}
		if _, err := c.RegisterPack(ctx, p, catalog.Registration{Evidence: &catalog.Evidence{}}); err != nil {
			t.Fatal(err)
		}
		a := &admin.Admin{Catalog: c, Actor: "scan-op", Records: &records.Reader{Catalog: c, Store: st, MaxReaders: 16}}
		from := time.Unix(0, at).UTC()
		scan, err := a.ScanOrdering(ctx, "", from, from.Add(time.Hour))
		want := admin.OrderingRow{EquipmentID: m.EquipmentID, Hour: from, Primaries: 2, Marked: 2, ReplyFirst: 1, Other: 1}
		if err != nil || scan.Captures != 1 || len(scan.Incomplete) != 0 || len(scan.Rows) != 1 || scan.Rows[0] != want {
			t.Errorf("scan = %+v, %v; want one row %+v", scan, err, want)
		}
	})
}
