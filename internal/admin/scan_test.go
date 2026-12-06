package admin

import (
	"errors"
	"testing"
	"time"

	"github.com/arloliu/go-secs/tracepack"
	"github.com/arloliu/tracekeep/internal/records"
)

const scanHour = int64(495_000)

// msg is a data record of seq in scanHour at ts, its header's W-bit and System Bytes sb on session 1.
func msg(seq uint64, ts int64, dir tracepack.Dir, w bool, sb byte, marked bool) records.Record {
	r := records.Record{Hour: scanHour, HasHeader: true}
	r.Seq, r.TSUTCNs, r.Kind, r.Dir = seq, scanHour*int64(time.Hour)+ts, tracepack.KindData, dir
	r.Header = tracepack.HSMSHeader{SessionID: 1, Stream: 1, Function: 1, W: w, SystemBytes: [4]byte{0, 0, 0, sb}}
	if !w {
		r.Header.Function = 2
	}
	if marked {
		r.Quality = tracepack.QualityOrderingUncertain
	}

	return r
}

// primary is a marked W-bit primary of System Bytes 7.
func primary(seq uint64, ts int64) records.Record {
	return msg(seq, ts, tracepack.DirHostToEquipment, true, 7, true)
}

func reply(seq uint64, ts int64, sb byte) records.Record {
	return msg(seq, ts, tracepack.DirEquipmentToHost, false, sb, false)
}

func scanOf(t *testing.T, items ...any) OrderingRow {
	t.Helper()
	scan := &OrderingScan{}
	s := &orderingSink{scan: scan, equipment: "T1"}
	for _, it := range items {
		var err error
		switch v := it.(type) {
		case records.Record:
			err = s.Versions([]records.Record{v})
		case records.Incomplete:
			err = s.Incomplete(v)
		default:
			t.Fatalf("item %T", it)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(scan.Rows) != 1 {
		t.Fatalf("rows %+v, want one", scan.Rows)
	}

	return scan.Rows[0]
}

// A marked primary just after its own reply, timed not before it, is reply-first; any other marked record is another cause.
func TestScanOrderingClassifies(t *testing.T) {
	t.Parallel()
	monoAfter := primary(2, 300)
	monoAfter.MonoNs, monoAfter.MonoPresent = 100, true
	monoReply := reply(1, 200, 7) // its wall time before the primary's, its monotonic time after
	monoReply.MonoNs, monoReply.MonoPresent = 150, true
	event := records.Record{Hour: scanHour}
	event.Seq, event.Kind, event.Dir = 2, tracepack.KindTransportEvent, tracepack.DirLocal
	otherSession := reply(1, 200, 7)
	otherSession.Header.SessionID = 2
	otherStream := reply(1, 200, 7)
	otherStream.Header.Stream = 6
	inboundPrimary := msg(1, 200, tracepack.DirEquipmentToHost, true, 7, false) // the equipment's own primary, its System Bytes alike
	for _, tc := range []struct {
		name               string
		items              []any
		replyFirst, others uint64
	}{
		{"its reply just before", []any{reply(1, 200, 7), primary(2, 100)}, 1, 0},
		{"its reply at its time", []any{reply(1, 100, 7), primary(2, 100)}, 1, 0},
		{"another System Bytes before", []any{reply(1, 200, 8), primary(2, 100)}, 0, 1},
		{"another session before", []any{otherSession, primary(2, 100)}, 0, 1},
		{"another stream before", []any{otherStream, primary(2, 100)}, 0, 1},
		{"an inbound primary before", []any{inboundPrimary, primary(2, 100)}, 0, 1},
		{"a record between", []any{reply(1, 200, 7), event, primary(3, 100)}, 0, 1},
		{"a seq gap between", []any{reply(1, 200, 7), primary(3, 100)}, 0, 1},
		{"its reply timed before it", []any{reply(1, 50, 7), primary(2, 100)}, 0, 1},
		{"the monotonic clock decides", []any{monoReply, monoAfter}, 1, 0},
		{"an unread part between", []any{reply(1, 200, 7), records.Incomplete{Hour: scanHour, Reason: records.ReasonCorrupt}, primary(2, 100)}, 0, 1},
		{"a marked reply", []any{primary(1, 100), msg(2, 50, tracepack.DirEquipmentToHost, false, 7, true)}, 0, 2},
	} {
		row := scanOf(t, tc.items...)
		if row.ReplyFirst != tc.replyFirst || row.Other != tc.others || row.Marked != tc.replyFirst+tc.others {
			t.Errorf("%s: %+v, want %d reply-first and %d other", tc.name, row, tc.replyFirst, tc.others)
		}
	}
}

// Rows are one an equipment's hour, primaries the host's W-bit data records; an unread part is named with its capture and hour.
func TestScanOrderingRows(t *testing.T) {
	t.Parallel()
	scan := &OrderingScan{}
	capture := tracepack.UUID{0xa1}
	later := reply(3, 0, 9)
	later.Hour++
	seq := uint64(4)
	for _, s := range []*orderingSink{{scan: scan, capture: capture, equipment: "T1"}, {scan: scan, capture: tracepack.UUID{0xa2}, equipment: "T1"}} {
		for _, r := range []records.Record{reply(1, 200, 7), primary(2, 100), later} {
			if err := s.Versions([]records.Record{r}); err != nil {
				t.Fatal(err)
			}
		}
	}
	s := &orderingSink{scan: scan, capture: capture, equipment: "T2"}
	if err := s.Incomplete(records.Incomplete{Hour: scanHour, Reason: records.ReasonGone, SeqFrom: &seq, SeqTo: &seq}); err != nil {
		t.Fatal(err)
	}
	at := time.Unix(0, scanHour*int64(time.Hour)).UTC()
	want := []OrderingRow{
		{EquipmentID: "T1", Hour: at, Primaries: 2, Marked: 2, ReplyFirst: 2},
		{EquipmentID: "T1", Hour: at.Add(time.Hour)},
	}
	if len(scan.Rows) != len(want) || scan.Rows[0] != want[0] || scan.Rows[1] != want[1] {
		t.Errorf("rows %+v, want %+v", scan.Rows, want)
	}
	if in := scan.Incomplete; len(in) != 1 || in[0].Capture != capture || !in[0].Hour.Equal(at) || in[0].Reason != records.ReasonGone || *in[0].SeqFrom != 4 {
		t.Errorf("incomplete %+v, want the gone part of hour %v", in, at)
	}
}

// A later capture's hour that an earlier capture of the equipment lacks is sorted into its place.
func TestScanOrderingSortsRows(t *testing.T) {
	t.Parallel()
	scan := &OrderingScan{}
	at := func(r records.Record, hours int64) records.Record { r.Hour += hours; return r }
	for i, hours := range [][]int64{{0, 2}, {1}} {
		s := &orderingSink{scan: scan, capture: tracepack.UUID{byte(i)}, equipment: "T1"}
		for _, h := range hours {
			if err := s.Versions([]records.Record{at(reply(1, 0, 7), h)}); err != nil {
				t.Fatal(err)
			}
		}
	}
	scan.sortRows()
	if len(scan.Rows) != 3 {
		t.Fatalf("rows %+v, want three", scan.Rows)
	}
	for i, r := range scan.Rows {
		if want := time.Unix(0, (scanHour+int64(i))*int64(time.Hour)).UTC(); !r.Hour.Equal(want) {
			t.Errorf("row %d is hour %v, want %v", i, r.Hour, want)
		}
	}
}

// Without a records reader, as in the api process, scan ordering is refused before it reads anything.
func TestScanOrderingRefusedWithoutRecords(t *testing.T) {
	t.Parallel()
	if _, err := (&Admin{}).ScanOrdering(t.Context(), "", time.Unix(0, 0), time.Unix(1, 0)); !errors.Is(err, errNoRecords) {
		t.Errorf("scan = %v, want errNoRecords", err)
	}
}
