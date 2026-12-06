package admin

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/arloliu/go-secs/tracepack"
	"github.com/arloliu/tracekeep/internal/records"
)

// errNoRecords refuses scan ordering where the admin reads no packs: the api process, whose callers wait at most 30 s.
var errNoRecords = errors.New("admin: scan ordering reads packs and runs only where the catalog opens directly")

// OrderingScan is scan ordering: the records marked ordering-uncertain over a window, each told a reply-first inversion or another cause (T-75).
type OrderingScan struct {
	From, To time.Time
	// Captures counts the captures read: every equipment's, or one's, but a log capture's.
	Captures int
	// Rows are one per equipment and hour holding a record, by equipment and hour.
	Rows []OrderingRow
	// Incomplete names what the scan could not read; a row's counts leave it out.
	Incomplete []ScanIncomplete
}

// OrderingRow counts one equipment's hour.
type OrderingRow struct {
	EquipmentID string
	Hour        time.Time
	// Primaries counts the data primaries the host sent with the W-bit, the only records a reply can precede.
	Primaries uint64
	// Marked counts the records marked ordering-uncertain; ReplyFirst those that are such a primary whose own reply is the record just before it,
	// and Other the rest, Marked being their sum.
	Marked, ReplyFirst, Other uint64
}

// ScanIncomplete is a capture's part the scan could not read.
type ScanIncomplete struct {
	Capture        tracepack.UUID
	Hour           time.Time
	Reason         string
	SeqFrom, SeqTo *uint64
}

// orderingSink classifies one capture's records as they come, in seq order within each hour.
type orderingSink struct {
	scan      *OrderingScan
	capture   tracepack.UUID
	equipment string
	prev      *records.Record
}

// ScanOrdering is scan ordering: every wire capture of equipment, or of every equipment when it is empty, read over [from, to).
// A primary is reply-first when the record of the seq just below it is an inbound reply, without the W-bit, of its session, stream and System Bytes,
// timed not before it, by the monotonic clock when both carry it.
// Hours are read in order and seqs within each, so a pair whose two records fall in different hours counts as Other.
func (a *Admin) ScanOrdering(ctx context.Context, equipment string, from, to time.Time) (OrderingScan, error) {
	if a.Records == nil {
		return OrderingScan{}, errNoRecords
	}
	caps, err := a.Catalog.WireCaptures(ctx, equipment, from.UnixNano(), to.UnixNano())
	if err != nil {
		return OrderingScan{}, err
	}
	out := OrderingScan{From: from.UTC(), To: to.UTC(), Captures: len(caps)}
	for _, c := range caps {
		s := &orderingSink{scan: &out, capture: c.ID, equipment: c.EquipmentID}
		if err := a.Records.Read(ctx, &records.Query{Capture: c.ID, From: from.UnixNano(), To: to.UnixNano()}, s); err != nil {
			return OrderingScan{}, fmt.Errorf("admin: scan ordering of capture %s: %w", c.ID, err)
		}
	}

	out.sortRows()

	return out, nil
}

// sortRows orders the rows by equipment and hour: a capture of an equipment may hold an hour its earlier captures did not, appended last.
func (s *OrderingScan) sortRows() {
	slices.SortStableFunc(s.Rows, func(x, y OrderingRow) int {
		return cmp.Or(strings.Compare(x.EquipmentID, y.EquipmentID), x.Hour.Compare(y.Hour))
	})
}

func (s *orderingSink) Versions(rs []records.Record) error {
	rec := &rs[0] // a conflict's versions share the seq, its header and its time are the first's
	row := s.row(rec.Hour)
	if rec.Kind == tracepack.KindData && rec.HasHeader && rec.Header.W && rec.Dir == tracepack.DirHostToEquipment {
		row.Primaries++
	}
	if rec.Quality.HasAny(tracepack.QualityOrderingUncertain) {
		row.Marked++
		if replyFirst(s.prev, rec) {
			row.ReplyFirst++
		} else {
			row.Other++
		}
	}
	s.prev = rec

	return nil
}

func (s *orderingSink) Incomplete(in records.Incomplete) error {
	s.scan.Incomplete = append(s.scan.Incomplete, ScanIncomplete{
		Capture: s.capture, Hour: time.Unix(0, in.Hour*int64(time.Hour)).UTC(), Reason: in.Reason, SeqFrom: in.SeqFrom, SeqTo: in.SeqTo,
	})
	s.prev = nil // what follows is not just after what came before

	return nil
}

// row is the equipment's row of hour, found among the equipment's rows, which are the scan's last since captures are read by equipment.
func (s *orderingSink) row(hour int64) *OrderingRow {
	at := time.Unix(0, hour*int64(time.Hour)).UTC()
	rows := s.scan.Rows
	for i := len(rows) - 1; i >= 0 && rows[i].EquipmentID == s.equipment; i-- {
		if rows[i].Hour.Equal(at) {
			return &rows[i]
		}
	}
	s.scan.Rows = append(s.scan.Rows, OrderingRow{EquipmentID: s.equipment, Hour: at})

	return &s.scan.Rows[len(s.scan.Rows)-1]
}

// replyFirst reports whether p is an outbound W-bit data primary whose own reply is prev, the record of the seq just below it, timed not before it.
func replyFirst(prev, p *records.Record) bool {
	if prev == nil || prev.Seq+1 != p.Seq || p.Kind != tracepack.KindData || !p.HasHeader || !p.Header.W || p.Dir != tracepack.DirHostToEquipment {
		return false
	}
	// A reply: inbound data without the W-bit, of the primary's session, stream and System Bytes.
	if prev.Kind != tracepack.KindData || !prev.HasHeader || prev.Dir != tracepack.DirEquipmentToHost || prev.Header.W ||
		prev.Header.SessionID != p.Header.SessionID || prev.Header.Stream != p.Header.Stream || prev.Header.SystemBytes != p.Header.SystemBytes {
		return false
	}
	if prev.MonoPresent && p.MonoPresent { // both from the capture's monotonic origin
		return prev.MonoNs >= p.MonoNs
	}

	return prev.TSUTCNs >= p.TSUTCNs
}
