package records

import (
	"testing"

	"github.com/arloliu/go-secs/tracepack"
)

// A system bytes predicate admits a record only when its header carries them available and equal:
// never one whose system bytes are unavailable, an unobserved one, or a record without an HSMS header, the close record among them.
func TestAdmitsBySystemBytes(t *testing.T) {
	t.Parallel()
	sb := [4]byte{0, 0, 0, 7}
	q := Query{SystemBytes: &sb}
	framed := func(seq uint64, kind tracepack.Kind, bytes [4]byte, available tracepack.FieldValidity) *Record {
		r := &Record{Record: tracepack.Record{Seq: seq, Kind: kind}, Header: tracepack.HSMSHeader{SystemBytes: bytes, Available: available}}
		r.HasHeader = available != 0

		return r
	}
	all := tracepack.FieldValidityStreamAndW | tracepack.FieldValidityFunction | tracepack.FieldValiditySystemBytes
	unobserved := framed(4, tracepack.KindData, sb, all)
	unobserved.Unobserved = true
	for name, tc := range map[string]struct {
		rec  *Record
		want bool
	}{
		"a data record carrying them":              {framed(1, tracepack.KindData, sb, all), true},
		"a control record carrying them":           {framed(2, tracepack.KindControl, sb, tracepack.FieldValiditySystemBytes), true},
		"other system bytes":                       {framed(3, tracepack.KindData, [4]byte{0, 0, 0, 8}, all), false},
		"an unobserved record":                     {unobserved, false},
		"system bytes not available":               {framed(5, tracepack.KindData, sb, all&^tracepack.FieldValiditySystemBytes), false},
		"a transport event, no header":             {framed(6, tracepack.KindTransportEvent, [4]byte{}, 0), false},
		"the close record, no header":              {framed(Sentinel, tracepack.KindAnnotation, [4]byte{}, 0), false},
		"zero bytes asked of a record without any": {framed(7, tracepack.KindAnnotation, [4]byte{}, 0), false},
	} {
		q := q
		if name == "zero bytes asked of a record without any" {
			q.SystemBytes = &[4]byte{}
		}
		if got := q.admits(tc.rec); got != tc.want {
			t.Errorf("%s: admits = %v, want %v", name, got, tc.want)
		}
	}
}
