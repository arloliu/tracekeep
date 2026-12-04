package api

import (
	"archive/tar"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/arloliu/go-secs/tracepack"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/arloliu/tracekeep/internal/catalog"
	"github.com/arloliu/tracekeep/internal/records"
	"github.com/arloliu/tracekeep/internal/store"
	tkv1 "github.com/arloliu/tracekeep/proto/tracekeep/v1"
)

// ExportBounds bound an export job (api.md §10.1 *Exports*); zero fields take the defaults.
type ExportBounds struct {
	// MaxHours bounds a job's window (default 744); MaxPacks and MaxBytes the packs and object bytes it exports (10,000, 10 GiB);
	// MaxBundleBytes its work directory (32 GiB).
	MaxHours       int
	MaxPacks       int
	MaxBytes       int64
	MaxBundleBytes int64
}

func (b ExportBounds) withDefaults() ExportBounds {
	return ExportBounds{
		MaxHours: cmp.Or(b.MaxHours, 744), MaxPacks: cmp.Or(b.MaxPacks, 10000),
		MaxBytes: cmp.Or(b.MaxBytes, int64(10)<<30), MaxBundleBytes: cmp.Or(b.MaxBundleBytes, int64(32)<<30),
	}
}

// errNoHour answers an hour that holds nothing to name.
var errNoHour = errors.New("an hour without a scope")

// errBounds fails a job whose bundle passes its bounds.
var errBounds = errors.New("the export passes its bounds")

// errWorkFile is a failure of the attempt's own work files, which fails the attempt as a store's does, never a pack's (api.md §10.1 *Exports*).
var errWorkFile = errors.New("the export's work file failed")

// workFile is an export attempt's work file, as os.Create returns it.
type workFile interface {
	io.Writer
	io.Seeker
	Sync() error
	Close() error
}

// create creates the attempt's work file at path.
func (s *Server) create(path string) (workFile, error) {
	if s.createWork != nil {
		return s.createWork(path)
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}

	return f, nil
}

// workFailed marks err a failure of the attempt's work files, its cause kept without the path it names;
// a bound passed and an error already marked are returned as they are.
func workFailed(err error) error {
	if errors.Is(err, errBounds) || errors.Is(err, errWorkFile) {
		return err
	}
	var pe *fs.PathError
	if errors.As(err, &pe) {
		err = pe.Err
	}

	return fmt.Errorf("%w: %w", errWorkFile, err)
}

// exportRequest is a job's request as its row keeps it.
type exportRequest struct {
	Selector exportSelector `json:"selector"`
	Kind     string         `json:"kind"`
	// Filter is a filtered export's predicates as requested; nil for a canonical one.
	Filter *exportFilter `json:"filter,omitempty"`
}

// exportFilter is a filtered export's record predicates, QueryRecords' without its seq range (api.md §10.1 *Exports*, T-77).
type exportFilter struct {
	Messages               []string `json:"messages,omitempty"`
	Direction              string   `json:"direction,omitempty"`
	Kinds                  []string `json:"kinds,omitempty"`
	IncludeTransportEvents bool     `json:"include_transport_events,omitempty"`
}

// maxExportMessages bounds a filtered export's messages, each SxF* standing for 256 pairs of tracepack's filter.
const maxExportMessages = 64

// errRequest marks a job's stored request that does not parse, which no attempt can export.
var errRequest = errors.New("the request does not parse")

// exportFilterOf checks m's kind and predicates: a canonical export takes none, and a filtered one's are checked as QueryRecords checks them.
func exportFilterOf(m *tkv1.StartExportRequest) (*exportFilter, error) {
	f := &exportFilter{Messages: m.GetMessages(), Direction: m.GetDirection(), Kinds: m.GetKinds(), IncludeTransportEvents: m.GetIncludeTransportEvents()}
	switch m.GetKind() {
	case "canonical":
		if len(f.Messages) > 0 || f.Direction != "" || len(f.Kinds) > 0 || f.IncludeTransportEvents {
			return nil, invalid("record predicates need kind filtered")
		}

		return nil, nil //nolint:nilnil // a canonical export has no filter
	case "filtered":
		if _, err := f.parse(); err != nil {
			return nil, err
		}

		return f, nil
	default:
		return nil, invalid("kind is not canonical or filtered")
	}
}

// parse is f as the reader's predicates, checked as QueryRecords checks them, its messages at most maxExportMessages.
func (f *exportFilter) parse() (*recordQuery, error) {
	if len(f.Messages) > maxExportMessages {
		return nil, invalid("%d messages, at most %d", len(f.Messages), maxExportMessages)
	}
	q := &recordQuery{}
	err := q.predicates(&tkv1.QueryRecordsRequest{Messages: f.Messages, Direction: f.Direction, Kinds: f.Kinds, IncludeTransportEvents: f.IncludeTransportEvents})

	return q, err
}

// tracepack is f as tracepack's filter, its time range left to each hour (api.md §10.1 *Exports*):
// SxF* becomes the stream's 256 functions, so it matches a record whose function is available, unlike QueryRecords'.
func (f *exportFilter) tracepack() (tracepack.Filter, manifestFilter, error) {
	q, err := f.parse()
	if err != nil {
		return tracepack.Filter{}, manifestFilter{}, err
	}
	tf := tracepack.Filter{Kinds: q.base.Kinds, Dirs: q.base.Dirs}
	mf := manifestFilter{Messages: f.Messages, Direction: f.Direction}
	seen := map[tracepack.SF]bool{}
	add := func(sf tracepack.SF) {
		if !seen[sf] {
			seen[sf] = true
			tf.SF = append(tf.SF, sf)
		}
	}
	for _, m := range q.base.Messages {
		if !m.AnyFunction {
			add(tracepack.SF{Stream: m.Stream, Function: m.Function})
			continue
		}
		for fn := range 256 {
			add(tracepack.SF{Stream: m.Stream, Function: uint8(fn)}) //nolint:gosec // below 256
		}
	}
	for _, k := range q.base.Kinds {
		for name, kind := range kindNames {
			if kind == k {
				mf.Kinds = append(mf.Kinds, name)
			}
		}
	}

	return tf, mf, nil
}

type exportSelector struct {
	EquipmentID string   `json:"equipment_id"`
	Devices     []string `json:"devices,omitempty"`
	Sources     []string `json:"sources,omitempty"`
	Capture     string   `json:"capture_id,omitempty"`
	From        int64    `json:"from"`
	To          int64    `json:"to"`
}

func (r *exportRequest) selector() (catalog.Selector, error) {
	sel := catalog.Selector{EquipmentID: r.Selector.EquipmentID, Devices: r.Selector.Devices, Sources: r.Selector.Sources, From: r.Selector.From, To: r.Selector.To}
	if r.Selector.Capture != "" {
		id, err := tracepack.ParseUUID(r.Selector.Capture)
		if err != nil {
			return catalog.Selector{}, err
		}
		sel.Capture = &id
	}

	return sel, nil
}

// manifest is a bundle's manifest.json.
type manifest struct {
	Kind     string         `json:"kind"`
	Job      string         `json:"job"`
	Selector exportSelector `json:"selector"`
	// Filter is a filtered export's predicates, its kinds resolved; absent from a canonical one.
	Filter        *manifestFilter   `json:"filter,omitempty"`
	BundleBuiltAt string            `json:"bundle_built_at"`
	Note          string            `json:"note"`
	Captures      []manifestCapture `json:"captures"`
}

type manifestCapture struct {
	Capture  json.RawMessage `json:"capture"`
	Withheld bool            `json:"withheld,omitempty"`
	// Completeness is the capture's in the window, read when the bundle reached the capture.
	Completeness json.RawMessage `json:"completeness,omitempty"`
	Hours        []manifestHour  `json:"hours,omitempty"`
}

type manifestHour struct {
	Hour    string         `json:"hour"`
	Evicted bool           `json:"evicted,omitempty"`
	Packs   []manifestPack `json:"packs,omitempty"`
	LeftOut []leftOut      `json:"left_out,omitempty"`
}

// manifestFilter is a filtered export's predicates as its packs were filtered.
type manifestFilter struct {
	Messages  []string `json:"messages,omitempty"`
	Direction string   `json:"direction,omitempty"`
	Kinds     []string `json:"kinds"`
}

type manifestPack struct {
	PackID      string   `json:"pack_id"`
	Role        string   `json:"role"`
	State       string   `json:"state"`
	FormatMinor int      `json:"format_minor"`
	Schema      string   `json:"schema"`
	File        string   `json:"file"`
	Incomplete  []string `json:"incomplete,omitempty"`
	FooterError string   `json:"footer_error,omitempty"`
}

type leftOut struct {
	PackID string `json:"pack_id"`
	Reason string `json:"reason"`
}

// bundle builds one attempt's bundle under dir.
type bundle struct {
	s      *Server
	bounds ExportBounds
	dir    string
	tar    *tar.Writer
	// exported, bytes and written count what the attempt exported and wrote, retries included.
	exported int
	bytes    int64
	written  int64
	manifest manifest
	// configs decides the attempt's configurations, each once, never shared with another attempt.
	configs configs
	// filter is a filtered export's filter, its time range unset, and from and to its window; nil exports each pack whole.
	filter   *tracepack.Filter
	from, to int64
}

// buildBundle writes job's bundle for req into dir/bundle.tar and returns its path and size.
func (s *Server) buildBundle(ctx context.Context, job tracepack.UUID, req *exportRequest, dir string) (string, int64, error) {
	sel, err := req.selector()
	if err != nil {
		return "", 0, fmt.Errorf("%w: %w", errRequest, err)
	}
	path := filepath.Join(dir, "bundle.tar")
	f, err := s.create(path)
	if err != nil {
		return "", 0, workFailed(err)
	}
	open := true
	defer func() {
		if open {
			_ = f.Close()
		}
	}()
	b := &bundle{
		s: s, bounds: s.Exports.Bounds.withDefaults(), dir: dir, configs: configs{s: s}, from: sel.From, to: sel.To,
		manifest: manifest{
			Kind: "canonical", Job: job.String(), Selector: req.Selector,
			Note: "each pack is exported whole, so a pack's file holds the records of its hour outside the window too",
		},
	}
	if req.Kind == "filtered" {
		f, mf, err := cmp.Or(req.Filter, &exportFilter{}).tracepack()
		if err != nil {
			return "", 0, fmt.Errorf("%w: %w", errRequest, err)
		}
		b.filter, b.manifest.Kind, b.manifest.Filter = &f, "filtered", &mf
		b.manifest.Note = "not canonical: each pack's file holds its header line unchanged and only the records within the window that the filter admits"
	}
	// The tar's own bytes, headers, padding and trailer, count against the work directory's bound as the JSONL's do.
	b.tar = tar.NewWriter(&limited{w: f, b: b})
	caps, err := s.Catalog.ListCaptures(ctx, sel, s.QuietPeriod)
	if err != nil {
		return "", 0, err
	}
	slices.SortFunc(caps, func(a, b catalog.CaptureInfo) int {
		return cmp.Or(cmp.Compare(a.OriginNS, b.OriginNS), bytes.Compare(a.ID[:], b.ID[:]))
	})
	for i := range caps {
		if err := b.capture(ctx, &caps[i], sel.From, sel.To); err != nil {
			return "", 0, err
		}
	}
	b.manifest.BundleBuiltAt = time.Now().UTC().Format(time.RFC3339Nano)
	m, err := json.MarshalIndent(&b.manifest, "", "  ")
	if err != nil {
		return "", 0, err
	}
	if err := b.add("manifest.json", bytes.NewReader(m), int64(len(m))); err != nil {
		return "", 0, err
	}
	if err := b.tar.Close(); err != nil {
		return "", 0, workFailed(err)
	}
	size, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return "", 0, workFailed(err)
	}
	if err := f.Sync(); err != nil {
		return "", 0, workFailed(err)
	}
	open = false
	if err := f.Close(); err != nil {
		return "", 0, workFailed(err)
	}

	return path, size, nil
}

// capture adds c's hours of [from, to).
func (b *bundle) capture(ctx context.Context, c *catalog.CaptureInfo, from, to int64) error {
	mc := manifestCapture{}
	var err error
	if mc.Capture, err = protojson.Marshal(captureOf(c)); err != nil {
		return err
	}
	// Its completeness first: a withheld capture keeps it, without its packs.
	comp, err := b.s.Catalog.Completeness(ctx, c.ID)
	if err != nil {
		return err
	}
	if mc.Completeness, err = protojson.Marshal(completenessOf(inWindow(&comp, meeting{from: from, to: to}))); err != nil {
		return err
	}
	withheld, err := b.configs.withholds(ctx, c.ConfigID)
	if err != nil {
		return err
	}
	if withheld {
		mc.Withheld = true
		b.manifest.Captures = append(b.manifest.Captures, mc)

		return nil
	}
	for h := floorHour(from); h <= floorHour(to-1); h++ {
		mh, err := b.hour(ctx, c.ID, h)
		if errors.Is(err, errNoHour) {
			continue
		} else if err != nil {
			return err
		}
		mc.Hours = append(mc.Hours, *mh)
	}
	b.manifest.Captures = append(b.manifest.Captures, mc)

	return nil
}

// hour exports one hour, the unit of retry: its packs' files join the tar only once all are exported,
// and an object found gone discards them and exports the hour again from its read set read again, once.
// It answers errNoHour for an hour without a scope that retention did not evict, which holds nothing to name.
func (b *bundle) hour(ctx context.Context, capture tracepack.UUID, h int64) (*manifestHour, error) {
	for try := 0; ; try++ {
		rs, err := b.readSet(ctx, capture, h)
		if err != nil {
			return nil, err
		}
		mh := &manifestHour{Hour: time.Unix(0, h*hourNS).UTC().Format(time.RFC3339)}
		if !rs.Scoped {
			if !rs.Evicted {
				return nil, errNoHour
			}
			mh.Evicted = true

			return mh, nil
		}
		hourDir := filepath.Join(b.dir, "hour")
		if err := removeWork(hourDir); err != nil {
			return nil, err
		}
		if err := os.Mkdir(hourDir, 0o700); err != nil {
			return nil, workFailed(err)
		}
		gone, err := b.packs(ctx, &rs, hourDir, mh)
		switch {
		case err != nil:
			return nil, err
		case gone && try == 0:
			continue // the hour again, from its read set read again
		case gone:
			mh.Packs = nil
			mh.LeftOut = mh.LeftOut[:0]
			for _, p := range rs.Packs {
				mh.LeftOut = append(mh.LeftOut, leftOut{PackID: p.ID.String(), Reason: "its object is gone, again after the hour's read set was read again"})
			}

			return mh, removeWork(hourDir)
		default:
		}
		for _, p := range mh.Packs {
			if err := b.addFile(p.File, filepath.Join(hourDir, filepath.Base(p.File))); err != nil {
				return nil, err
			}
		}

		return mh, removeWork(hourDir)
	}
}

// readSet reads an hour's read set, refusing a withheld capture's as every read does.
func (b *bundle) readSet(ctx context.Context, capture tracepack.UUID, h int64) (catalog.ReadSet, error) {
	rs, err := b.s.Catalog.ReadSet(ctx, capture, h)
	if err != nil {
		return rs, err
	}
	if withheld, err := b.configs.withholds(ctx, rs.ConfigID); err != nil {
		return rs, err
	} else if withheld {
		return rs, records.ErrWithheld
	}

	return rs, nil
}

// packs exports rs's packs one at a time into hourDir, reporting whether an object was found gone.
func (b *bundle) packs(ctx context.Context, rs *catalog.ReadSet, hourDir string, mh *manifestHour) (bool, error) {
	for _, p := range rs.Packs {
		b.exported++
		b.bytes += p.Size
		if b.exported > b.bounds.MaxPacks || b.bytes > b.bounds.MaxBytes {
			return false, fmt.Errorf("%w: more than %d packs or %d bytes of pack objects", errBounds, b.bounds.MaxPacks, b.bounds.MaxBytes)
		}
		name := filepath.Join("packs", rs.Capture.String(), mh.Hour, p.ID.String()+".jsonl")
		mp, gone, err := b.pack(ctx, rs, &p, filepath.Join(hourDir, p.ID.String()+".jsonl"))
		switch {
		case gone:
			return true, nil
		case errors.Is(err, errBounds) || ctx.Err() != nil:
			return false, cmp.Or(ctx.Err(), err)
		case errors.Is(err, records.ErrStore) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errWorkFile):
			// The store or the work file failed, not the pack: the attempt fails, and the next, under a new fence, exports it.
			return false, fmt.Errorf("export pack %s: %w", p.ID, err)
		case err != nil:
			mh.LeftOut = append(mh.LeftOut, leftOut{PackID: p.ID.String(), Reason: err.Error()})
			continue
		default:
		}
		mp.File = name
		mh.Packs = append(mh.Packs, mp)
	}

	return false, nil
}

// pack exports p whole into path; an error leaves no file, and an error of the pack's own bytes leaves the pack out with its text, which names no key.
func (b *bundle) pack(ctx context.Context, rs *catalog.ReadSet, p *catalog.ReadPack, path string) (manifestPack, bool, error) {
	mp := manifestPack{PackID: p.ID.String(), Role: p.Role, State: p.State, FormatMinor: p.FormatMinor, Schema: jsonlSchema(p.FormatMinor)}
	obj, err := records.OpenSized(ctx, b.s.Store, p.Key, p.Size)
	if errors.Is(err, store.ErrNotFound) {
		return mp, true, nil
	} else if err != nil {
		return mp, false, err
	}
	defer obj.Close()
	r, err := tracepack.Open(ctx, obj, obj.Size(), tracepack.ReaderOptions{})
	if err == nil && r.Header().CaptureID != rs.Capture {
		err = errors.New("the pack is of another capture")
	}
	if errors.Is(err, store.ErrNotFound) {
		return mp, true, nil
	} else if err != nil {
		return mp, false, err
	}
	f, err := b.s.create(path)
	if err != nil {
		return mp, false, workFailed(err)
	}
	lw := &limited{w: f, b: b}
	var filter tracepack.Filter
	if b.filter != nil {
		// The window clamped to the hour, so its range is never empty or reversed.
		filter = *b.filter
		from, to := max(b.from, rs.Hour*hourNS), min(b.to, (rs.Hour+1)*hourNS)
		filter.TimeFrom, filter.TimeTo = &from, &to
	}
	res, err := tracepack.ExportJSONLFiltered(ctx, r, filter, lw)
	if lw.err != nil {
		err = lw.err // the bound or the work file, whatever the exporter made of it
	}
	if cerr := f.Close(); err == nil && cerr != nil {
		err = workFailed(cerr)
	}
	if err != nil {
		_ = os.Remove(path)
		if errors.Is(err, store.ErrNotFound) {
			return mp, true, nil
		}

		return mp, false, err
	}
	for _, d := range res.Incomplete {
		mp.Incomplete = append(mp.Incomplete, d.Reason.String())
	}
	if len(res.FooterErrs) > 0 {
		mp.FooterError = res.FooterErrs[0].Err.Error()
	}

	return mp, false, nil
}

// limited counts what the attempt writes against its work directory's bound; err is its first failure, the bound's or the work file's.
type limited struct {
	w   io.Writer
	b   *bundle
	err error
}

func (l *limited) Write(p []byte) (int, error) {
	if l.b.written+int64(len(p)) > l.b.bounds.MaxBundleBytes {
		return 0, l.failed(fmt.Errorf("%w: a work directory past %d bytes", errBounds, l.b.bounds.MaxBundleBytes))
	}
	n, err := l.w.Write(p)
	l.b.written += int64(n)
	if err != nil {
		err = l.failed(workFailed(err))
	}

	return n, err
}

func (l *limited) failed(err error) error {
	if l.err == nil {
		l.err = err
	}

	return err
}

// addFile adds the work file at path to the tar under name.
func (b *bundle) addFile(name, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return workFailed(err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return workFailed(err)
	}

	return b.add(name, f, st.Size())
}

// add adds size bytes of r to the tar under name; every failure is the work files'.
func (b *bundle) add(name string, r io.Reader, size int64) error {
	if err := b.tar.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: size, Format: tar.FormatPAX}); err != nil {
		return workFailed(err)
	}
	if _, err := io.Copy(b.tar, r); err != nil {
		return workFailed(err)
	}

	return nil
}

// removeWork removes the work directory dir.
func removeWork(dir string) error {
	if err := os.RemoveAll(dir); err != nil {
		return workFailed(err)
	}

	return nil
}

// jsonlSchema is the JSONL schema of a pack of format_minor m.
func jsonlSchema(m int) string { return fmt.Sprintf("tracepack-jsonl/%d", m+1) }

// ExportConfig configures the export jobs and their workers (api.md §10.1 *Exports*); zero fields take the defaults.
type ExportConfig struct {
	Bounds ExportBounds
	// WorkDir holds each attempt's directory.
	WorkDir string
	// Lease, PutTimeout and Retention are the attempt's lease, its put's bound and a bundle's retention (1 min, 10 min, 24 h);
	// MaxAttempts bounds a job's attempts (3) and MaxRunning a replica's attempts at once (1).
	Lease, PutTimeout, Retention time.Duration
	MaxAttempts, MaxRunning      int
}
