// Package config is the service's configuration: one struct loaded with fuda (tracekeep-decisions.md T-22),
// its defaults the service defaults (T-12, T-25), its secrets resolved by reference, read once at start.
// docs/guides/configuration.md describes every key.
package config

import (
	"cmp"
	"errors"
	"fmt"
	neturl "net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/arloliu/fuda"

	"github.com/arloliu/tracekeep/producer/busconfig"
)

// Config is the configuration of every role.
type Config struct {
	Catalog Catalog `yaml:"catalog"`
	Bus     Bus     `yaml:"bus"`
	Store   Store   `yaml:"store"`
	Ingest  Ingest  `yaml:"ingest"`
	Logfeed Logfeed `yaml:"logfeed"`
	Parking Parking `yaml:"parking"`
	Compact Compact `yaml:"compact"`
	Metrics Metrics `yaml:"metrics"`
	API     API     `yaml:"api"`
	Exports Exports `yaml:"exports"`
	Auth    Auth    `yaml:"auth"`
	Keys    Keys    `yaml:"keys"`
	// Retention is how long whole hours are kept; a record older than the retention horizon is beyond retention.
	// At most a century, so an hour's deadline stays inside int64 nanoseconds.
	Retention time.Duration `yaml:"retention" default:"720h" env:"TRACEKEEP_RETENTION" validate:"gt=0,lte=876000h"`
	// Replica names this process in the membership and the compactor lease; empty takes the host name.
	Replica string `yaml:"replica" env:"TRACEKEEP_REPLICA"`
}

// Catalog is the catalog database (catalog.md §7.4).
type Catalog struct {
	// Engine is sqlite or mariadb.
	Engine string `yaml:"engine" default:"sqlite" env:"TRACEKEEP_CATALOG_ENGINE" validate:"oneof=sqlite mariadb"`
	// DSNRef names where the DSN is read from, as a fuda reference (file://, env://); empty reads DSN as written.
	DSNRef string `yaml:"dsn_ref" env:"TRACEKEEP_CATALOG_DSN_REF"`
	// DSN is the SQLite file or the MariaDB DSN, credentials included.
	DSN string `yaml:"dsn" refFrom:"DSNRef" env:"TRACEKEEP_CATALOG_DSN" validate:"required"`
}

// Bus is the traffic cluster: the traffic and parking streams and the claim bucket (architecture.md §3.1, parking.md).
type Bus struct {
	URL string `yaml:"url" env:"TRACEKEEP_BUS_URL" validate:"required"`
	// User and Password authenticate by user and password; PasswordRef names where the password is read from.
	User        string `yaml:"user" env:"TRACEKEEP_BUS_USER"`
	PasswordRef string `yaml:"password_ref" env:"TRACEKEEP_BUS_PASSWORD_REF"`
	Password    string `yaml:"password" refFrom:"PasswordRef"`
	// CredsFile authenticates with a NATS credentials file instead.
	CredsFile string `yaml:"creds_file" env:"TRACEKEEP_BUS_CREDS_FILE"`
	// TLS files: a CA to verify the servers, and a client certificate and key for mutual TLS.
	CAFile   string `yaml:"ca_file" env:"TRACEKEEP_BUS_CA_FILE"`
	CertFile string `yaml:"cert_file" env:"TRACEKEEP_BUS_CERT_FILE"`
	KeyFile  string `yaml:"key_file" env:"TRACEKEEP_BUS_KEY_FILE"`
	// SubjectPrefix is the traffic subjects' prefix, the producers' (producer-sdk.md §4.7).
	SubjectPrefix string `yaml:"subject_prefix" env:"TRACEKEEP_BUS_SUBJECT_PREFIX" validate:"required"`
	// Stream and ParkedStream name the traffic and parking streams; empty takes busconfig's defaults.
	Stream       string `yaml:"stream" env:"TRACEKEEP_BUS_STREAM"`
	ParkedStream string `yaml:"parked_stream" env:"TRACEKEEP_BUS_PARKED_STREAM"`
	// ParkPrefix is the parking subjects' prefix; empty takes busconfig's default.
	ParkPrefix  string `yaml:"park_prefix" env:"TRACEKEEP_BUS_PARK_PREFIX"`
	ClaimBucket string `yaml:"claim_bucket" env:"TRACEKEEP_BUS_CLAIM_BUCKET" validate:"required"`
	// Replicas are the traffic stream's, the parking stream's and the claim bucket's;
	// migrate raises one below it and refuses one above it (T-71).
	Replicas int `yaml:"replicas" default:"1" env:"TRACEKEEP_BUS_REPLICAS" validate:"gt=0,lte=5"`
}

// Store is the object store packs live in (storage.md §5.2).
type Store struct {
	// Kind is s3 or fs.
	Kind string `yaml:"kind" default:"s3" env:"TRACEKEEP_STORE_KIND" validate:"oneof=s3 fs"`
	// KeyPrefix prefixes every pack key; empty for none.
	KeyPrefix string `yaml:"key_prefix" env:"TRACEKEEP_STORE_KEY_PREFIX"`
	// Dir is the fs store's root.
	Dir string `yaml:"dir" env:"TRACEKEEP_STORE_DIR"`
	S3  S3     `yaml:"s3"`
	// Presign lets readers download by presigned URL (T-33); off for an s3 store whose URLs readers cannot use.
	Presign bool `yaml:"presign" default:"true" env:"TRACEKEEP_STORE_PRESIGN"`
	// DownloadLifetime is the longest a download URL lives (T-41); compact.delete_delay exceeds it by more than twice the clock skew.
	DownloadLifetime time.Duration `yaml:"download_lifetime" default:"15m" env:"TRACEKEEP_STORE_DOWNLOAD_LIFETIME" validate:"gt=0,lte=24h"`
}

// S3 is an S3-compatible endpoint (T-34).
type S3 struct {
	// Endpoint is the service's URL; empty for AWS itself.
	Endpoint    string `yaml:"endpoint" env:"TRACEKEEP_S3_ENDPOINT"`
	Region      string `yaml:"region" env:"TRACEKEEP_S3_REGION"`
	Bucket      string `yaml:"bucket" env:"TRACEKEEP_S3_BUCKET"`
	AccessKeyID string `yaml:"access_key_id" env:"TRACEKEEP_S3_ACCESS_KEY_ID"`
	// SecretRef names where the secret access key is read from.
	SecretRef       string `yaml:"secret_access_key_ref" env:"TRACEKEEP_S3_SECRET_ACCESS_KEY_REF"`
	SecretAccessKey string `yaml:"secret_access_key" refFrom:"SecretRef"`
}

// Ingest is the ingest role (ingest.md §6, architecture.md §3.1).
type Ingest struct {
	// FlushInterval is F (T-25).
	FlushInterval time.Duration `yaml:"flush_interval" default:"5m" env:"TRACEKEEP_INGEST_FLUSH_INTERVAL" validate:"gt=0"`
	// AckWait is the consumer's ack wait: above F plus an upload, and below Q minus F with the redelivery slack (T-25).
	AckWait time.Duration `yaml:"ack_wait" default:"7m" env:"TRACEKEEP_INGEST_ACK_WAIT" validate:"gt=0"`
	// MaxAckPending is above the peak message rate times F plus an upload.
	MaxAckPending int `yaml:"max_ack_pending" default:"50000" env:"TRACEKEEP_INGEST_MAX_ACK_PENDING" validate:"gt=0"`
	// FetchBatch bounds one fetch; MaxWait bounds its wait.
	FetchBatch int           `yaml:"fetch_batch" default:"500" env:"TRACEKEEP_INGEST_FETCH_BATCH" validate:"gt=0"`
	MaxWait    time.Duration `yaml:"max_wait" default:"5s" env:"TRACEKEEP_INGEST_MAX_WAIT" validate:"gt=0"`
	// Lease is the membership lease, renewed before every fetch (rollouts.md §6.4).
	Lease time.Duration `yaml:"lease" default:"1m" env:"TRACEKEEP_INGEST_LEASE" validate:"gt=0"`
	// BatchMaxBytes makes a batch due before F once it holds this many payload bytes.
	BatchMaxBytes fuda.ByteSize `yaml:"batch_max_bytes" default:"64MiB" env:"TRACEKEEP_INGEST_BATCH_MAX_BYTES" validate:"gt=0"`
	// MaxRecordBytes is the largest claim payload ingest fetches; a larger one is deferred unfetched and parked as too-large (ingest.md §6.1).
	MaxRecordBytes fuda.ByteSize `yaml:"max_record_bytes" default:"64MiB" env:"TRACEKEEP_INGEST_MAX_RECORD_BYTES" validate:"gt=0"`
	// StopTimeout is the budget the batches still due share when ingest stops; one not flushed within it is redelivered (ingest.md §6.2).
	StopTimeout time.Duration `yaml:"stop_timeout" default:"20s" env:"TRACEKEEP_INGEST_STOP_TIMEOUT" validate:"gt=0"`
	// WorkDir holds the working files of segments being written; empty takes the system's temporary directory.
	WorkDir string `yaml:"work_dir" env:"TRACEKEEP_INGEST_WORK_DIR"`
	// MaxFrameLen is the processing configuration's max_frame_len, 0 for no ceiling;
	// a change makes another configuration (rollouts.md §6.4).
	MaxFrameLen uint64 `yaml:"max_frame_len" env:"TRACEKEEP_INGEST_MAX_FRAME_LEN"`
}

// Logfeed is the host log feed (logfeed.md §15.11): its stream, its lease groups and its converter's windows.
type Logfeed struct {
	// Enabled runs the log stage in the ingest role and makes migrate ensure the feed's stream.
	Enabled bool   `yaml:"enabled" default:"false" env:"TRACEKEEP_LOGFEED_ENABLED"`
	Stream  string `yaml:"stream" default:"TRACEKEEP_LOGFEED" env:"TRACEKEEP_LOGFEED_STREAM" validate:"required"`
	// Prefix is the feed's subject prefix, whose first token differs from the traffic and parking prefixes'.
	Prefix string `yaml:"prefix" default:"tklog" env:"TRACEKEEP_LOGFEED_PREFIX" validate:"required"`
	// LeaseGroups is G, the lease groups and their streams; changing it is a migrate step on a drained feed (§15.4).
	LeaseGroups int `yaml:"lease_groups" default:"32" env:"TRACEKEEP_LOGFEED_LEASE_GROUPS" validate:"gt=0,lte=1024"`
	// MaxBytes is the feed's total in logical bytes; each group's stream holds MaxBytes / G × 1.25, discard-new.
	MaxBytes fuda.ByteSize `yaml:"max_bytes" default:"40GiB" env:"TRACEKEEP_LOGFEED_MAX_BYTES" validate:"gt=0"`
	// Replicas are each group stream's.
	Replicas int `yaml:"replicas" default:"1" env:"TRACEKEEP_LOGFEED_REPLICAS" validate:"gt=0,lte=5"`
	// PlacementTags places group n's stream on the server tagged with tag n mod their number, streams of one replica only;
	// changing it is a migrate step on a drained feed (§15.4).
	PlacementTags []string `yaml:"placement_tags"`
	// DuplicateWindow is each stream's duplicate window, longer than the pipeline's retry cap, which stays below the reorder window.
	DuplicateWindow time.Duration `yaml:"duplicate_window" default:"2m" env:"TRACEKEEP_LOGFEED_DUPLICATE_WINDOW" validate:"gte=100ms"`
	// MaxAckPending is each group consumer's.
	MaxAckPending int `yaml:"max_ack_pending" default:"100000" env:"TRACEKEEP_LOGFEED_MAX_ACK_PENDING" validate:"gt=0"`
	// GroupMaxBytes bounds a group's batched payload: past it, or past half of MaxAckPending's entries, its largest equipment flushes first (§15.7).
	GroupMaxBytes fuda.ByteSize `yaml:"group_max_bytes" default:"128MiB" env:"TRACEKEEP_LOGFEED_GROUP_MAX_BYTES" validate:"gt=0"`
	// ReorderWindow is how long an entry waits before it is released in its file's offset order (§15.5).
	ReorderWindow time.Duration `yaml:"reorder_window" default:"30s" env:"TRACEKEEP_LOGFEED_REORDER_WINDOW" validate:"gt=0"`
	// PairingWindow is the entries of its file a header waits for its body.
	PairingWindow int `yaml:"pairing_window" default:"3" env:"TRACEKEEP_LOGFEED_PAIRING_WINDOW" validate:"gt=0"`
	// FlushInterval is the feed's F; zero takes ingest.flush_interval.
	FlushInterval time.Duration `yaml:"flush_interval" env:"TRACEKEEP_LOGFEED_FLUSH_INTERVAL" validate:"gte=0"`
	// IdlePeriod stops a file its equipment sent no entry of for this long (§15.6).
	IdlePeriod time.Duration `yaml:"idle_period" default:"24h" env:"TRACEKEEP_LOGFEED_IDLE_PERIOD" validate:"gt=0"`
	// MainDevice is the device of an entry no rule matches.
	MainDevice string `yaml:"main_device" default:"eqp" env:"TRACEKEEP_LOGFEED_MAIN_DEVICE" validate:"required"`
	// Devices is the global rule table; DeviceOverrides replaces it for the equipment it names (§15.5 *Devices*).
	Devices         []DeviceRule            `yaml:"devices"`
	DeviceOverrides map[string][]DeviceRule `yaml:"device_overrides"`
}

// DeviceRule maps a header's device-number token, or else its logged session ID, to a device name; it names one of the two.
type DeviceRule struct {
	Token   string  `yaml:"token"`
	Session *uint16 `yaml:"session"`
	Device  string  `yaml:"device"`
}

// Flush is the feed's F: its own, or ingest's.
func (l *Logfeed) Flush(ingest time.Duration) time.Duration { return cmp.Or(l.FlushInterval, ingest) }

// Parking is parking (parking.md).
type Parking struct {
	Enabled bool `yaml:"enabled" default:"true" env:"TRACEKEEP_PARKING_ENABLED"`
	// RedeliveryDelay is the parked consumer's nak delay.
	RedeliveryDelay time.Duration `yaml:"redelivery_delay" default:"60s" env:"TRACEKEEP_PARKING_REDELIVERY_DELAY" validate:"gt=0"`
}

// Compact is the compact role: its reconciler (storage.md §5.4), its merges, closes, deletions and retention (compactor.md §8.1–§8.3).
type Compact struct {
	// LeaseTTL is how long a take or renewal holds the compactor lease.
	LeaseTTL time.Duration `yaml:"lease_ttl" default:"1m" env:"TRACEKEEP_COMPACT_LEASE_TTL" validate:"gt=0"`
	// Interval is the time between two reconciler cycles.
	Interval time.Duration `yaml:"interval" default:"5m" env:"TRACEKEEP_COMPACT_INTERVAL" validate:"gt=0"`
	// MergeAttempts is the merges one cycle attempts, the operators' requests first, then the scheduled scopes (compactor.md §8.1, T-56).
	MergeAttempts int `yaml:"merge_attempts" default:"1024" env:"TRACEKEEP_COMPACT_MERGE_ATTEMPTS" validate:"gte=1"`
	// QuietPeriod is Q: a scope becomes a merge candidate once its hour ended Q ago (catalog.md §7.3, T-12).
	QuietPeriod time.Duration `yaml:"quiet_period" default:"15m" env:"TRACEKEEP_COMPACT_QUIET_PERIOD" validate:"gt=0"`
	// RedeliverySlack is the time Q leaves after F and ack_wait for a redelivered message to be flushed (catalog.md §7.3, T-41).
	RedeliverySlack time.Duration `yaml:"redelivery_slack" default:"2m" env:"TRACEKEEP_COMPACT_REDELIVERY_SLACK" validate:"gte=0"`
	// Inactivity is I: an open capture without a registration for I is closed (compactor.md §8.2, T-12).
	Inactivity time.Duration `yaml:"inactivity" default:"2h" env:"TRACEKEEP_COMPACT_INACTIVITY" validate:"gt=0"`
	// DeleteDelay is D: a merged input is deleted D after its merge, and a shortened retention evicts nothing early for D;
	// it exceeds store.download_lifetime by more than twice two minutes of clock skew (compactor.md §8.3).
	DeleteDelay time.Duration `yaml:"delete_delay" default:"1h" env:"TRACEKEEP_COMPACT_DELETE_DELAY" validate:"gt=0,lte=876000h"`
}

// API is the api role's listener and download URLs (api.md §10.1).
type API struct {
	// Listen is the address the machine API and its downloads are served on, over TLS with the certificate and key below.
	Listen      string `yaml:"listen" default:":8443" env:"TRACEKEEP_API_LISTEN"`
	TLSCertFile string `yaml:"tls_cert_file" env:"TRACEKEEP_API_TLS_CERT_FILE"`
	TLSKeyFile  string `yaml:"tls_key_file" env:"TRACEKEEP_API_TLS_KEY_FILE"`
	// PublicURL is the base of the download URLs the API serves itself, as readers reach it.
	PublicURL string `yaml:"public_url" env:"TRACEKEEP_API_PUBLIC_URL"`
	// DownloadMargin is kept between a URL's expiry and its object's deadline; a URL that would live less than DownloadFloor is refused (T-33).
	DownloadMargin time.Duration `yaml:"download_margin" default:"2m" env:"TRACEKEEP_API_DOWNLOAD_MARGIN" validate:"gte=0,lte=24h"`
	DownloadFloor  time.Duration `yaml:"download_floor" default:"1m" env:"TRACEKEEP_API_DOWNLOAD_FLOOR" validate:"gt=0,lte=24h"`
	// DigestRate and DigestBurst are Digest's limit per principal on this replica: inputs a second and the bucket,
	// which holds at least one full request's 1,000 inputs (masking-keys.md §9).
	DigestRate  float64 `yaml:"digest_rate" default:"200" env:"TRACEKEEP_API_DIGEST_RATE" validate:"gt=0"`
	DigestBurst int     `yaml:"digest_burst" default:"2000" env:"TRACEKEEP_API_DIGEST_BURST" validate:"gte=1000"`
	// Records bounds QueryRecords and FindTransaction (api.md §10.1 *Records*).
	Records Records `yaml:"records"`
}

// Records bounds the record reads of one replica.
type Records struct {
	// MaxReads are the QueryRecords streams and FindTransaction lookups served at once.
	MaxReads int `yaml:"max_reads" default:"8" env:"TRACEKEEP_API_RECORDS_MAX_READS" validate:"gte=1"`
	// MaxReaders are the packs a QueryRecords merge opens; MaxLookupPacks, the packs of an hour a lookup reads.
	MaxReaders     int `yaml:"max_readers" default:"16" env:"TRACEKEEP_API_RECORDS_MAX_READERS" validate:"gte=1"`
	MaxLookupPacks int `yaml:"max_lookup_packs" default:"64" env:"TRACEKEEP_API_RECORDS_MAX_LOOKUP_PACKS" validate:"gte=1"`
	// HeldBytes are the block bytes one merge holds, tracepack's MaxHeldBytes.
	HeldBytes int64 `yaml:"held_bytes" default:"67108864" env:"TRACEKEEP_API_RECORDS_HELD_BYTES" validate:"gte=1048576"`
	// SendTimeout ends a QueryRecords stream whose send makes no progress this long, freeing its read slot.
	SendTimeout time.Duration `yaml:"send_timeout" default:"1m" env:"TRACEKEEP_API_RECORDS_SEND_TIMEOUT" validate:"gt=0,lte=24h"`
}

// Exports configures the export jobs the api replicas run and the compactor cleans up (api.md §10.1 *Exports*).
type Exports struct {
	// WorkDir holds each attempt's directory; empty takes one under the system's temporary directory.
	WorkDir string `yaml:"work_dir" env:"TRACEKEEP_EXPORTS_WORK_DIR"`
	// Retention is how long a completed bundle is kept, and an ended job's row.
	Retention time.Duration `yaml:"retention" default:"24h" env:"TRACEKEEP_EXPORTS_RETENTION" validate:"gt=0,lte=8760h"`
	// Lease is an attempt's lease, PutTimeout the bound of its put.
	Lease      time.Duration `yaml:"lease" default:"1m" env:"TRACEKEEP_EXPORTS_LEASE" validate:"gte=1s"`
	PutTimeout time.Duration `yaml:"put_timeout" default:"10m" env:"TRACEKEEP_EXPORTS_PUT_TIMEOUT" validate:"gte=1s"`
	// MaxAttempts bounds a job's attempts, MaxRunning a replica's attempts at once.
	MaxAttempts int `yaml:"max_attempts" default:"3" env:"TRACEKEEP_EXPORTS_MAX_ATTEMPTS" validate:"gte=1"`
	MaxRunning  int `yaml:"max_running" default:"1" env:"TRACEKEEP_EXPORTS_MAX_RUNNING" validate:"gte=1"`
	// MaxHours bounds a job's window; MaxPacks and MaxBytes the packs and object bytes it exports; MaxBundleBytes its work directory.
	MaxHours       int   `yaml:"max_hours" default:"744" env:"TRACEKEEP_EXPORTS_MAX_HOURS" validate:"gte=1,lte=8784"`
	MaxPacks       int   `yaml:"max_packs" default:"10000" env:"TRACEKEEP_EXPORTS_MAX_PACKS" validate:"gte=1"`
	MaxBytes       int64 `yaml:"max_bytes" default:"10737418240" env:"TRACEKEEP_EXPORTS_MAX_BYTES" validate:"gte=1"`
	MaxBundleBytes int64 `yaml:"max_bundle_bytes" default:"34359738368" env:"TRACEKEEP_EXPORTS_MAX_BUNDLE_BYTES" validate:"gte=1"`
}

// Metrics is the metrics and health listener (operations.md §10.4).
type Metrics struct {
	// Listen is the address /metrics, /healthz and /readyz are served on; empty serves none.
	Listen string `yaml:"listen" default:":9090" env:"TRACEKEEP_METRICS_LISTEN"`
	// Pprof also serves Go's profiles under /debug/pprof/ on that listener, which is unauthenticated:
	// on only while the listener is reachable by its operators alone (operations.md §10.4).
	Pprof bool `yaml:"pprof" default:"false" env:"TRACEKEEP_METRICS_PPROF"`
}

// Load reads the configuration from the YAML file path, or from defaults and the environment alone when path is empty,
// resolves its references and validates it.
func Load(path string) (*Config, error) {
	b := fuda.New()
	if path != "" {
		b = b.FromFile(path)
	}
	loader, err := b.WithTimeout(10 * time.Second).Build()
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	var c Config
	if err := loader.Load(&c); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if err := c.check(false); err != nil {
		return nil, err
	}
	if c.Replica == "" {
		if c.Replica, err = os.Hostname(); err != nil {
			return nil, fmt.Errorf("config: replica: %w", err)
		}
	}

	return &c, nil
}

// clockSkew is how far two hosts' clocks may disagree, a minute either way of the true time, which the download margin covers (T-33).
// D leaves twice that beyond a URL's lifetime (compactor.md §8.3): once between the hosts that issue and validate the URL,
// once between those that record a deletion time and act on it.
const clockSkew = 2 * time.Minute

// check holds the rules that span fields; dev admits what only tracekeep dev may use.
func (c *Config) check(dev bool) error {
	errs := c.Auth.check()
	errs = append(errs, c.Keys.check(dev)...)
	if c.Ingest.AckWait <= c.Ingest.FlushInterval {
		errs = append(errs, fmt.Errorf("ingest.ack_wait %s must exceed ingest.flush_interval %s (T-25)", c.Ingest.AckWait, c.Ingest.FlushInterval))
	}
	if bound := c.Ingest.FlushInterval + c.Ingest.AckWait + c.Compact.RedeliverySlack; c.Compact.QuietPeriod <= bound {
		errs = append(errs, fmt.Errorf("compact.quiet_period %s must exceed ingest.flush_interval + ingest.ack_wait + compact.redelivery_slack, %s (T-25, T-41)",
			c.Compact.QuietPeriod, bound))
	}
	if bound := c.Store.DownloadLifetime + 2*clockSkew; c.Compact.DeleteDelay <= bound {
		errs = append(errs, fmt.Errorf("compact.delete_delay %s must exceed store.download_lifetime + twice %s of clock skew, %s (compactor.md §8.3)",
			c.Compact.DeleteDelay, clockSkew, bound))
	}
	switch c.Store.Kind {
	case "fs":
		if c.Store.Dir == "" {
			errs = append(errs, errors.New("store.dir is required for an fs store"))
		}
	case "s3":
		// The store takes static credentials only (T-34).
		for key, v := range map[string]string{
			"store.s3.bucket": c.Store.S3.Bucket, "store.s3.access_key_id": c.Store.S3.AccessKeyID, "store.s3.secret_access_key": c.Store.S3.SecretAccessKey,
		} {
			if v == "" {
				errs = append(errs, fmt.Errorf("%s is required for an s3 store", key))
			}
		}
	default:
		// The kind's own validation names it.
	}
	if c.API.DownloadFloor >= c.Store.DownloadLifetime {
		errs = append(errs, fmt.Errorf("api.download_floor %s must be below store.download_lifetime %s", c.API.DownloadFloor, c.Store.DownloadLifetime))
	}
	if u, err := neturl.Parse(c.API.PublicURL); c.API.PublicURL != "" && (err != nil || (u.Scheme != "https" && !dev) || u.Host == "") {
		errs = append(errs, fmt.Errorf("api.public_url %q must be an https URL", c.API.PublicURL))
	}
	errs = append(errs, c.checkPeople()...)
	errs = append(errs, c.checkLogfeed()...)
	errs = append(errs, c.checkMaxima()...)
	errs = append(errs, c.checkPairs()...)
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("config: %w", err)
	}

	return nil
}

// Dev is the configuration of tracekeep dev: the defaults, a SQLite catalog and an fs store under dir, the bus at url,
// and a flush interval short enough to watch a capture arrive.
func Dev(dir, url string, flush time.Duration) (*Config, error) {
	var c Config
	if err := fuda.SetDefaults(&c); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	c.Catalog.DSN = filepath.Join(dir, "catalog.db")
	c.Bus.URL, c.Bus.SubjectPrefix, c.Bus.ClaimBucket = url, "tk", "tk-claims"
	c.Store.Kind, c.Store.Dir, c.Store.Presign = "fs", filepath.Join(dir, "packs"), false
	c.Ingest.FlushInterval, c.Ingest.AckWait, c.Ingest.MaxWait = flush, max(time.Minute, 2*flush), time.Second
	c.Compact.Interval = 30 * time.Second
	c.Compact.QuietPeriod = c.Ingest.FlushInterval + c.Ingest.AckWait + c.Compact.RedeliverySlack + time.Minute
	c.Replica, c.Metrics.Listen = "dev", "" // dev serves metrics only where asked
	if err := fuda.Validate(&c); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if err := c.check(true); err != nil {
		return nil, err
	}

	return &c, nil
}

// maxRecordBytes is the most ingest.max_record_bytes may be (T-78): a reader's block budget, tracepack's 256 MiB,
// less 1 MiB for the record's header and its block's framing, since a segment holding a block past that budget is refused whole.
const maxRecordBytes = 255 << 20

// checkMaxima refuses a value past its key's maximum (T-53), and a JWKS fetch interval not below its TTL.
func (c *Config) checkMaxima() []error {
	var errs []error
	o, p := c.Auth.OIDC, c.Auth.People
	for _, b := range []struct {
		key      string
		val, max time.Duration
	}{
		{"auth.oidc.leeway", o.Leeway, 5 * time.Minute},
		{"auth.oidc.jwks_ttl", o.JWKSTTL, 24 * time.Hour},
		{"auth.oidc.fetch_interval", o.FetchInterval, time.Hour},
		{"auth.people.session_lifetime", p.SessionLifetime, 24 * time.Hour},
		{"auth.people.login_lifetime", p.LoginLifetime, time.Hour},
		{"auth.people.exchange_timeout", p.ExchangeTimeout, time.Minute},
		{"keys.vault.timeout", c.Keys.Vault.Timeout, time.Minute},
		{"ingest.stop_timeout", c.Ingest.StopTimeout, 10 * time.Minute},
	} {
		if b.val > b.max {
			errs = append(errs, fmt.Errorf("%s %s must be at most %s", b.key, b.val, b.max))
		}
	}
	if o.FetchInterval >= o.JWKSTTL {
		errs = append(errs, fmt.Errorf("auth.oidc.fetch_interval %s must be below auth.oidc.jwks_ttl %s", o.FetchInterval, o.JWKSTTL))
	}
	if n := c.Ingest.MaxRecordBytes.Int64(); n > maxRecordBytes {
		errs = append(errs, fmt.Errorf("ingest.max_record_bytes %d must be at most 255 MiB, below a reader's block budget (T-78)", n))
	}

	return errs
}

// checkLogfeed refuses a feed whose prefix shares a first token with the traffic or parking prefix (the service's check, never the SDK's, T-60),
// whose max_bytes gives a group stream no representable limit, whose F would outlast ingest's ack_wait, whose placement tags would place streams of more than one replica,
// whose duplicate window is no longer than its reorder window, and a device rule naming neither a token nor a session, or both.
func (c *Config) checkLogfeed() []error {
	l := &c.Logfeed
	var errs []error
	park := cmp.Or(c.Bus.ParkPrefix, busconfig.DefaultParkPrefix)
	for name, other := range map[string]string{"bus.subject_prefix": c.Bus.SubjectPrefix, "bus.park_prefix": park} {
		if err := busconfig.ValidatePrefixes(other, l.Prefix); err != nil {
			errs = append(errs, fmt.Errorf("logfeed.prefix %q must start with a token unlike %s's %q", l.Prefix, name, other))
		}
	}
	for name, other := range map[string]string{"bus.stream": cmp.Or(c.Bus.Stream, busconfig.DefaultTrafficStream), "bus.parked_stream": cmp.Or(c.Bus.ParkedStream, busconfig.DefaultParkedStream)} {
		if l.Stream == other {
			errs = append(errs, fmt.Errorf("logfeed.stream %q must be a stream of its own, not %s", l.Stream, name))
		}
	}
	if f := l.Flush(c.Ingest.FlushInterval); f >= c.Ingest.AckWait {
		errs = append(errs, fmt.Errorf("logfeed.flush_interval %s must be below ingest.ack_wait %s", f, c.Ingest.AckWait))
	}
	// Each stream's limit is its share scaled by 1.25, as bus.FeedStreamConfig computes it; the server takes one below a byte as none.
	if share := l.MaxBytes.Int64() / int64(max(l.LeaseGroups, 1)); share+share/4 < 1 {
		errs = append(errs, fmt.Errorf("logfeed.max_bytes %d leaves no limit for each of %d group streams", l.MaxBytes.Int64(), l.LeaseGroups))
	}
	if len(l.PlacementTags) > 0 && l.Replicas > 1 {
		errs = append(errs, fmt.Errorf("logfeed.placement_tags places streams of one replica only, not logfeed.replicas %d", l.Replicas))
	}
	if l.DuplicateWindow <= l.ReorderWindow {
		errs = append(errs, fmt.Errorf("logfeed.duplicate_window %s must exceed logfeed.reorder_window %s", l.DuplicateWindow, l.ReorderWindow))
	}
	check := func(where string, rules []DeviceRule) {
		for i, r := range rules {
			if (r.Token == "") == (r.Session == nil) || r.Device == "" {
				errs = append(errs, fmt.Errorf("%s[%d] must name a token or a session, not both, and a device", where, i))
			}
		}
	}
	check("logfeed.devices", l.Devices)
	for equipment, rules := range l.DeviceOverrides {
		check("logfeed.device_overrides."+equipment, rules)
	}

	return errs
}

// checkPairs refuses a key given without the key it needs, or beside one it excludes.
func (c *Config) checkPairs() []error {
	var errs []error
	if (c.API.TLSCertFile == "") != (c.API.TLSKeyFile == "") {
		errs = append(errs, errors.New("api.tls_cert_file and api.tls_key_file go together"))
	}
	if (c.Bus.CertFile == "") != (c.Bus.KeyFile == "") {
		errs = append(errs, errors.New("bus.cert_file and bus.key_file go together, for mutual TLS"))
	}
	if c.Bus.CredsFile != "" && c.Bus.User != "" {
		errs = append(errs, errors.New("bus.creds_file and bus.user are exclusive"))
	}
	if c.Metrics.Pprof && c.Metrics.Listen == "" {
		errs = append(errs, errors.New("metrics.pprof needs metrics.listen, the listener its profiles are served on"))
	}

	return errs
}

// checkPeople refuses people's sign-in without what it needs (api.md §10.2 *People's sign-in*):
// the service tokens' IdP with another audience, a client secret, an https public URL and a session key.
func (c *Config) checkPeople() []error {
	p := c.Auth.People
	if p.ClientID == "" {
		return nil
	}
	var errs []error
	if c.Auth.OIDC.Issuer == "" {
		errs = append(errs, errors.New("auth.people.client_id needs auth.oidc.issuer, the IdP people sign in at"))
	}
	if p.ClientID == c.Auth.OIDC.Audience {
		errs = append(errs, errors.New("auth.people.client_id must differ from auth.oidc.audience, so an ID token never passes as a service token"))
	}
	if p.ClientSecretRef == "" || p.ClientSecret == "" {
		errs = append(errs, errors.New("auth.people.client_secret_ref must name the client's secret"))
	}
	if u, err := neturl.Parse(c.API.PublicURL); err != nil || u.Scheme != "https" || u.Host == "" {
		errs = append(errs, errors.New("auth.people needs api.public_url, an https URL: the redirect URL is under it"))
	}
	if c.Keys.Session.Issuing == "" {
		errs = append(errs, errors.New("auth.people needs a keys.session issuing key id"))
	}
	for _, s := range p.Scopes {
		if s == "" || strings.ContainsAny(s, " \t\r\n") {
			errs = append(errs, fmt.Errorf("auth.people.scopes: %q is not one scope", s))
		}
	}

	return errs
}
