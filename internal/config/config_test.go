package config

import (
	"cmp"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// yaml is a configuration holding the keys no default supplies, catalog, bus and store replaced when given, and extra appended.
func yaml(catalog, bus, store, extra string) string {
	return "catalog:\n" + cmp.Or(catalog, "  dsn: /var/lib/tracekeep/catalog.db\n") +
		"bus:\n" + cmp.Or(bus, "  url: nats://bus:4222\n  subject_prefix: tk\n  claim_bucket: claims\n") +
		"store:\n" + cmp.Or(store, "  s3:\n    bucket: packs\n    access_key_id: ak\n    secret_access_key: sk\n") + extra
}

var minimal = yaml("", "", "", "")

func write(t *testing.T, yaml string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "tracekeep.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}

	return path
}

// The defaults are the service defaults (T-12, T-25) and the plan's two.
func TestDefaults(t *testing.T) {
	t.Parallel()
	c, err := Load(write(t, minimal))
	if err != nil {
		t.Fatal(err)
	}
	for name, got := range map[string]time.Duration{
		"retention": c.Retention, "ingest.flush_interval": c.Ingest.FlushInterval, "ingest.ack_wait": c.Ingest.AckWait,
		"parking.redelivery_delay": c.Parking.RedeliveryDelay, "ingest.lease": c.Ingest.Lease, "ingest.stop_timeout": c.Ingest.StopTimeout,
		"compact.quiet_period": c.Compact.QuietPeriod, "compact.redelivery_slack": c.Compact.RedeliverySlack,
		"compact.inactivity": c.Compact.Inactivity, "compact.delete_delay": c.Compact.DeleteDelay,
		"store.download_lifetime": c.Store.DownloadLifetime,
	} {
		want := map[string]time.Duration{
			"retention": 30 * 24 * time.Hour, "ingest.flush_interval": 5 * time.Minute, "ingest.ack_wait": 7 * time.Minute,
			"parking.redelivery_delay": time.Minute, "ingest.lease": time.Minute, "ingest.stop_timeout": 20 * time.Second,
			"compact.quiet_period": 15 * time.Minute, "compact.redelivery_slack": 2 * time.Minute,
			"compact.inactivity": 2 * time.Hour, "compact.delete_delay": time.Hour,
			"store.download_lifetime": 15 * time.Minute,
		}[name]
		if got != want {
			t.Errorf("%s = %s, want %s", name, got, want)
		}
	}
	if c.Catalog.Engine != "sqlite" || c.Store.Kind != "s3" || !c.Store.Presign || !c.Parking.Enabled || c.Ingest.BatchMaxBytes.Int64() != 64<<20 || c.Ingest.MaxRecordBytes.Int64() != 64<<20 ||
		c.Metrics.Listen != ":9090" || c.Metrics.Pprof || c.Compact.MergeAttempts != 1024 || c.Bus.Replicas != 1 {
		t.Errorf("config %+v, want the defaults", c)
	}
	if host, _ := os.Hostname(); c.Replica != host {
		t.Errorf("replica %q, want the host name %q", c.Replica, host)
	}
}

// A secret is read through its reference, never written in the file.
func TestSecretByReference(t *testing.T) {
	t.Parallel()
	secret := filepath.Join(t.TempDir(), "dsn")
	if err := os.WriteFile(secret, []byte("user:pw@tcp(db:3306)/catalog"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(write(t, yaml("  engine: mariadb\n  dsn_ref: file://"+secret+"\n", "", "", "")))
	if err != nil {
		t.Fatal(err)
	}
	if c.Catalog.DSN != "user:pw@tcp(db:3306)/catalog" {
		t.Errorf("DSN %q, want the referenced file's", c.Catalog.DSN)
	}
}

// An environment variable overrides the file.
func TestEnvironmentOverrides(t *testing.T) {
	t.Setenv("TRACEKEEP_INGEST_FLUSH_INTERVAL", "2m")
	t.Setenv("TRACEKEEP_PARKING_ENABLED", "false")
	t.Setenv("TRACEKEEP_METRICS_PPROF", "true")
	t.Setenv("TRACEKEEP_BUS_REPLICAS", "3")
	c, err := Load(write(t, minimal+"ingest:\n  flush_interval: 4m\n"))
	if err != nil {
		t.Fatal(err)
	}
	if c.Ingest.FlushInterval != 2*time.Minute || c.Parking.Enabled || !c.Metrics.Pprof || c.Bus.Replicas != 3 {
		t.Errorf("flush interval %s, parking %v, pprof %v, bus replicas %d; want the environment's",
			c.Ingest.FlushInterval, c.Parking.Enabled, c.Metrics.Pprof, c.Bus.Replicas)
	}
}

// Every rule refuses the configuration that breaks it, naming the key.
func TestValidation(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ yaml, want string }{
		"no bus url":          {yaml("", "  subject_prefix: tk\n  claim_bucket: claims\n", "", ""), "URL"},
		"unknown engine":      {yaml("  engine: postgres\n  dsn: x\n", "", "", ""), "Engine"},
		"ack wait below F":    {yaml("", "", "", "ingest:\n  flush_interval: 5m\n  ack_wait: 5m\n"), "ingest.ack_wait"},
		"fs store, no dir":    {yaml("", "", "  kind: fs\n", ""), "store.dir"},
		"s3 store, no bucket": {yaml("", "", "  kind: s3\n", ""), "store.s3.bucket"},
		"two credentials":     {yaml("", "  url: nats://bus:4222\n  subject_prefix: tk\n  claim_bucket: claims\n  user: u\n  creds_file: /c\n", "", ""), "exclusive"},
		"cert, no key":        {yaml("", "  url: nats://bus:4222\n  subject_prefix: tk\n  claim_bucket: claims\n  cert_file: /c\n", "", ""), "bus.key_file"},
		"key, no cert":        {yaml("", "  url: nats://bus:4222\n  subject_prefix: tk\n  claim_bucket: claims\n  key_file: /k\n", "", ""), "bus.cert_file"},
		"s3, no access key":   {yaml("", "", "  s3:\n    bucket: packs\n    secret_access_key: sk\n", ""), "store.s3.access_key_id"},
		"s3, no secret":       {yaml("", "", "  s3:\n    bucket: packs\n    access_key_id: ak\n", ""), "store.s3.secret_access_key"},
		"pprof, no listener":  {yaml("", "", "", "metrics:\n  listen: \"\"\n  pprof: true\n"), "metrics.pprof"},
		"no merge attempts":   {yaml("", "", "", "compact:\n  merge_attempts: 0\n"), "MergeAttempts"},
		"no bus replica":      {yaml("", "  url: nats://bus:4222\n  subject_prefix: tk\n  claim_bucket: claims\n  replicas: 0\n", "", ""), "Replicas"},
		"six bus replicas":    {yaml("", "  url: nats://bus:4222\n  subject_prefix: tk\n  claim_bucket: claims\n  replicas: 6\n", "", ""), "Replicas"},
	} {
		if _, err := Load(write(t, tc.yaml)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Load = %v, want an error naming %s", name, err, tc.want)
		}
	}
}

// Q must exceed F + ack_wait + the redelivery slack strictly (catalog.md §7.3, T-25, T-41).
func TestQuietPeriodBound(t *testing.T) {
	t.Parallel()
	timing := func(q string) string {
		return yaml("", "", "", "ingest:\n  flush_interval: 5m\n  ack_wait: 7m\ncompact:\n  redelivery_slack: 2m\n  quiet_period: "+q+"\n")
	}
	for q, ok := range map[string]bool{"13m59s": false, "14m": false, "14m1s": true, "15m": true} {
		_, err := Load(write(t, timing(q)))
		if ok && err != nil {
			t.Errorf("Q %s: Load = %v, want it accepted", q, err)
		}
		if !ok && (err == nil || !strings.Contains(err.Error(), "compact.quiet_period")) {
			t.Errorf("Q %s: Load = %v, want an error naming compact.quiet_period", q, err)
		}
	}
	// Raising F or ack_wait raises the bound.
	if _, err := Load(write(t, yaml("", "", "", "ingest:\n  flush_interval: 6m\n  ack_wait: 7m\n"))); err == nil {
		t.Error("the default Q under a 6-minute F = nil, want refused")
	}
}

// D must exceed the download URL's lifetime by more than twice two minutes of clock skew (compactor.md §8.3).
func TestDeleteDelayBound(t *testing.T) {
	t.Parallel()
	timing := func(d string) string {
		return yaml("", "", "  s3:\n    bucket: packs\n    access_key_id: ak\n    secret_access_key: sk\n  download_lifetime: 15m\n", "compact:\n  delete_delay: "+d+"\n")
	}
	for d, ok := range map[string]bool{"17m1s": false, "19m": false, "19m1s": true, "1h": true} {
		_, err := Load(write(t, timing(d)))
		if ok && err != nil {
			t.Errorf("D %s: Load = %v, want it accepted", d, err)
		}
		if !ok && (err == nil || !strings.Contains(err.Error(), "compact.delete_delay")) {
			t.Errorf("D %s: Load = %v, want an error naming compact.delete_delay", d, err)
		}
	}
}

// dev's configuration is valid, its stores under the given directory.
func TestDev(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c, err := Dev(dir, "nats://127.0.0.1:4222", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for _, flush := range []time.Duration{time.Second, 10 * time.Second, 5 * time.Minute} {
		d, err := Dev(dir, "nats://127.0.0.1:4222", flush)
		if err != nil {
			t.Errorf("Dev with flush %s = %v", flush, err)
			continue
		}
		// dev derives Q a minute above its bound.
		if want := d.Ingest.FlushInterval + d.Ingest.AckWait + d.Compact.RedeliverySlack + time.Minute; d.Compact.QuietPeriod != want {
			t.Errorf("dev's Q with flush %s = %s, want %s", flush, d.Compact.QuietPeriod, want)
		}
	}
	if c.Catalog.DSN != filepath.Join(dir, "catalog.db") || c.Store.Dir != filepath.Join(dir, "packs") || c.Ingest.FlushInterval != 2*time.Second ||
		c.Ingest.AckWait <= c.Ingest.FlushInterval || !c.Parking.Enabled || c.Retention != 30*24*time.Hour {
		t.Errorf("dev configuration %+v", c)
	}
}

// Each bounded duration and size is refused one past its maximum, naming its key, and taken at it;
// the JWKS's fetch interval must be below its TTL.
func TestMaxima(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ key, at, past string }{
		{"auth.oidc.leeway", "auth:\n  oidc:\n    leeway: 5m\n", "auth:\n  oidc:\n    leeway: 5m1s\n"},
		{"auth.people.session_lifetime", "auth:\n  people:\n    session_lifetime: 24h\n", "auth:\n  people:\n    session_lifetime: 24h1s\n"},
		{"auth.people.login_lifetime", "auth:\n  people:\n    login_lifetime: 1h\n", "auth:\n  people:\n    login_lifetime: 1h1s\n"},
		{"auth.people.exchange_timeout", "auth:\n  people:\n    exchange_timeout: 1m\n", "auth:\n  people:\n    exchange_timeout: 1m1s\n"},
		{"auth.oidc.jwks_ttl", "auth:\n  oidc:\n    jwks_ttl: 24h\n", "auth:\n  oidc:\n    jwks_ttl: 24h1s\n"},
		{"auth.oidc.fetch_interval", "auth:\n  oidc:\n    jwks_ttl: 2h\n    fetch_interval: 1h\n", "auth:\n  oidc:\n    jwks_ttl: 2h\n    fetch_interval: 1h1s\n"},
		{"auth.oidc.fetch_interval", "auth:\n  oidc:\n    jwks_ttl: 1m\n    fetch_interval: 59s\n", "auth:\n  oidc:\n    jwks_ttl: 1m\n    fetch_interval: 1m\n"},
		{"keys.vault.timeout", "keys:\n  vault:\n    timeout: 1m\n", "keys:\n  vault:\n    timeout: 1m1s\n"},
		{"ingest.stop_timeout", "ingest:\n  stop_timeout: 10m\n", "ingest:\n  stop_timeout: 10m1s\n"},
		{"ingest.max_record_bytes", "ingest:\n  max_record_bytes: 255MiB\n", "ingest:\n  max_record_bytes: 267386881\n"},
	} {
		if _, err := Load(write(t, minimal+tc.at)); err != nil {
			t.Errorf("%s at its maximum = %v", tc.key, err)
		}
		if _, err := Load(write(t, minimal+tc.past)); err == nil || !strings.Contains(err.Error(), tc.key) {
			t.Errorf("%s past its maximum = %v, want an error naming it", tc.key, err)
		}
	}
}

// The host log feed's defaults are logfeed.md §15.11's, its F ingest's unless set, and its rule table accepted as given.
func TestLogfeedDefaults(t *testing.T) {
	t.Parallel()
	c, err := Load(write(t, yaml("", "", "", "logfeed:\n  devices:\n    - token: \"1\"\n      device: eqp\n    - session: 2\n      device: lp1\n")))
	if err != nil {
		t.Fatal(err)
	}
	l := c.Logfeed
	if l.Enabled || l.Stream != "TRACEKEEP_LOGFEED" || l.Prefix != "tklog" || l.LeaseGroups != 32 || l.MaxBytes.Int64() != 40<<30 || l.Replicas != 1 || len(l.PlacementTags) != 0 ||
		l.DuplicateWindow != 2*time.Minute || l.MaxAckPending != 100_000 || l.ReorderWindow != 30*time.Second || l.PairingWindow != 3 ||
		l.IdlePeriod != 24*time.Hour || l.MainDevice != "eqp" || l.Flush(c.Ingest.FlushInterval) != 5*time.Minute {
		t.Errorf("logfeed %+v, want the defaults", l)
	}
	if len(l.Devices) != 2 || l.Devices[1].Session == nil || *l.Devices[1].Session != 2 {
		t.Errorf("devices %+v, want the two rules", l.Devices)
	}
}

// A feed is refused whose prefix shares a first token with the traffic or parking prefix, whose F outlasts ingest's ack_wait,
// whose max_bytes gives a group stream no representable limit, whose placement tags would place streams of more than one replica,
// whose duplicate window is no longer than its reorder window,
// and whose device rule names both or neither of a token and a session.
func TestLogfeedValidation(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ extra, want string }{
		"the traffic prefix's token": {"logfeed:\n  prefix: tk.log\n", "bus.subject_prefix"},
		"the parking prefix's token": {"logfeed:\n  prefix: tkpark\n", "bus.park_prefix"},
		"F past ack_wait":            {"logfeed:\n  flush_interval: 8m\n", "logfeed.flush_interval"},
		"a short duplicate window":   {"logfeed:\n  duplicate_window: 30s\n", "logfeed.duplicate_window"},
		"no lease group":             {"logfeed:\n  lease_groups: 0\n", "LeaseGroups"},
		"a rule of both":             {"logfeed:\n  devices:\n    - token: \"1\"\n      session: 1\n      device: eqp\n", "logfeed.devices[0]"},
		"a rule of neither":          {"logfeed:\n  device_overrides:\n    T1:\n      - device: eqp\n", "logfeed.device_overrides.T1[0]"},
		"the traffic stream":         {"logfeed:\n  stream: TRACEKEEP_TRAFFIC\n", "bus.stream"},
		"the parking stream":         {"logfeed:\n  stream: TRACEKEEP_PARKED\n", "bus.parked_stream"},
		"no pending":                 {"logfeed:\n  max_ack_pending: 0\n", "MaxAckPending"},
		"no pairing window":          {"logfeed:\n  pairing_window: 0\n", "PairingWindow"},
		"no reorder window":          {"logfeed:\n  reorder_window: 0s\n", "ReorderWindow"},
		"a tiny duplicate window":    {"logfeed:\n  duplicate_window: 50ms\n  reorder_window: 10ms\n", "DuplicateWindow"},
		"no main device":             {"logfeed:\n  main_device: \"\"\n", "MainDevice"},
		"tags over three replicas":   {"logfeed:\n  replicas: 3\n  placement_tags: [a, b]\n", "logfeed.placement_tags"},
		"no replica":                 {"logfeed:\n  replicas: 0\n", "Replicas"},
		"a share below a byte":       {"logfeed:\n  max_bytes: 31\n", "logfeed.max_bytes"},
		"a limit past int64":         {"logfeed:\n  lease_groups: 1\n  max_bytes: 7EiB\n", "logfeed.max_bytes"},
	} {
		if _, err := Load(write(t, yaml("", "", "", tc.extra))); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Load = %v, want an error naming %s", name, err, tc.want)
		}
	}
}
