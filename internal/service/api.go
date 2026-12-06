package service

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/arloliu/tracekeep/internal/admin"
	"github.com/arloliu/tracekeep/internal/api"
	"github.com/arloliu/tracekeep/internal/auth"
	"github.com/arloliu/tracekeep/internal/catalog"
	"github.com/arloliu/tracekeep/internal/config"
	"github.com/arloliu/tracekeep/internal/ingest"
	"github.com/arloliu/tracekeep/internal/keys"
	"github.com/arloliu/tracekeep/internal/metrics"
	"github.com/arloliu/tracekeep/internal/records"
	"github.com/arloliu/tracekeep/internal/store"
	"github.com/arloliu/tracekeep/web"
)

// apiShutdown bounds how long the requests in flight may finish when the api role stops, before their connections are closed.
const apiShutdown = 10 * time.Second

// apiIdle closes a keep-alive connection, HTTP/1.1 or HTTP/2, that carries no request for this long.
const apiIdle = 2 * time.Minute

// exportPoll is how often an api replica looks for an export job to claim.
const exportPoll = 2 * time.Second

// API runs the api role until ctx ends (architecture.md §3.1): the machine API and its downloads on api.listen,
// over TLS with client certificates verified when given.
// It is ready once its listener is bound and the catalog answers (api.md §10.1 *Downloads*).
func API(ctx context.Context, e *Env) error {
	e.ready("api", failing(errStarting))
	e.warnPlain()
	defer e.ready("api", failing(errStopped))
	c := e.Config
	var m *metrics.API
	if e.Metrics != nil {
		var err error
		if m, err = metrics.NewAPI(e.Metrics); err != nil {
			return err
		}
	}
	log := e.Log.With("role", "api")
	client, err := idpClient(c.Auth.OIDC.CAFile)
	if err != nil {
		return err
	}
	idp := verifier(&c.Auth, client, log)
	// The verifier's fetches end with the role, however it returns (api.md §10.2 *IdP outage*).
	defer func() { _ = idp.Close() }()
	if e.verifierBuilt != nil {
		e.verifierBuilt(idp)
	}
	s := &api.Server{
		Catalog: e.Catalog, QuietPeriod: c.Compact.QuietPeriod, Store: e.Store, Metrics: m, Log: log, Dev: e.Dev,
		Auth: authenticator(&c.Auth, idp, nil, m, log),
		Downloads: api.Downloads{
			PublicURL: c.API.PublicURL, Lifetime: c.Store.DownloadLifetime, Margin: c.API.DownloadMargin, Floor: c.API.DownloadFloor,
			DeleteDelay: c.Compact.DeleteDelay, Now: e.Now,
		},
		DigestLimit: &api.DigestLimit{Rate: c.API.DigestRate, Burst: c.API.DigestBurst},
		Exports: api.ExportConfig{
			Bounds: api.ExportBounds{
				MaxHours: c.Exports.MaxHours, MaxPacks: c.Exports.MaxPacks, MaxBytes: c.Exports.MaxBytes, MaxBundleBytes: c.Exports.MaxBundleBytes,
			},
			WorkDir: c.Exports.WorkDir, Lease: c.Exports.Lease, PutTimeout: c.Exports.PutTimeout, Retention: c.Exports.Retention,
			MaxAttempts: c.Exports.MaxAttempts, MaxRunning: c.Exports.MaxRunning,
		},
		Web: web.FS(),
		Records: api.RecordReads{
			MaxReads: c.API.Records.MaxReads, MaxReaders: c.API.Records.MaxReaders, MaxLookupPacks: c.API.Records.MaxLookupPacks, HeldBytes: c.API.Records.HeldBytes,
			SendTimeout: c.API.Records.SendTimeout,
		},
	}
	// Every handler is counted, so the role returns only once none runs: the catalog and the store outlive them all.
	var inFlight sync.WaitGroup
	handler := s.Handler()
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			inFlight.Add(1)
			defer inFlight.Done()
			handler.ServeHTTP(w, r)
		}),
		// No WriteTimeout: a record stream or a download may rightly run long; only a connection between requests is bounded.
		ReadHeaderTimeout: 10 * time.Second, IdleTimeout: cmp.Or(e.apiIdle, apiIdle), Protocols: new(http.Protocols),
		ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetHTTP2(true)
	if srv.TLSConfig, err = serverTLS(&c.API, &c.Auth.MTLS, log); err != nil {
		return err
	}
	ln := e.apiListener
	if ln == nil {
		if ln, err = net.Listen("tcp", c.API.Listen); err != nil {
			return fmt.Errorf("service: api: %w", err)
		}
	}
	defer ln.Close()
	e.apiAddr.Store(ln.Addr().String())
	if e.apiBound != nil {
		e.apiBound()
	}
	if e.listening != nil {
		e.listeningOnce.Do(func() { close(e.listening) })
	}
	if err := e.downloads(ctx, &s.Downloads, m); err != nil {
		return err
	}
	if err := e.sessions(ctx); err != nil {
		return err
	}
	if c.Auth.People.ClientID != "" {
		if s.People, err = e.people(idp, client, m, log); err != nil {
			return err
		}
		// The handler reads s.Auth only once the server serves, after this.
		s.Auth = authenticator(&c.Auth, idp, s.People, m, log)
	}
	// The admin commands' keys, after downloads named what a missing download key costs; Restore and Digest share them.
	if s.Admin, err = e.Admin(""); err != nil {
		return err
	}
	if s.Keys, err = e.Keys(); err != nil {
		return err
	}
	e.ready("api", e.Catalog.Ping)
	log.Info("api: serving", "listen", ln.Addr().String(), "presigned", s.Downloads.Presigner != nil)
	served := make(chan error, 1)
	exporting := make(chan error, 1)
	wctx, stopWorkers := context.WithCancel(ctx)
	defer stopWorkers()
	go func() { exporting <- s.RunExports(wctx, c.Replica, exportPoll) }()
	go func() { served <- srv.ServeTLS(ln, "", "") }()
	// Workers that end early, with an error or none, end the role through the same draining as a cancellation.
	var workersEnded bool
	var workersErr error
	select {
	case err := <-served:
		return errors.Join(fmt.Errorf("service: api: %w", err), waitWorkers(stopWorkers, exporting))
	case workersErr = <-exporting:
		workersEnded = true
	case <-ctx.Done():
	}

	return e.drainAPI(ctx, srv, &inFlight, exportWorkers{stop: stopWorkers, done: exporting, ended: workersEnded, err: workersErr})
}

// exportWorkers is the api role's export workers: how to stop them, their end, and whether and how they already ended.
type exportWorkers struct {
	stop  context.CancelFunc
	done  <-chan error
	ended bool
	err   error
}

// drainAPI shuts srv down within the bound and waits for its handlers and the export workers;
// it returns nil on a stop that drained cleanly, and otherwise why the role failed.
func (e *Env) drainAPI(ctx context.Context, srv *http.Server, inFlight *sync.WaitGroup, w exportWorkers) error {
	// Unready before the listener closes, so probes take the replica out of rotation rather than find it refusing.
	e.ready("api", failing(errStopping))
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cmp.Or(e.apiShutdown, apiShutdown))
	defer cancel()
	err := srv.Shutdown(sctx)
	if err != nil {
		// Past the bound, the connections close, which cancels their requests' contexts, and the handlers end.
		err = errors.Join(fmt.Errorf("service: api: shutdown: %w", err), srv.Close())
	}
	inFlight.Wait()
	if w.ended {
		if w.err != nil {
			err = errors.Join(err, fmt.Errorf("service: api: exports: %w", w.err))
		}
	} else {
		err = errors.Join(err, waitWorkers(w.stop, w.done))
	}
	if err != nil {
		return err
	}
	if w.ended && ctx.Err() == nil {
		return errors.New("service: api: the export workers stopped")
	}

	// A stop is how the role is asked to end, as the other roles treat it: no error.
	return nil
}

// idpClient is the client of the IdP's discovery, JWKS and token exchange when auth.oidc.ca_file is set:
// the system's roots and the file's certificates; a default client otherwise.
func idpClient(caFile string) (*http.Client, error) {
	if caFile == "" {
		return &http.Client{}, nil
	}
	b, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("service: api: auth.oidc.ca_file: %w", err)
	}
	pool, err := x509.SystemCertPool()
	if err != nil {
		pool = x509.NewCertPool()
	}
	if !pool.AppendCertsFromPEM(b) {
		return nil, fmt.Errorf("service: api: auth.oidc.ca_file %s holds no PEM certificate", caFile)
	}
	tr, _ := http.DefaultTransport.(*http.Transport)
	tr = tr.Clone()
	tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}

	return &http.Client{Transport: tr}, nil
}

// verifier is the IdP's verifier of a, fetching with client (nil for the default) and logging its failed fetches to log,
// shared by service tokens and people's sign-in, or nil without an issuer.
func verifier(a *config.Auth, client *http.Client, log *slog.Logger) *auth.Verifier {
	o := a.OIDC
	if o.Issuer == "" {
		return nil
	}

	return auth.NewVerifier(auth.OIDCConfig{
		Issuer: o.Issuer, Audience: o.Audience, PeopleClient: a.People.ClientID, RolesClaim: o.RolesClaim, Roles: o.Roles,
		TTL: o.JWKSTTL, MinInterval: o.FetchInterval, Leeway: o.Leeway, Client: client, Log: log,
	})
}

// people is the configured people's sign-in at idp under the session keys (api.md §10.2 *People's sign-in*).
func (e *Env) people(idp *auth.Verifier, client *http.Client, m *metrics.API, log *slog.Logger) (*auth.People, error) {
	p := e.Config.Auth.People
	if idp == nil {
		return nil, errors.New("service: api: auth.people needs auth.oidc.issuer")
	}
	k, err := e.Keys()
	if err != nil {
		return nil, err
	}
	cfg := auth.PeopleConfig{
		ClientID: p.ClientID, ClientSecret: p.ClientSecret, PublicURL: e.Config.API.PublicURL, Scopes: p.Scopes,
		RolesClaim: p.RolesClaim, Roles: p.Roles,
		SessionLifetime: p.SessionLifetime, LoginLifetime: p.LoginLifetime, ExchangeTimeout: p.ExchangeTimeout,
		Client: client, Now: e.Now, Log: log,
	}
	if m != nil {
		cfg.Failures, cfg.Logins = m, m
	}

	return auth.NewPeople(cfg, idp, &auth.Cookies{Keys: k, Leeway: e.Config.Auth.OIDC.Leeway, Now: e.Now}), nil
}

// authenticator builds the checks of a over idp and people's sign-in, nil for none, counting refusals in m.
func authenticator(a *config.Auth, idp *auth.Verifier, people *auth.People, m *metrics.API, log *slog.Logger) *auth.Authenticator {
	cfg := auth.AuthenticatorConfig{MTLS: a.MTLS.Subjects, StaticEnabled: a.Static.Enabled, People: people, Log: log}
	if m != nil {
		cfg.Failures = m
	}
	if idp != nil {
		cfg.OIDC = idp
	}
	for _, t := range a.Static.Tokens {
		cfg.Static = append(cfg.Static, auth.StaticToken{Token: t.Token, Subject: t.Subject, Roles: t.Roles})
	}

	return auth.NewAuthenticator(cfg)
}

// downloads readies dl: presigned URLs where the store presigns and presigning is on, once a presigned GET is shown to work,
// and otherwise download tokens under the download keys, which need a public URL.
func (e *Env) downloads(ctx context.Context, dl *api.Downloads, m *metrics.API) error {
	c := e.Config
	if p, ok := e.Store.(store.Presigner); ok && c.Store.Presign {
		if err := checkPresign(ctx, p); err != nil {
			return err
		}
		dl.Presigner = p

		return nil
	}
	if dl.PublicURL == "" || c.Keys.Download.Issuing == "" {
		return errors.New("service: api: downloads go through the API (the store does not presign, or store.presign is off), " +
			"which needs api.public_url and a keys.download issuing key id")
	}
	k, err := e.Keys()
	if err != nil {
		return err
	}
	dl.Tokens = &auth.Downloads{Keys: k, Now: e.Now}
	if m != nil {
		dl.Tokens.Failures = m
	}
	// The issuing key resolves and binds now, so a bad key fails the start rather than the first URL.
	_, _, err = k.Issuing(ctx, catalog.KindDownload)

	return err
}

// sessions resolves and binds every accepted session key id (masking-keys.md §9, T-48), so this replica validates every cookie
// without the provider once it is ready, and a key it cannot resolve fails the start.
func (e *Env) sessions(ctx context.Context) error {
	if len(e.Config.Keys.Session.Accepted) == 0 {
		return nil
	}
	k, err := e.Keys()
	if err != nil {
		return err
	}
	for _, id := range e.Config.Keys.Session.Accepted {
		if _, err := k.Accepted(ctx, catalog.KindSession, id); err != nil {
			return fmt.Errorf("service: api: session key id %s: %w", id, err)
		}
	}

	return nil
}

// checkPresign presigns a GET of a key that does not exist and fetches it (storage.md §5.2 *Downloads*):
// not-found shows the store accepts the signature, and anything else, a redirect included, fails the start.
// Its errors never carry the signed URL, nor a presigning failure's text, which is the store's.
func checkPresign(ctx context.Context, p store.Presigner) error {
	u, _, err := p.PresignGet(ctx, "tracekeep-presign-check/"+rand.Text(), time.Now().Add(time.Minute))
	if err != nil {
		return fmt.Errorf("service: api: presign: %w", records.Keyless(err))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, http.NoBody)
	if err != nil {
		return errors.New("service: api: presign: the store's presigned URL does not parse")
	}
	client := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("service: api: the presign check's GET %s; turn store.presign off if readers cannot use the store's presigned URLs", failure(err))
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		// The status code alone: a reason phrase is the store's text, which can quote the signed URL.
		return fmt.Errorf("service: api: the store answers a presigned GET %d, not 404: turn store.presign off if readers cannot use its presigned URLs", resp.StatusCode)
	}

	return nil
}

// failure classifies a failed request in words of its own, since the error's text can quote the signed URL,
// a redirect's Location included.
func failure(err error) string {
	var nerr net.Error
	var terr *tls.CertificateVerificationError
	var oerr *net.OpError
	switch {
	case errors.As(err, &nerr) && nerr.Timeout():
		return "timed out"
	case errors.As(err, &terr):
		return "failed: the store's certificate does not verify"
	case errors.As(err, &oerr) && oerr.Op == "dial":
		return "failed: the store does not answer"
	default:
		return "failed"
	}
}

// APIListening returns a channel closed once the api role's listener is bound, which an Env made by Open has.
func (e *Env) APIListening() <-chan struct{} { return e.listening }

// APIAddr is the address the api role listens on, empty before it is bound.
func (e *Env) APIAddr() string {
	a, _ := e.apiAddr.Load().(string)

	return a
}

// Admin is the admin commands' operations in this process, actor naming the operator in their audit rows.
func (e *Env) Admin(actor string) (*admin.Admin, error) {
	k, err := e.Keys()
	if err != nil {
		return nil, err
	}
	builtin, err := ingest.Builtin(e.Config.Ingest.MaxFrameLen, e.AllowUnversioned)
	if err != nil {
		return nil, err
	}

	a := &admin.Admin{
		Catalog: e.Catalog, Bus: e.JS, Config: e.Bus(), Actor: actor, Keys: k, Classifier: builtin.Name, MaxFrameLen: builtin.MaxFrameLen, Dev: e.Dev,
	}
	if e.Config.Logfeed.Enabled {
		f := e.Feed()
		a.Feed = &f
	}
	if e.Store != nil {
		a.Records = &records.Reader{
			Catalog: e.Catalog, Store: e.Store,
			MaxReaders: cmp.Or(e.Config.API.Records.MaxReaders, 16), HeldBytes: cmp.Or(e.Config.API.Records.HeldBytes, 64<<20),
		}
	}

	return a, nil
}

// Keys is the process's keys, those this configuration declares over the catalog, built at the first call and shared by every role;
// it resolves nothing until a key is used.
func (e *Env) Keys() (*keys.Keys, error) {
	e.keysMu.Lock()
	defer e.keysMu.Unlock()
	if e.keys != nil {
		return e.keys, nil
	}
	var m keys.Metrics
	if e.Metrics != nil {
		km, err := metrics.NewKeys(e.Metrics)
		if err != nil {
			return nil, err
		}
		m = km
	}
	kc, err := keysConfig(e.Config.Keys, e.Dev, m)
	if err != nil {
		return nil, err
	}
	if e.keys, err = keys.New(kc, e.Catalog); err != nil {
		return nil, err
	}

	return e.keys, nil
}

// keysConfig is the keys module's configuration from the service's: the declarations, the download purpose
// and, when a key id is declared with vault, the vault provider, which calls nothing until a key is first used.
func keysConfig(c config.Keys, dev bool, m keys.Metrics) (keys.Config, error) {
	kc := keys.Config{
		Dev: dev, Declared: map[string]keys.Declaration{}, Metrics: m,
		Download: keys.Purpose{Issuing: c.Download.Issuing, Accepted: c.Download.Accepted},
		Session:  keys.Purpose{Issuing: c.Session.Issuing, Accepted: c.Session.Accepted},
	}
	vault := false
	for id, d := range c.Declared {
		kc.Declared[id] = keys.Declaration{Provider: d.Provider, Ref: d.Ref, Version: d.Version, Kind: d.Kind}
		vault = vault || d.Provider == keys.ProviderVault
	}
	if vault {
		v := c.Vault
		p, err := keys.NewVault(keys.VaultConfig{
			Address: v.Address, CAFile: v.CAFile, Mount: v.Mount, Timeout: v.Timeout,
			Method: v.Auth.Method, AuthMount: v.Auth.Mount, Role: v.Auth.Role, TokenFile: v.Auth.TokenFile,
			RoleID: v.Auth.RoleID, SecretID: v.Auth.SecretID, Metrics: m,
		})
		if err != nil {
			return keys.Config{}, err
		}
		kc.Providers = map[string]keys.Provider{keys.ProviderVault: p}
	}

	return kc, nil
}

// waitWorkers stops the export workers and waits for them: their attempts end with their context, and the cleanup finishes what they leave.
func waitWorkers(stop context.CancelFunc, exporting <-chan error) error {
	stop()
	if err := <-exporting; err != nil {
		return fmt.Errorf("service: api: exports: %w", err)
	}

	return nil
}
