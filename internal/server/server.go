// Package server is skylite's HTTPS server: the client protocol of ADR 0005
// (docs/content/docs/decisions/0005-client-protocol.md) with the
// authentication of ADR 0006.
//
// This version serves PUT /v1/databases/{db}, which creates a database, the
// stateless query and describe requests on leaders and opt-in followers
// (see query.go), and write channels with autocommit writes, transactions
// and cancel on leaders (see channel.go). Each configured database has an
// office loop (internal/office). With a peer listener configured, a request
// this server cannot serve is forwarded one hop to the pod that can (see
// forward.go). resolve and GET status are answered by the leader (see
// resolve.go); resolve is forwarded to it, and another pod answers status
// with not_serving. Admission control is that of ADR 0005 decision 9 (see
// budget.go and admit), except that HTTP connections and running responses
// are not charged to the memory budget; a frame larger than the frame size
// is (frameRoom).
package server

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"golang.org/x/net/netutil"

	"github.com/RandomCodeSpace/skylite/internal/auth"
	"github.com/RandomCodeSpace/skylite/internal/engine"
	"github.com/RandomCodeSpace/skylite/internal/office"
	"github.com/RandomCodeSpace/skylite/internal/sqlpolicy"
	"github.com/RandomCodeSpace/skylite/internal/storage"
	"github.com/RandomCodeSpace/skylite/internal/storage/azureblob"
	"github.com/RandomCodeSpace/skylite/internal/storage/gcs"
	"github.com/RandomCodeSpace/skylite/internal/storage/localfs"
	"github.com/RandomCodeSpace/skylite/internal/storage/s3"
	"github.com/RandomCodeSpace/skylite/internal/wire"
)

// Limits of ADR 0005 decision 9 that wire.Limits does not carry.
const (
	headerDeadline = 10 * time.Second // header block read deadline
	bodyDeadline   = 30 * time.Second // body read deadline, from the end of the header block
	maxStreams     = 16               // concurrent streams per HTTP/2 connection
	maxConns       = 1024             // HTTP connections accepted
	probeConns     = 64               // connections the readiness probe accepts
	terminalMargin = time.Second      // a query's write deadline past its statement deadline
)

const (
	// idleTimeout closes a connection with no request running after this
	// long. ADR 0005 gives no value; 90 seconds is this server's choice.
	idleTimeout = 90 * time.Second
	// createTimeout bounds one database creation. It runs detached from the
	// request, so a client that goes away does not cut a create in half.
	createTimeout = 30 * time.Second
	// shutdownTimeout bounds the wait for running requests on shutdown.
	shutdownTimeout = 60 * time.Second
	// The page size and pages per base group of a new database.
	pageSize  = 4096
	groupSize = 256
)

// The concurrency bounds of ADR 0005 decision 9, per pod and per
// principal: requests other than cancel, close and resolve, stateless
// requests among them, cancel and close, and resolve.
const (
	maxRequests    = 1024
	maxRequestsBy  = 256
	maxStateless   = 256
	maxStatelessBy = 64
	maxControl     = 64
	maxControlBy   = 16
	maxResolves    = 64
	maxResolvesBy  = 16
	// maxRefreshWaits bounds the requests waiting for a refresh of an
	// issuer's signing keys, which hold no place in the bounds above while
	// they wait: a refresh may take its whole fetch timeout.
	maxRefreshWaits = 64
)

// engineConfig is each leader's configuration. The tail bound is the
// engine's largest; the temporary-file budget holds the undo journal of one
// statement that changes as many pages as the largest commit holds; the cache and the temporary-file budget are outside the
// memory budget (ADR 0005 decision 9, "the budget is the bound").
func engineConfig() engine.Config {
	return engine.Config{WALBound: 64 << 20, TailBound: 1 << 15, MaxMemory: connCeiling, TempBudget: 1 << 30, Cache: engine.NewCache(64 << 20)}
}

// Server serves the client protocol. Create it with New.
type Server struct {
	// probeLn and peerLn, if set, are the readiness probe's and the peer
	// listener's in place of cfg.ProbeListen and cfg.Peer.Listen; tests set
	// them to keep their ports bound.
	probeLn, peerLn net.Listener
	peer            *peer    // nil without cfg.Peer
	metrics         *metrics // nil without a probe listener
	cfg             Config
	log             *slog.Logger
	guard           *auth.Guard
	store           storage.Store
	cert            *tls.Certificate
	limits          wire.Limits

	policy   *sqlpolicy.Policy
	pool     *pool
	engine   engine.Config
	dbs      map[string]*database // the configured databases
	dir      string               // the leaders' local files
	stopping atomic.Bool          // Serve is shutting down: not ready
	instance string               // this process's instance identifier, which channel tokens name
	peered   atomic.Bool          // this process's peer record is published (announcePeer)

	// chMu guards the channel tables, their channels and write locks, and
	// the counts below (channel.go).
	chMu         sync.Mutex
	nChans       int   // channels on this server, ended but unsettled ones included
	held, replay int64 // held result rows, retained replay data
	chl          chLimits
	afterCommit  func() error  // nil; a test sets it to fail a write after its COMMIT
	hdrSem       chan struct{} // header reads in flight for resolves (resolve.go)
	// nil; a test sets them to act between the sweep's start on a database
	// and its look at the channel table, between a resolve's step 1 and its
	// observation, and between an open's choice of table and its insert.
	sweepGap, resolveGap, openGap func()

	budget              int64 // the memory budget, divided by shares
	bodyMu              sync.Mutex
	bodyUsed, bodyShare int64            // request bodies' share of the memory budget, charged at 8 × Content-Length
	bodyBy              map[string]int64 // the charge per principal, at most a quarter of the share
	bodyFreed           chan struct{}    // closed when a charge is released, if a frame waits for room (frameRoom)
	framesHeld          int              // frames charged by frameRoom
	statementTime       time.Duration

	// admMu guards the concurrency bounds (admit).
	admMu                                   sync.Mutex
	requests, stateless, controls, resolves bound
	refreshes                               bound // pod only: no principal is known yet

	// The constants above, and the response deadline of limits, as set by
	// New; tests shorten them.
	headerDeadline, bodyDeadline, responseDeadline time.Duration
	idleTimeout, createTimeout, shutdownTimeout    time.Duration
	hopSlack                                       time.Duration
	maxConns                                       int
}

// New validates cfg, loads the TLS certificate and the JWKS files, and opens
// the storage backend. S3 and GCS take their credentials from their SDKs'
// default credential chains; Azure reads its shared key from the configured
// file or environment variable. A nil log discards log records. New sends no
// request.
func New(cfg Config, log *slog.Logger) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	from, container := "memory_budget", int64(0)
	if cfg.MemoryBudget == 0 {
		var err error
		if cfg.MemoryBudget, from, err = memoryBudget(cgroupRoot, debug.SetMemoryLimit(-1)); err != nil {
			return nil, err
		}
	} else {
		container, _ = containerLimit(cgroupRoot) // only for the warning below
	}
	s, err := newServer(cfg, log, nil)
	if err != nil {
		return nil, err
	}
	if container > 0 && s.budget > container {
		s.log.LogAttrs(context.Background(), slog.LevelWarn, "memory_budget exceeds the container's memory limit", slog.Int64("bytes", s.budget), slog.Int64("container_limit", container))
	}
	s.log.LogAttrs(context.Background(), slog.LevelInfo, "memory budget", slog.Int64("bytes", s.budget), slog.String("from", from),
		slog.Int64("body_share", s.bodyShare), slog.Int64("request_body_bytes", s.limits.RequestBodyBytes), slog.Int("sqlite_connections", s.pool.capacity))
	if s.store, err = openStore(context.Background(), cfg.Storage); err != nil {
		return nil, err
	}
	if err := s.addDatabases(); err != nil {
		if c, ok := s.store.(io.Closer); ok {
			_ = c.Close()
		}
		return nil, err
	}
	return s, nil
}

// newServer is New with the store given; New opens it after everything else
// has succeeded. Without cfg.MemoryBudget the budget is 2 GiB.
func newServer(cfg Config, log *slog.Logger, st storage.Store) (*Server, error) {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	budget := cmp.Or(cfg.MemoryBudget, defaultBudget)
	body, conns, bodyLimit := shares(budget, len(cfg.Databases))
	if n := len(cfg.Databases); n >= conns {
		least := budgetFor(n + 1)
		return nil, fmt.Errorf("server: the memory budget of %d MiB holds %d SQLite connections, and %d listed databases and the clients need %d: set memory_budget to at least %d MiB, or the memory limit to at least %d MiB",
			budget>>20, max(conns, 0), n, n+1, least>>20, (least/3*4+(1<<20)-1)>>20)
	}
	g, err := auth.New(cfg.Auth, nil, nil, log)
	if err != nil {
		return nil, err
	}
	if err := g.LoadKeyFiles(); err != nil {
		return nil, fmt.Errorf("server: %w", err)
	}
	l := wire.DefaultLimits()
	l.RequestBodyBytes = bodyLimit
	stmt := time.Duration(l.StatementMS) * time.Millisecond
	// The policy's time limit is the statement time; the request's deadline
	// on the engine's Run context lowers it.
	policy, err := sqlpolicy.New(sqlpolicy.Limits{Timeout: stmt})
	if err != nil {
		return nil, err
	}
	s := &Server{
		cfg: cfg, log: log, guard: g, store: st, limits: l,
		policy: policy, pool: newPool(conns - len(cfg.Databases)), engine: engineConfig(), budget: budget, bodyShare: body, bodyBy: map[string]int64{}, statementTime: stmt,
		requests: newBound(maxRequests, maxRequestsBy), stateless: newBound(maxStateless, maxStatelessBy),
		controls: newBound(maxControl, maxControlBy), resolves: newBound(maxResolves, maxResolvesBy), refreshes: newBound(maxRefreshWaits, 0),
		instance: rand.Text(), chl: defaultChLimits(), hdrSem: make(chan struct{}, headerReadsPod),
		headerDeadline: headerDeadline, bodyDeadline: bodyDeadline, responseDeadline: time.Duration(l.ResponseMS) * time.Millisecond,
		idleTimeout: idleTimeout, createTimeout: createTimeout, shutdownTimeout: shutdownTimeout, hopSlack: hopSlack, maxConns: maxConns,
	}
	if cfg.TLS != nil {
		c, err := tls.LoadX509KeyPair(cfg.TLS.CertFile, cfg.TLS.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("server: tls: %w", err)
		}
		s.cert = &c
	}
	if cfg.Peer != nil {
		if s.peer, err = newPeer(cfg.Peer); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// azureIdleConnTimeout drops idle connections before Azurite (5 s) or an
// intermediate proxy closes them; see package azureblob's documentation.
const azureIdleConnTimeout = 2 * time.Second

// maxAzureKeyFile bounds the shared key file; a key is 88 bytes of base64.
const maxAzureKeyFile = 4096

// azureStore wraps an azureblob.Store so closing the store closes the HTTP
// transport's idle connections.
type azureStore struct {
	*azureblob.Store
	close func()
}

func (s azureStore) Close() error {
	s.close()
	return nil
}

func openStore(ctx context.Context, c Storage) (storage.Store, error) {
	switch {
	case c.LocalFS != nil:
		return localfs.Open(c.LocalFS.Path)
	case c.S3 != nil:
		aws, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(c.S3.Region))
		if err != nil {
			return nil, fmt.Errorf("server: s3 credentials: %w", err)
		}
		return s3.New(s3.Config{Bucket: c.S3.Bucket, Region: c.S3.Region, Credentials: aws.Credentials, Endpoint: c.S3.Endpoint, UsePathStyle: c.S3.PathStyle})
	case c.GCS != nil:
		return gcs.Open(ctx, gcs.Config{Bucket: c.GCS.Bucket, Endpoint: c.GCS.Endpoint})
	default:
		return openAzure(c.Azure)
	}
}

func openAzure(a *Azure) (storage.Store, error) {
	var (
		key  *container.SharedKeyCredential
		cred azcore.TokenCredential
	)
	if a.Entra {
		c, err := azidentity.NewDefaultAzureCredential(nil)
		if err != nil {
			return nil, fmt.Errorf("server: azure entra credential: %w", err)
		}
		cred = detachedCredential{c}
	} else {
		k, err := readAzureSharedKey(a)
		if err != nil {
			return nil, err
		}
		if key, err = container.NewSharedKeyCredential(a.Account, k); err != nil {
			return nil, errors.New("server: azure shared key is not valid base64")
		}
	}
	dt, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errors.New("server: azure client: http.DefaultTransport is not an *http.Transport")
	}
	tr := dt.Clone()
	// Reuse connections across retirement and resolution bursts. The
	// default of two idle connections forces a new handshake for most reads.
	tr.MaxIdleConnsPerHost = headerReadsPod
	tr.IdleConnTimeout = azureIdleConnTimeout
	tr.ResponseHeaderTimeout = storage.ResponseHeaderTimeout
	// A redirect would resend a signed request, body included, elsewhere.
	hc := &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	opts := &container.ClientOptions{ClientOptions: azcore.ClientOptions{Transport: hc}}
	var (
		c   *container.Client
		err error
	)
	if cred != nil {
		c, err = container.NewClient(a.containerURL(), cred, opts)
	} else {
		c, err = container.NewClientWithSharedKeyCredential(a.containerURL(), key, opts)
	}
	if err != nil {
		tr.CloseIdleConnections()
		return nil, fmt.Errorf("server: azure client: %w", err)
	}
	return azureStore{Store: azureblob.New(c, ""), close: tr.CloseIdleConnections}, nil
}

// detachedCredential fetches each token under a context that keeps the call's
// deadline and cancellation but none of its values: azureblob proves a request
// was sent once from net/http's client trace in the call's context, and a
// token request made under it would add its own connections to that trace.
type detachedCredential struct{ azcore.TokenCredential }

func (d detachedCredential) GetToken(ctx context.Context, o policy.TokenRequestOptions) (azcore.AccessToken, error) {
	dctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer context.AfterFunc(ctx, cancel)()
	if dl, ok := ctx.Deadline(); ok {
		var stop context.CancelFunc
		dctx, stop = context.WithDeadline(dctx, dl)
		defer stop()
	}
	return d.TokenCredential.GetToken(dctx, o)
}

func readAzureSharedKey(a *Azure) (string, error) {
	if a.SharedKeyFile != "" {
		// The errors leave out the path: a key pasted in its place would be logged.
		f, err := os.Open(a.SharedKeyFile) //nolint:gosec // the operator names the file
		if err != nil {
			var pe *fs.PathError
			if errors.As(err, &pe) {
				err = pe.Err
			}
			return "", fmt.Errorf("server: azure shared key file: %w", err)
		}
		defer func() { _ = f.Close() }()
		b, err := io.ReadAll(io.LimitReader(f, maxAzureKeyFile+1))
		if err != nil {
			var pe *fs.PathError
			if errors.As(err, &pe) {
				err = pe.Err
			}
			return "", fmt.Errorf("server: azure shared key file: %w", err)
		}
		if len(b) > maxAzureKeyFile {
			return "", fmt.Errorf("server: azure shared key file is larger than %d bytes", maxAzureKeyFile)
		}
		key := strings.TrimSpace(string(b))
		if key == "" {
			return "", errors.New("server: azure shared key file is empty")
		}
		return key, nil
	}
	key := strings.TrimSpace(os.Getenv(a.SharedKeyEnv))
	if key == "" {
		return "", fmt.Errorf("server: azure shared key: environment variable %s is empty or unset", a.SharedKeyEnv)
	}
	return key, nil
}

// Serve serves at most 1,024 connections at a time from ln until ctx is
// done. It runs an office loop for each configured database, and the
// readiness probe if one is configured. When ctx is done it reports itself
// not ready, stops accepting connections, waits up to a minute for running
// requests, then leaves office, releasing each lease, closes the store and
// returns. It returns nil after a clean shutdown, and an error if it had to
// close connections with requests still running.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	defer func() {
		if c, ok := s.store.(io.Closer); ok {
			_ = c.Close()
		}
	}()
	defer s.startOffice()()
	sctx, stopSweep := context.WithCancel(context.Background())
	defer stopSweep()
	go s.sweep(sctx)
	if pln := s.probeLn; pln != nil || s.cfg.ProbeListen != "" {
		if pln == nil {
			var err error
			if pln, err = net.Listen("tcp", s.cfg.ProbeListen); err != nil {
				return fmt.Errorf("server: probe: %w", err)
			}
		}
		probe := &http.Server{Handler: s.probes(), ReadHeaderTimeout: s.headerDeadline, WriteTimeout: s.responseDeadline, IdleTimeout: s.idleTimeout, ErrorLog: slog.NewLogLogger(s.log.Handler(), slog.LevelWarn)}
		go func() { _ = probe.Serve(netutil.LimitListener(pln, probeConns)) }()
		defer func() { _ = probe.Close() }()
	}
	var p http.Protocols
	p.SetHTTP1(true)
	srv := &http.Server{
		Handler:           s,
		ReadHeaderTimeout: s.headerDeadline,
		IdleTimeout:       s.idleTimeout,
		MaxHeaderBytes:    int(s.limits.HeaderBlockBytes),
		// WriteByteTimeout closes an HTTP/2 connection whose client stops
		// reading: a frame write blocked in TCP ends no other way.
		HTTP2:     &http.HTTP2Config{MaxConcurrentStreams: maxStreams, WriteByteTimeout: s.responseDeadline},
		Protocols: &p,
		ErrorLog:  slog.NewLogLogger(s.log.Handler(), slog.LevelWarn),
	}
	s.limitPreAuth(srv)
	ln = netutil.LimitListener(ln, s.maxConns)
	serve := func() error { return srv.Serve(ln) }
	if s.cert != nil {
		p.SetHTTP2(true)
		srv.TLSConfig = &tls.Config{Certificates: []tls.Certificate{*s.cert}, MinVersion: tls.VersionTLS12}
		serve = func() error { return srv.ServeTLS(ln, "", "") }
	} else {
		p.SetUnencryptedHTTP2(true)
	}
	// The peer listener serves forwarded requests: only from a pod that
	// presents a peer certificate, and never forwarded again.
	var peerSrv *http.Server
	if s.peer != nil {
		pln := s.peerLn
		if pln == nil {
			var err error
			if pln, err = net.Listen("tcp", s.cfg.Peer.Listen); err != nil {
				return fmt.Errorf("server: peer: %w", err)
			}
		}
		peerSrv = &http.Server{
			Handler:   http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { s.serve(w, r, true) }),
			TLSConfig: s.peer.server.Clone(), ReadHeaderTimeout: s.headerDeadline, IdleTimeout: s.idleTimeout,
			MaxHeaderBytes: int(s.limits.HeaderBlockBytes), HTTP2: srv.HTTP2, ErrorLog: srv.ErrorLog,
		}
		go func() { _ = peerSrv.ServeTLS(netutil.LimitListener(pln, s.maxConns), "", "") }()
	}
	errc := make(chan error, 1)
	go func() { errc <- serve() }()
	select {
	case err := <-errc:
		if peerSrv != nil {
			_ = peerSrv.Close()
		}
		return err
	case <-ctx.Done():
	}
	s.stopping.Store(true)
	dctx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
	defer cancel()
	perr := make(chan error, 1)
	go func() {
		if peerSrv == nil {
			perr <- nil
			return
		}
		err := peerSrv.Shutdown(dctx)
		if err != nil {
			_ = peerSrv.Close()
		}
		perr <- err
	}()
	err := srv.Shutdown(dctx)
	if err != nil {
		_ = srv.Close()
		err = fmt.Errorf("server: requests still running after %v were cut: %w", s.shutdownTimeout, err)
	}
	if s.peer != nil {
		s.peer.transport.CloseIdleConnections()
	}
	if pe := <-perr; pe != nil && err == nil {
		err = fmt.Errorf("server: forwarded requests still running after %v were cut: %w", s.shutdownTimeout, pe)
	}
	if serr := <-errc; err == nil && !errors.Is(serr, http.ErrServerClosed) {
		err = serr
	}
	return err
}

// database is a configured database: its office loop, the leader that last
// met a tail bound it cannot compact past, which leaves this server not
// ready while it leads, and the channel tables of its current leader and of
// its follower's read-only channels, guarded by Server.chMu.
type database struct {
	name  string
	loop  *office.Loop
	tail  atomic.Pointer[engine.Leader]
	chans *table
	reads *table
}

// leader returns the database's leader while this server serves it, or nil.
func (d *database) leader() *engine.Leader {
	if d == nil {
		return nil
	}
	l, _ := d.serving()
	return l
}

// serving reads the leader and follower from the same office state.
func (d *database) serving() (*engine.Leader, *engine.Follower) {
	state := d.loop.State()
	if state.Leader != nil && state.Leader.Err() != nil {
		return nil, nil
	}
	return state.Leader, state.Follower
}

// addDatabases creates an office loop for each configured database, on the
// server's store. The leaders' files go under a directory of the system's
// temporary directory that Lead creates and Serve removes; New creates
// nothing.
func (s *Server) addDatabases() error {
	s.dbs = map[string]*database{}
	if len(s.cfg.Databases) == 0 {
		return nil
	}
	pod, err := os.Hostname()
	if err != nil {
		return fmt.Errorf("server: host name: %w", err)
	}
	holder, err := office.NewHolder(pod)
	if err != nil {
		return fmt.Errorf("server: %w", err)
	}
	s.dir = filepath.Join(os.TempDir(), "skylite-"+holder)
	for _, name := range s.cfg.Databases {
		keys, err := s.cfg.Storage.keys(name)
		var loop *office.Loop
		if err == nil {
			loop, err = office.New(office.Config{Store: s.store, Keys: keys, Holder: holder, Dir: s.dir, Engine: s.engine, TTL: time.Duration(s.cfg.LeaseTTL) * time.Second, FollowerReads: s.cfg.FollowerReads, Logger: s.log.With(slog.String("database", name))})
		}
		if err != nil {
			return fmt.Errorf("server: database %s: %w", name, err)
		}
		s.dbs[name] = &database{name: name, loop: loop}
	}
	return nil
}

// startOffice runs the office loops. The function it returns stops them,
// which releases their leases, and removes the leaders' directory.
func (s *Server) startOffice() (stop func()) {
	lctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for name, d := range s.dbs {
		wg.Go(func() { _ = d.loop.Run(lctx) })
		if s.peer != nil {
			wg.Go(func() { s.announce(lctx, name, d) })
		}
	}
	if s.peer != nil && s.cfg.FollowerReads {
		wg.Go(func() { s.announcePeer(lctx) })
	}
	return func() {
		cancel()
		wg.Wait()
		if s.dir != "" {
			_ = os.RemoveAll(s.dir)
		}
	}
}

// blockedTail records the permanent failure once per leader, whether
// a probe or a client request observes it first. A retryable compaction
// keeps the pod ready.
func (s *Server) blockedTail(d *database, l *engine.Leader, err error) bool {
	if !errors.Is(err, engine.ErrTailBound) || errors.Is(err, engine.ErrRetry) {
		return false
	}
	if d.tail.Swap(l) != l {
		s.log.LogAttrs(context.Background(), slog.LevelError, "database cannot compact past its tail bound", slog.String("database", d.name))
	}
	return true
}

// ready reports whether this server serves any database, unless it is
// shutting down or a leader is at a tail bound it cannot compact past.
func (s *Server) ready() bool {
	if s.stopping.Load() {
		return false
	}
	serves := false
	for _, d := range s.dbs {
		l, f := d.serving()
		if l != nil && (d.tail.Load() == l || s.blockedTail(d, l, l.Admits())) {
			return false
		}
		serves = serves || l != nil || f != nil && f.Fresh()
	}
	return serves
}

// readyz answers the readiness probe.
func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path != "/readyz" || r.Method != http.MethodGet:
		http.NotFound(w, r)
	case s.ready():
		_, _ = io.WriteString(w, "ready\n")
	default:
		http.Error(w, "not ready", http.StatusServiceUnavailable)
	}
}

// ServeHTTP answers one request with ADR 0005's headers and NDJSON frames,
// ending with one terminal frame.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.serve(w, r, false) }

// serve is ServeHTTP for a request from a client, or forwarded by another
// pod (hop), whose answer it relays.
func (s *Server) serve(w http.ResponseWriter, r *http.Request, hop bool) {
	arrived := time.Now()
	rc := http.NewResponseController(w)
	// The body read deadline runs from the end of the header block, and also
	// bounds a body a refusal leaves unread.
	_ = rc.SetReadDeadline(arrived.Add(s.bodyDeadline))
	id := rand.Text()
	if v := r.Header.Get(requestIDHeader); hop && validRequestID(v) {
		id = v // assigned by the pod that received the request (ADR 0005)
	}
	h := w.Header()
	h.Set("Skylite-Protocol", "1")
	h.Set("Skylite-Request-Id", id)
	h.Set("Content-Type", "application/x-ndjson")
	h.Set("Cache-Control", "no-store")
	log := s.log.With(slog.String("request_id", id))
	st := &stream{w: w, rc: rc}
	var b bytes.Buffer
	out, err := wire.NewWriter(st, wire.DefaultFrameBytes, s.limits)
	if err != nil { // only limits Validate refuses, which New's are not
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	st.out = out
	var t ticket // released once the response has ended
	defer s.unadmit(&t)
	done, e, bodyRead := s.handle(st, r, &t, id, log, hop, arrived)
	if st.relayed {
		return
	}
	status := http.StatusOK
	if e != nil {
		if e.RequestID == "" { // a replayed receipt keeps its request's own
			e.RequestID = id
		}
		status = e.Code.Status() // used only if the response has not started
		if e.Code == wire.CodeUnauthenticated {
			h.Set("WWW-Authenticate", "Bearer")
		}
		// Without it, net/http reads up to 256 KiB of the unread body
		// before it writes the answer.
		if !bodyRead && r.ProtoMajor == 1 {
			h.Set("Connection", "close")
		}
		log.LogAttrs(r.Context(), slog.LevelInfo, "request refused", slog.String("method", r.Method), slog.String("code", string(e.Code)))
	}
	// A response that has not started is encoded before its status is sent,
	// so that a frame the codec refuses becomes an internal error rather
	// than a half answer. One that has started gets an internal error frame.
	started := st.started
	if !started {
		st.buf = &b
	}
	_ = rc.SetWriteDeadline(time.Now().Add(s.responseDeadline))
	if e != nil {
		err = out.Error(e)
	} else {
		err = out.Done(done)
	}
	if err != nil {
		log.LogAttrs(r.Context(), slog.LevelError, "response not encoded", slog.String("error", err.Error()))
		ie := wire.NewError(wire.CodeInternal, "the server could not encode its answer")
		ie.NotExecuted, ie.RequestID = false, id
		if !started {
			status = http.StatusInternalServerError
			b.Reset()
		}
		_ = out.Error(ie)
		e = ie
	}
	if s.metrics != nil {
		s.metrics.observe(st, arrived, e)
	}
	if !started {
		w.WriteHeader(status)
		_, _ = w.Write(b.Bytes())
	}
}

// stream is a response body. Frames written before the terminal one start
// the response with status 200; until then, and for the terminal frame of
// a response that has not started, they go to buf.
type stream struct {
	kind     wire.Kind
	op       wire.Op
	w        http.ResponseWriter
	rc       *http.ResponseController
	out      *wire.Writer
	buf      *bytes.Buffer
	started  bool
	relayed  bool      // forward relayed another pod's answer
	deadline time.Time // the write deadline from the start, if set
}

// start sends status 200, if not already sent, with the write deadline.
func (st *stream) start() {
	if st.started {
		return
	}
	if !st.deadline.IsZero() {
		_ = st.rc.SetWriteDeadline(st.deadline)
	}
	st.w.WriteHeader(http.StatusOK)
	st.started = true
}

func (st *stream) Write(p []byte) (int, error) {
	if st.buf != nil {
		return st.buf.Write(p)
	}
	st.start()
	return st.w.Write(p)
}

// handle runs the checks before acceptance of ADR 0005 in their order, then
// serves the request with request id id, or forwards it. Its places in the
// concurrency bounds go in t. bodyRead reports whether the body was read to
// its end. hop is set for a request another pod forwarded, which arrived
// then.
func (s *Server) handle(st *stream, r *http.Request, t *ticket, id string, log *slog.Logger, hop bool, arrived time.Time) (done *wire.Done, e *wire.Error, bodyRead bool) {
	kind, db, e := wire.Route(r.Method, r.URL.EscapedPath())
	st.kind = kind
	if e != nil {
		return nil, e, false
	}
	if r.URL.RawQuery != "" {
		return nil, wire.NewError(wire.CodeInvalidRequest, "the path must have no query"), false
	}
	if e := s.admit(t, kind); e != nil {
		return nil, e, false
	}
	// The pod-to-pod headers are trusted only on the peer listener.
	var budget int64
	if hop {
		var err error
		if budget, err = strconv.ParseInt(r.Header.Get(budgetHeader), 10, 64); err != nil || budget < 1 {
			return nil, wire.NewError(wire.CodeInvalidRequest, "a forwarded request needs Skylite-Budget-Ms, a positive integer"), false
		}
	} else if r.Header.Values(forwardedHeader) != nil || r.Header.Values(budgetHeader) != nil {
		return nil, wire.NewError(wire.CodeInvalidRequest, "Skylite-Forwarded and Skylite-Budget-Ms are sent only between pods"), false
	}
	// Authentication, from the headers only: the body is not read before it.
	token, err := auth.BearerToken(r.Header)
	var p *auth.Principal
	if err == nil {
		// A request that must wait for another's refresh of signing keys
		// trades its places for one among the refreshes' waiters meanwhile.
		var busy *wire.Error
		ctx := auth.WithRefreshWait(r.Context(), func() (func(), bool) {
			resume, e := s.waitRefresh(t)
			busy = e
			return func() { busy = resume() }, e == nil
		})
		p, err = s.guard.Verify(ctx, token)
		if busy != nil {
			return nil, busy, false
		}
	}
	if err != nil {
		ae, ok := errors.AsType[*auth.Error](err)
		if !ok {
			ae = &auth.Error{Code: auth.CodeMalformed}
		}
		log.LogAttrs(r.Context(), slog.LevelInfo, "authentication refused", auth.RefusalAttrs(ae, token)...)
		return nil, wire.NewError(wire.CodeUnauthenticated, "the bearer token is missing, malformed, expired or unverifiable"), false
	}
	if a, ok := r.Context().Value(connAuthKey{}).(*connAuth); ok {
		a.authed.Store(true)
	}
	who := principal(p)
	if e := s.admitPrincipal(t, who); e != nil {
		return nil, e, false
	}
	// Authorisation, before routing and before anything depends on whether
	// the database exists. Every request needs read; a PUT needs admin.
	need := auth.RoleRead
	if kind == wire.KindPut {
		need = auth.RoleAdmin
	}
	authorize := func(need auth.Role) *wire.Error {
		if s.guard.Authorize(p, db, need) {
			return nil
		}
		attrs := auth.RefusalAttrs(&auth.Error{Code: auth.CodeForbidden, Issuer: p.Issuer, Subject: p.Subject}, token)
		attrs = append(attrs, slog.String("database", db), slog.String("role", string(need)))
		log.LogAttrs(r.Context(), slog.LevelInfo, "authorisation refused", attrs...)
		return wire.NewError(wire.CodeForbidden, "the principal's role on this database name does not allow this request")
	}
	if e := authorize(need); e != nil {
		return nil, e, false
	}
	// Route before reading the body what this server can neither serve nor
	// forward. Only stateless reads can use a follower; a request another
	// pod forwarded is never forwarded again.
	d := s.dbs[db]
	var leader *engine.Leader
	var follower *engine.Follower
	if d != nil {
		leader, follower = d.serving()
	}
	forward := !hop && s.peer != nil && d != nil && kind != wire.KindPut && leader == nil
	stateless := kind == wire.KindQuery || kind == wire.KindDescribe
	owned := kind == wire.KindChannel || kind == wire.KindCancel || kind == wire.KindClose
	// A standby with follower reads and a peer listener owns the read-only
	// channels opened on it; other pods reach them by its peer record.
	standby := leader == nil && follower != nil && s.peer != nil
	byPeer := hop && leader == nil && r.Header.Get(forwardedHeader) == peerHop
	switch {
	case kind == wire.KindStatus && leader == nil:
		// Only a POST with a body is forwarded (forward.go).
		return nil, wire.NewError(wire.CodeNotServing, "status is answered by the database's leader, and this server does not lead it"), false
	case kind == wire.KindStatus:
		if r.ContentLength != 0 || len(r.TransferEncoding) > 0 || r.Header.Get("Transfer-Encoding") != "" {
			return nil, wire.NewError(wire.CodeInvalidRequest, "a GET carries no body"), false
		}
		done, e = s.status(d, leader)
		return done, e, true
	case byPeer && !standby:
		// A hop by peer record names a read-only channel of this process,
		// whose channels ended with its follower, or of a process that held
		// this address before; neither is served here.
		return nil, wire.NewError(wire.CodeChannelLost, "the read-only channel's process no longer serves it"), false
	case kind != wire.KindPut && leader == nil && !forward && (!byPeer || !owned) && (follower == nil || !stateless):
		return nil, wire.NewError(wire.CodeNotServing, "this server does not lead the database or serve this request on a follower"), false
	}
	// cancel, close and resolve are not charged to the body share: their
	// memory is the control capacity's, reserved from it at start.
	limit := int64(controlBodyBytes)
	if kind != wire.KindClose && kind != wire.KindCancel && kind != wire.KindResolve {
		if t.body, e = s.chargeBody(r, who); e != nil {
			return nil, e, false
		}
		limit = s.limits.RequestBodyBytes
	}
	body, e := s.readBody(r, limit)
	if e != nil {
		return nil, e, false
	}
	req, e := wire.Parse(kind, body, int(s.limits.BatchEntries))
	if e != nil {
		return nil, e, true
	}
	st.op = req.Op
	if budget > 0 && budget < s.statementTime.Milliseconds() && (req.TimeoutMS == 0 || budget < req.TimeoutMS) {
		req.TimeoutMS = budget // the forwarding pod's budget only lowers the statement time
	}
	// Writes need the write role (ADR 0006): a write open, every request
	// on a write channel but close and cancel, which only stop work,
	// checked again on each, since a token's claims can change, and a
	// resolve, which needs what a write open needs (ADR 0005 decision 4).
	// A read-only channel's token never matches a write channel's.
	if kind == wire.KindChannel && !strings.HasPrefix(req.Channel, readTokenPrefix+".") || kind == wire.KindResolve || kind == wire.KindOpen && req.Mode == wire.ModeWrite {
		if e := authorize(auth.RoleWrite); e != nil {
			return nil, e, true
		}
	}
	// Check 8 before the local lookup, on a leader too: a leader deposed
	// without noticing yet must not answer channel_lost for a channel of
	// the leader in office. A token naming another process goes there.
	if !hop && s.peer != nil && leader != nil && owned {
		forward = tokenInstance(req.Channel) != s.instance
	}
	// A standby serves a read-only open itself, and a request on a token
	// naming this process, or sent here by its peer record, from its table.
	local := standby && (kind == wire.KindOpen && req.Mode == wire.ModeReadOnly || owned && (byPeer || tokenInstance(req.Channel) == s.instance))
	if forward && !local && (!stateless || follower == nil) {
		return nil, s.forward(st, r, kind, db, req, body, id, arrived, log), true
	}
	switch kind {
	case wire.KindPut:
		done, e = s.create(r.Context(), db, p, log)
	case wire.KindOpen:
		done, e = s.openChannel(r.Context(), d, leader, follower, req, who)
		// A standby that cannot own the channel hands the open to the leader.
		if forward && e != nil && (e.Code == wire.CodeNotServing || e.Code == wire.CodeBehind || e.Code == wire.CodeOverloaded || e.Code == wire.CodeTooManyChannels) {
			return nil, s.forward(st, r, kind, db, req, body, id, arrived, log), true
		}
	case wire.KindChannel:
		done, e = s.channelRequest(r.Context(), st, d, leader, req, body, who, id, log)
	case wire.KindClose:
		done, e = s.closeChannel(d, leader, req, who)
	case wire.KindCancel:
		done, e = s.cancelRequest(d, leader, req, who, id)
	case wire.KindResolve:
		done, e = s.resolve(r.Context(), d, leader, req, who)
	default:
		done, e = s.statement(r.Context(), st, d, leader, follower, req, who, log)
		// A follower that cannot serve the read before its answer starts
		// hands it to the leader.
		if forward && e != nil && !st.started && (e.Code == wire.CodeNotServing || e.Code == wire.CodeBehind) {
			return nil, s.forward(st, r, kind, db, req, body, id, arrived, log), true
		}
	}
	return done, e, true
}

// principal identifies an authenticated principal in the per-principal
// bounds: its issuer and subject.
func principal(p *auth.Principal) string { return p.Issuer + "\x00" + p.Subject }

// bound is one of ADR 0005's concurrency bounds: requests in flight per pod
// and per principal. Server.admMu guards its counts.
type bound struct {
	pod, principal int
	n              int
	by             map[string]int
}

func newBound(pod, principal int) bound {
	return bound{pod: pod, principal: principal, by: map[string]int{}}
}

// ticket is a request's places in the bounds it counts against: the pod's
// from admit, and its principal's, who, from admitPrincipal.
type ticket struct {
	bounds []*bound
	who    string
	body   func() // releases the body's charge, held until the response ends too
}

// admit is check 2 of ADR 0005: a place in each of the pod's bounds for a
// request of kind, held until its response ends. cancel and close have
// their own capacity and resolve its own; every other request counts
// against the request bound, and a stateless one against the stateless
// bound too.
func (s *Server) admit(t *ticket, kind wire.Kind) *wire.Error {
	var bs []*bound
	switch kind {
	case wire.KindCancel, wire.KindClose:
		bs = []*bound{&s.controls}
	case wire.KindResolve:
		bs = []*bound{&s.resolves}
	case wire.KindQuery, wire.KindDescribe:
		bs = []*bound{&s.requests, &s.stateless}
	default:
		bs = []*bound{&s.requests}
	}
	return s.take(t, bs)
}

// take gives t a place in each of the pod's bounds bs, or none.
func (s *Server) take(t *ticket, bs []*bound) *wire.Error {
	s.admMu.Lock()
	defer s.admMu.Unlock()
	for _, b := range bs {
		if b.n >= b.pod {
			return wire.NewError(wire.CodeOverloaded, "the server is at its bound on concurrent requests of this kind; retry later")
		}
	}
	for _, b := range bs {
		b.n++
	}
	t.bounds = bs
	return nil
}

// waitRefresh trades t's places in the pod's bounds, taken by admit and
// none of its principal's yet, for one among the requests waiting for a
// refresh of signing keys. resume trades them back, or reports overloaded
// if the pod's bounds are full by then.
func (s *Server) waitRefresh(t *ticket) (resume func() *wire.Error, e *wire.Error) {
	s.admMu.Lock()
	defer s.admMu.Unlock()
	if s.refreshes.n >= s.refreshes.pod {
		return nil, wire.NewError(wire.CodeOverloaded, "the server is at its bound on requests waiting for signing keys; retry later")
	}
	s.refreshes.n++
	bs := t.bounds
	for _, b := range bs {
		b.n--
	}
	t.bounds = nil
	return func() *wire.Error {
		s.admMu.Lock()
		s.refreshes.n--
		s.admMu.Unlock()
		return s.take(t, bs)
	}, nil
}

// admitPrincipal applies the per-principal bounds of the request's kind,
// after authentication and before the body is read (ADR 0005, check 3).
func (s *Server) admitPrincipal(t *ticket, who string) *wire.Error {
	s.admMu.Lock()
	defer s.admMu.Unlock()
	for _, b := range t.bounds {
		if b.by[who] >= b.principal {
			return wire.NewError(wire.CodeOverloaded, "the principal is at its bound on concurrent requests of this kind; retry later")
		}
	}
	for _, b := range t.bounds {
		b.by[who]++
	}
	t.who = who
	return nil
}

// unadmit gives up t's places.
func (s *Server) unadmit(t *ticket) {
	if t.body != nil {
		t.body()
	}
	s.admMu.Lock()
	defer s.admMu.Unlock()
	for _, b := range t.bounds {
		b.n--
		if t.who == "" {
			continue
		}
		if b.by[t.who]--; b.by[t.who] == 0 {
			delete(b.by, t.who)
		}
	}
}

// connAuth is a client connection's state for the idle limit before
// authentication.
type connAuth struct {
	authed atomic.Bool // the connection carried a request whose token verified
	mu     sync.Mutex
	idle   *time.Timer // closes the connection while idle before authed
}

type connAuthKey struct{}

// limitPreAuth closes a client connection that is idle and has carried no
// request with a verified token after the header deadline rather than the
// idle timeout, so that a client without a token holds one of the pod's
// connections for little longer than its requests (ADR 0005 leaves the idle
// timeout to the server).
func (s *Server) limitPreAuth(srv *http.Server) {
	var conns sync.Map // net.Conn to *connAuth
	srv.ConnContext = func(ctx context.Context, c net.Conn) context.Context {
		a := &connAuth{}
		conns.Store(c, a)
		return context.WithValue(ctx, connAuthKey{}, a)
	}
	srv.ConnState = func(c net.Conn, state http.ConnState) {
		v, ok := conns.Load(c)
		if !ok {
			return
		}
		a := v.(*connAuth) //nolint:forcetypeassert // only ConnContext stores
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.idle != nil {
			a.idle.Stop()
			a.idle = nil
		}
		switch state {
		case http.StateIdle:
			if !a.authed.Load() {
				var idle *time.Timer
				idle = time.AfterFunc(s.headerDeadline, func() {
					a.mu.Lock()
					defer a.mu.Unlock()
					if a.idle == idle { // not stopped by a request that began as it fired
						_ = c.Close()
					}
				})
				a.idle = idle
			}
		case http.StateClosed, http.StateHijacked:
			conns.Delete(c)
		}
	}
}

// chargeBody charges a body's 8 × Content-Length to the body share of the
// memory budget before it is read (ADR 0005, checks 3 and 5), and returns
// the function that releases it. One principal, who, may hold a quarter of
// the share, as of the SQLite connections. A body over its limit is left
// to readBody.
func (s *Server) chargeBody(r *http.Request, who string) (release func(), e *wire.Error) {
	n := 8 * min(max(r.ContentLength, 0), s.limits.RequestBodyBytes)
	s.bodyMu.Lock()
	defer s.bodyMu.Unlock()
	if s.bodyUsed+n > s.bodyShare || s.bodyBy[who]+n > s.bodyShare/4 {
		return nil, wire.NewError(wire.CodeOverloaded, "the request bodies' share of the memory budget, or the principal's part of it, is full; retry later")
	}
	s.bodyUsed += n
	s.bodyBy[who] += n
	return func() {
		s.bodyMu.Lock()
		s.bodyUsed -= n
		if s.bodyBy[who] -= n; s.bodyBy[who] == 0 {
			delete(s.bodyBy, who)
		}
		s.wakeLocked()
		s.bodyMu.Unlock()
	}, nil
}

// frameRoom returns the Room of a response's wire.Writer: a frame larger
// than the frame size is charged at its size to the body share, the pod's
// alone, while it is written (ADR 0005 decision 9), and waits for room
// until ctx, the statement's, ends, answering timeout at its deadline. It
// waits only while another frame is charged, so requests whose bodies fill
// the share cannot wait on each other: the share is exceeded by at most one
// frame, which the result size bounds at 64 MiB.
func (s *Server) frameRoom(ctx context.Context) func(int) (func(), error) {
	return func(size int) (func(), error) {
		n := int64(size)
		s.bodyMu.Lock()
		defer s.bodyMu.Unlock()
		for s.bodyUsed+n > s.bodyShare && s.framesHeld > 0 {
			if s.bodyFreed == nil {
				s.bodyFreed = make(chan struct{})
			}
			freed := s.bodyFreed
			s.bodyMu.Unlock()
			select {
			case <-freed:
			case <-ctx.Done():
				s.bodyMu.Lock()
				if ctx.Err() == context.DeadlineExceeded { //nolint:errorlint // context.Err returns the sentinel itself
					return nil, timeoutError(0)
				}
				return nil, ctx.Err()
			}
			s.bodyMu.Lock()
		}
		s.bodyUsed += n
		s.framesHeld++
		return func() {
			s.bodyMu.Lock()
			s.bodyUsed -= n
			s.framesHeld--
			s.wakeLocked()
			s.bodyMu.Unlock()
		}, nil
	}
}

// wakeLocked, with bodyMu held, wakes the frames waiting for room.
func (s *Server) wakeLocked() {
	if s.bodyFreed != nil {
		close(s.bodyFreed)
		s.bodyFreed = nil
	}
}

// readBody applies ADR 0005's body checks to a PUT or POST, whose body may
// have limit bytes, and reads the complete body within the body read
// deadline.
func (s *Server) readBody(r *http.Request, limit int64) ([]byte, *wire.Error) {
	mt, _, _ := strings.Cut(r.Header.Get("Content-Type"), ";")
	switch {
	case !strings.EqualFold(strings.TrimSpace(mt), "application/json"):
		return nil, wire.NewError(wire.CodeInvalidRequest, "Content-Type must be application/json")
	case len(r.TransferEncoding) > 0 || r.Header.Get("Transfer-Encoding") != "":
		return nil, wire.NewError(wire.CodeInvalidRequest, "Transfer-Encoding is not allowed; send Content-Length")
	case r.ContentLength < 0 || r.Header.Get("Content-Length") == "": // HTTP/1.1 reads a request without one as empty
		return nil, wire.NewError(wire.CodeInvalidRequest, "Content-Length is required")
	case !oneContentLength(r):
		return nil, wire.NewError(wire.CodeInvalidRequest, "Content-Length must appear once, with one value")
	case r.ContentLength > limit:
		return nil, wire.NewError(wire.CodeRequestTooLarge, fmt.Sprintf("the body exceeds %d bytes", limit))
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, r.ContentLength+1))
	if err != nil || int64(len(body)) != r.ContentLength {
		return nil, wire.NewError(wire.CodeInvalidRequest, "the body did not arrive complete, with exactly its Content-Length, within the body read deadline")
	}
	return body, nil
}

// oneContentLength reports whether the request has one Content-Length value
// and it is the one net/http parsed. HTTP/2 takes the first of several;
// HTTP/1.1 refuses differing ones itself and keeps one of equal ones.
func oneContentLength(r *http.Request) bool {
	v := r.Header.Values("Content-Length")
	if len(v) != 1 {
		return false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v[0]), 10, 64)
	return err == nil && n == r.ContentLength
}

// create creates database db. Only engine.ErrExists is database_exists; an
// outcome the store could not decide is internal, because the database may
// or may not have been created.
func (s *Server) create(ctx context.Context, db string, p *auth.Principal, log *slog.Logger) (*wire.Done, *wire.Error) {
	keys, err := s.cfg.Storage.keys(db)
	if err == nil {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.createTimeout)
		defer cancel()
		_, err = engine.Create(ctx, s.store, keys, pageSize, groupSize)
	}
	switch {
	case err == nil:
		log.LogAttrs(ctx, slog.LevelInfo, "database created", append(p.LogAttrs(), slog.String("database", db))...)
		return &wire.Done{Kind: wire.DonePut, Txn: 1, Epoch: 1}, nil
	case errors.Is(err, storage.ErrOutcomeUnknown):
		log.LogAttrs(ctx, slog.LevelError, "database create outcome unknown", slog.String("database", db), slog.String("error", err.Error()))
		e := wire.NewError(wire.CodeInternal, "the create's outcome is unknown: the database may or may not exist")
		e.NotExecuted = false // the database may have been created
		return nil, e
	case errors.Is(err, engine.ErrExists):
		return nil, wire.NewError(wire.CodeDatabaseExists, "the database exists")
	default:
		log.LogAttrs(ctx, slog.LevelError, "database create failed", slog.String("database", db), slog.String("error", err.Error()))
		return nil, wire.NewError(wire.CodeInternal, "the database could not be created")
	}
}
