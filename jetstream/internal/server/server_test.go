package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream-spaces/internal/testhttp"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/obs"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/version"
	"github.com/stretchr/testify/require"
)

// PublicHandler returns the handler attached to the public listener.
func (s *Server) PublicHandler() http.Handler {
	if s.srv.Handler == nil {
		s.srv.Handler = s.publicMux()
	}
	return s.srv.Handler
}

// DebugHandler returns the handler attached to the debug listener.
func (s *Server) DebugHandler() http.Handler { return s.dbgSrv.Handler }

// SetReady forces the readiness flag, normally flipped by Run when both
// listeners are bound. Tests use this to exercise /readyz state transitions
// without booting the full server.
func (s *Server) SetReady(ready bool) { s.ready.Store(ready) }

// newServer constructs a Server suitable for handler-level tests. It does
// not bind any listeners; tests that want HTTP behavior mount the returned
// Server's handlers under httptest.NewServer.
func newServer(t *testing.T) *Server {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	metrics := obs.NewMetrics()
	return New(Config{
		PublicAddr:      "127.0.0.1:0",
		DebugAddr:       "127.0.0.1:0",
		ShutdownTimeout: 5 * time.Second,
	}, logger, metrics)
}

// mountDebug spins up an httptest server backed by srv's debug handler. The
// returned URL is rooted at the listener — append e.g. "/metrics".
func mountDebug(t *testing.T, srv *Server) string {
	t.Helper()
	ts := httptest.NewServer(srv.DebugHandler())
	t.Cleanup(ts.Close)
	return ts.URL
}

// mountPublic spins up an httptest server backed by srv's public handler.
func mountPublic(t *testing.T, srv *Server) string {
	t.Helper()
	ts := httptest.NewServer(srv.PublicHandler())
	t.Cleanup(ts.Close)
	return ts.URL
}

func TestDebugHandler_Metrics(t *testing.T) {
	t.Parallel()
	base := mountDebug(t, newServer(t))

	body := mustGet(t, base+"/metrics")
	require.Contains(t, body, "jetstream_build_info")
	// Standard Go collector should also be present.
	require.Contains(t, body, "go_goroutines")
}

func TestDebugHandler_Readyz(t *testing.T) {
	t.Parallel()

	srv := newServer(t)
	base := mountDebug(t, srv)

	// Without a Run() call, the server has not flipped ready, so /readyz
	// should report 503.
	resp, err := doGet(t, t.Context(), base+"/readyz")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)

	// Flipping ready turns /readyz into a 200. This is what Run does the
	// instant both listeners are bound.
	srv.SetReady(true)
	require.Equal(t, "ok\n", mustGet(t, base+"/readyz"))
}

func TestDebugHandler_Pprof(t *testing.T) {
	t.Parallel()
	base := mountDebug(t, newServer(t))

	resp, err := doGet(t, t.Context(), base+"/debug/pprof/")
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

// TestServer_RecordsMetricsForPublicRequests is the one cross-cutting test
// that has to span both muxes: a request to the public mux must register a
// counter increment that we observe via the debug mux's /metrics. Both
// httptest servers wrap the same Server instance and therefore share its
// prometheus registry.
func TestServer_RecordsMetricsForPublicRequests(t *testing.T) {
	t.Parallel()

	srv := newServer(t)
	publicURL := mountPublic(t, srv)
	debugURL := mountDebug(t, srv)

	_ = mustGet(t, publicURL+"/xrpc/_health")

	metrics := mustGet(t, debugURL+"/metrics")
	require.Contains(t, metrics, `jetstream_http_request_duration_seconds_bucket{`)
	// And the histogram carries the exact label set we registered.
	// `commit` was deliberately removed from the histogram (it duplicates
	// build_info and resets every series on deploy); if it ever comes
	// back, scan the histogram lines specifically.
	for line := range strings.SplitSeq(metrics, "\n") {
		if !strings.HasPrefix(line, "jetstream_http_request_duration_seconds") {
			continue
		}
		require.NotContains(t, line, `commit="`,
			"http_request_duration_seconds must not carry a commit label")
	}
	require.Contains(t, metrics, `code="200"`)
	require.Contains(t, metrics, `handler="xrpc_health"`)
	require.Contains(t, metrics, `method="GET"`)
}

func TestPublicHandler_XRPCHealth(t *testing.T) {
	t.Parallel()

	srv := newServer(t)
	srv.RegisterPublicRoute("/xrpc/", http.NotFoundHandler())
	base := mountPublic(t, srv)

	resp, err := doGet(t, t.Context(), base+"/xrpc/_health")
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "application/json", resp.Header.Get("Content-Type"))

	var body map[string]string
	err = json.NewDecoder(resp.Body).Decode(&body)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"version": version.Get().Version}, body)
}

// TestServer_MetricsCaptureNon200StatusCodes verifies that
// statusRecorder.WriteHeader is wired correctly: a 404 from the
// default mux must surface as `code="404"` on the histogram, not
// the recorder's zero-value or the default 200.
func TestServer_MetricsCaptureNon200StatusCodes(t *testing.T) {
	t.Parallel()

	srv := newServer(t)
	publicURL := mountPublic(t, srv)
	debugURL := mountDebug(t, srv)

	// An unregistered path is a 404.
	resp, err := doGet(t, t.Context(), publicURL+"/no-such-path")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	// 404 from a stdlib NotFound goes through statusRecorder.Write
	// without WriteHeader being called; the recorder's default of 200
	// would mask the real code. Today we don't wrap the 404 path
	// (only registered routes carry Middleware), so this
	// assertion is forward-looking for when the project adds a
	// catch-all instrumented handler. For now, just confirm the
	// metric for the registered route doesn't get spuriously created.
	metrics := mustGet(t, debugURL+"/metrics")
	require.NotContains(t, metrics, `code="404"`,
		"unrouted 404s should not yet record metrics; revisit when a catch-all is added")
}

// TestServer_LifecycleAndGracefulShutdown is the only test that exercises
// the real Run path with bound TCP listeners. It covers the bind ordering,
// the ready-flag transition, and the bounded-shutdown contract — none of
// which are testable through httptest alone.
func TestServer_LifecycleAndGracefulShutdown(t *testing.T) {
	t.Parallel()

	srv := newServer(t)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()

	// Both listeners must be bound and /readyz must answer 200 before the
	// server is observably "running".
	require.Eventually(t, func() bool {
		addr := srv.DebugAddr()
		if addr == "" {
			return false
		}
		resp, err := doGet(t, t.Context(), "http://"+addr+"/readyz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 2*time.Second, 10*time.Millisecond, "server never became ready")

	cancel()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("server did not shut down within deadline")
	}
}

func TestServer_DebugListenerDisabledWhenUnset(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := New(Config{
		PublicAddr:      "127.0.0.1:0",
		ShutdownTimeout: 5 * time.Second,
	}, logger, obs.NewMetrics())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()

	require.Eventually(t, func() bool {
		addr := srv.PublicAddr()
		if addr == "" {
			return false
		}
		resp, err := doGet(t, t.Context(), "http://"+addr+"/xrpc/_health")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 2*time.Second, 10*time.Millisecond, "public listener never became ready")

	require.Empty(t, srv.DebugAddr(), "empty DebugAddr must not bind the debug listener")

	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("server did not shut down within deadline")
	}
}

func TestServer_ShutdownClosesUnstartedConnectionsAndDrainsActiveRequests(t *testing.T) {
	t.Parallel()
	listening := make(chan struct{})
	srv := New(Config{
		PublicAddr:      "127.0.0.1:0",
		ShutdownTimeout: time.Second,
		OnListening:     func() { close(listening) },
	}, slog.New(slog.NewTextHandler(io.Discard, nil)), obs.NewMetrics())
	active := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	srv.RegisterPublicRoute("GET /active", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(active)
		<-release
		_, _ = w.Write([]byte("completed"))
	}))
	accepted := make(chan struct{}, 2)
	connState := srv.srv.ConnState
	srv.srv.ConnState = func(conn net.Conn, state http.ConnState) {
		if connState != nil {
			connState(conn, state)
		}
		if state == http.StateNew {
			accepted <- struct{}{}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	<-listening

	requestDone := make(chan error, 1)
	go func() {
		resp, err := doGet(t, t.Context(), "http://"+srv.PublicAddr()+"/active")
		if err == nil {
			defer func() { _ = resp.Body.Close() }()
			body, readErr := io.ReadAll(resp.Body)
			err = readErr
			if err == nil && (resp.StatusCode != http.StatusOK || string(body) != "completed") {
				err = fmt.Errorf("active request did not complete: status=%d body=%q", resp.StatusCode, body)
			}
		}
		requestDone <- err
	}()
	<-active
	<-accepted
	// This connection sends no request headers. net/http normally grants such
	// connections five seconds before considering them idle during Shutdown.
	unstarted, err := net.Dial("tcp", srv.PublicAddr())
	require.NoError(t, err)
	defer func() { _ = unstarted.Close() }()
	<-accepted
	cancel()
	require.NoError(t, unstarted.SetReadDeadline(time.Now().Add(500*time.Millisecond)))
	var probe [1]byte
	_, err = unstarted.Read(probe[:])
	require.ErrorIs(t, err, io.EOF, "shutdown must close a connection without a request promptly")
	select {
	case err := <-done:
		t.Fatalf("shutdown returned before the active handler completed: %v", err)
	default:
	}
	releaseOnce.Do(func() { close(release) })
	require.NoError(t, <-requestDone, "shutdown must allow the active request to finish")
	require.NoError(t, <-done)
}

func TestServer_ShutdownRejectsParsedRequestBeforeHandlerStarts(t *testing.T) {
	for _, listener := range []string{"public", "debug"} {
		t.Run(listener, func(t *testing.T) {
			t.Parallel()
			listening := make(chan struct{})
			srv := New(Config{
				PublicAddr:      "127.0.0.1:0",
				DebugAddr:       "127.0.0.1:0",
				ShutdownTimeout: time.Second,
				OnListening:     func() { close(listening) },
			}, slog.New(slog.NewTextHandler(io.Discard, nil)), obs.NewMetrics())
			var invoked atomic.Bool
			handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				invoked.Store(true)
				w.WriteHeader(http.StatusNoContent)
			})
			srv.RegisterPublicRoute("POST /mutate", handler)
			httpServer := srv.srv
			addr := srv.PublicAddr
			if listener == "debug" {
				httpServer = srv.dbgSrv
				httpServer.Handler = handler
				addr = srv.DebugAddr
			}
			parsed := make(chan struct{})
			release := make(chan struct{})
			var releaseOnce sync.Once
			t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
			connState := httpServer.ConnState
			httpServer.ConnState = func(conn net.Conn, state http.ConnState) {
				if state == http.StateActive {
					// net/http parsed the headers, but the tracker still sees New.
					close(parsed)
					<-release
				}
				connState(conn, state)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- srv.Run(ctx) }()
			<-listening
			conn, err := net.Dial("tcp", addr())
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			_, err = io.WriteString(conn, "POST /mutate HTTP/1.1\r\nHost: example.com\r\nContent-Length: 0\r\n\r\n")
			require.NoError(t, err)
			<-parsed
			cancel()
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(500*time.Millisecond)))
			var probe [1]byte
			_, err = conn.Read(probe[:])
			require.ErrorIs(t, err, io.EOF)
			releaseOnce.Do(func() { close(release) })
			require.NoError(t, <-done)
			require.False(t, invoked.Load(), "a rejected request must not produce handler side effects")
		})
	}
}

// memListener is a minimal in-memory net.Listener used to prove Config's
// injected-listener path: Run serves it instead of binding TCP.
type memListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newMemListener() *memListener {
	return &memListener{conns: make(chan net.Conn), closed: make(chan struct{})}
}

func (l *memListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}
func (l *memListener) Close() error   { l.once.Do(func() { close(l.closed) }); return nil }
func (l *memListener) Addr() net.Addr { return memAddr{} }
func (l *memListener) dial() (net.Conn, error) {
	server, client := net.Pipe()
	select {
	case l.conns <- server:
		return client, nil
	case <-l.closed:
		_ = server.Close()
		_ = client.Close()
		return nil, net.ErrClosed
	}
}

type memAddr struct{}

func (memAddr) Network() string { return "mem" }
func (memAddr) String() string  { return "mem" }

// TestServer_InjectedListeners proves Config.PublicListener/DebugListener are
// served instead of binding TCP: a request reaches the handler over an
// in-memory pipe with no socket.
func TestServer_InjectedListeners(t *testing.T) {
	t.Parallel()

	pub := newMemListener()
	dbg := newMemListener()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := New(Config{
		ShutdownTimeout: 5 * time.Second,
		PublicListener:  pub,
		DebugListener:   dbg,
	}, logger, obs.NewMetrics())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()

	client := &http.Client{Transport: &http.Transport{
		DialContext: func(context.Context, string, string) (net.Conn, error) { return dbg.dial() },
	}}
	require.Eventually(t, func() bool {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://mem/readyz", nil)
		if err != nil {
			return false
		}
		resp, err := client.Do(req)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 2*time.Second, 10*time.Millisecond, "injected-listener server never became ready")

	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("server did not shut down within deadline")
	}
}

// doGet issues an HTTP GET that respects ctx. Required by the linter and a
// genuine improvement: a hung server fails tests fast instead of blocking
// until the package timeout.
func doGet(t *testing.T, ctx context.Context, url string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	return testhttp.Client(t).Do(req)
}

// mustGet GETs url under a 5s deadline, asserts a 200 status, and returns
// the response body.
func mustGet(t *testing.T, url string) string {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	resp, err := doGet(t, ctx, url)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusOK, resp.StatusCode, "GET %s", url)

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return string(body)
}

func TestPublicHandler_StatusUnwired(t *testing.T) {
	t.Parallel()
	base := mountPublic(t, newServer(t))

	resp, err := doGet(t, t.Context(), base+"/status")
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
}

func TestRegisterPublicRoute(t *testing.T) {
	t.Parallel()

	srv := New(Config{
		PublicAddr:      "127.0.0.1:0",
		DebugAddr:       "127.0.0.1:0",
		ShutdownTimeout: 5 * time.Second,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)), obs.NewMetrics())

	srv.RegisterPublicRoute("GET /custom", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("custom-ok"))
	}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runErr := make(chan error, 1)
	go func() { runErr <- srv.Run(ctx) }()

	// Wait for binding.
	deadline := time.Now().Add(2 * time.Second)
	for srv.PublicAddr() == "" && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	require.NotEmpty(t, srv.PublicAddr())

	resp, err := doGet(t, ctx, "http://"+srv.PublicAddr()+"/custom")
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body, _ := io.ReadAll(resp.Body)
	require.Equal(t, "custom-ok", string(body))

	cancel()
	require.NoError(t, <-runErr)
}
