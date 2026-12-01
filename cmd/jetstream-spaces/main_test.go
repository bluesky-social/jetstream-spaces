package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstreamspacesapi "github.com/bluesky-social/jetstream-spaces/internal/api/jetstreamspaces"
	"github.com/bluesky-social/jetstream-spaces/internal/appwire"
	"github.com/bluesky-social/jetstream-spaces/internal/testhttp"
	"github.com/bluesky-social/jetstream-spaces/protocol"
	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
)

func brokerFile(t *testing.T, secret string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "broker-token")
	require.NoError(t, os.WriteFile(path, []byte(secret), 0600))
	return path
}

func localAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	return address
}

// Drive identity resolution through the catalogue and credential exchange, not
// through an OAuth or password session owned by the daemon.
func identityCLIArgs(t *testing.T, plcURL string, allowLoopback bool, providerCalls *atomic.Int32) []string {
	t.Helper()
	const did = "did:plc:abcdefghijklmnopqrstuvwx"
	space := "at:space/" + did + "/com.example.board/test"
	public := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/network.bsky.jetstream.subscribeEvents" {
			http.NotFound(w, r)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"xrpc.v1.json"}})
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		_, _, _ = conn.Read(r.Context())
	}))
	t.Cleanup(public.Close)
	appAddress := localAddress(t)
	ctx, cancel := context.WithCancel(context.Background())
	appDone := make(chan error, 1)
	go func() {
		appDone <- appwire.Run(ctx, "http://"+appAddress, "fixture-broker-secret", func(ctx context.Context, method string, params json.RawMessage, respond func(any) error) error {
			switch method {
			case "listManagedSpaces":
				return respond(protocol.ListManagedSpacesResult{Spaces: []string{space}, Revision: "1"})
			case "getAuthorization":
				providerCalls.Add(1)
				token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute))}).SignedString([]byte("fixture-user-key"))
				if err != nil {
					return err
				}
				return respond(protocol.GetAuthorizationResult{Space: space, DelegationToken: token, GrantID: "fixture-grant"})
			default:
				return &protocol.Error{Code: "MethodNotFound"}
			}
		}, nil)
	}()
	t.Cleanup(func() { cancel(); <-appDone })
	args := []string{"jetstream-spaces", "--addr", appAddress, "--notification-listen", "127.0.0.1:0", "--public-origin", "https://app.example", "--public-jetstream-url", public.URL, "--data-dir", t.TempDir(), "--plc-url", plcURL, "--broker-token-file", brokerFile(t, "fixture-broker-secret\n"), "--reconcile-interval", "50ms"}
	if allowLoopback {
		args = append(args, "--allow-loopback-upstreams")
	}
	return args
}

func runUntil(t *testing.T, args []string, reached <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- newApp().Run(ctx, args) }()
	select {
	case <-reached:
	case err := <-done:
		t.Fatalf("daemon stopped before identity scenario: %v", err)
	case <-ctx.Done():
		t.Fatal("identity scenario was not reached")
	}
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func runUntilIdentityFailure(t *testing.T, args []string) {
	t.Helper()
	var address string
	for i, arg := range args {
		if arg == "--addr" {
			address = args[i+1]
		}
	}
	require.NotEmpty(t, address, "identity fixture has no private listener")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = newApp().Run(ctx, args)
	}()
	defer func() {
		cancel()
		<-done
		if runErr != nil && !errors.Is(runErr, context.Canceled) {
			t.Error(runErr)
		}
	}()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+"/xrpc/network.bsky.jetstream.spaces.getStatus", nil)
		require.NoError(t, err)
		response, err := testhttp.Client(t).Do(request)
		if err == nil {
			var status jetstreamspacesapi.JetstreamSpacesGetStatus_Output
			decodeErr := json.NewDecoder(response.Body).Decode(&status)
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK && decodeErr == nil {
				for _, source := range status.Sources {
					// This state follows a completed credential exchange attempt,
					// so proxy and redirect assertions cannot run before the lookup.
					if source.Authorization != nil && *source.Authorization == "authorityUnavailable" {
						return
					}
				}
			}
		}
		select {
		case <-done:
			t.Fatalf("daemon stopped before identity resolution failed: %v", runErr)
		case <-ctx.Done():
			t.Fatal("identity resolution failure was not reached")
		case <-ticker.C:
		}
	}
}

//nolint:paralleltest // Only the subprocess launcher is parallel; the child changes environment.
func TestCLIIdentityRejectsEnvironmentProxyRedirect(t *testing.T) {
	if os.Getenv("JETSTREAM_SPACES_IDENTITY_PROXY_TEST") != "1" {
		t.Parallel()

		cmd := exec.Command(os.Args[0], "-test.run=^TestCLIIdentityRejectsEnvironmentProxyRedirect$")
		cmd.Env = append(os.Environ(), "JETSTREAM_SPACES_IDENTITY_PROXY_TEST=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("identity proxy regression: %v\n%s", err, output)
		}
		return
	}
	var proxyHits, privateHits, originHits, providerCalls atomic.Int32
	private := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { privateHits.Add(1) }))
	defer private.Close()
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		http.Error(w, "proxy reached", http.StatusBadGateway)
	}))
	defer proxy.Close()
	plc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originHits.Add(1)
		http.Redirect(w, r, private.URL+"/private-document", http.StatusFound)
	}))
	defer plc.Close()
	for _, name := range []string{"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"} {
		t.Setenv(name, proxy.URL)
	}
	for _, name := range []string{"NO_PROXY", "no_proxy", "REQUEST_METHOD"} {
		t.Setenv(name, "")
	}
	runUntilIdentityFailure(t, identityCLIArgs(t, plc.URL, true, &providerCalls))
	if originHits.Load() == 0 || providerCalls.Load() == 0 || proxyHits.Load() != 0 || privateHits.Load() != 0 {
		t.Fatalf("identity transport: origin=%d provider=%d proxy=%d private=%d", originHits.Load(), providerCalls.Load(), proxyHits.Load(), privateHits.Load())
	}
}

func TestCLIIdentityLoopbackRequiresExplicitOptIn(t *testing.T) {
	t.Parallel()

	const did = "did:plc:abcdefghijklmnopqrstuvwx"
	var plcHits, authorityHits, providerCalls atomic.Int32
	reached := make(chan struct{}, 1)
	authority := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authorityHits.Add(1)
		select {
		case reached <- struct{}{}:
		default:
		}
		http.Error(w, "fixture authority unavailable", http.StatusServiceUnavailable)
	}))
	defer authority.Close()
	plc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		plcHits.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": did, "service": []any{map[string]any{"id": "#atproto_pds", "type": "AtprotoPersonalDataServer", "serviceEndpoint": authority.URL}}})
	}))
	defer plc.Close()
	// The public account source is also denied loopback without opt-in. Drive
	// identity resolution through the already-open authenticated receiver instead
	// of waiting for that source to permit credential acquisition.
	func() {
		var address string
		args := identityCLIArgs(t, plc.URL, false, &providerCalls)
		notificationAddress := localAddress(t)
		for i, arg := range args {
			if arg == "--addr" {
				address = args[i+1]
			}
			if arg == "--notification-listen" {
				args[i+1] = notificationAddress
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		done := make(chan error, 1)
		go func() { done <- newApp().Run(ctx, args) }()
		defer func() {
			cancel()
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}()
		for {
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+"/xrpc/network.bsky.jetstream.spaces.getStatus", nil)
			response, err := testhttp.Client(t).Do(req)
			known := false
			if err == nil {
				var status struct {
					KnownSpaces int `json:"knownSpaces"`
				}
				decodeErr := json.NewDecoder(response.Body).Decode(&status)
				_ = response.Body.Close()
				known = decodeErr == nil && status.KnownSpaces == 1
			}
			if known {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal("catalogue did not reach private receiver")
			case <-time.After(time.Millisecond):
			}
		}
		method := syntax.NSID("com.atproto.space.notifySpaceUpdate")
		body, _ := json.Marshal(map[string]any{"space": "at:space/" + did + "/com.example.board/test", "token": "wrong-token", "update": map[string]string{"$type": "com.atproto.space.notifySpaceUpdate#spaceDeleted"}})
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+notificationAddress+"/xrpc/"+method.String(), bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		response, err := testhttp.Client(t).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode != http.StatusUnauthorized || plcHits.Load() != 0 || authorityHits.Load() != 0 {
			t.Fatalf("identity contacted loopback without opt-in: HTTP%d plc=%d authority=%d", response.StatusCode, plcHits.Load(), authorityHits.Load())
		}
	}()
	runUntil(t, identityCLIArgs(t, plc.URL, true, &providerCalls), reached)
	require.False(t, plcHits.Load() == 0 || authorityHits.Load() == 0, "explicit opt-in did not resolve authority")
}

//nolint:paralleltest // Clears a process-wide environment variable.
func TestCLIBrokerSecretRequired(t *testing.T) {
	const message = "--broker-token-file (JETSTREAM_SPACES_BROKER_TOKEN_FILE) must name a file that contains the broker secret"
	t.Setenv("JETSTREAM_SPACES_BROKER_TOKEN_FILE", "")
	for _, path := range []string{"", filepath.Join(t.TempDir(), "missing"), brokerFile(t, " \t\n")} {
		args := []string{"jetstream-spaces", "--public-origin", "https://app.example", "--public-jetstream-url", "https://jetstream.example"}
		if path != "" {
			args = append(args, "--broker-token-file", path)
		}
		err := newApp().Run(context.Background(), args)
		require.False(t, err == nil || err.Error() != message, "invalid broker file error=%v", err)
	}
}

func TestCLIPrivateListenerValidationAndWarning(t *testing.T) {
	t.Parallel()

	for _, address := range []string{"invalid", "127.0.0.1:99999", "127.0.0.1:notaport"} {
		err := newApp().Run(context.Background(), []string{"jetstream-spaces", "--addr", address, "--public-origin", "https://app.example", "--public-jetstream-url", "https://jetstream.example", "--broker-token-file", brokerFile(t, "secret")})
		require.False(t, err == nil || !strings.Contains(err.Error(), "invalid --addr"), "malformed listener accepted: %s: %v", address, err)
	}

	var stderr bytes.Buffer
	app := newApp()
	app.ErrWriter = &stderr
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = app.Run(ctx, []string{"jetstream-spaces", "--addr", "0.0.0.0:0", "--notification-listen", "127.0.0.1:0", "--public-origin", "https://app.example", "--public-jetstream-url", "https://jetstream.example", "--broker-token-file", brokerFile(t, "secret"), "--data-dir", t.TempDir()})
	require.Contains(t, stderr.String(), "private listener is not bound to a loopback or private address")
}

//nolint:paralleltest // Only the subprocess launcher is parallel; the child changes environment.
func TestCLIIdentityIgnoresEnvironmentProxyForPrivateDestination(t *testing.T) {
	if os.Getenv("JETSTREAM_SPACES_IDENTITY_PRIVATE_PROXY_TEST") != "1" {
		t.Parallel()

		cmd := exec.Command(os.Args[0], "-test.run=^TestCLIIdentityIgnoresEnvironmentProxyForPrivateDestination$")
		cmd.Env = append(os.Environ(), "JETSTREAM_SPACES_IDENTITY_PRIVATE_PROXY_TEST=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("identity private proxy regression: %v\n%s", err, output)
		}
		return
	}
	var proxyHits, providerCalls atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		http.Error(w, "proxy reached", http.StatusBadGateway)
	}))
	defer proxy.Close()
	for _, name := range []string{"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"} {
		t.Setenv(name, proxy.URL)
	}
	for _, name := range []string{"NO_PROXY", "no_proxy", "REQUEST_METHOD"} {
		t.Setenv(name, "")
	}
	runUntilIdentityFailure(t, identityCLIArgs(t, "https://10.255.255.1:54321", true, &providerCalls))
	if providerCalls.Load() == 0 || proxyHits.Load() != 0 {
		t.Fatalf("identity used environment proxy or did not reach resolution: provider=%d proxy=%d", providerCalls.Load(), proxyHits.Load())
	}
}

//nolint:paralleltest // Clears a process-wide environment variable.
func TestCLIRequiresValidPublicOrigin(t *testing.T) {
	t.Setenv("JETSTREAM_SPACES_PUBLIC_ORIGIN", "")
	for _, origin := range []string{"", "http://sync.example.com", "https://sync.example.com:8443", "https://sync.example.com/path"} {
		t.Run(origin, func(t *testing.T) {
			args := []string{"jetstream-spaces", "--public-jetstream-url", "https://jetstream.example", "--broker-token-file", brokerFile(t, "secret"), "--data-dir", t.TempDir()}
			if origin != "" {
				args = append(args, "--public-origin", origin)
			}
			require.Error(t, newApp().Run(context.Background(), args), "missing or invalid public origin accepted")
		})
	}
}

//nolint:paralleltest // Sets process-wide environment variables.
func TestCLIOperationalEnvVars(t *testing.T) {
	t.Setenv("JETSTREAM_SPACES_PUBLIC_ORIGIN", "https://app.example")
	t.Setenv("JETSTREAM_SPACES_PUBLIC_JETSTREAM_URL", "https://jetstream.example")
	t.Setenv("JETSTREAM_SPACES_RECONCILE_INTERVAL", "2m30s")
	t.Setenv("JETSTREAM_SPACES_FULL_INVENTORY_INTERVAL", "12h")
	t.Setenv("JETSTREAM_SPACES_MAX_CONCURRENT_SPACES", "32")
	t.Setenv("JETSTREAM_SPACES_MAX_CONCURRENT_PER_HOST", "4")
	t.Setenv("JETSTREAM_SPACES_MAX_ACQUISITIONS_PER_SECOND", "25")
	t.Setenv("JETSTREAM_SPACES_DID_CACHE_SIZE", "10000")
	t.Setenv("JETSTREAM_SPACES_ALLOW_LOOPBACK_UPSTREAMS", "true")

	var (
		reconcile     time.Duration
		fullInventory time.Duration
		maxSpaces     int
		maxPerHost    int
		maxAcq        int
		didCacheSize  int
		allowLoopback bool
	)
	app := newApp()
	app.Action = func(_ context.Context, cmd *cli.Command) error {
		reconcile = cmd.Duration("reconcile-interval")
		fullInventory = cmd.Duration("full-inventory-interval")
		maxSpaces = cmd.Int("max-concurrent-spaces")
		maxPerHost = cmd.Int("max-concurrent-per-host")
		maxAcq = cmd.Int("max-acquisitions-per-second")
		didCacheSize = cmd.Int("did-cache-size")
		allowLoopback = cmd.Bool("allow-loopback-upstreams")
		return nil
	}
	require.NoError(t, app.Run(t.Context(), []string{"jetstream-spaces"}))
	require.Equal(t, 150*time.Second, reconcile)
	require.Equal(t, 12*time.Hour, fullInventory)
	require.Equal(t, 32, maxSpaces)
	require.Equal(t, 4, maxPerHost)
	require.Equal(t, 25, maxAcq)
	require.Equal(t, 10000, didCacheSize)
	require.False(t, allowLoopback, "allow-loopback-upstreams must stay CLI-only")

	// CLI flags still take precedence over environment variables.
	require.NoError(t, app.Run(t.Context(), []string{"jetstream-spaces", "--max-concurrent-spaces", "64", "--reconcile-interval", "45s"}))
	require.Equal(t, 64, maxSpaces)
	require.Equal(t, 45*time.Second, reconcile)
}

//nolint:paralleltest // Sets process-wide environment variables.
func TestCLIOperationalEnvVarsRejectNonPositiveValues(t *testing.T) {
	for _, tc := range []struct {
		env  string
		val  string
		want string
	}{
		{"JETSTREAM_SPACES_RECONCILE_INTERVAL", "0s", "--reconcile-interval must be positive"},
		{"JETSTREAM_SPACES_FULL_INVENTORY_INTERVAL", "-1h", "--full-inventory-interval must be positive"},
		{"JETSTREAM_SPACES_MAX_CONCURRENT_SPACES", "0", "--max-concurrent-spaces must be positive"},
		{"JETSTREAM_SPACES_MAX_CONCURRENT_PER_HOST", "-2", "--max-concurrent-per-host must be positive"},
		{"JETSTREAM_SPACES_MAX_ACQUISITIONS_PER_SECOND", "0", "--max-acquisitions-per-second must be positive"},
		{"JETSTREAM_SPACES_DID_CACHE_SIZE", "0", "--did-cache-size must be positive"},
	} {
		t.Run(tc.env, func(t *testing.T) {
			t.Setenv(tc.env, tc.val)
			err := newApp().Run(t.Context(), []string{
				"jetstream-spaces",
				"--public-origin", "https://app.example",
				"--public-jetstream-url", "https://jetstream.example",
				"--broker-token-file", brokerFile(t, "secret"),
				"--data-dir", t.TempDir(),
			})
			require.ErrorContains(t, err, tc.want)
		})
	}
}
