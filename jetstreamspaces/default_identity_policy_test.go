package jetstreamspaces

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/identitycache"
	"github.com/stretchr/testify/require"
)

const defaultPolicyDID = syntax.DID("did:plc:abcdefghijklmnopqrstuvwx")

func newDefaultPolicyManager(t *testing.T, allowLoopback bool) (*Manager, *identity.BaseDirectory) {
	t.Helper()
	manager, err := New(Options{PublicOrigin: "https://app.example", Authorization: fixtureAuthorization(),
		App:                testAppCaller{root: "http://127.0.0.1:8080"},
		PublicJetstreamURL: "https://jetstream.example.com",
		DataDir:            t.TempDir(),
		AllowLoopback:      allowLoopback})
	require.NoError(t, err)
	base := manager.opts.Directory.(*identitycache.Directory).Inner.(*identity.BaseDirectory)
	return manager, base
}

// Exercise both identity request clients installed by New, without CLI setup.
func defaultPolicyRequest(t *testing.T, manager *Manager, base *identity.BaseDirectory, plc bool, destination string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if plc {
		base.PLCURL = destination
		_, err := manager.opts.Directory.LookupDID(ctx, defaultPolicyDID)
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, destination+"/.well-known/atproto-did", nil)
	require.NoError(t, err)
	response, err := base.HTTPClient.Do(req)
	if response != nil {
		_ = response.Body.Close()
	}
	return err
}

func TestDefaultSourceIdentityLoopbackPolicy(t *testing.T) {
	t.Parallel()

	for _, plc := range []bool{false, true} {
		name := "HTTP"
		if plc {
			name = "PLC"
		}
		t.Run(name, func(t *testing.T) {
			for _, allow := range []bool{false, true} {
				var hits atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					_ = json.NewEncoder(w).Encode(map[string]any{"id": defaultPolicyDID.String()})
				}))
				manager, base := newDefaultPolicyManager(t, allow)
				err := defaultPolicyRequest(t, manager, base, plc, server.URL)
				server.Close()
				if allow {
					if err != nil || hits.Load() != 1 {
						t.Fatalf("explicit loopback fixture: success=%t destination hits=%d", err == nil, hits.Load())
					}
				} else if err == nil || hits.Load() != 0 {
					t.Fatalf("loopback without opt-in: rejected=%t destination hits=%d", err != nil, hits.Load())
				}
			}
		})
	}
}

//nolint:paralleltest // Only the subprocess launcher is parallel; the child changes environment.
func TestDefaultSourceIdentityRejectsProxyAndRedirect(t *testing.T) {
	// ProxyFromEnvironment caches process state. Isolate this regression so it
	// still detects accidentally restoring an environment-proxy transport.
	if os.Getenv("JETSTREAM_SPACES_DEFAULT_IDENTITY_PROXY_TEST") != "1" {
		t.Parallel()

		cmd := exec.Command(os.Args[0], "-test.run=^TestDefaultSourceIdentityRejectsProxyAndRedirect$")
		cmd.Env = append(os.Environ(), "JETSTREAM_SPACES_DEFAULT_IDENTITY_PROXY_TEST=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("default identity proxy regression: %v\n%s", err, output)
		}
		return
	}
	var proxyHits, targetHits, originHits atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer proxy.Close()
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer target.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originHits.Add(1)
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer origin.Close()
	for _, name := range []string{"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"} {
		t.Setenv(name, proxy.URL)
	}
	for _, name := range []string{"NO_PROXY", "no_proxy", "REQUEST_METHOD"} {
		t.Setenv(name, "")
	}
	for _, plc := range []bool{false, true} {
		for _, destination := range []string{"https://10.255.255.1:54321", origin.URL} {
			manager, base := newDefaultPolicyManager(t, true)
			err := defaultPolicyRequest(t, manager, base, plc, destination)
			require.False(t, plc && !errors.Is(err, identity.ErrDIDResolutionFailed), "PLC request did not return an identity resolution failure")
			require.Error(t, err, "unsafe identity request succeeded")
		}
	}
	if proxyHits.Load() != 0 || targetHits.Load() != 0 || originHits.Load() != 2 {
		t.Fatalf("default identity destinations: proxy=%d redirect target=%d origin=%d", proxyHits.Load(), targetHits.Load(), originHits.Load())
	}
}
