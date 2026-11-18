package jetstreamspaces

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHTTPAuthorizationProviderFailures(t *testing.T) {
	t.Parallel()

	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.board", "test")
	for _, tc := range []struct {
		name        string
		status      int
		body, state string
		invalid     bool
	}{
		{"no-grant", 400, `{"error":"NoEligibleGrant"}`, "noEligibleGrant", false},
		{"scope", 400, `{"error":"InsufficientScope"}`, "insufficientScope", false},
		{"unmanaged", 400, `{"error":"SpaceNotManaged"}`, "spaceNotManaged", false},
		{"broker", 401, `{"error":"AuthenticationRequired","message":"do not expose secret"}`, "providerInvalidResponse", false},
		{"missing", 404, `not installed`, "providerUnavailable", false},
		{"rate", 429, `{"error":"NoEligibleGrant"}`, "providerUnavailable", false},
		{"server", 500, `{"error":"InsufficientScope"}`, "providerUnavailable", false},
		{"other-client", 403, `{"error":"Unknown","message":"do not expose secret"}`, "providerInvalidResponse", false},
		{"unknown", 400, `{"error":"FutureProviderError"}`, "providerInvalidResponse", false},
		{"malformed", 200, `{"space":`, "", true},
		{"array", 200, `[]`, "", true},
		{"null", 200, `null`, "", true},
		{"trailing-json", 200, `{} {}`, "", true},
		{"oversized", 200, `{"space":"` + strings.Repeat("x", (4<<20)) + `"}`, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.False(t, r.Method != http.MethodPost || r.URL.Path != "/_test/app.getAuthorization" || r.Header.Get("Authorization") != "Bearer fixture-broker", "provider broker request not authenticated")
				w.Header().Set("Cache-Control", "no-store")
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprint(w, tc.body)
			}))
			defer server.Close()
			root, _ := url.Parse(server.URL)
			source, err := testHTTPAuthorizationSource(root, "fixture-broker")
			require.NoError(t, err)
			_, err = source(context.Background(), AuthorizationRequest{Space: ref})
			if tc.invalid {
				require.ErrorIs(t, err, ErrInvalidProviderResponse, "malformed provider response=%v", err)
			} else {
				var failure *AuthorizationError
				if !errors.As(err, &failure) || failure.State != tc.state {
					t.Fatalf("provider failure=%v want=%s", err, tc.state)
				}
			}
			require.False(t, strings.Contains(fmt.Sprint(err), "do not expose secret") || strings.Contains(fmt.Sprint(err), "fixture-broker"), "upstream body or broker leaked into error")
		})
	}
}

func TestHTTPAuthorizationProviderRejectsRedirectAndBroker(t *testing.T) {
	t.Parallel()

	var redirected atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected.Add(1) }))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	root, _ := url.Parse(redirect.URL)
	source, err := testHTTPAuthorizationSource(root, "secret")
	require.NoError(t, err)
	_, err = source(context.Background(), AuthorizationRequest{Space: syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "test")})
	var failure *AuthorizationError
	if !errors.As(err, &failure) || failure.State != "providerUnavailable" || redirected.Load() != 0 {
		t.Fatalf("provider redirect was followed: hits=%d err=%v", redirected.Load(), err)
	}
	for _, secret := range []string{"", "one\r\ntwo"} {
		if _, err := testHTTPAuthorizationSource(root, secret); err == nil {
			t.Fatal("unsafe broker secret accepted")
		}
	}
}

//nolint:paralleltest // Only the subprocess launcher is parallel; the child changes environment.
func TestHTTPAuthorizationProviderIgnoresEnvironmentProxy(t *testing.T) {
	if os.Getenv("JETSTREAM_SPACES_PROVIDER_PROXY_TEST") != "1" {
		t.Parallel()

		cmd := exec.Command(os.Args[0], "-test.run=^TestHTTPAuthorizationProviderIgnoresEnvironmentProxy$")
		cmd.Env = append(os.Environ(), "JETSTREAM_SPACES_PROVIDER_PROXY_TEST=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("provider proxy regression: %v\n%s", err, output)
		}
		return
	}
	var hits atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.Error(w, "unexpected proxy", http.StatusBadGateway)
	}))
	defer proxy.Close()
	for _, name := range []string{"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"} {
		t.Setenv(name, proxy.URL)
	}
	for _, name := range []string{"NO_PROXY", "no_proxy", "REQUEST_METHOD"} {
		t.Setenv(name, "")
	}
	// A literal private HTTPS destination would use CONNECT if environment proxies
	// were enabled. It need not be reachable to prove that no proxy sees the secret.
	root, _ := url.Parse("https://10.255.255.1:54321")
	source, err := testHTTPAuthorizationSource(root, "private-secret")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err = source(ctx, AuthorizationRequest{Space: syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "test")})
	var failure *AuthorizationError
	if !errors.As(err, &failure) || failure.State != "providerUnavailable" || hits.Load() != 0 {
		t.Fatalf("provider used environment proxy: hits=%d err=%v", hits.Load(), err)
	}
}
