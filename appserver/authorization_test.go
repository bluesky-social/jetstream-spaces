package appserver_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/space-sync/appserver"
)

func authorizationBody(excluded []string) []byte {
	body, _ := json.Marshal(struct {
		Space string   `json:"space"`
		IDs   []string `json:"excludeGrantIds,omitempty"`
	}{refA.String(), excluded})
	return body
}

func TestAuthorizationStrictRequestBounds(t *testing.T) {
	cfg := config(&memoryCatalogue{})
	var calls int
	cfg.Backend.(*memoryBackend).authorize = func(context.Context, appserver.AuthorizationRequest, func(appserver.Authorization) error) error {
		calls++
		return appserver.ErrNoEligibleGrant
	}
	h := private(server(t, cfg))
	for _, body := range [][]byte{
		[]byte(`null`), []byte(`[]`), []byte(`{} {}`), []byte(`{"space":"` + refA.String() + `","unexpected":true}`),
		[]byte(`{"space":"at://handle.example/space/com.example.board/a"}`),
		authorizationBody(make([]string, 9)), authorizationBody([]string{strings.Repeat("界", 257)}),
		[]byte(strings.Repeat(" ", 16<<10) + string(authorizationBody(nil))),
	} {
		w := request(h, http.MethodPost, authorizationPath, body, "Bearer "+broker)
		if w.Code != 400 || calls != 0 {
			t.Fatalf("malformed request reached app: status=%d calls=%d", w.Code, calls)
		}
	}
	for _, target := range []string{authorizationPath + "?unknown=x", authorizationPath + "?limit=1"} {
		if got := request(h, http.MethodPost, target, authorizationBody(nil), "Bearer "+broker).Code; got != 400 {
			t.Fatal("authorization accepted query parameters")
		}
	}
	r := httptest.NewRequest(http.MethodPost, authorizationPath, strings.NewReader(string(authorizationBody(nil))))
	r.Header.Set("Authorization", "Bearer "+broker)
	r.Header.Set("Content-Type", "text/plain")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 400 || calls != 0 {
		t.Fatal("authorization accepted non-JSON media type")
	}
	// Grant IDs are bounded in characters, not UTF-8 bytes.
	if got := request(h, http.MethodPost, authorizationPath, authorizationBody([]string{strings.Repeat("界", 256)}), "Bearer "+broker).Code; got != 400 || calls != 1 {
		t.Fatal("256-character grant exclusion did not reach authorizer")
	}
}

type guardedWriter struct {
	*httptest.ResponseRecorder
	t       *testing.T
	guarded *bool
}

func (w guardedWriter) Write(body []byte) (int, error) {
	if !*w.guarded {
		w.t.Fatal("authorization response constructed after app policy guard released")
	}
	return w.ResponseRecorder.Write(body)
}

func TestAuthorizationRespondsInsidePolicyGuardAndAcquiresFreshProofs(t *testing.T) {
	cfg := config(&memoryCatalogue{})
	guarded, calls := false, 0
	cfg.Backend.(*memoryBackend).authorize = func(ctx context.Context, input appserver.AuthorizationRequest, respond func(appserver.Authorization) error) error {
		calls++
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > 12*time.Second || input.Space != refA || len(input.ExcludeGrantIDs) != 1 || input.ExcludeGrantIDs[0] != "previous" {
			t.Fatal("authorizer received wrong request or no bounded deadline")
		}
		guarded = true
		defer func() { guarded = false }()
		return respond(appserver.Authorization{DelegationToken: fmt.Sprintf("fresh-proof-%d", calls), GrantID: "current"})
	}
	h := private(server(t, cfg))
	for i := 1; i <= 2; i++ {
		r := httptest.NewRequest(http.MethodPost, authorizationPath, strings.NewReader(string(authorizationBody([]string{"previous"}))))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer "+broker)
		w := guardedWriter{httptest.NewRecorder(), t, &guarded}
		h.ServeHTTP(w, r)
		var out struct {
			Space string `json:"space"`
			Token string `json:"delegationToken"`
			Grant string `json:"grantId"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if w.Code != 200 || out.Space != refA.String() || out.Token != fmt.Sprintf("fresh-proof-%d", i) || out.Grant != "current" || w.Header().Get("Cache-Control") != "no-store" || strings.Contains(w.Body.String(), "clientAttestation") {
			t.Fatal("authorization cached proofs or emitted wrong response")
		}
	}
	if calls != 2 {
		t.Fatal("authorization must acquire fresh proofs for every request")
	}
}

func TestAuthorizationSentinelErrorsAndSanitization(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{appserver.ErrSpaceNotManaged, 400, "SpaceNotManaged"},
		{appserver.ErrNoEligibleGrant, 400, "NoEligibleGrant"},
		{appserver.ErrInsufficientScope, 400, "InsufficientScope"},
		{appserver.ErrUnavailable, 503, "Unavailable"},
		{errors.New("private proof value"), 500, "InternalServerError"},
		{nil, 500, "InternalServerError"},
	} {
		cfg := config(&memoryCatalogue{})
		cfg.Backend.(*memoryBackend).authorize = func(context.Context, appserver.AuthorizationRequest, func(appserver.Authorization) error) error {
			if tc.err == nil {
				return nil
			}
			return fmt.Errorf("private proof value: %w", tc.err)
		}
		w := request(private(server(t, cfg)), http.MethodPost, authorizationPath, authorizationBody(nil), "Bearer "+broker)
		if w.Code != tc.status || !strings.Contains(w.Body.String(), `"error":"`+tc.code+`"`) || strings.Contains(w.Body.String(), "private proof value") || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("incorrect or unsafe provider error: %d %s", w.Code, w.Body.String())
		}
	}
}

func TestAuthorizationResponseBounds(t *testing.T) {
	for _, tc := range []struct {
		name   string
		proof  appserver.Authorization
		status int
	}{
		{"boundary", appserver.Authorization{DelegationToken: strings.Repeat("x", 8192), GrantID: strings.Repeat("界", 256), ClientAttestation: strings.Repeat("a", 8192)}, 200},
		{"missing-token", appserver.Authorization{GrantID: "grant"}, 503},
		{"long-token", appserver.Authorization{DelegationToken: strings.Repeat("x", 8193), GrantID: "grant"}, 503},
		{"missing-grant", appserver.Authorization{DelegationToken: "token"}, 500},
		{"long-grant", appserver.Authorization{DelegationToken: "token", GrantID: strings.Repeat("界", 257)}, 500},
		{"long-attestation", appserver.Authorization{DelegationToken: "token", GrantID: "grant", ClientAttestation: strings.Repeat("a", 8193)}, 500},
		{"escaped-size", appserver.Authorization{DelegationToken: strings.Repeat("\x00", 8192), GrantID: "grant", ClientAttestation: strings.Repeat("\x00", 8192)}, 500},
		{"excluded", appserver.Authorization{DelegationToken: "token", GrantID: "excluded"}, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config(&memoryCatalogue{})
			cfg.Backend.(*memoryBackend).authorize = func(_ context.Context, _ appserver.AuthorizationRequest, respond func(appserver.Authorization) error) error {
				return respond(tc.proof)
			}
			w := request(private(server(t, cfg)), http.MethodPost, authorizationPath, authorizationBody([]string{"excluded"}), "Bearer "+broker)
			if w.Code != tc.status || w.Body.Len() > 64<<10 {
				t.Fatalf("authorization bounds returned %d, size=%d", w.Code, w.Body.Len())
			}
		})
	}
}

func TestRetainedAuthorizationCallbackCannotWrite(t *testing.T) {
	cfg := config(&memoryCatalogue{})
	var retained func(appserver.Authorization) error
	cfg.Backend.(*memoryBackend).authorize = func(_ context.Context, _ appserver.AuthorizationRequest, respond func(appserver.Authorization) error) error {
		retained = respond
		return nil
	}
	w := request(private(server(t, cfg)), http.MethodPost, authorizationPath, authorizationBody(nil), "Bearer "+broker)
	before := w.Body.String()
	if w.Code != 500 || retained(appserver.Authorization{DelegationToken: "token", GrantID: "grant"}) == nil || w.Body.String() != before {
		t.Fatal("retained callback wrote after request completion")
	}
}
