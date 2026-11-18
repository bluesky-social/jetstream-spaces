package jetstreamspaces

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
	"github.com/stretchr/testify/require"
)

func TestStatusUsesSpacesNamespaceOnly(t *testing.T) {
	t.Parallel()

	manager := &Manager{phase: "starting"}
	mux := http.NewServeMux()
	for _, route := range manager.Routes() {
		mux.Handle(route.Pattern, route.Handler)
	}
	for _, scenario := range []struct {
		path string
		want int
	}{
		{"/xrpc/network.bsky.jetstream.spaces.getStatus", http.StatusOK},
		{"/xrpc/network.bsky.spacesync.getStatus", http.StatusNotFound},
		{"/xrpc/network.bsky.jetstream.getStatus", http.StatusNotFound},
	} {
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, scenario.path, nil))
		if response.Code != scenario.want {
			t.Errorf("%s: HTTP %d, want %d", scenario.path, response.Code, scenario.want)
		}
	}
}

func TestReceiverRejectsInvalidNotificationsWithoutAdmittingWork(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "notifications")
	did := syntax.DID("did:web:writer.example")
	m, err := New(Options{PublicOrigin: "https://app.example", Authorization: fixtureAuthorization(), App: testAppCaller{root: "http://127.0.0.1:1"}, PublicJetstreamURL: "http://127.0.0.1:1", DataDir: t.TempDir(), AllowLoopback: true})
	require.NoError(t, err)
	m.catalogue = catalogue{spaces: map[syntax.SpaceRef]struct{}{ref: {}}}
	runtime, _, _ := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, append(m.Routes(), m.PublicRoutes()...), testSource{start: func(state *archive.State) error { m.state = state; return m.restoreNotificationSecret(state) }, bootstrap: func(context.Context, *archive.Sink) error { return nil }})
	valid := repoNotification{Space: ref.String(), Repo: did.String(), RepoRev: syntax.NewTIDFromInteger(1234).String(), Data: make([]byte, 32)}
	body := string(fixtureNotificationBody(t, m, valid))
	for _, tc := range []struct {
		name, method, query, contentType, body string
		status                                 int
	}{
		{name: "method", method: http.MethodGet, status: 405},
		{name: "query", query: "?extra=1", status: 400},
		{name: "content type", contentType: "text/plain", status: 415},
		{name: "invalid JSON", body: `{`, status: 400},
		{name: "second object", body: body + `{}`, status: 400},
		{name: "unknown envelope field", body: strings.TrimSuffix(body, "}") + `,"extra":true}`, status: 400},
		{name: "missing token", body: strings.Replace(body, m.notificationToken(ref), "", 1), status: 401},
		{name: "wrong token", body: strings.Replace(body, m.notificationToken(ref), "wrong", 1), status: 401},
		{name: "token for another space", body: strings.Replace(body, m.notificationToken(ref), m.notificationToken(syntax.NewSpaceRef(ref.SpaceAuthority(), "com.example.space", "other")), 1), status: 401},
		{name: "invalid repo", body: strings.Replace(body, did.String(), "not-a-did", 1), status: 400},
		{name: "invalid revision", body: strings.ReplaceAll(body, valid.RepoRev, "not-a-tid"), status: 400},
		{name: "invalid space", body: strings.Replace(body, ref.String(), "not-a-space", 1), status: 400},
		{name: "unknown space", body: strings.Replace(body, ref.String(), ref.String()+"unknown", 1), status: 400},
		{name: "short digest", body: strings.Replace(body, base64.RawStdEncoding.EncodeToString(valid.Data), "AA", 1), status: 400},
		{name: "unknown update", body: strings.Replace(body, "com.atproto.space.defs#repoWrite", "org.example.future", 1), status: 400},
		{name: "body limit", body: strings.Repeat(" ", receiverBodyLimit) + body, status: 413},
	} {
		t.Run(tc.name, func(t *testing.T) {
			method := tc.method
			if method == "" {
				method = http.MethodPost
			}
			input := tc.body
			if input == "" {
				input = body
			}
			content := tc.contentType
			if content == "" {
				content = "application/json"
			}
			req, err := http.NewRequestWithContext(ctx, method, "http://"+runtime.Addr()+"/xrpc/com.atproto.space.notifySpaceUpdate"+tc.query, strings.NewReader(input))
			require.NoError(t, err)
			req.Header.Set("Content-Type", content)
			response, err := DefaultHTTPClient(true).Do(req)
			require.NoError(t, err)
			defer func() { _ = response.Body.Close() }()
			require.Equal(t, tc.status, response.StatusCode)
			rows, err := m.state.Scan([]byte("source/receipts/"))
			require.NoError(t, err)
			require.Empty(t, rows)
		})
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+runtime.Addr()+"/xrpc/com.atproto.space.notifySpaceUpdate", strings.NewReader(body))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	response, err := DefaultHTTPClient(true).Do(request)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	require.Equal(t, 204, response.StatusCode)
	rows, err := m.state.Scan([]byte("source/receipts/"))
	require.NoError(t, err)
	require.Len(t, rows, 1)
	payload, exists, err := m.state.Get(rows[0].Value)
	require.NoError(t, err)
	require.True(t, exists)
	var receipt sourceReceipt
	require.NoError(t, json.Unmarshal(payload, &receipt))
	require.Equal(t, ref, receipt.Space)
	require.Equal(t, did, receipt.Repo)
	require.NotNil(t, receipt.Notification)
	require.NotContains(t, string(payload), m.notificationToken(ref))
}

func TestConfirmRegistrationEchoesOnlyKnownSpaceToken(t *testing.T) {
	t.Parallel()
	m, err := New(Options{PublicOrigin: "https://app.example", App: testAppCaller{root: "http://127.0.0.1:1"}, PublicJetstreamURL: "http://127.0.0.1:1", DataDir: t.TempDir(), AllowLoopback: true})
	require.NoError(t, err)
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "confirmation")
	m.catalogue = catalogue{spaces: map[syntax.SpaceRef]struct{}{ref: {}}}
	for _, token := range []string{m.notificationToken(ref), "wrong", ""} {
		body, _ := json.Marshal(map[string]string{"space": ref.String(), "token": token, "challenge": "echo-this"})
		req := httptest.NewRequest(http.MethodPost, "/xrpc/com.atproto.space.confirmRegistration", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		m.confirmRegistration(response, req)
		if token == m.notificationToken(ref) {
			require.Equal(t, 200, response.Code)
			require.JSONEq(t, `{"challenge":"echo-this"}`, response.Body.String())
		} else {
			require.Equal(t, 401, response.Code)
		}
	}
	// The draft does not impose a 512-byte challenge limit. The receiver's
	// existing body limit bounds this response instead.
	challenge := strings.Repeat("c", 1024)
	body, err := json.Marshal(map[string]string{"space": ref.String(), "token": m.notificationToken(ref), "challenge": challenge})
	require.NoError(t, err)
	request := httptest.NewRequest(http.MethodPost, "/xrpc/com.atproto.space.confirmRegistration", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	m.confirmRegistration(response, request)
	require.Equal(t, http.StatusOK, response.Code)
	var confirmed struct {
		Challenge string `json:"challenge"`
	}
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &confirmed))
	require.Equal(t, challenge, confirmed.Challenge)

}

func TestStatusReportsSortedHonestCoverageAndLosslessAccountCursors(t *testing.T) {
	t.Parallel()

	refA := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "a")
	refB := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "b")
	m := &Manager{catalogue: catalogue{spaces: map[syntax.SpaceRef]struct{}{refB: {}, refA: {}}}, phase: "catchup-incomplete", globalError: "authority unavailable", completed: map[syntax.SpaceRef]bool{refA: true}, errors: map[string]string{refB.String(): "registration unavailable"}, accountReceived: 9007199254740993, accountApplied: 9007199254740990, accountError: "account reconnect pending"}
	server := httptest.NewServer(http.HandlerFunc(m.getStatus))
	defer server.Close()
	response, err := server.Client().Get(server.URL)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	var status struct {
		Phase, Error string
		Known        int `json:"knownSpaces"`
		Completed    int `json:"completedSpaces"`
		Sources      []struct {
			Space    string
			Complete bool
			Error    string
		}
		Account struct {
			Connected bool
			Received  string `json:"receivedCursor"`
			Applied   string `json:"appliedCursor"`
			Error     string
		}
	}
	require.NoError(t, json.NewDecoder(response.Body).Decode(&status))
	if response.StatusCode != 200 || response.Header.Get("Content-Type") != "application/json" || response.Header.Get("Cache-Control") != "no-store" || status.Phase != "catchup-incomplete" || status.Error != "authority unavailable" || status.Known != 2 || status.Completed != 1 || len(status.Sources) != 2 {
		t.Fatalf("status hid incomplete coverage: %+v headers=%v", status, response.Header)
	}
	if status.Sources[0].Space != refA.String() || !status.Sources[0].Complete || status.Sources[0].Error != "" || status.Sources[1].Space != refB.String() || status.Sources[1].Complete || status.Sources[1].Error != "registration unavailable" {
		t.Fatalf("status lost deterministic per-source coverage: %+v", status.Sources)
	}
	if status.Account.Connected || status.Account.Received != "9007199254740993" || status.Account.Applied != "9007199254740990" || status.Account.Error != "account reconnect pending" {
		t.Fatalf("status lost account cursor precision or recovery state: %+v", status.Account)
	}
	for _, scenario := range []struct {
		method, query string
		status        int
		allow         string
	}{{http.MethodPost, "", 405, http.MethodGet}, {http.MethodGet, "?unused=1", 400, ""}} {
		req, err := http.NewRequest(scenario.method, server.URL+scenario.query, nil)
		require.NoError(t, err)
		response, err := server.Client().Do(req)
		require.NoError(t, err)
		_ = response.Body.Close()
		if response.StatusCode != scenario.status || response.Header.Get("Allow") != scenario.allow {
			t.Fatalf("status request contract: HTTP %d headers=%v", response.StatusCode, response.Header)
		}
	}
}

func TestAppEnrollmentHintNeverGrantsNotificationScope(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "hinted")
	m, err := New(Options{PublicOrigin: "https://app.example", Authorization: fixtureAuthorization(), App: testAppCaller{root: "http://127.0.0.1:1"}, PublicJetstreamURL: "http://127.0.0.1:1", DataDir: t.TempDir(), AllowLoopback: true})
	require.NoError(t, err)
	m.catalogue = catalogue{spaces: map[syntax.SpaceRef]struct{}{}}
	runtime, _, _ := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, append(m.Routes(), m.PublicRoutes()...), testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	body, err := json.Marshal(map[string]string{"space": ref.String()})
	require.NoError(t, err)
	for range 2 {
		responded := false
		err := m.handleAppRequest(ctx, "notifySpaceAvailable", body, func(any) error { responded = true; return nil })
		require.False(t, err != nil || !responded, "app enrollment hint: responded=%v err=%v", responded, err)
	}
	hints, err := m.state.Scan([]byte("source/hint/"))
	require.False(t, err != nil || len(hints) != 1 || string(hints[0].Value) != ref.String(), "duplicate hint did not retain one durable enrollment request: hints=%d err=%v", len(hints), err)
	input, err := json.Marshal(map[string]any{"space": ref.String(), "token": m.notificationToken(ref), "update": map[string]any{"$type": "com.atproto.space.defs#repoWrite", "repo": "did:web:writer.example", "repoRev": syntax.NewTIDFromInteger(1234).String(), "spaceRev": syntax.NewTIDFromInteger(1234).String(), "data": map[string]string{"$bytes": base64.RawStdEncoding.EncodeToString(make([]byte, 32))}}})
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+runtime.Addr()+"/xrpc/com.atproto.space.notifySpaceUpdate", bytes.NewReader(input))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	response, err := DefaultHTTPClient(true).Do(req)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	var rejection struct{ Error string }
	require.NoError(t, json.NewDecoder(response.Body).Decode(&rejection))
	if response.StatusCode != http.StatusBadRequest || rejection.Error != "SpaceNotFound" {
		t.Fatalf("untrusted enrollment hint granted notification scope: HTTP %d %+v", response.StatusCode, rejection)
	}
	if rows, err := m.state.Scan([]byte("source/receipts/")); err != nil || len(rows) != 0 {
		t.Fatalf("untrusted hint admitted writer work: receipts=%d err=%v", len(rows), err)
	}
}
