package spacesync

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/auth"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/jetstream/archive"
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
	service := "did:web:app.example#space-sync"
	key, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	public, err := key.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	directory := identity.NewMockDirectory()
	for _, issuer := range []syntax.DID{ref.SpaceAuthority(), "did:web:unrelated.example"} {
		directory.Insert(identity.Identity{DID: issuer, Keys: map[string]identity.VerificationMethod{"atproto": {Type: "Multikey", PublicKeyMultibase: public.Multibase()}}})
	}
	m, err := New(Options{PublicOrigin: "https://app.example", Directory: directory, Authorization: fixtureAuthorization(), App: testAppCaller{root: "http://127.0.0.1:1"}, PublicJetstreamURL: "http://127.0.0.1:1", DataDir: t.TempDir(), AllowLoopback: true})
	if err != nil {
		t.Fatal(err)
	}
	m.catalogue = catalogue{spaces: map[syntax.SpaceRef]struct{}{ref: {}}}
	runtime, _, _ := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, append(m.Routes(), m.PublicRoutes()...), testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	method := syntax.NSID("com.atproto.space.notifyWrite")
	sign := func(issuer syntax.DID, audience string, endpoint syntax.NSID, ttl time.Duration) string {
		t.Helper()
		token, err := auth.SignServiceAuth(issuer, audience, ttl, &endpoint, key)
		if err != nil {
			t.Fatal(err)
		}
		return "Bearer " + token
	}
	validAuth := sign(ref.SpaceAuthority(), service, method, time.Minute)
	valid := atproto.SpaceNotifyWrite_Input{Space: ref.String(), Repo: did.String(), RepoRev: syntax.NewTIDFromInteger(1234).String(), Data: make([]byte, 32)}
	encode := func(input atproto.SpaceNotifyWrite_Input) string {
		t.Helper()
		body, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	invalidSpace, invalidRepo, invalidRev, invalidHash, invalidSpaceRev := valid, valid, valid, valid, valid
	invalidSpace.Space = "not-a-space"
	invalidRepo.Repo = "not-a-did"
	invalidRev.RepoRev = "not-a-tid"
	invalidHash.Data = make([]byte, 31)
	invalidSpaceRev.SpaceRev = new("not-a-tid")
	unknown := valid
	unknown.Space = syntax.NewSpaceRef(ref.SpaceAuthority(), "com.example.space", "unknown").String()
	for _, scenario := range []struct {
		name, method, query, contentType, body, authorization string
		status                                                int
		errorName, allow                                      string
		duplicate                                             bool
	}{
		{name: "method", method: http.MethodGet, status: 405, errorName: "MethodNotAllowed", allow: http.MethodPost},
		{name: "query", query: "?unsupported=1", status: 400, errorName: "InvalidRequest"},
		{name: "content-type", contentType: "text/plain", status: 415, errorName: "InvalidRequest"},
		{name: "malformed-json", body: `{`, status: 400, errorName: "InvalidRequest"},
		{name: "multiple-json", body: encode(valid) + `{}`, status: 400, errorName: "InvalidRequest"},
		{name: "unknown-property", body: strings.TrimSuffix(encode(valid), "}") + `,"unexpected":true}`, status: 400, errorName: "InvalidRequest"},
		{name: "legacy-hash-field", body: strings.Replace(encode(valid), `"data":`, `"hash":`, 1), status: 400, errorName: "InvalidRequest"},
		{name: "body-limit", body: strings.Repeat(" ", receiverBodyLimit) + encode(valid), status: 413, errorName: "InvalidRequest"},
		{name: "space", body: encode(invalidSpace), status: 400, errorName: "InvalidRequest"},
		{name: "repo", body: encode(invalidRepo), status: 400, errorName: "InvalidRequest"},
		{name: "repo-revision", body: encode(invalidRev), status: 400, errorName: "InvalidRequest"},
		{name: "space-revision", body: encode(invalidSpaceRev), status: 400, errorName: "InvalidRequest"},
		{name: "digest-length", body: encode(invalidHash), status: 400, errorName: "InvalidRequest"},
		{name: "missing-authorization", authorization: "missing", status: 401, errorName: "AuthenticationRequired"},
		{name: "duplicate-authorization", duplicate: true, status: 401, errorName: "AuthenticationRequired"},
		{name: "wrong-issuer", authorization: sign("did:web:unrelated.example", service, method, time.Minute), status: 401, errorName: "AuthenticationRequired"},
		{name: "wrong-audience", authorization: sign(ref.SpaceAuthority(), "did:web:other-app.example", method, time.Minute), status: 401, errorName: "AuthenticationRequired"},
		{name: "base-did-audience", authorization: sign(ref.SpaceAuthority(), "did:web:app.example", method, time.Minute), status: 401, errorName: "AuthenticationRequired"},
		{name: "origin-audience", authorization: sign(ref.SpaceAuthority(), "https://app.example", method, time.Minute), status: 401, errorName: "AuthenticationRequired"},
		{name: "wrong-fragment-audience", authorization: sign(ref.SpaceAuthority(), "did:web:app.example#other-service", method, time.Minute), status: 401, errorName: "AuthenticationRequired"},
		{name: "wrong-endpoint", authorization: sign(ref.SpaceAuthority(), service, "com.atproto.space.notifySpaceDeleted", time.Minute), status: 401, errorName: "AuthenticationRequired"},
		{name: "expired-authorization", authorization: sign(ref.SpaceAuthority(), service, method, -time.Minute), status: 401, errorName: "AuthenticationRequired"},
		{name: "unknown-space", body: encode(unknown), status: 400, errorName: "SpaceNotFound"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			requestMethod, body, contentType, authorization := scenario.method, scenario.body, scenario.contentType, scenario.authorization
			if requestMethod == "" {
				requestMethod = http.MethodPost
			}
			if body == "" {
				body = encode(valid)
			}
			if contentType == "" {
				contentType = "application/json; charset=utf-8"
			}
			if authorization == "" {
				authorization = validAuth
			}
			req, err := http.NewRequestWithContext(ctx, requestMethod, "http://"+runtime.Addr()+"/xrpc/"+method.String()+scenario.query, strings.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", contentType)
			if authorization != "missing" {
				req.Header.Set("Authorization", authorization)
			}
			if scenario.duplicate {
				req.Header.Add("Authorization", authorization)
			}
			response, err := DefaultHTTPClient(true).Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = response.Body.Close() }()
			var result struct{ Error, Message string }
			if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
				t.Fatal(err)
			}
			if response.StatusCode != scenario.status || result.Error != scenario.errorName || result.Message == "" || response.Header.Get("Allow") != scenario.allow || response.Header.Get("Cache-Control") != "no-store" {
				t.Fatalf("notification rejection contract: HTTP %d result=%+v headers=%v", response.StatusCode, result, response.Header)
			}
			if rows, err := m.state.Scan([]byte("source/receipts/")); err != nil || len(rows) != 0 {
				t.Fatalf("invalid notification admitted durable work: receipts=%d err=%v", len(rows), err)
			}
		})
	}
	// Success has no response body and journals one durable payload/index pair.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+runtime.Addr()+"/xrpc/"+method.String(), bytes.NewBufferString(encode(valid)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", validAuth)
	response, err := DefaultHTTPClient(true).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != 204 || len(body) != 0 {
		t.Fatalf("valid notification contract: HTTP %d body=%q err=%v", response.StatusCode, body, err)
	}
	rows, err := m.state.Scan([]byte("source/receipts/"))
	if err != nil || len(rows) != 1 {
		t.Fatalf("valid notification lost durable work: receipts=%d err=%v", len(rows), err)
	}
	payload, exists, err := m.state.Get(rows[0].Value)
	if err != nil || !exists {
		t.Fatalf("accepted notification has no payload: %v", err)
	}
	var receipt sourceReceipt
	if err := json.Unmarshal(payload, &receipt); err != nil || receipt.Space != ref || receipt.Repo != did || receipt.Notification == nil {
		t.Fatalf("accepted notification lost namespace or author: %+v %v", receipt, err)
	}
}

func TestStatusReportsSortedHonestCoverageAndLosslessAccountCursors(t *testing.T) {
	t.Parallel()

	refA := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "a")
	refB := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "b")
	m := &Manager{catalogue: catalogue{spaces: map[syntax.SpaceRef]struct{}{refB: {}, refA: {}}}, phase: "catchup-incomplete", globalError: "authority unavailable", completed: map[syntax.SpaceRef]bool{refA: true}, errors: map[string]string{refB.String(): "registration unavailable"}, accountReceived: 9007199254740993, accountApplied: 9007199254740990, accountError: "account reconnect pending"}
	server := httptest.NewServer(http.HandlerFunc(m.getStatus))
	defer server.Close()
	response, err := server.Client().Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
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
	if err := json.NewDecoder(response.Body).Decode(&status); err != nil {
		t.Fatal(err)
	}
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
		if err != nil {
			t.Fatal(err)
		}
		response, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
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
	if err != nil {
		t.Fatal(err)
	}
	m.catalogue = catalogue{spaces: map[syntax.SpaceRef]struct{}{}}
	runtime, _, _ := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, append(m.Routes(), m.PublicRoutes()...), testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	body, err := json.Marshal(map[string]string{"space": ref.String()})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		responded := false
		err := m.handleAppRequest(ctx, "notifySpaceAvailable", body, func(any) error { responded = true; return nil })
		if err != nil || !responded {
			t.Fatalf("app enrollment hint: responded=%v err=%v", responded, err)
		}
	}
	hints, err := m.state.Scan([]byte("source/hint/"))
	if err != nil || len(hints) != 1 || string(hints[0].Value) != ref.String() {
		t.Fatalf("duplicate hint did not retain one durable enrollment request: hints=%d err=%v", len(hints), err)
	}
	input, err := json.Marshal(atproto.SpaceNotifyWrite_Input{Space: ref.String(), Repo: "did:web:writer.example", RepoRev: syntax.NewTIDFromInteger(1234).String(), Data: make([]byte, 32)})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+runtime.Addr()+"/xrpc/com.atproto.space.notifyWrite", bytes.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := DefaultHTTPClient(true).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	var rejection struct{ Error string }
	if err := json.NewDecoder(response.Body).Decode(&rejection); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusBadRequest || rejection.Error != "SpaceNotFound" {
		t.Fatalf("untrusted enrollment hint granted notification scope: HTTP %d %+v", response.StatusCode, rejection)
	}
	if rows, err := m.state.Scan([]byte("source/receipts/")); err != nil || len(rows) != 0 {
		t.Fatalf("untrusted hint admitted writer work: receipts=%d err=%v", len(rows), err)
	}
}
