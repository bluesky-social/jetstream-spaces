package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/auth/oauth"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/jetstream"
	"github.com/bluesky-social/space-sync/internal/appwire"
	"github.com/bluesky-social/space-sync/protocol"
	"github.com/coder/websocket"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
)

type testTransport func(*http.Request) (*http.Response, error)

func (transport testTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}

type notePDS struct {
	t           *testing.T
	server      *httptest.Server
	mu          sync.Mutex
	blobs       map[string][]byte
	credentials map[string]*atcrypto.PublicKeyP256
	record      []byte
	issued      atomic.Int64
	uploads     atomic.Int64
	downloads   atomic.Int64
	onBlob      func()
}

func newNotePDS(t *testing.T) *notePDS {
	t.Helper()
	fixture := &notePDS{t: t, blobs: make(map[string][]byte), credentials: make(map[string]*atcrypto.PublicKeyP256)}
	fixture.server = httptest.NewServer(http.HandlerFunc(fixture.serve))
	t.Cleanup(fixture.server.Close)
	return fixture
}

func verifyFixtureSignature(request *http.Request, key *atcrypto.PublicKeyP256, base string) error {
	encoded := request.Header.Get("Signature")
	if !strings.HasPrefix(encoded, "atproto-space-credential=:") || !strings.HasSuffix(encoded, ":") {
		return errors.New("missing bound signature")
	}
	signature, err := base64.StdEncoding.DecodeString(strings.TrimSuffix(strings.TrimPrefix(encoded, "atproto-space-credential=:"), ":"))
	if err != nil || len(signature) != 64 {
		return errors.New("invalid signature encoding")
	}
	public, err := ecdsa.ParseUncompressedPublicKey(elliptic.P256(), key.UncompressedBytes())
	if err != nil {
		return errors.New("invalid P-256 public key")
	}
	digest := sha256.Sum256([]byte(base))
	if !ecdsa.Verify(public, digest[:], new(big.Int).SetBytes(signature[:32]), new(big.Int).SetBytes(signature[32:])) {
		return errors.New("invalid bound signature")
	}
	return nil
}

func (p *notePDS) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.URL.Path == "/xrpc/com.atproto.space.getSpaceCredential" {
		for _, name := range []string{"Authorization", "DPoP", "Signature", "Signature-Input", "Atproto-Space-Audience"} {
			if len(r.Header.Values(name)) != 0 {
				http.Error(w, "unexpected authentication header", http.StatusUnauthorized)
				return
			}
		}
		var input struct {
			Space             string  `json:"space"`
			CredentialKid     string  `json:"credentialKid"`
			DelegationToken   *string `json:"delegationToken,omitempty"`
			ClientAttestation *string `json:"clientAttestation,omitempty"`
		}
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		if r.Method != http.MethodPost || decoder.Decode(&input) != nil || decoder.Decode(&struct{}{}) != io.EOF {
			http.Error(w, "invalid credential request", http.StatusBadRequest)
			return
		}
		if input.Space != testSpace || input.DelegationToken == nil || *input.DelegationToken != "viewer-delegation" {
			http.Error(w, "wrong space or delegation", http.StatusForbidden)
			return
		}
		public, err := atcrypto.ParsePublicDIDKey(input.CredentialKid)
		key, ok := public.(*atcrypto.PublicKeyP256)
		if err != nil || !ok {
			http.Error(w, "invalid credential key", http.StatusBadRequest)
			return
		}
		token := fmt.Sprintf("credential-%d", p.issued.Add(1))
		p.mu.Lock()
		p.credentials[token] = key
		p.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]string{"credential": token})
		return
	}
	if r.URL.Path == "/xrpc/com.atproto.space.getBlob" {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Atproto-Space-Credential ")
		if !ok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		p.mu.Lock()
		key := p.credentials[token]
		data, found := p.blobs[r.URL.Query().Get("cid")]
		hook := p.onBlob
		p.mu.Unlock()
		const params = `("authorization" "atproto-space-audience");tag="atproto-space-credential"`
		base := "\"authorization\": Atproto-Space-Credential " + token + "\n\"atproto-space-audience\": " + testOwner + "\n\"@signature-params\": " + params
		if key == nil || r.Header.Get("Atproto-Space-Audience") != testOwner || r.Header.Get("Signature-Input") != "atproto-space-credential="+params || verifyFixtureSignature(r, key, base) != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.URL.Query().Get("space") != testSpace || r.URL.Query().Get("repo") != testOwner || !found {
			http.Error(w, "wrong reference", http.StatusNotFound)
			return
		}
		p.downloads.Add(1)
		if hook != nil {
			hook()
		}
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write(data)
		return
	}
	if r.Header.Get("Authorization") != "DPoP saved-access" || r.Header.Get("DPoP") == "" {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	switch r.URL.Path {
	case "/xrpc/com.atproto.space.getDelegationToken":
		if r.URL.Query().Get("space") != testSpace {
			http.Error(w, "wrong space", http.StatusForbidden)
			return
		}
		_, _ = io.WriteString(w, `{"token":"viewer-delegation"}`)
	case "/xrpc/com.atproto.repo.uploadBlob":
		if r.Header.Get("Content-Type") != "text/plain" {
			http.Error(w, "wrong type", http.StatusBadRequest)
			return
		}
		data, err := io.ReadAll(io.LimitReader(r.Body, maxNoteBytes+1))
		if err != nil || len(data) > maxNoteBytes {
			http.Error(w, "invalid data", http.StatusBadRequest)
			return
		}
		c, err := (cid.Prefix{Version: 1, Codec: cid.Raw, MhType: multihash.SHA2_256, MhLength: 32}).Sum(data)
		if err != nil {
			p.t.Error(err)
			http.Error(w, "hash failed", http.StatusInternalServerError)
			return
		}
		p.mu.Lock()
		p.blobs[c.String()] = data
		p.mu.Unlock()
		p.uploads.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"blob": atdata.Blob{Ref: atdata.CIDLink(c), MimeType: "text/plain", Size: int64(len(data))}})
	case "/xrpc/com.atproto.space.putRecord":
		var input struct {
			Space, Repo, Collection, Rkey string
			Record                        json.RawMessage
		}
		if json.NewDecoder(r.Body).Decode(&input) != nil || input.Space != testSpace || input.Repo != testOwner || input.Collection != testCollection || input.Rkey != noteKey {
			http.Error(w, "wrong note", http.StatusBadRequest)
			return
		}
		value, err := atdata.UnmarshalJSON(input.Record)
		if err != nil {
			http.Error(w, "bad record", http.StatusBadRequest)
			return
		}
		raw, err := atdata.MarshalCBOR(value)
		if err != nil {
			http.Error(w, "bad record", http.StatusBadRequest)
			return
		}
		c, err := (cid.Prefix{Version: 1, Codec: cid.DagCBOR, MhType: multihash.SHA2_256, MhLength: 32}).Sum(raw)
		if err != nil {
			p.t.Error(err)
			http.Error(w, "hash failed", http.StatusInternalServerError)
			return
		}
		p.mu.Lock()
		p.record = raw
		p.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]string{"uri": testSpace + "/" + testOwner + "/" + testCollection + "/self", "cid": c.String()})
	case "/xrpc/com.atproto.space.deleteRecord":
		var input struct{ Space, Repo, Collection, Rkey string }
		if json.NewDecoder(r.Body).Decode(&input) != nil || input.Space != testSpace || input.Repo != testOwner || input.Collection != testCollection || input.Rkey != noteKey {
			http.Error(w, "wrong note", http.StatusBadRequest)
			return
		}
		p.mu.Lock()
		p.record = nil
		p.mu.Unlock()
		_, _ = io.WriteString(w, "{}")
	default:
		http.Error(w, "unexpected request", http.StatusNotFound)
	}
}

func TestNotePDSIssuesCredentialsFromBodyOnly(t *testing.T) {
	pds := newNotePDS(t)
	signer, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	public, err := signer.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	otherCurve, err := atcrypto.GeneratePrivateKeyK256()
	if err != nil {
		t.Fatal(err)
	}
	otherPublic, err := otherCurve.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	issue := func(input map[string]string, headers http.Header) *httptest.ResponseRecorder {
		t.Helper()
		body, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodPost, "/xrpc/com.atproto.space.getSpaceCredential", bytes.NewReader(body))
		request.Header = headers.Clone()
		request.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		pds.serve(response, request)
		return response
	}
	input := func() map[string]string {
		return map[string]string{"space": testSpace, "credentialKid": public.DIDKey(), "delegationToken": "viewer-delegation"}
	}
	for _, name := range []string{"Authorization", "DPoP", "Signature", "Signature-Input", "Atproto-Space-Audience"} {
		t.Run(name, func(t *testing.T) {
			headers := http.Header{}
			headers.Set(name, "unintended authentication")
			if response := issue(input(), headers); response.Code != http.StatusUnauthorized {
				t.Fatalf("credential issuance accepted %s: %d", name, response.Code)
			}
		})
	}
	for _, tc := range []struct {
		name   string
		change func(map[string]string)
		status int
	}{
		{"space", func(body map[string]string) { body["space"] = testOtherSpace }, http.StatusForbidden},
		{"missing delegation", func(body map[string]string) { delete(body, "delegationToken") }, http.StatusForbidden},
		{"wrong delegation", func(body map[string]string) { body["delegationToken"] = "another-viewer" }, http.StatusForbidden},
		{"missing key", func(body map[string]string) { delete(body, "credentialKid") }, http.StatusBadRequest},
		{"wrong curve", func(body map[string]string) { body["credentialKid"] = otherPublic.DIDKey() }, http.StatusBadRequest},
		{"unknown field", func(body map[string]string) { body["unexpected"] = "value" }, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := input()
			tc.change(body)
			if response := issue(body, http.Header{}); response.Code != tc.status {
				t.Fatalf("invalid credential request returned %d", response.Code)
			}
		})
	}
	if pds.issued.Load() != 0 {
		t.Fatal("rejected issuance created a credential")
	}
	for _, attestation := range []bool{false, true} {
		body := input()
		if attestation {
			body["clientAttestation"] = "fixture-client-attestation"
		}
		response := issue(body, http.Header{})
		var output struct {
			Credential string `json:"credential"`
		}
		if response.Code != http.StatusOK || json.NewDecoder(response.Body).Decode(&output) != nil {
			t.Fatalf("body-based credential issuance failed: %d", response.Code)
		}
		pds.mu.Lock()
		bound := pds.credentials[output.Credential]
		pds.mu.Unlock()
		if bound == nil || !bound.Equal(public) {
			t.Fatal("issued credential was not bound to credentialKid")
		}
	}
}

func TestNotePDSRequiresTaggedBoundBlobSignatures(t *testing.T) {
	app, pds, cookie, _, _ := authenticatedTestApp(t, "private blob text")
	for _, tc := range []struct {
		name   string
		change func(*http.Request)
	}{
		{"signature", func(r *http.Request) {
			r.Header.Set("Signature", "atproto-space-credential=:"+base64.StdEncoding.EncodeToString(make([]byte, 64))+":")
		}},
		{"audience", func(r *http.Request) { r.Header.Set("Atproto-Space-Audience", testOther) }},
		{"token", func(r *http.Request) { r.Header.Set("Authorization", "Atproto-Space-Credential unissued-token") }},
		{"tag", func(r *http.Request) {
			r.Header.Set("Signature-Input", `atproto-space-credential=("authorization" "atproto-space-audience")`)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			issued := pds.issued.Load()
			original := app.client.Transport
			app.client.Transport = testTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/xrpc/com.atproto.space.getBlob" {
					r = r.Clone(r.Context())
					tc.change(r)
				}
				return original.RoundTrip(r)
			})
			defer func() { app.client.Transport = original }()
			response := serveForm(app, cookie, "/", nil)
			if response.Code < 400 || strings.Contains(response.Body.String(), "private blob text") || pds.downloads.Load() != 0 || pds.issued.Load() != issued+1 {
				t.Fatal("tampered credentialed blob read disclosed private text")
			}
		})
	}
	t.Run("credential key", func(t *testing.T) {
		issued := pds.issued.Load()
		other, err := atcrypto.GeneratePrivateKeyP256()
		if err != nil {
			t.Fatal(err)
		}
		public, err := other.PublicKey()
		if err != nil {
			t.Fatal(err)
		}
		original := app.client.Transport
		app.client.Transport = testTransport(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/xrpc/com.atproto.space.getSpaceCredential" {
				bodyToClose := r.Body
				defer func() {
					if err := bodyToClose.Close(); err != nil {
						t.Error(err)
					}
				}()
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					return nil, err
				}
				body["credentialKid"] = public.DIDKey()
				encoded, err := json.Marshal(body)
				if err != nil {
					return nil, err
				}
				r = r.Clone(r.Context())
				r.Body = io.NopCloser(bytes.NewReader(encoded))
				r.ContentLength = int64(len(encoded))
			}
			return original.RoundTrip(r)
		})
		defer func() { app.client.Transport = original }()
		response := serveForm(app, cookie, "/", nil)
		if response.Code < 400 || strings.Contains(response.Body.String(), "private blob text") || pds.downloads.Load() != 0 || pds.issued.Load() != issued+1 {
			t.Fatal("blob signature accepted a key other than credentialKid")
		}
	})
	response := serveForm(app, cookie, "/", nil)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "private blob text") || pds.downloads.Load() != 1 {
		t.Fatal("valid tagged, bound blob signature was rejected")
	}
}

func seedViewer(t *testing.T, app *App, owner string) (Grant, string, string) {
	t.Helper()
	key, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	state, err := randomAuthToken()
	if err != nil {
		t.Fatal(err)
	}
	browser, err := randomAuthToken()
	if err != nil {
		t.Fatal(err)
	}
	cookie, err := randomAuthToken()
	if err != nil {
		t.Fatal(err)
	}
	csrf, err := randomAuthToken()
	if err != nil {
		t.Fatal(err)
	}
	data := oauth.ClientSessionData{AccountDID: syntax.DID(owner), SessionID: state, HostURL: app.cfg.PDSURL,
		AuthServerURL: "https://auth.example", AuthServerTokenEndpoint: "https://auth.example/token",
		AccessToken: "saved-access", RefreshToken: "saved-refresh", DPoPPrivateKeyMultibase: key.Multibase(), Scopes: app.oauth.Config.Scopes}
	request := oauth.AuthRequestData{State: state, AuthServerURL: data.AuthServerURL, AuthServerTokenEndpoint: data.AuthServerTokenEndpoint,
		DPoPPrivateKeyMultibase: key.Multibase(), PKCEVerifier: browser, Scopes: data.Scopes}
	ctx := context.WithValue(t.Context(), authBrowserKey, authTokenHash(browser))
	if err := app.store.SaveAuthRequestInfo(ctx, request); err != nil {
		t.Fatal(err)
	}
	if err := app.store.claimAuthRequest(ctx, state, authTokenHash(browser)); err != nil {
		t.Fatal(err)
	}
	consent := consentContext{state: state, browserHash: authTokenHash(browser), pdsURL: data.HostURL, cookieHash: authTokenHash(cookie), csrf: csrf}
	if err := app.store.SaveSession(context.WithValue(t.Context(), authConsentKey, consent), data); err != nil {
		t.Fatal(err)
	}
	grant, err := app.store.CurrentGrant(t.Context(), owner)
	if err != nil {
		t.Fatal(err)
	}
	return grant, cookie, csrf
}

func authenticatedTestApp(t *testing.T, initialText string) (*App, *notePDS, string, string, jetstream.Event) {
	t.Helper()
	app := projectionTestApp(t, "http://127.0.0.1:3004")
	if err := initAuthStore(t.Context(), app.store); err != nil {
		t.Fatal(err)
	}
	pds := newNotePDS(t)
	directory := identity.NewMockDirectory()
	directory.Insert(identity.Identity{DID: syntax.DID(testOwner), Services: map[string]identity.ServiceEndpoint{
		"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: pds.server.URL},
	}})
	app.dir = directory
	var err error
	app.oauth, err = newOAuth(t.Context(), app.cfg, app.store, directory)
	if err != nil {
		t.Fatal(err)
	}
	target, err := url.Parse(pds.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	transport := testTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "pds.example" {
			copy := r.Clone(r.Context())
			copiedURL := *r.URL
			copiedURL.Scheme, copiedURL.Host = target.Scheme, target.Host
			copy.URL = &copiedURL
			return http.DefaultTransport.RoundTrip(copy)
		}
		if r.URL.Host != target.Host {
			return nil, errors.New("fixture rejected an unexpected network host")
		}
		return http.DefaultTransport.RoundTrip(r)
	})
	app.client = &http.Client{Transport: transport, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	app.oauth.Client.Transport = transport
	app.spaceClient = spaces.NewClient(spaces.ClientOptions{Directory: directory, HTTPClient: app.client})
	app.cfg.SyncAppURL = "http://127.0.0.1:3005"
	app.brokerSecret = "fixture-broker"
	app.appClient, err = app.newAppClient()
	if err != nil {
		t.Fatal(err)
	}
	_, cookie, csrf := seedViewer(t, app, testOwner)
	space := ManagedSpace{Space: testSpace, Owner: testOwner}
	if err := app.store.registerSpace(t.Context(), space); err != nil {
		t.Fatal(err)
	}
	if _, err := app.store.DB.Exec("UPDATE checkpoint SET archive_id='archive',rebuild_token=0; INSERT INTO space_imports(space,token,through_seq) VALUES(?,'generation',0)", testSpace); err != nil {
		t.Fatal(err)
	}
	app.syncState = SyncState{Connected: true, CaughtUp: true}
	event := noteEvent(t, 1, testSpace, testOwner, initialText)
	note, valid := parseProjectionNote(event, app.cfg.Collection)
	if !valid {
		t.Fatal("invalid fixture note")
	}
	pds.blobs[note.BlobCID] = []byte(initialText)
	if err := app.applyProjectionEvent(t.Context(), event); err != nil {
		t.Fatal(err)
	}
	return app, pds, cookie, csrf, event
}

func serveForm(app *App, cookie, path string, values url.Values) *httptest.ResponseRecorder {
	var reader io.Reader
	method := http.MethodGet
	if values != nil {
		method = http.MethodPost
		reader = strings.NewReader(values.Encode())
	}
	request := httptest.NewRequest(method, path, reader)
	request.AddCookie(&http.Cookie{Name: sessionCookieName, Value: cookie})
	if values != nil {
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		request.Header.Set("Origin", app.cfg.PublicURL)
	}
	response := httptest.NewRecorder()
	handler, err := app.Handler()
	if err != nil {
		panic(err)
	}
	handler.ServeHTTP(response, request)
	return response
}

func TestSaveAndClearChangeTheViewOnlyThroughSpaceSync(t *testing.T) {
	app, pds, cookie, csrf, first := authenticatedTestApp(t, "original note")
	text := "\n<script>alert('private')</script>\nsecond line"
	response := serveForm(app, cookie, "/note", url.Values{"csrf": {csrf}, "version": {first.Commit.CID}, "text": {text}})
	if response.Code != http.StatusSeeOther {
		t.Fatalf("save failed: %d %s", response.Code, response.Body.String())
	}
	space := ManagedSpace{Space: testSpace, Owner: testOwner}
	note, exists, _, pending, err := app.localNote(t.Context(), space)
	if err != nil || !exists || note.CID != first.Commit.CID || pending == "" {
		t.Fatalf("save bypassed the stream: %+v pending=%q err=%v", note, pending, err)
	}
	secondSubmit := serveForm(app, cookie, "/note", url.Values{"csrf": {csrf}, "version": {first.Commit.CID}, "text": {"overwrite before sync"}})
	if secondSubmit.Code != http.StatusConflict || pds.uploads.Load() != 1 {
		t.Fatal("pending state allowed another mutation")
	}
	pds.mu.Lock()
	raw := append([]byte(nil), pds.record...)
	pds.mu.Unlock()
	second := noteEvent(t, 2, testSpace, testOwner, text)
	second.Commit.RecordCBOR = raw
	c, err := (cid.Prefix{Version: 1, Codec: cid.DagCBOR, MhType: multihash.SHA2_256, MhLength: 32}).Sum(raw)
	if err != nil {
		t.Fatal(err)
	}
	second.Commit.CID = c.String()
	if err := app.applyProjectionEvent(t.Context(), second); err != nil {
		t.Fatal(err)
	}
	response = serveForm(app, cookie, "/", nil)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), template.HTMLEscapeString(text)) || strings.Contains(response.Body.String(), "<script>") {
		t.Fatalf("credentialed text was not safely displayed: %d %s", response.Code, response.Body.String())
	}
	response = serveForm(app, cookie, "/note/clear", url.Values{"csrf": {csrf}, "version": {second.Commit.CID}})
	if response.Code != http.StatusSeeOther {
		t.Fatalf("clear failed: %d %s", response.Code, response.Body.String())
	}
	_, exists, _, pending, err = app.localNote(t.Context(), space)
	if err != nil || !exists || pending != "deleted" {
		t.Fatal("clear bypassed the stream")
	}
	deleted := jetstream.Event{Seq: 3, Kind: jetstream.KindCommit, Space: testSpace, DID: testOwner, Commit: &jetstream.Commit{Operation: jetstream.OpDelete, Collection: testCollection, Rkey: noteKey}}
	if err := app.applyProjectionEvent(t.Context(), deleted); err != nil {
		t.Fatal(err)
	}
	response = serveForm(app, cookie, "/", nil)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "Your synchronized scratchpad is empty.") {
		t.Fatalf("synchronized deletion did not clear the editor: %d %s", response.Code, response.Body.String())
	}
}

func TestBlobTextIsWithheldAfterLogoutOrRecordChange(t *testing.T) {
	for _, change := range []string{"logout", "record", "inactive"} {
		t.Run(change, func(t *testing.T) {
			const secret = "private content that must not escape"
			app, pds, cookie, _, _ := authenticatedTestApp(t, secret)
			pds.onBlob = func() {
				switch change {
				case "logout":
					app.policyMu.Lock()
					_, err := app.store.DB.Exec("DELETE FROM oauth_grants WHERE did=?", testOwner)
					app.policyMu.Unlock()
					if err != nil {
						t.Error(err)
					}
				case "record":
					if err := app.applyProjectionEvent(t.Context(), noteEvent(t, 2, testSpace, testOwner, "new content")); err != nil {
						t.Error(err)
					}
				case "inactive":
					if err := app.applyProjectionEvent(t.Context(), jetstream.Event{Seq: 2, Kind: jetstream.KindAccount, DID: testOwner, Account: &jetstream.Account{DID: testOwner, Active: false, Status: "deactivated"}}); err != nil {
						t.Error(err)
					}
				}
			}
			response := serveForm(app, cookie, "/", nil)
			if response.Code != http.StatusUnauthorized && response.Code != http.StatusConflict {
				t.Fatalf("stale blob response accepted: %d %s", response.Code, response.Body.String())
			}
			if strings.Contains(response.Body.String(), secret) {
				t.Fatal("stale private text escaped its final authorization fence")
			}
		})
	}
}

func TestAccountsRemainSiloedAndFormsRequireCurrentState(t *testing.T) {
	app, pds, cookie, csrf, first := authenticatedTestApp(t, "Alice's private text")
	for _, values := range []url.Values{
		{"csrf": {csrf}, "version": {first.Commit.CID}, "text": {"bad"}, "space": {testOtherSpace}},
		{"csrf": {"wrong"}, "version": {first.Commit.CID}, "text": {"bad"}},
		{"csrf": {csrf}, "version": {"stale"}, "text": {"bad"}},
	} {
		response := serveForm(app, cookie, "/note", values)
		if response.Code < 400 {
			t.Fatalf("unsafe mutation accepted: %d", response.Code)
		}
	}
	if pds.uploads.Load() != 0 {
		t.Fatal("rejected forms reached blob storage")
	}
	_, otherCookie, _ := seedViewer(t, app, testOther)
	if err := app.store.registerSpace(t.Context(), ManagedSpace{Space: testOtherSpace, Owner: testOther}); err != nil {
		t.Fatal(err)
	}
	if _, err := app.store.DB.Exec("UPDATE checkpoint SET rebuild_token=0; INSERT INTO space_imports(space,token,through_seq) VALUES(?,'generation-b',0)", testOtherSpace); err != nil {
		t.Fatal(err)
	}
	response := serveForm(app, otherCookie, "/?did="+url.QueryEscape(testOwner), nil)
	if response.Code != http.StatusOK || strings.Contains(response.Body.String(), "Alice's private text") || pds.downloads.Load() != 0 {
		t.Fatal("another account accessed the owner's blob")
	}
	response = serveForm(app, cookie, "/", nil)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), template.HTMLEscapeString("Alice's private text")) {
		t.Fatalf("owner could not read its private blob: %d %s", response.Code, response.Body.String())
	}
}

func TestAppConnectionCatalogueHintsAndShutdown(t *testing.T) {
	app := projectionTestApp(t, "http://127.0.0.1:3004")
	if err := app.store.registerSpace(t.Context(), ManagedSpace{Space: testSpace, Owner: testOwner}); err != nil {
		t.Fatal(err)
	}
	ready := make(chan *appwire.Peer, 1)
	hints := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != protocol.Path || r.Header.Get("Authorization") != "Bearer test-broker" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol.Subprotocol}})
		if err != nil {
			return
		}
		peer := appwire.NewPeer(t.Context(), conn, func(ctx context.Context, method string, raw json.RawMessage, respond func(any) error) error {
			if method != protocol.MethodNotifySpaceAvailable {
				return &protocol.Error{Code: protocol.CodeMethodNotFound}
			}
			var input protocol.NotifySpaceAvailableParams
			if err := appwire.Decode(raw, &input); err != nil {
				return err
			}
			hints <- input.Space
			return respond(struct{}{})
		})
		peer.Start()
		defer peer.Close()
		ready <- peer
		<-peer.Done()
	}))
	defer server.Close()
	app.cfg.SyncAppURL = server.URL
	app.brokerSecret = "test-broker"
	var err error
	app.appClient, err = app.newAppClient()
	if err != nil {
		t.Fatal(err)
	}
	if err := app.appClient.NotifySpaceAvailable(t.Context(), syntax.SpaceRef(testSpace)); err == nil {
		t.Fatal("disconnected app accepted a hint")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- app.appClient.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("connection shutdown: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("app connection did not stop")
		}
	}()
	var peer *appwire.Peer
	select {
	case peer = <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("app connection did not open")
	}
	var catalogue protocol.ListManagedSpacesResult
	if err := peer.Call(ctx, protocol.MethodListManagedSpaces, protocol.ListManagedSpacesParams{Limit: 1000}, &catalogue); err != nil {
		t.Fatal(err)
	}
	if len(catalogue.Spaces) != 1 || catalogue.Spaces[0] != testSpace {
		t.Fatalf("catalogue included an unexpected identity: %+v", catalogue.Spaces)
	}
	if err := app.appClient.NotifySpaceAvailable(ctx, syntax.SpaceRef(testSpace)); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-hints:
		if got != testSpace {
			t.Fatalf("hint space = %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not receive hint")
	}
}

func TestConfigRequiresSeparatePrivateAppConnection(t *testing.T) {
	for _, tc := range []struct {
		url   string
		valid bool
	}{
		{url: "http://127.0.0.1:3005", valid: true},
		{url: "http://10.20.30.40:3005", valid: true},
		{url: "", valid: false},
		{url: "http://8.8.8.8:3005", valid: false},
		{url: "http://127.0.0.1:3005/app", valid: false},
		{url: "http://user:secret@127.0.0.1:3005", valid: false},
	} {
		t.Run(tc.url, func(t *testing.T) {
			cfg := Config{PDSURL: "https://pds.example", PublicURL: "https://app.example", OAuthClientMode: "public", SpaceType: "app.example.scratchpad", Collection: testCollection, SyncURL: "http://127.0.0.1:3004"}
			cfg.Listen = "127.0.0.1:3000"
			cfg.DataDir = t.TempDir()
			cfg.BrokerTokenFile = "test-token"
			cfg.SyncAppURL = tc.url
			if err := cfg.validate(); (err == nil) != tc.valid {
				t.Fatalf("app URL %q validation: %v", tc.url, err)
			}
		})
	}
}
