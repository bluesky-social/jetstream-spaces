package appserver_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/auth"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

func signingKey(t *testing.T, directory *identity.MockDirectory, did syntax.DID) atcrypto.PrivateKey {
	t.Helper()
	key, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	public, err := key.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	directory.Insert(identity.Identity{DID: did, Keys: map[string]identity.VerificationMethod{
		"atproto": {Type: "Multikey", PublicKeyMultibase: public.Multibase()},
	}})
	return key
}

func signed(t *testing.T, key atcrypto.PrivateKey, issuer syntax.DID, audience, path string) string {
	t.Helper()
	method := syntax.NSID(strings.TrimPrefix(path, "/xrpc/"))
	token, err := auth.SignServiceAuth(issuer, audience, time.Minute, &method, key)
	if err != nil {
		t.Fatal(err)
	}
	return "Bearer " + token
}

func notificationBody() []byte {
	return []byte(" {\n \"repo\":\"" + owner + "\",\"space\":\"" + refA.String() + "\",\"repoRev\":\"3l54abcde2222\",\"data\":{\"$bytes\":\"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\"}}\n")
}

func TestRelayVerifiesAndForwardsOriginalNotification(t *testing.T) {
	directory := identity.NewMockDirectory()
	key := signingKey(t, directory, owner)
	valid := signed(t, key, owner, service, writePath)
	body := notificationBody()
	var calls atomic.Int32
	var status atomic.Int32
	status.Store(204)
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		got, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(got, body) || r.URL.Path != writePath || r.Method != http.MethodPost {
			t.Error("relay changed original Lexicon notification bytes or target")
		}
		if r.Header.Get("Authorization") != valid || r.Header.Get("Content-Type") != "application/json" {
			t.Error("relay changed authority signature or media type")
		}
		w.WriteHeader(int(status.Load()))
		_, _ = w.Write([]byte("private upstream proof"))
	}))
	defer daemon.Close()
	c := &memoryCatalogue{known: map[syntax.SpaceRef]bool{refA: true}}
	cfg := config(c)
	cfg.SyncURL, cfg.Directory = daemon.URL, directory
	h := public(server(t, cfg))
	if w := request(h, http.MethodPost, writePath, body, valid); w.Code != 204 || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("verified relay returned %d", w.Code)
	}
	wrongIssuer := syntax.DID("did:web:other-authority.example")
	otherKey := signingKey(t, directory, wrongIssuer)
	parts := strings.Split(strings.TrimPrefix(valid, "Bearer "), ".")
	parts[2] = strings.Repeat("A", len(parts[2]))
	for _, token := range []string{
		"", "Bearer " + broker, "Bearer " + strings.Join(parts, "."),
		signed(t, key, owner, "did:web:other-app.example#space-sync", writePath),
		signed(t, key, owner, service, deletedPath),
		signed(t, otherKey, wrongIssuer, service, writePath),
	} {
		if w := request(h, http.MethodPost, writePath, body, token); w.Code != 401 {
			t.Fatalf("invalid authority signature returned %d", w.Code)
		}
	}
	if calls.Load() != 1 || c.knownCalls != 1 {
		t.Fatal("unverified notification reached membership policy or private daemon")
	}
	c.known[refA] = false
	if w := request(h, http.MethodPost, writePath, body, valid); w.Code != 400 || !strings.Contains(w.Body.String(), "SpaceNotFound") {
		t.Fatal("unknown signed space was relayed")
	}
	c.known[refA] = true
	c.knownError = errors.New("private proof value")
	if w := request(h, http.MethodPost, writePath, body, valid); w.Code != 500 || strings.Contains(w.Body.String(), "private proof value") {
		t.Fatal("membership storage failure was acknowledged or leaked")
	}
	c.knownError = nil
	status.Store(500)
	if w := request(h, http.MethodPost, writePath, body, valid); w.Code != 503 || strings.Contains(w.Body.String(), "private upstream proof") {
		t.Fatal("failed relay was acknowledged or leaked upstream body")
	}
	if calls.Load() != 2 {
		t.Fatal("failed relay retried the notification mutation")
	}
	daemon.Close()
	if w := request(h, http.MethodPost, writePath, body, valid); w.Code != 503 {
		t.Fatal("unreachable private daemon was acknowledged")
	}
}

type purgingDirectory struct {
	identity.Directory
	calls int
	err   error
}

func (d *purgingDirectory) Purge(context.Context, syntax.AtIdentifier) error {
	d.calls++
	return d.err
}

func TestDeletionRelayAcceptsRetainedMarkersAndPurgesIdentity(t *testing.T) {
	mock := identity.NewMockDirectory()
	key := signingKey(t, mock, owner)
	directory := &purgingDirectory{Directory: mock}
	valid := signed(t, key, owner, service, deletedPath)
	body := []byte(`{"space":"` + refA.String() + `"}`)
	var calls atomic.Int32
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		got, _ := io.ReadAll(r.Body)
		if !bytes.Equal(got, body) || r.URL.Path != deletedPath || r.Header.Get("Authorization") != valid {
			t.Error("deletion relay changed notification")
		}
		w.WriteHeader(204)
	}))
	defer daemon.Close()
	// No managed entry remains: only the app's retained deletion marker is known.
	cfg := config(&memoryCatalogue{known: map[syntax.SpaceRef]bool{refA: true}})
	cfg.SyncURL, cfg.Directory = daemon.URL, directory
	h := public(server(t, cfg))
	if w := request(h, http.MethodPost, deletedPath, body, valid); w.Code != 204 || directory.calls != 1 || calls.Load() != 1 {
		t.Fatal("retained deletion marker or identity refresh was lost")
	}
	directory.err = errors.New("private proof value")
	if w := request(h, http.MethodPost, deletedPath, body, valid); w.Code != 503 || calls.Load() != 1 || strings.Contains(w.Body.String(), "private proof value") {
		t.Fatal("failed identity purge was relayed or leaked")
	}
}

func TestNotificationStrictInputBounds(t *testing.T) {
	h := public(server(t, config(&memoryCatalogue{})))
	for _, body := range [][]byte{
		[]byte(`null`), []byte(`{} {}`), []byte(`{"space":"` + refA.String() + `","unexpected":true}`),
		bytes.Replace(notificationBody(), []byte("3l54abcde2222"), []byte("not-a-tid"), 1),
		bytes.Replace(notificationBody(), []byte(`"data":{"$bytes":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}`), []byte(`"data":{"$bytes":"AA"}`), 1),
		bytes.Replace(notificationBody(), []byte(`"data"`), []byte(`"hash"`), 1),
		[]byte(strings.Repeat(" ", 32<<10) + string(notificationBody())),
	} {
		if w := request(h, http.MethodPost, writePath, body, ""); w.Code != 400 {
			t.Fatalf("malformed notification returned %d", w.Code)
		}
	}
	if w := request(h, http.MethodPost, writePath+"?query=value", notificationBody(), ""); w.Code != 400 {
		t.Fatal("notification accepted query parameters")
	}
}

func TestCustomClientIsCopiedAndMutationsNeverRedirect(t *testing.T) {
	var followed atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { followed.Add(1) }))
	defer target.Close()
	var calls atomic.Int32
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer daemon.Close()
	directory := identity.NewMockDirectory()
	key := signingKey(t, directory, owner)
	client := &http.Client{Timeout: time.Second}
	cfg := config(&memoryCatalogue{known: map[syntax.SpaceRef]bool{refA: true}})
	cfg.SyncURL, cfg.Directory, cfg.HTTPClient = daemon.URL, directory, client
	s := server(t, cfg)
	if client.CheckRedirect != nil {
		t.Fatal("constructor mutated app-owned HTTP client")
	}
	if err := s.NotifySpaceAvailable(context.Background(), refA); err == nil {
		t.Fatal("availability redirect was acknowledged")
	}
	if w := request(public(s), http.MethodPost, writePath, notificationBody(), signed(t, key, owner, service, writePath)); w.Code != 503 {
		t.Fatal("notification redirect was acknowledged")
	}
	if followed.Load() != 0 || calls.Load() != 2 {
		t.Fatal("mutation was redirected or retried")
	}
}

func TestNotifySpaceAvailableSendsAuthenticatedJSONOnce(t *testing.T) {
	var calls atomic.Int32
	var status atomic.Int32
	status.Store(204)
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var body struct {
			Space string `json:"space"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Space != refA.String() || r.URL.Path != availablePath || r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer "+broker || r.Header.Get("Content-Type") != "application/json" {
			t.Error("space availability hint was not broker-authenticated JSON")
		}
		w.WriteHeader(int(status.Load()))
		_, _ = w.Write([]byte("private proof value"))
	}))
	defer daemon.Close()
	cfg := config(&memoryCatalogue{})
	cfg.SyncURL = daemon.URL
	s := server(t, cfg)
	if err := s.NotifySpaceAvailable(context.Background(), refA); err != nil || calls.Load() != 1 {
		t.Fatal("space availability hint failed:", err)
	}
	status.Store(500)
	if err := s.NotifySpaceAvailable(context.Background(), refA); err == nil || strings.Contains(err.Error(), "private proof value") || calls.Load() != 2 {
		t.Fatal("failed hint was retried, acknowledged, or leaked upstream body")
	}
	if err := s.NotifySpaceAvailable(context.Background(), "not-a-space"); err == nil || calls.Load() != 2 {
		t.Fatal("invalid space hint reached daemon")
	}
	daemon.Close()
	if err := s.NotifySpaceAvailable(context.Background(), refA); err == nil {
		t.Fatal("unreachable daemon did not fail availability hint")
	}
}
