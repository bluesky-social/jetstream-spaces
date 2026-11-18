package jetstreamspaces

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/jetstream-spaces/jetstream"
	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
	"github.com/bluesky-social/jetstream-spaces/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRestartWithdrawsPersistedScopeWithoutFictionalAuthorRevision(t *testing.T) {
	t.Parallel()

	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "withdrawn")
	did := syntax.DID("did:web:writer.example")
	signer, err := atcrypto.GeneratePrivateKeyP256()
	require.NoError(t, err)
	data, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "generic": true})
	require.NoError(t, err)
	// A valid record key named "head" must never be mistaken for source metadata.
	carData, rev := snapshotFixture(t, ref, did, signer, []fixtureRecord{{"com.example.record", "head", data}})
	writer := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := w.Write(carData); err != nil {
			t.Error(err)
		}
	}))
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.NoError(t, json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{}, Revision: "2"}))
	}))
	defer app.Close()
	restarted, err := New(Options{PublicOrigin: "https://app.example", Directory: writer.manager.opts.Directory, Authorization: fixtureAuthorization(), App: testAppCaller{root: app.URL}, PublicJetstreamURL: app.URL, DataDir: writer.manager.opts.DataDir, AllowLoopback: true})
	require.NoError(t, err)
	defer func() {
		assert.NoError(t, restarted.Close())
	}()
	source := testSource{start: func(state *archive.State) error { writer.manager.state = state; restarted.state = state; return nil }, bootstrap: func(ctx context.Context, sink *archive.Sink) error {
		if err := writer.refresh(ctx, sink, did, nil); err != nil {
			return err
		}
		if _, err := sink.Apply(ctx, events(), []archive.Mutation{{Key: []byte("source/catalogue/" + encoded(ref.String())), Value: []byte(ref.String())}, {Key: []byte(spacePrefix(ref) + "discovery"), Value: []byte(ref.String())}}); err != nil {
			return err
		}
		// The fresh Manager has no previous process's worker/catalogue maps.
		if err := restarted.reconcile(ctx, sink); err != nil {
			return err
		}
		rows, err := sink.State().Scan([]byte(spacePrefix(ref)))
		if err != nil {
			return err
		}
		if len(rows) != 0 {
			return errors.New("withdrawn scope retained private source metadata after restart")
		}
		_, exists, err := sink.State().Get([]byte("source/catalogue/" + encoded(ref.String())))
		if err != nil {
			return err
		}
		if exists {
			return errors.New("withdrawal failed to retire durable discovery index")
		}
		return nil
	}}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	runtime, err := archive.New(archive.Config{DataDir: writer.manager.opts.DataDir, Listener: listener, Upstream: source, ShutdownTimeout: 5 * time.Second})
	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runtime.Run(ctx) }()
	defer func() {
		cancel()
		assert.NoError(t, runtime.Close())
		<-done
	}()
	require.NoError(t, runtime.WaitReady(ctx))
	client, err := jetstream.Subscribe("http://"+listener.Addr().String(), jetstream.WithSpaces(), jetstream.WithAfterSeq(0), jetstream.WithSnapshotOnly(), jetstream.WithDID(did.String()), jetstream.WithCollection("com.example.record"), jetstream.WithHTTPClient(DefaultHTTPClient(true)))
	require.NoError(t, err)
	defer func() { _ = client.Close() }()
	found := false
	for batch, err := range client.Events(ctx) {
		require.NoError(t, err)
		for _, event := range batch.Events() {
			if event.Scope == nil {
				continue
			}
			require.False(t, event.Scope.Operation != "repoRemoved" || event.Scope.Cause != "catalogueWithdrawn" || event.Scope.LastKnownRev != rev || event.Space != ref.String() || event.DID != did.String(), "scope withdrawal lost original identity or invented author history")
			found = true
		}
	}
	require.True(t, found, "standard filtered replay lost the sequenced scope withdrawal")
}
