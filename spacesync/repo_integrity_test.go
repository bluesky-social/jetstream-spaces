package spacesync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/spaces/lthash"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/space-sync/jetstream"
	"github.com/bluesky-social/space-sync/jetstream/archive"
	"github.com/ipfs/go-cid"
)

func TestUntrustedOplogRetainsReceiptUntilVerifiedRecovery(t *testing.T) {
	t.Parallel()

	for _, failure := range []string{"wrong-previous-cid", "create-over-existing", "revision-regression", "value-cid-mismatch", "missing-terminal", "bad-mac", "missing-mac", "wrong-terminal-digest", "terminal-before-operation", "nonterminal-head", "cursor-cycle"} {
		t.Run(failure, func(t *testing.T) {
			ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "integrity")
			did := syntax.DID("did:web:writer.example")
			collection := syntax.NSID("com.example.record")
			signer, err := atcrypto.GeneratePrivateKeyP256()
			if err != nil {
				t.Fatal(err)
			}
			initial, err := atdata.MarshalCBOR(map[string]any{"$type": collection.String(), "value": int64(0)})
			if err != nil {
				t.Fatal(err)
			}
			final, err := atdata.MarshalCBOR(map[string]any{"$type": collection.String(), "value": int64(1)})
			if err != nil {
				t.Fatal(err)
			}
			initialCID, finalCID := fixtureCID(t, initial, cid.DagCBOR), fixtureCID(t, final, cid.DagCBOR)
			initialCAR, initialRev := snapshotFixture(t, ref, did, signer, []fixtureRecord{{collection, "same", initial}})
			rev := syntax.NewTIDFromInteger(2345)
			digest := lthash.New()
			digest.Add([]byte(collection.String() + "/same/" + finalCID.String()))
			terminal, err := spaces.NewCommit(digest.Sum256(), rev, ref, did)
			if err != nil {
				t.Fatal(err)
			}
			badTerminal := *terminal
			switch failure {
			case "wrong-terminal-digest", "terminal-before-operation":
				hash, revision := digest.Sum256(), rev
				if failure == "wrong-terminal-digest" {
					hash = [32]byte{}
				} else {
					revision = syntax.TID(initialRev)
				}
				commit, err := spaces.NewCommit(hash, revision, ref, did)
				if err != nil {
					t.Fatal(err)
				}
				badTerminal = *commit
			}
			var phase atomic.Int32
			w := fixtureWorker(t, ref, did, signer, http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
				switch request.URL.Path {
				case "/xrpc/com.atproto.space.getRepo":
					payload := initialCAR
					if phase.Load() != 0 {
						// Neither untrusted ops nor an incomplete repair may consume
						// the durable hint or publish a tentative record.
						payload = append(bytes.Clone(payload), 0x80)
					}
					if _, err := response.Write(payload); err != nil {
						t.Error(err)
					}
				case "/xrpc/com.atproto.space.listRepoOps":
					op := map[string]any{"rev": rev.String(), "collection": collection.String(), "rkey": "same", "prev": initialCID.String(), "cid": finalCID.String(), "value": map[string]any{"$type": collection.String(), "value": 1}}
					page := map[string]any{"ops": []any{op}, "commit": terminal}
					if phase.Load() == 1 {
						page["commit"] = &badTerminal
						switch failure {
						case "wrong-previous-cid":
							op["prev"] = finalCID.String()
						case "create-over-existing":
							op["prev"] = nil
						case "revision-regression":
							op["rev"] = initialRev
						case "value-cid-mismatch":
							op["value"] = map[string]any{"$type": collection.String(), "value": 99}
						case "missing-terminal":
							delete(page, "commit")
						case "bad-mac":
							fixtureMACFault(response, "bad")
						case "missing-mac":
							fixtureMACFault(response, "missing")
						case "nonterminal-head":
							page["cursor"] = "opaque-next"
						case "cursor-cycle":
							delete(page, "commit")
							page["cursor"] = "opaque-cycle"
							if request.URL.Query().Has("cursor") {
								page["ops"] = []any{}
							}
						}
					}
					if err := json.NewEncoder(response).Encode(page); err != nil {
						t.Error(err)
					}
				default:
					t.Errorf("unexpected source method: %s", request.URL.Path)
					response.WriteHeader(http.StatusNotFound)
				}
			}))
			w.manager.opts.Diagnostics = io.Discard
			receiptKey := []byte(spacePrefix(ref) + "receipt/integrity")
			source := testSource{start: func(state *archive.State) error { w.manager.state = state; return nil }, bootstrap: func(ctx context.Context, sink *archive.Sink) error {
				if err := w.refresh(ctx, sink, did, nil); err != nil {
					return err
				}
				if err := sink.State().Journal([]archive.Mutation{{Key: receiptKey, Value: []byte("authenticated write")}}); err != nil {
					return err
				}
				phase.Store(1)
				consume := []archive.Mutation{{Key: receiptKey, Delete: true}}
				if err := w.refresh(ctx, sink, did, consume); err == nil || !retryableSourceFailure(err) {
					return fmt.Errorf("untrusted oplog/repair did not remain retryable: %v", err)
				}
				head, err := w.head(did)
				if err != nil {
					return err
				}
				stored, exists, err := sink.State().Get([]byte(repoPrefix(ref, did) + "index/" + collection.String() + "/same"))
				if err != nil {
					return err
				}
				_, pending, err := sink.State().Get(receiptKey)
				if err != nil {
					return err
				}
				if head.Rev != initialRev || !exists || !bytes.Equal(stored, initialCID.Bytes()) || !pending {
					return errors.New("untrusted source advanced verified state or consumed receipt")
				}
				phase.Store(2)
				if err := w.refresh(ctx, sink, did, consume); err != nil {
					return err
				}
				head, err = w.head(did)
				if err != nil {
					return err
				}
				_, pending, err = sink.State().Get(receiptKey)
				if err != nil {
					return err
				}
				if head.Rev != rev.String() || head.Hash != terminal.Data || pending {
					return errors.New("verified recovery did not atomically advance head and consume receipt")
				}
				return nil
			}}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			runtime, err := archive.New(archive.Config{DataDir: w.manager.opts.DataDir, Listener: listener, Upstream: source, LogOutput: io.Discard, ShutdownTimeout: 5 * time.Second})
			if err != nil {
				_ = listener.Close()
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- runtime.Run(ctx) }()
			defer func() {
				cancel()
				if err := runtime.Close(); err != nil {
					t.Error(err)
				}
				<-done
			}()
			if err := runtime.WaitReady(ctx); err != nil {
				t.Fatal(err)
			}
			client, err := jetstream.Subscribe("http://"+listener.Addr().String(), jetstream.WithSpaces(), jetstream.WithAfterSeq(0), jetstream.WithSnapshotOnly(), jetstream.WithHTTPClient(DefaultHTTPClient(true)))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = client.Close() }()
			found := false
			for batch, err := range client.Events(ctx) {
				if err != nil {
					t.Fatal(err)
				}
				for _, event := range batch.Events() {
					if event.Commit == nil || event.Commit.Operation == jetstream.OpDelete {
						continue
					}
					if event.Space != ref.String() || event.DID != did.String() {
						t.Fatal("recovery changed source identity")
					}
					if !bytes.Equal(event.Commit.RecordCBOR, initial) && !bytes.Equal(event.Commit.RecordCBOR, final) {
						t.Fatal("unverified tentative value escaped into replay")
					}
					if bytes.Equal(event.Commit.RecordCBOR, final) && event.Commit.CID == finalCID.String() && event.Commit.Rev == rev.String() {
						found = true
					}
				}
			}
			if !found {
				t.Fatal("verified recovered value missing from standard client replay")
			}
		})
	}
}
