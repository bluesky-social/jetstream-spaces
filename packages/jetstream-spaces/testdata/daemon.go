// This fixture runs the TypeScript client against the production Go side of
// the app connection: the appwire peer the daemon serves /app with, and the
// daemon's own authorization source, which checks every authorization
// response before a credential exchange. It reports what it observed as one
// JSON object per line on stdout.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/internal/appwire"
	"github.com/bluesky-social/jetstream-spaces/jetstreamspaces"
	"github.com/bluesky-social/jetstream-spaces/protocol"
	"github.com/coder/websocket"
)

const secret = "interop-secret"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	encoder := json.NewEncoder(os.Stdout)
	write := func(value any) { _ = encoder.Encode(value) }
	fail := func(step string, err error) {
		write(map[string]string{"kind": "failure", "step": step, "error": err.Error()})
	}

	mux := http.NewServeMux()
	mux.HandleFunc(protocol.Path, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+secret || r.Header.Get("Origin") != "" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol.Subprotocol}})
		if err != nil {
			return
		}
		peer := appwire.NewPeer(ctx, conn, func(_ context.Context, method string, raw json.RawMessage, respond func(any) error) error {
			if method != protocol.MethodNotifySpaceAvailable {
				return &protocol.Error{Code: protocol.CodeMethodNotFound}
			}
			var input protocol.NotifySpaceAvailableParams
			if err := appwire.Decode(raw, &input); err != nil {
				return err
			}
			write(map[string]any{"kind": "hint", "space": input.Space})
			return respond(struct{}{})
		})
		peer.Start()
		defer peer.Close()

		// Catalogue pagination, as the daemon pages it.
		var first, last protocol.ListManagedSpacesResult
		if err := peer.Call(ctx, protocol.MethodListManagedSpaces, protocol.ListManagedSpacesParams{Limit: 1}, &first); err != nil {
			fail("first page", err)
			return
		}
		if first.Cursor == nil {
			fail("first page", errors.New("missing continuation"))
			return
		}
		if err := peer.Call(ctx, protocol.MethodListManagedSpaces, protocol.ListManagedSpacesParams{Cursor: *first.Cursor}, &last); err != nil {
			fail("last page", err)
			return
		}

		// Fresh proofs, through the daemon's validating authorization source.
		authorize := jetstreamspaces.NewAuthorizationSource(peer)
		managed, err := syntax.ParseSpaceRef(first.Spaces[0])
		if err != nil {
			fail("space", err)
			return
		}
		proofs := make([]*jetstreamspaces.Authorization, 2)
		for i := range proofs {
			proofs[i], err = authorize(ctx, jetstreamspaces.AuthorizationRequest{Space: managed, ExcludeGrantIDs: []string{"old"}})
			if err != nil {
				fail("authorization", err)
				return
			}
		}

		// A refusal, as the daemon records it.
		unmanaged, _ := syntax.ParseSpaceRef("at://did:plc:cccccccccccccccccccccccc/space/com.example.board/z")
		refusal := ""
		var stopped *jetstreamspaces.AuthorizationError
		if _, err := authorize(ctx, jetstreamspaces.AuthorizationRequest{Space: unmanaged}); errors.As(err, &stopped) {
			refusal = stopped.State
		}

		// A method the app does not serve.
		unknown := ""
		var remote *protocol.Error
		if err := peer.Call(ctx, "getStatus", struct{}{}, nil); errors.As(err, &remote) {
			unknown = remote.Code
		}

		write(map[string]any{
			"kind": "ready", "first": first, "last": last,
			"proofs": proofs, "refusal": refusal, "unknown": unknown,
		})
		<-peer.Done()
	})
	server := &http.Server{Handler: mux}
	write(map[string]string{"kind": "listening", "root": "http://" + listener.Addr().String()})
	go func() { _ = server.Serve(listener) }()
	<-ctx.Done()
	_ = server.Close()
}
