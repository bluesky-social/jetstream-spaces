// This fixture exercises the TypeScript client against the production Go peer.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/bluesky-social/space-sync/internal/appwire"
	"github.com/bluesky-social/space-sync/protocol"
	"github.com/coder/websocket"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	write := func(value any) { _ = json.NewEncoder(os.Stdout).Encode(value) }
	mux := http.NewServeMux()
	mux.HandleFunc(protocol.Path, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer interop-secret" || r.Header.Get("Origin") != "" {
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
		fail := func(err error) {
			write(map[string]string{"kind": "failure", "error": fmt.Sprint(err)})
		}
		var first, last protocol.ListManagedSpacesResult
		if err := peer.Call(ctx, protocol.MethodListManagedSpaces, protocol.ListManagedSpacesParams{Limit: 1}, &first); err != nil {
			fail(err)
			return
		}
		if first.Cursor == nil {
			fail(fmt.Errorf("missing continuation"))
			return
		}
		if err := peer.Call(ctx, protocol.MethodListManagedSpaces, protocol.ListManagedSpacesParams{Cursor: *first.Cursor}, &last); err != nil {
			fail(err)
			return
		}
		proofs := make([]protocol.GetAuthorizationResult, 2)
		for i := range proofs {
			if err := peer.Call(ctx, protocol.MethodGetAuthorization, protocol.GetAuthorizationParams{Space: first.Spaces[0], ExcludeGrantIDs: []string{"old"}}, &proofs[i]); err != nil {
				fail(err)
				return
			}
		}
		write(map[string]any{"kind": "ready", "first": first, "last": last, "proofs": proofs})
		<-peer.Done()
	})
	server := &http.Server{Handler: mux}
	write(map[string]string{"kind": "listening", "root": "http://" + listener.Addr().String()})
	go func() { _ = server.Serve(listener) }()
	<-ctx.Done()
	_ = server.Close()
}
