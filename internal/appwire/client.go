package appwire

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/bluesky-social/space-sync/localnet"
	"github.com/bluesky-social/space-sync/protocol"
	"github.com/coder/websocket"
)

// Run connects to the private broker and reconnects after a disconnect. The
// root URL uses HTTP or HTTPS. The client adds Path and uses WebSocket traffic.
// onConnect must return promptly. Its Caller belongs only to that connection.
// Its optional returned cleanup runs after the connection's handlers stop and
// before the next connection is created.
func Run(ctx context.Context, rootURL, secret string, handler Handler, onConnect func(Caller) func()) error {
	return RunScoped(ctx, rootURL, secret, nil, handler, onConnect)
}

// RunScoped reconnects with the same optional space-type scope on every handshake.
func RunScoped(ctx context.Context, rootURL, secret string, types []string, handler Handler, onConnect func(Caller) func()) error {
	scope, err := ParseScope(types)
	if err != nil {
		return err
	}
	root, err := localnet.LocalRootURL(rootURL)
	if err != nil {
		return errors.New("appwire: invalid private broker root URL")
	}
	if !ValidSecret(secret) {
		return errors.New("appwire: broker secret must be a nonempty ASCII token")
	}
	root.Path = protocol.Path
	query := root.Query()
	for _, value := range scope.Types() {
		query.Add("spaceTypes", value)
	}
	root.RawQuery = query.Encode()
	if root.Scheme == "https" {
		root.Scheme = "wss"
	} else {
		root.Scheme = "ws"
	}
	client := localnet.HTTPClient(protocol.RequestTimeout)
	defer client.CloseIdleConnections()
	delay := 250 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		dialCtx, cancelDial := context.WithTimeout(ctx, protocol.RequestTimeout)
		conn, _, dialErr := websocket.Dial(dialCtx, root.String(), &websocket.DialOptions{
			HTTPClient:   client,
			HTTPHeader:   http.Header{"Authorization": []string{"Bearer " + secret}},
			Subprotocols: []string{protocol.Subprotocol},
		})
		cancelDial()
		if dialErr == nil {
			if conn.Subprotocol() != protocol.Subprotocol {
				_ = conn.CloseNow()
			} else {
				started := time.Now()
				connection := NewPeer(ctx, conn, handler)
				connection.Start()
				var cleanup func()
				if onConnect != nil {
					cleanup = onConnect(connection)
				}
				<-connection.done
				if cleanup != nil {
					cleanup()
				}
				if time.Since(started) >= protocol.PingInterval {
					delay = 250 * time.Millisecond
				}
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if delay < 5*time.Second {
			delay *= 2
			if delay > 5*time.Second {
				delay = 5 * time.Second
			}
		}
	}
}
