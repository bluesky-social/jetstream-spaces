package subscribe

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
)

// Publish after the 101 bytes reach the client but before Accept returns. A
// no-cursor subscriber must not skip this already-visible post-handshake event.
func TestHandlerV2LiveAnchorPrecedesUpgrade(t *testing.T) {
	t.Parallel()
	store := newSteadyStateStore(t)
	tail, _ := newReadLogTail(t, 1<<20, noCold)
	handler := NewHandler(Subscription{Tail: tail, Store: store, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), V2: true})
	var sequence uint64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(&anchorUpgradeWriter{ResponseWriter: w, published: func() {
			publishIdentity(t, tail, &sequence, "did:plc:after-upgrade", 1)
		}}, r)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, response, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	require.NoError(t, err)
	if response != nil && response.Body != nil {
		defer func() { _ = response.Body.Close() }()
	}
	defer func() { _ = conn.CloseNow() }()
	payload := unwrapV2Frame(t, readOneFrame(t, ctx, conn))
	require.Equal(t, "did:plc:after-upgrade", payload["did"])
	require.Equal(t, float64(1), payload["seq"])
}

type anchorUpgradeWriter struct {
	http.ResponseWriter
	published func()
}

func (w *anchorUpgradeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, buffered, err := w.ResponseWriter.(http.Hijacker).Hijack()
	if err != nil {
		return nil, nil, err
	}
	// net/http flushes the 101 response before returning the hijacked stream.
	w.published()
	return conn, buffered, nil
}
