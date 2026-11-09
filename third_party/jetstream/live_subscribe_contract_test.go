package jetstream

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/stretchr/testify/require"
)

func xrpcErrorBody(name, msg string) string {
	b, _ := json.Marshal(struct {
		Error   string `json:"error"`
		Message string `json:"message,omitempty"`
	}{Error: name, Message: msg})
	return string(b)
}

func serve400(t *testing.T, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestLiveSubscriptionHTTPErrorChains(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		status    int
		sentinel  error
		permanent bool
	}{
		{name: "CursorTooOld", status: 400, sentinel: ErrLiveCursorTooOld},
		{name: "UnknownZstdDictionary", status: 400, sentinel: errLiveDictRejected},
		{name: "InvalidRequest", status: 400, sentinel: errLiveInvalidRequest},
		{name: "OtherRequestError", status: 400, permanent: true},
		{name: "AuthenticationRequired", status: 401, permanent: true},
		{name: "Unavailable", status: 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(xrpcErrorBody(tc.name, "request rejected with diagnostic detail")))
			}))
			defer srv.Close()
			transport := liveTransport{host: srv.URL, path: "/xrpc/network.bsky.jetstream.subscribeEvents"}
			stream, err := transport.SubscribeEvents(context.Background(), subscribeRequest{})
			require.Nil(t, stream)
			require.Error(t, err)
			var rpcErr *xrpc.Error
			require.ErrorAs(t, err, &rpcErr)
			require.Equal(t, tc.name, rpcErr.Name)
			require.Equal(t, tc.status, rpcErr.StatusCode)
			host, parseErr := url.Parse(srv.URL)
			require.NoError(t, parseErr)
			require.Equal(t, host.Host, rpcErr.Host)
			var permanent *permanentError
			require.Equal(t, tc.permanent, errors.As(err, &permanent))
			if tc.sentinel != nil {
				require.ErrorIs(t, err, tc.sentinel)
				require.Equal(t, tc.sentinel.Error()+": request rejected with diagnostic detail", err.Error())
			} else {
				require.NotErrorIs(t, err, ErrLiveCursorTooOld)
				require.NotErrorIs(t, err, errLiveDictRejected)
			}
			if errors.Is(tc.sentinel, ErrLiveCursorTooOld) {
				var expired *CursorTooOldError
				require.ErrorAs(t, err, &expired)
			}
		})
	}
}

func TestLiveSubscriptionDoesNotClassifyPlainTextRejection(t *testing.T) {
	t.Parallel()
	srv := serve400(t, "cursor too old: UnknownZstdDictionary")
	transport := liveTransport{host: srv.URL, path: "/xrpc/network.bsky.jetstream.subscribeEvents"}
	_, err := transport.SubscribeEvents(context.Background(), subscribeRequest{})
	require.NotErrorIs(t, err, ErrLiveCursorTooOld)
	require.NotErrorIs(t, err, errLiveDictRejected)
	var rpcErr *xrpc.Error
	require.ErrorAs(t, err, &rpcErr)
	require.Empty(t, rpcErr.Name)
	require.Equal(t, 400, rpcErr.StatusCode)
}

func TestLiveProgressRequiresExplicitAcknowledgement(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		request   bool
		ack       string
		wantError bool
	}{
		{name: "ordinary caller unchanged"},
		{name: "unsupported source", request: true, wantError: true},
		{name: "wrong acknowledgement", request: true, ack: "false", wantError: true},
		{name: "supported source", request: true, ack: "true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			closed := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(closed)
				if tc.ack != "" {
					w.Header().Set("Jetstream-Progress", tc.ack)
				}
				conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{subscribeSubprotocol}})
				if err != nil {
					return
				}
				defer func() { _ = conn.CloseNow() }()
				<-conn.CloseRead(r.Context()).Done()
			}))
			defer srv.Close()
			transport := liveTransport{host: srv.URL, path: "/xrpc/network.bsky.jetstream.subscribeEvents"}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			stream, err := transport.SubscribeEvents(ctx, subscribeRequest{Progress: tc.request})
			if tc.wantError {
				require.ErrorIs(t, err, errLiveInvalidRequest)
				require.Nil(t, stream)
			} else {
				require.NoError(t, err)
				require.NoError(t, stream.Close())
			}
			select {
			case <-closed:
			case <-ctx.Done():
				t.Fatal("subscription cleanup did not close the socket")
			}
		})
	}
}

func TestLiveStreamFrameRecoveryAndTerminalErrors(t *testing.T) {
	t.Parallel()
	conn := &scriptedConn{steps: []readStep{
		{data: []byte(`{`)},
		{data: liveAccountFrame(1, "did:plc:a", true, "")},
		{data: []byte(`{"$type":"message","payload":{"$type":"future.kind"}}`)},
		{data: []byte(`{"$type":"message","payload":{"$type":"network.bsky.jetstream.subscribeEvents#info","name":"advisory"}}`)},
		{data: []byte(`{"$type":"error","error":"InvalidRequest","message":"bad filter"}`)},
	}}
	dial, dials := scriptedDialer(conn)
	stream, err := testLiveProvider(dial).SubscribeEvents(context.Background(), subscribeRequest{})
	require.NoError(t, err)
	defer func() { _ = stream.Close() }()
	_, _, err = stream.Read(context.Background())
	var badFrame *frameError
	require.ErrorAs(t, err, &badFrame)
	var syntax *json.SyntaxError
	require.ErrorAs(t, err, &syntax)
	require.Equal(t, badFrame.err.Error(), err.Error(), "classification must not change the existing message")
	ev, _, err := stream.Read(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(1), ev.Seq)
	_, info, err := stream.Read(context.Background())
	require.ErrorIs(t, err, errSkipFrame)
	require.Nil(t, info, "unknown data must be distinguishable from an advisory")
	_, info, err = stream.Read(context.Background())
	require.ErrorIs(t, err, errSkipFrame)
	require.Equal(t, "advisory", info.Name)
	_, _, err = stream.Read(context.Background())
	require.ErrorIs(t, err, errLiveInvalidRequest)
	require.False(t, errors.As(err, &badFrame), "a terminal rejection must not be consumed as a recoverable frame")
	require.Equal(t, 1, *dials)
}

func TestLiveStreamPreservesReadErrorCauses(t *testing.T) {
	t.Parallel()
	for _, cause := range []error{
		&net.OpError{Op: "read", Net: "tcp", Err: context.DeadlineExceeded},
		websocket.CloseError{Code: websocket.StatusGoingAway, Reason: "server restarting"},
	} {
		conn := &scriptedConn{steps: []readStep{{err: cause}}}
		dial, _ := scriptedDialer(conn)
		stream, err := testLiveProvider(dial).SubscribeEvents(context.Background(), subscribeRequest{})
		require.NoError(t, err)
		_, _, err = stream.Read(context.Background())
		require.ErrorIs(t, err, cause)
		var badFrame *frameError
		require.False(t, errors.As(err, &badFrame))
		var opErr *net.OpError
		if errors.As(cause, &opErr) {
			var network net.Error
			require.ErrorAs(t, err, &network)
		} else {
			var closed websocket.CloseError
			require.ErrorAs(t, err, &closed)
		}
		require.NoError(t, stream.Close())
	}
}

type blockingLiveConn struct {
	started   chan struct{}
	closed    chan struct{}
	readOnce  sync.Once
	closeOnce sync.Once
	closes    atomic.Int64
	limit     int64
}

func (c *blockingLiveConn) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	c.readOnce.Do(func() { close(c.started) })
	select {
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	case <-c.closed:
		return 0, nil, net.ErrClosed
	}
}

func (c *blockingLiveConn) Close(websocket.StatusCode, string) error {
	c.closes.Add(1)
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}

func (c *blockingLiveConn) SetReadLimit(limit int64) { c.limit = limit }

func TestLiveStreamCloseUnblocksReadAndIsIdempotent(t *testing.T) {
	t.Parallel()
	conn := &blockingLiveConn{started: make(chan struct{}), closed: make(chan struct{})}
	transport := liveTransport{host: "https://h", path: "/live", readLimit: 64 << 10,
		dial: func(context.Context, string) (wsConn, error) { return conn, nil }}
	stream, err := transport.SubscribeEvents(context.Background(), subscribeRequest{ZstdDictionary: buildKPDict(t, 424260)})
	require.NoError(t, err)
	defer func() { _ = stream.Close() }()
	require.Equal(t, int64(64<<10), conn.limit, "success must apply the read limit without waiting for an event")
	readDone := make(chan error, 1)
	go func() {
		_, _, err := stream.Read(context.Background())
		readDone <- err
	}()
	select {
	case <-conn.started:
	case <-time.After(5 * time.Second):
		t.Fatal("Read did not begin")
	}
	closeErrors := make(chan error, 4)
	for range 4 {
		go func() { closeErrors <- stream.Close() }()
	}
	for range 4 {
		select {
		case err := <-closeErrors:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("Close did not return")
		}
	}
	select {
	case err := <-readDone:
		require.ErrorIs(t, err, net.ErrClosed)
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not unblock Read")
	}
	require.Equal(t, int64(1), conn.closes.Load())
	_, _, err = stream.Read(context.Background())
	require.ErrorIs(t, err, net.ErrClosed)
}

func TestLiveSubscriptionCleansPartialSetup(t *testing.T) {
	t.Parallel()
	conn := &blockingLiveConn{started: make(chan struct{}), closed: make(chan struct{})}
	cause := errors.New("dial failed after allocating a connection")
	transport := liveTransport{host: "https://h", path: "/live",
		dial: func(context.Context, string) (wsConn, error) { return conn, cause }}
	stream, err := transport.SubscribeEvents(context.Background(), subscribeRequest{ZstdDictionary: buildKPDict(t, 424261)})
	require.Nil(t, stream)
	require.ErrorIs(t, err, cause)
	require.Equal(t, int64(1), conn.closes.Load())
}

func TestLiveStreamReadContextIsIndependentOfSubscriptionContext(t *testing.T) {
	t.Parallel()
	frame := liveAccountFrame(1, "did:plc:a", true, "")
	send := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{subscribeSubprotocol}})
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		<-send
		if conn.Write(r.Context(), websocket.MessageText, frame) != nil {
			return
		}
		<-conn.CloseRead(r.Context()).Done()
	}))
	defer srv.Close()
	defer close(send)
	transport := liveTransport{host: srv.URL, path: "/xrpc/network.bsky.jetstream.subscribeEvents"}
	dialCtx, cancelDial := context.WithCancel(context.Background())
	defer cancelDial()
	stream, err := transport.SubscribeEvents(dialCtx, subscribeRequest{})
	require.NoError(t, err)
	defer func() { _ = stream.Close() }()
	cancelDial()
	send <- struct{}{}
	readCtx, cancelRead := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRead()
	ev, _, err := stream.Read(readCtx)
	require.NoError(t, err, "canceling establishment context must not cancel an established stream")
	require.Equal(t, uint64(1), ev.Seq)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, _, err := stream.Read(ctx)
		done <- err
	}()
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-readCtx.Done():
		t.Fatal("Read ignored its own cancellation context")
	}
}

func TestLiveStreamProtocolErrorsAreNotRecoverableFrames(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		step       readStep
		dictionary []byte
	}{
		{name: "binary without compression", step: readStep{data: []byte("binary"), msgType: websocket.MessageBinary}},
		{name: "text with compression", step: readStep{data: liveAccountFrame(1, "did:plc:a", true, "")}, dictionary: buildKPDict(t, 424262)},
		{name: "scoped event on public stream", step: readStep{data: []byte(`{"$type":"message","payload":{"$type":"network.bsky.jetstream.subscribeEvents#commit","seq":1,"time":"2026-01-01T00:00:00Z","did":"did:plc:a","space":"example","rev":"r1","collection":"app.bsky.feed.post","rkey":"r1","operation":"delete"}}`)}},
		{name: "terminal stream error", step: readStep{data: []byte(`{"$type":"error","error":"ConsumerTooSlow","message":"too far behind"}`)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dial, _ := scriptedDialer(&scriptedConn{steps: []readStep{tc.step}})
			stream, err := testLiveProvider(dial).SubscribeEvents(context.Background(), subscribeRequest{ZstdDictionary: tc.dictionary})
			require.NoError(t, err)
			defer func() { _ = stream.Close() }()
			_, _, err = stream.Read(context.Background())
			require.Error(t, err)
			var frame *frameError
			require.False(t, errors.As(err, &frame))
			if tc.name == "terminal stream error" {
				var terminal *liveStreamError
				require.ErrorAs(t, err, &terminal)
				require.Equal(t, "ConsumerTooSlow", terminal.Code)
			} else {
				require.ErrorIs(t, err, errLiveInvalidRequest)
			}
		})
	}
}
