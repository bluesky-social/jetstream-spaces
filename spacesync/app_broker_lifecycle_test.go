package spacesync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/space-sync/internal/appwire"
	"github.com/bluesky-social/space-sync/localnet"
	"github.com/bluesky-social/space-sync/protocol"
	"github.com/coder/websocket"
)

func TestAppBrokerOutgoingCallsAreBounded(t *testing.T) {
	t.Parallel()

	broker, server := appBrokerTestNew(t, nil)
	ctx := appBrokerTestContext(t)
	conn := appBrokerTestDial(t, ctx, server)
	finished := make(chan error, 256)
	for range 256 {
		go func() { finished <- broker.Call(ctx, "hold", struct{}{}, new(struct{})) }()
	}
	requests := make([]appBrokerTestWireMessage, 256)
	for i := range requests {
		requests[i] = appBrokerTestReadMessage(t, ctx, conn)
	}
	appBrokerTestAssertCode(t, broker.Call(ctx, "overflow", struct{}{}, new(struct{})), "Unavailable")
	for _, request := range requests {
		appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": request.ID, "result": struct{}{}})
	}
	for range requests {
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
	}
	// Releasing calls also releases their admission slots.
	done := make(chan error, 1)
	go func() { done <- broker.Call(ctx, "next", struct{}{}, new(struct{})) }()
	request := appBrokerTestReadMessage(t, ctx, conn)
	appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": request.ID, "result": struct{}{}})
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestAppBrokerInboundHandlersAreBounded(t *testing.T) {
	t.Parallel()

	started := make(chan struct{}, 257)
	release := make(chan struct{})
	defer close(release)
	_, server := appBrokerTestNew(t, func(ctx context.Context, _ string, _ json.RawMessage, respond func(any) error) error {
		started <- struct{}{}
		select {
		case <-release:
			return respond(struct{}{})
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	ctx := appBrokerTestContext(t)
	conn := appBrokerTestDial(t, ctx, server)
	for i := range 256 {
		appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": fmt.Sprint(i + 1), "method": "hold", "params": struct{}{}})
	}
	for range 256 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": "257", "method": "overflow", "params": struct{}{}})
	message := appBrokerTestReadMessage(t, ctx, conn)
	if message.ID != "257" || message.Error != "Unavailable" {
		t.Fatalf("overflow response = %+v", message)
	}
	select {
	case <-started:
		t.Fatal("more than 256 handlers started")
	default:
	}
}

func TestAppBrokerDisconnectCancelsHandlersAndDoesNotLoseReplacement(t *testing.T) {
	t.Parallel()

	ready := make(chan struct{}, 1)
	started := make(chan struct{})
	canceled := make(chan struct{})
	finished := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	broker, err := newAppBroker(appBrokerTestSecret, func(ctx context.Context, _ string, _ json.RawMessage, _ func(any) error) error {
		close(started)
		<-ctx.Done()
		close(canceled)
		<-release
		close(finished)
		return ctx.Err()
	}, func() { ready <- struct{}{} })
	if err != nil {
		t.Fatal(err)
	}
	oldSessionDone := make(chan struct{})
	var sessions atomic.Int32
	server := &appBrokerTestServer{ready: ready}
	server.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		firstSession := sessions.Add(1) == 1
		broker.ServeHTTP(w, r)
		if firstSession {
			close(oldSessionDone)
		}
	}))
	t.Cleanup(func() { _ = broker.Close(); server.Close() })
	ctx := appBrokerTestContext(t)
	first := appBrokerTestDial(t, ctx, server)
	appBrokerTestWriteMessage(t, ctx, first, map[string]any{"id": "1", "method": "held", "params": struct{}{}})
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	pending := make(chan error, 1)
	go func() { pending <- broker.Call(ctx, "old request", struct{}{}, new(struct{})) }()
	_ = appBrokerTestReadMessage(t, ctx, first)
	_ = first.CloseNow()
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case err := <-pending:
		appBrokerTestAssertCode(t, err, "Unavailable")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	second := appBrokerTestDial(t, ctx, server)

	// Let the old HTTP handler finish after the new connection owns the broker.
	unblock()
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-oldSessionDone:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// A live Call proves old-session cleanup cannot clear the current peer.
	done := make(chan error, 1)
	go func() { done <- broker.Call(ctx, "new request", struct{}{}, new(struct{})) }()
	message := appBrokerTestReadMessage(t, ctx, second)
	if message.ID != "1" || message.Method != "new request" {
		t.Fatalf("new connection request = %+v", message)
	}
	appBrokerTestWriteMessage(t, ctx, second, map[string]any{"id": message.ID, "result": struct{}{}})
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestAppBrokerRunSupportsConcurrentCallsInBothDirections(t *testing.T) {
	t.Parallel()

	handler := func(_ context.Context, _ string, raw json.RawMessage, respond func(any) error) error {
		return respond(raw)
	}
	broker, server := appBrokerTestNew(t, handler)
	ctx, cancel := context.WithCancel(appBrokerTestContext(t))
	defer cancel()
	connected := make(chan appwire.Caller, 1)
	runDone := make(chan error, 1)
	go func() {
		runDone <- appwire.Run(ctx, server.URL, appBrokerTestSecret, handler, func(caller appwire.Caller) func() { connected <- caller; return nil })
	}()
	var app appwire.Caller
	select {
	case app = <-connected:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	server.waitReady(t, ctx)
	var calls sync.WaitGroup
	failures := make(chan error, 128)
	for i := range 64 {
		for _, caller := range []appwire.Caller{broker, app} {
			calls.Go(func() {
				var result struct {
					Value int `json:"value"`
				}
				err := caller.Call(ctx, "echo", map[string]int{"value": i}, &result)
				if err == nil && result.Value != i {
					err = fmt.Errorf("result = %d, want %d", result.Value, i)
				}
				failures <- err
			})
		}
	}
	calls.Wait()
	for range 128 {
		if err := <-failures; err != nil {
			t.Fatal(err)
		}
	}
	cancel()
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
	appBrokerTestAssertCode(t, app.Call(context.Background(), "old session", struct{}{}, new(struct{})), "Unavailable")
}

func TestAppBrokerRunReconnectsWithoutReplayingRequests(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(appBrokerTestContext(t))
	defer cancel()
	var connections atomic.Int32
	observed := make(chan appBrokerTestWireMessage, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != protocol.Path || r.Header.Get("Authorization") != "Bearer "+appBrokerTestSecret || r.Header.Get("Origin") != "" {
			http.Error(w, "invalid handshake", http.StatusForbidden)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol.Subprotocol}})
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		number := connections.Add(1)
		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var message appBrokerTestWireMessage
			if json.Unmarshal(data, &message) != nil {
				return
			}
			observed <- message
			if number == 1 {
				return
			}
			response, _ := json.Marshal(map[string]any{"id": message.ID, "result": struct{}{}})
			if conn.Write(ctx, websocket.MessageText, response) != nil {
				return
			}
		}
	}))
	defer server.Close()
	connected := make(chan appwire.Caller, 4)
	done := make(chan error, 1)
	go func() {
		done <- appwire.Run(ctx, server.URL, appBrokerTestSecret, nil, func(caller appwire.Caller) func() { connected <- caller; return nil })
	}()
	var first appwire.Caller
	select {
	case first = <-connected:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	appBrokerTestAssertCode(t, first.Call(ctx, "must not replay", struct{}{}, new(struct{})), "Unavailable")
	var second appwire.Caller
	select {
	case second = <-connected:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	appBrokerTestAssertCode(t, first.Call(ctx, "stale caller", struct{}{}, new(struct{})), "Unavailable")
	if err := second.Call(ctx, "fresh", struct{}{}, new(struct{})); err != nil {
		t.Fatal(err)
	}
	for _, method := range []string{"must not replay", "fresh"} {
		select {
		case message := <-observed:
			if message.Method != method || message.ID != "1" {
				t.Fatalf("request = %+v", message)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	select {
	case replay := <-observed:
		t.Fatalf("unexpected replay = %+v", replay)
	default:
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
}

func TestAppBrokerCloseCancelsActiveHandlersAndPendingCalls(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	stopped := make(chan struct{})
	broker, server := appBrokerTestNew(t, func(ctx context.Context, _ string, _ json.RawMessage, _ func(any) error) error {
		close(started)
		<-ctx.Done()
		close(stopped)
		return ctx.Err()
	})
	ctx := appBrokerTestContext(t)
	conn := appBrokerTestDial(t, ctx, server)
	appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": "1", "method": "wait", "params": struct{}{}})
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	pending := make(chan error, 1)
	go func() { pending <- broker.Call(ctx, "wait", struct{}{}, new(struct{})) }()
	_ = appBrokerTestReadMessage(t, ctx, conn)
	closed := make(chan error, 1)
	go func() { closed <- broker.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Close did not stop")
	}
	select {
	case <-stopped:
	default:
		t.Fatal("Close returned before handler stopped")
	}
	appBrokerTestAssertCode(t, <-pending, "Unavailable")
	appBrokerTestAssertCode(t, broker.Call(ctx, "after shutdown", struct{}{}, new(struct{})), "Unavailable")
	if err := broker.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAppBrokerRunRejectsUnsafeURLsAndDoesNotFollowRedirects(t *testing.T) {
	t.Parallel()

	for _, root := range []string{"http://example.com", "http://8.8.8.8", "ws://127.0.0.1:3003", "http://127.0.0.1/path", "http://user:password@127.0.0.1", "http://127.0.0.1?", "http://127.0.0.1#fragment"} {
		if err := appwire.Run(t.Context(), root, appBrokerTestSecret, nil, nil); err == nil {
			t.Fatalf("unsafe URL accepted: %s", root)
		}
	}
	for _, root := range []string{"http://127.0.0.1", "http://localhost", "http://10.1.2.3", "http://172.20.0.5", "http://192.168.1.2", "http://[::1]", "http://[fd00::1]"} {
		if _, err := localnet.LocalRootURL(root); err != nil {
			t.Fatalf("private URL %s: %v", root, err)
		}
	}
	var redirected atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { redirected.Add(1); w.WriteHeader(http.StatusForbidden) }))
	defer target.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+protocol.Path, http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := appwire.Run(ctx, server.URL, appBrokerTestSecret, nil, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run = %v", err)
	}
	if redirected.Load() != 0 {
		t.Fatal("client followed a redirect")
	}
}

func TestAppBrokerDecodeRejectsAmbiguousPayloads(t *testing.T) {
	t.Parallel()

	for _, raw := range []string{`null`, `[]`, `{"space":"a","unknown":true}`, `{"space":"a","space":"b"}`, `{"space":"a"} {}`, `{"space":"a","nested":{"x":1,"x":2}}`} {
		var result struct {
			Space  string         `json:"space"`
			Nested map[string]int `json:"nested,omitempty"`
		}
		appBrokerTestAssertCode(t, appwire.Decode([]byte(raw), &result), "InvalidRequest")
	}
	var params protocol.NotifySpaceAvailableParams
	if err := appwire.Decode([]byte(`{"space":"example"}`), &params); err != nil || params.Space != "example" {
		t.Fatalf("Decode = %+v, %v", params, err)
	}
}
