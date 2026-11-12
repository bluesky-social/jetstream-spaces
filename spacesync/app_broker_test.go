package spacesync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/space-sync/internal/appwire"
	"github.com/bluesky-social/space-sync/protocol"
	"github.com/coder/websocket"
)

const appBrokerTestSecret = "a-private-test-secret"

func appBrokerTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

type appBrokerTestServer struct {
	*httptest.Server
	ready <-chan struct{}
}

func (s *appBrokerTestServer) waitReady(t *testing.T, ctx context.Context) {
	t.Helper()
	select {
	case <-s.ready:
	case <-ctx.Done():
		t.Fatalf("broker did not install the connected peer: %v", ctx.Err())
	}
}

func appBrokerTestNew(t *testing.T, handler appwire.Handler) (*appBroker, *appBrokerTestServer) {
	t.Helper()
	ready := make(chan struct{}, 1)
	broker, err := newAppBroker(appBrokerTestSecret, handler, func() { ready <- struct{}{} })
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(broker)
	t.Cleanup(func() { _ = broker.Close(); server.Close() })
	return broker, &appBrokerTestServer{Server: server, ready: ready}
}

func appBrokerTestDial(t *testing.T, ctx context.Context, server *appBrokerTestServer) *websocket.Conn {
	t.Helper()
	conn, _, err := websocket.Dial(ctx, server.URL+protocol.Path, &websocket.DialOptions{
		HTTPClient:   server.Client(),
		HTTPHeader:   http.Header{"Authorization": []string{"Bearer " + appBrokerTestSecret}},
		Subprotocols: []string{protocol.Subprotocol},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	// The client can finish its upgrade before ServeHTTP installs b.active.
	server.waitReady(t, ctx)
	return conn
}

type appBrokerTestWireMessage struct {
	ID     string          `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  string          `json:"error"`
}

func appBrokerTestReadMessage(t *testing.T, ctx context.Context, conn *websocket.Conn) appBrokerTestWireMessage {
	t.Helper()
	typ, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if typ != websocket.MessageText {
		t.Fatalf("message type = %v", typ)
	}
	var message appBrokerTestWireMessage
	if err := json.Unmarshal(data, &message); err != nil {
		t.Fatal(err)
	}
	return message
}

func appBrokerTestWriteMessage(t *testing.T, ctx context.Context, conn *websocket.Conn, value any) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Write(ctx, websocket.MessageText, data); err != nil {
		t.Fatal(err)
	}
}

func appBrokerTestAssertCode(t *testing.T, err error, want string) {
	t.Helper()
	var remote *protocol.Error
	if !errors.As(err, &remote) || remote.Code != want {
		t.Fatalf("error = %v, want %s", err, want)
	}
}

func TestAppBrokerBrokerRequiresAuthenticationBeforeUpgrade(t *testing.T) {
	t.Parallel()

	_, server := appBrokerTestNew(t, nil)
	ctx := appBrokerTestContext(t)
	for _, scenario := range []struct {
		name      string
		token     string
		protocols []string
		origin    bool
		status    int
	}{
		{"missing token", "", []string{protocol.Subprotocol}, false, http.StatusUnauthorized},
		{"wrong token", "Bearer wrong", []string{protocol.Subprotocol}, false, http.StatusUnauthorized},
		{"wrong auth scheme", "Basic " + appBrokerTestSecret, []string{protocol.Subprotocol}, false, http.StatusUnauthorized},
		{"missing protocol", "Bearer " + appBrokerTestSecret, nil, false, http.StatusBadRequest},
		{"wrong protocol", "Bearer " + appBrokerTestSecret, []string{"other"}, false, http.StatusBadRequest},
		{"empty browser origin", "Bearer " + appBrokerTestSecret, []string{protocol.Subprotocol}, true, http.StatusForbidden},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			header := http.Header{}
			if scenario.token != "" {
				header.Set("Authorization", scenario.token)
			}
			if scenario.origin {
				header.Set("Origin", "")
			}
			conn, response, err := websocket.Dial(ctx, server.URL+protocol.Path, &websocket.DialOptions{HTTPClient: server.Client(), HTTPHeader: header, Subprotocols: scenario.protocols})
			if conn != nil {
				_ = conn.CloseNow()
			}
			if err == nil || response == nil || response.StatusCode != scenario.status {
				t.Fatalf("upgrade = %v, %v; want HTTP %d", response, err, scenario.status)
			}
		})
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+protocol.Path, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("plain unauthenticated request = %d", response.StatusCode)
	}
	conn := appBrokerTestDial(t, ctx, server)
	if conn.Subprotocol() != protocol.Subprotocol {
		t.Fatalf("subprotocol = %q", conn.Subprotocol())
	}
	_, response, err = websocket.Dial(ctx, server.URL+protocol.Path, &websocket.DialOptions{HTTPClient: server.Client(), HTTPHeader: http.Header{"Authorization": []string{"Bearer " + appBrokerTestSecret}}, Subprotocols: []string{protocol.Subprotocol}})
	if err == nil || response == nil || response.StatusCode != http.StatusConflict {
		t.Fatalf("second app = %v, %v", response, err)
	}
}

func TestAppBrokerBrokerRejectsMalformedMessages(t *testing.T) {
	t.Parallel()

	for _, frame := range []string{
		`[]`, `null`, `{}`, `{} {}`,
		`{"id":"0","method":"echo","params":{}}`,
		`{"id":"01","method":"echo","params":{}}`,
		`{"id":1,"method":"echo","params":{}}`,
		`{"id":"18446744073709551616","method":"echo","params":{}}`,
		`{"id":"1","id":"2","method":"echo","params":{}}`,
		`{"id":"1","method":"echo"}`,
		`{"id":"1","method":"echo","params":[]}`,
		`{"id":"1","method":"echo","params":null}`,
		`{"id":"1","method":"","params":{}}`,
		`{"id":"1","method":"echo","params":{},"unknown":true}`,
		`{"id":"1","method":"echo","params":{},"result":{}}`,
		`{"id":"1","result":[]}`,
		`{"id":"1","error":{"code":"Unavailable"}}`,
		`{"id":"1","error":""}`,
		`{"id":"1","error":"backend secret"}`,
		`{"id":"1","result":{},"error":"Unavailable"}`,
		`{"id":"1","result":{}}`, // No request with this ID was sent.
		string([]byte{'{', '"', 0xff, '"', ':', '1', '}'}),
	} {
		t.Run(frame, func(t *testing.T) {
			_, server := appBrokerTestNew(t, nil)
			ctx := appBrokerTestContext(t)
			conn := appBrokerTestDial(t, ctx, server)
			_ = conn.Write(ctx, websocket.MessageText, []byte(frame))
			_, _, err := conn.Read(ctx)
			if websocket.CloseStatus(err) != websocket.StatusProtocolError {
				t.Fatalf("close = %v", err)
			}
		})
	}
}

func TestAppBrokerBrokerRejectsBinaryAndOversizedMessages(t *testing.T) {
	t.Parallel()

	for _, scenario := range []struct {
		name   string
		typ    websocket.MessageType
		data   []byte
		status websocket.StatusCode
	}{
		{"binary", websocket.MessageBinary, []byte(`{}`), websocket.StatusUnsupportedData},
		{"oversized", websocket.MessageText, []byte(strings.Repeat(" ", (4<<20)+1)), websocket.StatusMessageTooBig},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			_, server := appBrokerTestNew(t, nil)
			ctx := appBrokerTestContext(t)
			conn := appBrokerTestDial(t, ctx, server)
			_ = conn.Write(ctx, scenario.typ, scenario.data)
			_, _, err := conn.Read(ctx)
			if websocket.CloseStatus(err) != scenario.status {
				t.Fatalf("close = %v, want %v", err, scenario.status)
			}
		})
	}
}

func TestAppBrokerInboundIDsCannotBeReusedOrMoveBackward(t *testing.T) {
	t.Parallel()

	for _, second := range []string{"2", "1"} {
		t.Run(second, func(t *testing.T) {
			_, server := appBrokerTestNew(t, func(_ context.Context, _ string, _ json.RawMessage, respond func(any) error) error {
				return respond(struct{}{})
			})
			ctx := appBrokerTestContext(t)
			conn := appBrokerTestDial(t, ctx, server)
			appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": "2", "method": "echo", "params": struct{}{}})
			if message := appBrokerTestReadMessage(t, ctx, conn); message.ID != "2" {
				t.Fatal(message)
			}
			appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": second, "method": "echo", "params": struct{}{}})
			_, _, err := conn.Read(ctx)
			if websocket.CloseStatus(err) != websocket.StatusProtocolError {
				t.Fatalf("close = %v", err)
			}
		})
	}
}

func TestAppBrokerHandlersCanReplyOutOfOrder(t *testing.T) {
	t.Parallel()

	release := make(chan struct{})
	defer close(release)
	_, server := appBrokerTestNew(t, func(ctx context.Context, method string, _ json.RawMessage, respond func(any) error) error {
		if method == "first" {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return respond(map[string]string{"method": method})
	})
	ctx := appBrokerTestContext(t)
	conn := appBrokerTestDial(t, ctx, server)
	appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": "1", "method": "first", "params": struct{}{}})
	appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": "2", "method": "second", "params": struct{}{}})
	if message := appBrokerTestReadMessage(t, ctx, conn); message.ID != "2" {
		t.Fatalf("first reply = %+v", message)
	}
}

func TestAppBrokerHandlerErrorsAreSanitizedAndRespondIsFinal(t *testing.T) {
	t.Parallel()

	_, server := appBrokerTestNew(t, func(_ context.Context, method string, _ json.RawMessage, respond func(any) error) error {
		switch method {
		case "private":
			return errors.New("database password is private")
		case "wrapped":
			return fmt.Errorf("backend details: %w", &protocol.Error{Code: "NoEligibleGrant"})
		case "unknown":
			return &protocol.Error{Code: "backend password"}
		case "empty":
			return nil
		case "respond":
			if err := respond(struct{}{}); err != nil {
				return err
			}
			if err := respond(struct{}{}); err == nil {
				return errors.New("duplicate callback accepted")
			}
			return errors.New("error after response")
		case "panic":
			panic("private backend panic")
		}
		return &protocol.Error{Code: "MethodNotFound"}
	})
	ctx := appBrokerTestContext(t)
	conn := appBrokerTestDial(t, ctx, server)
	for i, method := range []string{"private", "wrapped", "unknown", "empty", "respond", "panic", "missing"} {
		id := fmt.Sprint(i + 1)
		appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": id, "method": method, "params": struct{}{}})
		message := appBrokerTestReadMessage(t, ctx, conn)
		if message.ID != id {
			t.Fatalf("extra response = %+v", message)
		}
		want := "InternalServerError"
		if method == "wrapped" {
			want = "NoEligibleGrant"
		}
		if method == "respond" {
			want = ""
		}
		if method == "missing" {
			want = "MethodNotFound"
		}
		if message.Error != want {
			t.Fatalf("%s error = %q, want %q", method, message.Error, want)
		}
	}
}

func TestAppBrokerBrokerAnswersPing(t *testing.T) {
	t.Parallel()

	_, server := appBrokerTestNew(t, nil)
	ctx := appBrokerTestContext(t)
	conn := appBrokerTestDial(t, ctx, server)
	conn.CloseRead(ctx)
	if err := conn.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestAppBrokerDisconnectedBrokerAndInvalidSecrets(t *testing.T) {
	t.Parallel()

	broker, _ := appBrokerTestNew(t, nil)
	appBrokerTestAssertCode(t, broker.Call(t.Context(), "echo", struct{}{}, new(struct{})), "Unavailable")
	for _, secret := range []string{"", "with space", "with\nnewline", "é"} {
		if _, err := newAppBroker(secret, nil, nil); err == nil {
			t.Fatalf("secret %q accepted", secret)
		}
	}
	if got := (&protocol.Error{Code: "private secret"}).Error(); got != "InternalServerError" {
		t.Fatalf("public error = %q", got)
	}
}

func TestAppBrokerBrokerCallsMatchOutOfOrderRepliesAndIgnoreLateReplies(t *testing.T) {
	t.Parallel()

	broker, server := appBrokerTestNew(t, nil)
	ctx := appBrokerTestContext(t)
	conn := appBrokerTestDial(t, ctx, server)
	short, cancel := context.WithCancel(ctx)
	defer cancel()
	firstDone := make(chan error, 1)
	go func() { firstDone <- broker.Call(short, "first", struct{}{}, new(struct{})) }()
	first := appBrokerTestReadMessage(t, ctx, conn)
	cancel()
	if err := <-firstDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled call = %v", err)
	}
	appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": first.ID, "result": struct{}{}})

	var calls sync.WaitGroup
	errors := make(chan error, 2)
	for i := range 2 {
		calls.Go(func() {
			var result struct {
				Value int `json:"value"`
			}
			err := broker.Call(ctx, "echo", map[string]int{"value": i}, &result)
			if err == nil && result.Value != i {
				err = fmt.Errorf("result = %d, want %d", result.Value, i)
			}
			errors <- err
		})
	}
	a := appBrokerTestReadMessage(t, ctx, conn)
	b := appBrokerTestReadMessage(t, ctx, conn)
	appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": b.ID, "result": b.Params})
	appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": a.ID, "result": a.Params})
	calls.Wait()
	for range 2 {
		if err := <-errors; err != nil {
			t.Fatal(err)
		}
	}
}
