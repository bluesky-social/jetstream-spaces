package appclient

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/protocol"
	"github.com/stretchr/testify/require"
)

var refA = mustRef("at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/a")
var refB = mustRef("at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/b")

func mustRef(raw string) syntax.SpaceRef {
	ref, err := syntax.ParseSpaceRef(raw)
	if err != nil {
		panic(err)
	}
	return ref
}

type memoryBackend struct {
	spaces    []syntax.SpaceRef
	listErr   error
	list      func(context.Context) ([]syntax.SpaceRef, error)
	listCalls atomic.Int64
	authorize func(context.Context, AuthorizationRequest, func(Authorization) error) error
}

func (b *memoryBackend) ListManagedSpaces(ctx context.Context) ([]syntax.SpaceRef, error) {
	b.listCalls.Add(1)
	if b.list != nil {
		return b.list(ctx)
	}
	return b.spaces, b.listErr
}
func (b *memoryBackend) Authorize(ctx context.Context, request AuthorizationRequest, respond func(Authorization) error) error {
	if b.authorize == nil {
		return ErrNoEligibleGrant
	}
	return b.authorize(ctx, request, respond)
}
func server(t *testing.T, backend *memoryBackend) *Client {
	t.Helper()
	s, err := New(Config{SyncURL: "http://127.0.0.1:3003", BrokerSecret: "test-secret", Backend: backend})
	require.NoError(t, err)
	return s
}
func invoke(s *Client, method, params string) ([]byte, error) {
	var result []byte
	err := s.handleRequest(context.Background(), method, json.RawMessage(params), func(value any) error { var err error; result, err = json.Marshal(value); return err })
	return result, err
}
func assertCode(t *testing.T, err error, code string) {
	t.Helper()
	var failure *protocol.Error
	require.ErrorAs(t, err, &failure)
	require.Equal(t, code, failure.Code)
}
func TestConfig(t *testing.T) {
	t.Parallel()

	for _, root := range []string{"http://localhost:3003", "http://192.168.1.2:3003", "https://127.0.0.1", "http://jetstream-spaces:3002"} {
		_, err := New(Config{SyncURL: root, BrokerSecret: "secret", Backend: &memoryBackend{}})
		require.NoError(t, err, "config root %q", root)
	}
	for _, root := range []string{"ws://localhost:3002", "http://127.0.0.1:0", "http://user:secret@localhost", "http://localhost/path", "http://localhost?", "http://localhost#"} {
		_, err := New(Config{SyncURL: root, BrokerSecret: "secret", Backend: &memoryBackend{}})
		require.Error(t, err, "accepted %s", root)
	}
	for _, cfg := range []Config{{}, {SyncURL: "http://localhost", Backend: &memoryBackend{}}, {SyncURL: "http://localhost", BrokerSecret: "bad secret", Backend: &memoryBackend{}}} {
		_, err := New(cfg)
		require.Error(t, err, "accepted invalid config")
	}
	for _, secret := range []string{"", "bad secret", "bad\tsecret", "bad\nsecret", "bad\rsecret", "bad\x00secret", "bad\x7fsecret", "界"} {
		_, err := New(Config{SyncURL: "http://localhost", BrokerSecret: secret, Backend: &memoryBackend{}})
		require.Error(t, err, "accepted invalid secret %q", secret)
	}
}
func TestDisconnectedHintAndUnknownMethod(t *testing.T) {
	t.Parallel()

	s := server(t, &memoryBackend{})
	assertCode(t, s.NotifySpaceAvailable(context.Background(), refA), "Unavailable")
	_, err := invoke(s, "unknown", `{}`)
	assertCode(t, err, "MethodNotFound")
}
