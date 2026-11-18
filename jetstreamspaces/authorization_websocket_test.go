package jetstreamspaces

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/internal/appwire"
	"github.com/bluesky-social/jetstream-spaces/protocol"
	"github.com/stretchr/testify/require"
)

func TestAuthorizationSourceOverAppWebSocket(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ready := make(chan struct{}, 1)
	broker, err := newAppBroker("fixture-broker", func(context.Context, string, json.RawMessage, func(any) error) error {
		return &protocol.Error{Code: "MethodNotFound"}
	}, func() {
		select {
		case ready <- struct{}{}:
		default:
		}
	})
	require.NoError(t, err)
	defer func() { _ = broker.Close() }()
	server := httptest.NewServer(broker)
	defer server.Close()
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "authorization")
	completed := make(chan error, 1)
	go func() {
		completed <- appwire.Run(ctx, server.URL, "fixture-broker", func(ctx context.Context, method string, raw json.RawMessage, respond func(any) error) error {
			var input protocol.GetAuthorizationParams
			if method != "getAuthorization" || json.Unmarshal(raw, &input) != nil || input.Space != ref.String() || !reflect.DeepEqual(input.ExcludeGrantIDs, []string{"old-grant"}) {
				return &protocol.Error{Code: "InvalidRequest"}
			}
			return respond(protocol.GetAuthorizationResult{Space: input.Space, DelegationToken: "single-use-proof", GrantID: "fresh-grant"})
		}, nil)
	}()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	authorization, err := NewAuthorizationSource(broker)(ctx, AuthorizationRequest{Space: ref, ExcludeGrantIDs: []string{"old-grant"}})
	require.NoError(t, err)
	require.False(t, authorization.Space != ref || authorization.GrantID != "fresh-grant" || authorization.DelegationToken != "single-use-proof", "authorization response: %+v", authorization)
	cancel()
	select {
	case <-completed:
	case <-time.After(time.Second):
		t.Fatal("app connection did not stop")
	}
}

type testAppCallFunc func(context.Context, string, any, any) error

func (f testAppCallFunc) Call(ctx context.Context, method string, params, result any) error {
	return f(ctx, method, params, result)
}

func TestAuthorizationSourceRejectsInvalidExclusionsBeforeCallingApp(t *testing.T) {
	t.Parallel()

	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "exclusions")
	for _, ids := range [][]string{make([]string, 9), {string(make([]byte, 257))}, {string([]byte{0xff})}} {
		source := NewAuthorizationSource(testAppCallFunc(func(context.Context, string, any, any) error {
			t.Error("invalid exclusions reached app")
			return nil
		}))
		if _, err := source(context.Background(), AuthorizationRequest{Space: ref, ExcludeGrantIDs: ids}); err == nil {
			t.Fatal("invalid exclusions accepted")
		}
	}
}
