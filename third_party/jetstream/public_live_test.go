package jetstream

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLegacyLiveFallbackKeepsDiscoveryErrorsFatal(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, body string
		status     int
	}{
		{"authentication", `{"error":"AuthRequired"}`, 401},
		{"named generic 404", `{"error":"NotFound"}`, 404},
		{"malformed capabilities", `{}`, 200},
		{"unsupported version", `{"protocolVersions":[3],"formatVersions":[2],"requiredProtocolVersion":3,"eventKinds":["account"]}`, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			client, err := Subscribe(srv.URL, WithLegacyLiveFallback(), WithKinds([]Kind{KindAccount}))
			require.NoError(t, err)
			defer client.Close()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			var failure error
			for batch, err := range client.Events(ctx) {
				require.Nil(t, batch)
				failure = err
			}
			require.True(t, errors.Is(failure, ErrFatal), "invalid public source must not become ready")
		})
	}
}

func TestLegacyLiveFallbackCannotNarrowArchiveReplay(t *testing.T) {
	t.Parallel()
	_, err := Subscribe("https://jetstream.example", WithAfterSeq(0), WithLegacyLiveFallback())
	require.ErrorContains(t, err, "requires a live-only subscription")
}
