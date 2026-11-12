package testhttp

import (
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestClientRetainsConnectionWhenAnotherFixtureCloses(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	for i := range 2 {
		var reused bool
		ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused },
		})
		request, err := http.NewRequestWithContext(ctx, http.MethodHead, server.URL, nil)
		require.NoError(t, err)
		response, err := Client(t).Do(request)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		require.False(t, i == 1 && !reused, "closing another fixture discarded this test's idle connection")
		unrelated := httptest.NewServer(http.NotFoundHandler())
		unrelated.Close()
	}
}
