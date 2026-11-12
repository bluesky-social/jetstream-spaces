package testhttp

import (
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"testing"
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
		if err != nil {
			t.Fatal(err)
		}
		response, err := Client(t).Do(request)
		if err != nil {
			t.Fatal(err)
		}
		if err := response.Body.Close(); err != nil {
			t.Fatal(err)
		}
		if i == 1 && !reused {
			t.Fatal("closing another fixture discarded this test's idle connection")
		}
		unrelated := httptest.NewServer(http.NotFoundHandler())
		unrelated.Close()
	}
}
