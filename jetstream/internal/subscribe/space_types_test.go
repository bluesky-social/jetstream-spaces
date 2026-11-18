package subscribe

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/endpoint"
	"github.com/stretchr/testify/require"
)

func TestSpaceTypesEndpointValidation(t *testing.T) {
	t.Parallel()
	for _, family := range []endpoint.Family{endpoint.Public, endpoint.Spaces} {
		t.Run(map[endpoint.Family]string{endpoint.Public: "public", endpoint.Spaces: "spaces"}[family], func(t *testing.T) {
			st := newSteadyStateStore(t)
			tail, _ := newReadLogTail(t, 1<<20, noCold)
			srv := httptest.NewServer(NewHandler(Subscription{Tail: tail, Store: st, Logger: slog.Default(), V2: true, Endpoints: family}))
			defer srv.Close()
			tooMany := url.Values{}
			for range 101 {
				tooMany.Add("spaceTypes", "rehab.syndrome.trailfeed")
			}
			for _, query := range []string{
				"?spaceTypes=", "?spaceTypes=rehab.syndrome.*",
				"?spaceTypes=invalid", "?" + tooMany.Encode(),
			} {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				_, resp, err := dialV2Opts(t, ctx, srv, query, nil)
				cancel()
				require.Error(t, err)
				require.Equal(t, http.StatusBadRequest, resp.StatusCode)
				name, _ := xrpcErrorBody(t, resp)
				require.Equal(t, "InvalidRequest", name)
				_ = resp.Body.Close()
			}
			conn, resp, err := dialV2Opts(t, t.Context(), srv, "?spaceTypes=rehab.syndrome.trailfeed&spaceTypes=com.example.board", nil)
			if family == endpoint.Public {
				require.Error(t, err)
				require.Equal(t, http.StatusBadRequest, resp.StatusCode)
				_ = resp.Body.Close()
			} else {
				require.NoError(t, err)
				_ = conn.CloseNow()
			}
		})
	}
}
