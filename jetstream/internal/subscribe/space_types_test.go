package subscribe

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSpaceTypesEndpointValidation(t *testing.T) {
	t.Parallel()
	for _, required := range []int{1, 2} {
		t.Run(map[int]string{1: "public", 2: "spaces"}[required], func(t *testing.T) {
			st := newSteadyStateStore(t)
			tail, _ := newReadLogTail(t, 1<<20, noCold)
			srv := httptest.NewServer(NewHandler(Subscription{Tail: tail, Store: st, Logger: slog.Default(), V2: true, RequiredProtocolVersion: required}))
			defer srv.Close()
			tooMany := url.Values{"protocolVersion": {"2"}}
			for range 101 {
				tooMany.Add("spaceTypes", "rehab.syndrome.trailfeed")
			}
			for _, query := range []string{
				"?protocolVersion=2&spaceTypes=", "?protocolVersion=2&spaceTypes=rehab.syndrome.*",
				"?protocolVersion=2&spaceTypes=invalid", "?" + tooMany.Encode(),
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
			conn, resp, err := dialV2Opts(t, t.Context(), srv, "?protocolVersion=2&spaceTypes=rehab.syndrome.trailfeed&spaceTypes=com.example.board", nil)
			if required == 1 {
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
