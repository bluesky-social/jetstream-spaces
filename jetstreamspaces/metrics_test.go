package jetstreamspaces

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func TestMetricsExposeManagerStateAndReceiverTraffic(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	manager, err := New(Options{PublicOrigin: "https://app.example", Directory: identity.NewMockDirectory(),
		Authorization:      fixtureAuthorization(),
		App:                testAppCaller{root: "http://127.0.0.1:1"},
		PublicJetstreamURL: "http://127.0.0.1:1",
		DataDir:            t.TempDir(),
		AllowLoopback:      true,
		MetricsRegisterer:  reg})
	require.NoError(t, err)
	ref := syntax.SpaceRef("at://did:plc:abcdefghijklmnopqrstuvwx/space/com.example.board/test")
	manager.mu.Lock()
	manager.phase = "steady"
	manager.catalogue.spaces = make(map[syntax.SpaceRef]struct{})
	manager.catalogue.spaces[ref] = struct{}{}
	manager.knownSpaces[ref] = true
	manager.completed[ref] = true
	manager.errors[ref.String()] = "fixture error"
	manager.retryAt[repoID{space: ref, author: "did:plc:abcdefghijklmnopqrstuvwx"}] = time.Now()
	manager.pendingHints[ref] = 1
	manager.deletedSpaces[ref] = true
	manager.deletedAccounts["did:plc:abcdefghijklmnopqrstuvwx"] = true
	manager.mu.Unlock()

	families, err := reg.Gather()
	require.NoError(t, err)
	for name, want := range map[string]float64{
		"jetstream_spaces_catalogue_spaces": 1,
		"jetstream_spaces_known_spaces":     1,
		"jetstream_spaces_completed_spaces": 1,
		"jetstream_spaces_source_errors":    1,
		"jetstream_spaces_retry_queue":      1,
		"jetstream_spaces_pending_hints":    1,
		"jetstream_spaces_deleted_spaces":   1,
		"jetstream_spaces_deleted_accounts": 1,
	} {
		if got := metricValue(t, families, name, nil); got != want {
			t.Fatalf("%s=%v, want %v", name, got, want)
		}
	}
	if got := metricValue(t, families, "jetstream_spaces_phase", map[string]string{"phase": "steady"}); got != 1 {
		t.Fatalf("phase{steady}=%v, want 1", got)
	}
	if got := metricValue(t, families, "jetstream_spaces_phase", map[string]string{"phase": "starting"}); got != 0 {
		t.Fatalf("phase{starting}=%v, want 0", got)
	}

	route := findRoute(t, manager.Routes(), "/xrpc/network.bsky.jetstream.spaces.getStatus")
	request := httptest.NewRequest(http.MethodGet, "/xrpc/network.bsky.jetstream.spaces.getStatus", nil)
	response := httptest.NewRecorder()
	route.Handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("getStatus status=%d, want 200: %s", response.Code, response.Body.String())
	}
	families, err = reg.Gather()
	require.NoError(t, err)
	if got := metricValue(t, families, "jetstream_spaces_http_requests_total", map[string]string{
		"endpoint": "network.bsky.jetstream.spaces.getStatus", "code": "200",
	}); got != 1 {
		t.Fatalf("http_requests_total=%v, want 1", got)
	}
}

func findRoute(t *testing.T, routes []archive.Route, pattern string) archive.Route {
	t.Helper()
	for _, route := range routes {
		if route.Pattern == pattern {
			return route
		}
	}
	t.Fatalf("route %s not found", pattern)
	return archive.Route{}
}

func metricValue(t *testing.T, families []*dto.MetricFamily, name string, labels map[string]string) float64 {
	t.Helper()
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if !metricHasLabels(metric, labels) {
				continue
			}
			switch {
			case metric.Gauge != nil:
				return metric.GetGauge().GetValue()
			case metric.Counter != nil:
				return metric.GetCounter().GetValue()
			case metric.Untyped != nil:
				return metric.GetUntyped().GetValue()
			}
		}
	}
	t.Fatalf("metric %s%v not found", name, labels)
	return 0
}

func metricHasLabels(metric *dto.Metric, labels map[string]string) bool {
	if len(metric.GetLabel()) != len(labels) {
		return false
	}
	for name, value := range labels {
		found := false
		for _, pair := range metric.GetLabel() {
			if pair.GetName() == name && pair.GetValue() == value {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}
