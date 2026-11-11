package archive

import (
	"net"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/stretchr/testify/require"
)

func TestNewRejectsRegistryWithStandardCollectors(t *testing.T) {
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector())
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = listener.Close() }()

	_, err = New(Config{
		DataDir:         t.TempDir(),
		Listener:        listener,
		Upstream:        &runtimeUpstream{},
		MetricsRegistry: registry,
	})
	require.ErrorContains(t, err, "standard Go collector")
}

func TestNewRejectsReusedMetricsRegistry(t *testing.T) {
	registry := prometheus.NewRegistry()
	first, err := New(Config{
		DataDir:         t.TempDir(),
		Listener:        mustListener(t),
		Upstream:        &runtimeUpstream{},
		MetricsRegistry: registry,
	})
	require.NoError(t, err)
	defer func() { _ = first.Close() }()

	_, err = New(Config{
		DataDir:         t.TempDir(),
		Listener:        mustListener(t),
		Upstream:        &runtimeUpstream{},
		MetricsRegistry: registry,
	})
	require.ErrorContains(t, err, "already in use")
}

func mustListener(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}
