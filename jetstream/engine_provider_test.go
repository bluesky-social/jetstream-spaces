package jetstream

import (
	"context"
	"testing"
)

// Keep real planning, artifact transport, and live decoding in engine tests;
// only replace the socket dial with the existing deterministic scripts.
type engineTestProvider struct {
	dataProvider
	live liveTransport
}

func newEngineTestProvider(host string, dial dialFunc) *engineTestProvider {
	return &engineTestProvider{
		dataProvider: newPublicProvider(host, defaultConfig()),
		live: liveTransport{
			host: host,
			path: "/xrpc/network.bsky.jetstream.subscribeEvents",
			dial: dial,
		},
	}
}

func (p *engineTestProvider) SubscribeEvents(ctx context.Context, req subscribeRequest) (eventStream, error) {
	return p.live.SubscribeEvents(ctx, req)
}

func engineTestTransport(t *testing.T, cfg engineConfig) *liveTransport {
	t.Helper()
	provider, ok := cfg.Provider.(*engineTestProvider)
	if !ok {
		t.Fatalf("engine fixture provider has type %T", cfg.Provider)
	}
	return &provider.live
}
