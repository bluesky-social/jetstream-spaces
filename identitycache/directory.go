package identitycache

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/util/ssrf"
	"github.com/earthboundkid/versioninfo/v2"
)

// NewDefaultDirectory uses Indigo's default identity resolution with a purge-fenced
// cache. It rejects environment proxies and redirects. Zero capacity is unlimited.
func NewDefaultDirectory(capacity int) *Directory {
	ssrfHTTPDialer := ssrf.PublicOnlyDialer()
	transport := &http.Transport{
		DialContext:           ssrfHTTPDialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	base := &identity.BaseDirectory{
		PLCURL: identity.DefaultPLCURL,
		HTTPClient: http.Client{
			Timeout:   10 * time.Second,
			Transport: transport,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return errors.New("identity redirects are not allowed")
			},
		},
		Resolver: net.Resolver{
			Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
				d := net.Dialer{Timeout: 3 * time.Second}
				return d.DialContext(ctx, network, address)
			},
		},
		// Indigo's authoritative fallback dials advertised nameservers directly.
		// Keep DNS on the configured resolver and use HTTPS as the fallback.
		TryAuthoritativeDNS:   false,
		SkipDNSDomainSuffixes: []string{".bsky.social"},
		UserAgent:             "indigo-identity/" + versioninfo.Short(),
	}
	base.PLCClient = &base.HTTPClient
	return NewCacheDirectory(base, capacity, 24*time.Hour, 2*time.Minute, 5*time.Minute)
}
