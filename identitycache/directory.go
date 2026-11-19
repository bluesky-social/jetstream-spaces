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

// Directory wraps Indigo's [identity.CacheDirectory] with SSRF-hardened defaults.
type Directory struct {
	*identity.CacheDirectory
}

var _ identity.Directory = (*Directory)(nil)

// NewCacheDirectory wraps inner in Indigo's [identity.CacheDirectory].
func NewCacheDirectory(inner identity.Directory, capacity int, hitTTL, errTTL, invalidHandleTTL time.Duration) *Directory {
	return &Directory{
		CacheDirectory: identity.NewCacheDirectory(inner, capacity, hitTTL, errTTL, invalidHandleTTL),
	}
}

// NewDefaultDirectory uses Indigo's default identity resolution and cache while
// rejecting environment proxies, HTTP redirects, and authoritative DNS dialing.
// Zero capacity is unlimited.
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

// SetHTTPClient configures the HTTP and PLC client on the underlying BaseDirectory.
func (d *Directory) SetHTTPClient(client *http.Client) {
	if base, ok := d.Inner.(*identity.BaseDirectory); ok && client != nil {
		base.HTTPClient = *client
		base.PLCClient = client
	}
}

// SetPLCURL configures the PLC directory root URL on the underlying BaseDirectory.
func (d *Directory) SetPLCURL(plcURL string) {
	if base, ok := d.Inner.(*identity.BaseDirectory); ok {
		base.PLCURL = plcURL
	}
}
