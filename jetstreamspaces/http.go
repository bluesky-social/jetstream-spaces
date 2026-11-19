package jetstreamspaces

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"syscall"
	"time"

	"github.com/bluesky-social/indigo/util/ssrf"
)

// DefaultHTTPClient rejects proxies, redirects and non-public resolved addresses.
// allowLoopback is an explicit development-only exception for literal loopback
// hosts or localhost; it never permits arbitrary DNS to reach private networks.
func DefaultHTTPClient(allowLoopback bool) *http.Client {
	public := ssrf.PublicOnlyDialer()
	loopback := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second, Control: func(network, address string, _ syscall.RawConn) error {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return err
		}
		ip, err := netip.ParseAddr(host)
		if (network != "tcp4" && network != "tcp6") || err != nil || !ip.Unmap().IsLoopback() {
			return fmt.Errorf("unsafe fixture endpoint: %s", address)
		}
		return nil
	}}
	transport := &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		if allowLoopback && loopbackHost(host) {
			return loopback.DialContext(ctx, network, address)
		}
		return public.DialContext(ctx, network, address)
	}, ForceAttemptHTTP2: true, MaxIdleConns: 100, MaxIdleConnsPerHost: 8, MaxConnsPerHost: 16, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second, ExpectContinueTimeout: time.Second}
	return &http.Client{Transport: safeSourceTransport{transport, allowLoopback}, Timeout: time.Minute, CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
		return errors.New("authenticated source redirects are not allowed")
	}}
}
func loopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.Zone() == "" && ip.Unmap().IsLoopback()
}

type safeSourceTransport struct {
	transport     *http.Transport
	allowLoopback bool
}

func (t safeSourceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.User != nil {
		return nil, errors.New("source URL credentials are not allowed")
	}
	if req.URL.Scheme != "https" && (!t.allowLoopback || req.URL.Scheme != "http" || !loopbackHost(req.URL.Hostname())) {
		return nil, errors.New("source endpoints require HTTPS (except explicitly enabled loopback fixtures)")
	}
	return t.transport.RoundTrip(req)
}

func (t safeSourceTransport) CloseIdleConnections() {
	t.transport.CloseIdleConnections()
}
