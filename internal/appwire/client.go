package appwire

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/bluesky-social/jetstream-spaces/protocol"
	"github.com/coder/websocket"
)

// RootURL validates an absolute HTTP or HTTPS root URL without credentials, path, query, or fragment.
func RootURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(raw, "#") || (u.Path != "" && u.Path != "/") || (u.RawPath != "" && u.RawPath != "/") {
		return nil, fmt.Errorf("expected an absolute root http or https URL without credentials, path, query, or fragment")
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return nil, fmt.Errorf("port must be numeric and between 1 and 65535")
		}
	} else if strings.HasSuffix(u.Host, ":") {
		return nil, fmt.Errorf("URL port must not be empty")
	}
	u.Path = ""
	u.RawPath = ""
	return u, nil
}

// ValidateListenAddr validates a TCP host:port listen address and reports whether host is a local address.
func ValidateListenAddr(address string) (local bool, err error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return false, fmt.Errorf("expected a host:port listener address: %w", err)
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return false, fmt.Errorf("port must be numeric and between 0 and 65535")
	}
	return IsLocalHost(host), nil
}

// IsLocalHost reports whether host is localhost or a literal loopback, private, or link-local IP address.
func IsLocalHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || ip.Zone() != "" {
		return false
	}
	ip = ip.Unmap()
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast()
}

// HTTPClient returns a client without environment proxies or redirects.
func HTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          10,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: time.Second,
		},
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return errors.New("app catalogue redirects are not allowed")
		},
		Timeout: timeout,
	}
}

// Run connects to the private broker and reconnects after a disconnect. The
// root URL uses HTTP or HTTPS. The client adds Path and uses WebSocket traffic.
// onConnect must return promptly. Its Caller belongs only to that connection.
// Its optional returned cleanup runs after the connection's handlers stop and
// before the next connection is created.
func Run(ctx context.Context, rootURL, secret string, handler Handler, onConnect func(Caller) func()) error {
	root, err := RootURL(rootURL)
	if err != nil {
		return errors.New("appwire: invalid private broker root URL")
	}
	if !ValidSecret(secret) {
		return errors.New("appwire: broker secret must be a nonempty ASCII token")
	}
	root.Path = protocol.Path
	if root.Scheme == "https" {
		root.Scheme = "wss"
	} else {
		root.Scheme = "ws"
	}
	client := HTTPClient(protocol.RequestTimeout)
	defer client.CloseIdleConnections()
	delay := 250 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		dialCtx, cancelDial := context.WithTimeout(ctx, protocol.RequestTimeout)
		conn, _, dialErr := websocket.Dial(dialCtx, root.String(), &websocket.DialOptions{
			HTTPClient:   client,
			HTTPHeader:   http.Header{"Authorization": []string{"Bearer " + secret}},
			Subprotocols: []string{protocol.Subprotocol},
		})
		cancelDial()
		if dialErr == nil {
			if conn.Subprotocol() != protocol.Subprotocol {
				_ = conn.CloseNow()
			} else {
				started := time.Now()
				connection := NewPeer(ctx, conn, handler)
				connection.Start()
				var cleanup func()
				if onConnect != nil {
					cleanup = onConnect(connection)
				}
				<-connection.done
				if cleanup != nil {
					cleanup()
				}
				if time.Since(started) >= protocol.PingInterval {
					delay = 250 * time.Millisecond
				}
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if delay < 5*time.Second {
			delay *= 2
			if delay > 5*time.Second {
				delay = 5 * time.Second
			}
		}
	}
}
