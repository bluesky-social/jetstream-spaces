// Package localnet provides the private network policy for app integration traffic.
package localnet

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// LocalRootURL validates app integration traffic without resolving arbitrary DNS.
func LocalRootURL(raw string) (*url.URL, error) {
	u, err := RootURL(raw)
	if err != nil {
		return nil, err
	}
	if u.ForceQuery || strings.Contains(raw, "#") || (u.RawPath != "" && u.RawPath != "/") {
		return nil, fmt.Errorf("expected a root URL without query, fragment, or encoded path")
	}
	if !IsLocalHost(u.Hostname()) {
		return nil, fmt.Errorf("host must be localhost or a literal loopback, private, or link-local IP address")
	}
	if u.Scheme == "http" && !isLoopbackHost(u.Hostname()) {
		return nil, fmt.Errorf("plain HTTP app URLs require localhost or a literal loopback IP address")
	}
	if port := u.Port(); port != "" {
		if err := validatePort(port, false); err != nil {
			return nil, err
		}
	} else if strings.HasSuffix(u.Host, ":") {
		return nil, fmt.Errorf("URL port must not be empty")
	}
	return u, nil
}

// ValidateLocalListen refuses public and unspecified listener bindings.
func ValidateLocalListen(address string) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("expected a local host:port listener address: %w", err)
	}
	if !IsLocalHost(host) {
		return fmt.Errorf("bind host must be localhost or a literal loopback, private, or link-local IP address")
	}
	return validatePort(port, true)
}

// RootURL validates an absolute HTTP or HTTPS root URL.
func RootURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, fmt.Errorf("expected an absolute root http or https URL without credentials, query, or fragment")
	}
	u.Path = ""
	return u, nil
}

// IsLocalHost reports whether host is localhost or a literal local IP address.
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

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.Zone() == "" && ip.Unmap().IsLoopback()
}

func validatePort(raw string, allowZero bool) error {
	port, err := strconv.ParseUint(raw, 10, 16)
	if err != nil || (port == 0 && !allowZero) {
		minimum := 1
		if allowZero {
			minimum = 0
		}
		return fmt.Errorf("port must be numeric and between %d and 65535", minimum)
	}
	return nil
}

// HTTPClient returns a private-network client without environment proxies or redirects.
func HTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Transport: &http.Transport{DialContext: (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second, Control: func(network, address string, _ syscall.RawConn) error {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return err
			}
			if (network != "tcp4" && network != "tcp6") || !IsLocalHost(host) {
				return errors.New("app catalogue resolved outside the allowed local network")
			}
			return nil
		}}).DialContext, ForceAttemptHTTP2: true, MaxIdleConns: 10, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second, ExpectContinueTimeout: time.Second},
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return errors.New("app catalogue redirects are not allowed")
		}, Timeout: timeout,
	}
}
