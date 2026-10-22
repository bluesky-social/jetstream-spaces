package spacesync

import (
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
)

// LocalRootURL validates app integration traffic without resolving arbitrary DNS.
func LocalRootURL(raw string) (*url.URL, error) {
	u, err := rootURL(raw)
	if err != nil {
		return nil, err
	}
	if u.ForceQuery || strings.Contains(raw, "#") || (u.RawPath != "" && u.RawPath != "/") {
		return nil, fmt.Errorf("expected a root URL without query, fragment, or encoded path")
	}
	if !isLocalHost(u.Hostname()) {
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
	if !isLocalHost(host) {
		return fmt.Errorf("bind host must be localhost or a literal loopback, private, or link-local IP address")
	}
	return validatePort(port, true)
}

func rootURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, fmt.Errorf("expected an absolute root http or https URL without credentials, query, or fragment")
	}
	u.Path = ""
	return u, nil
}

func isLocalHost(host string) bool {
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
