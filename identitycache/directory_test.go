package identitycache

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/stretchr/testify/require"
)

func TestDefaultDirectoryRejectsLoopbackPLC(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	directory := NewDefaultDirectory(1)
	directory.Inner.(*identity.BaseDirectory).PLCURL = server.URL
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := directory.LookupDID(ctx, syntax.DID("did:plc:abcdefghijklmnopqrstuvwx"))
	if !errors.Is(err, identity.ErrDIDResolutionFailed) || hits.Load() != 0 {
		t.Fatalf("default PLC policy: resolution failure=%t destination hits=%d", errors.Is(err, identity.ErrDIDResolutionFailed), hits.Load())
	}
}

//nolint:paralleltest // Only the subprocess launcher is parallel; the child changes environment.
func TestDefaultDirectoryRejectsProxyAndRedirect(t *testing.T) {
	const helper = "JETSTREAM_SPACES_IDENTITYCACHE_POLICY_TEST"
	if os.Getenv(helper) != "1" {
		t.Parallel()

		command := exec.Command(os.Args[0], "-test.run=^TestDefaultDirectoryRejectsProxyAndRedirect$")
		command.Env = append(os.Environ(), helper+"=1")
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("isolated factory policy check failed: %v\n%s", err, output)
		}
		return
	}
	var proxyHits atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer proxy.Close()
	for _, name := range []string{"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"} {
		t.Setenv(name, proxy.URL)
	}
	for _, name := range []string{"NO_PROXY", "no_proxy", "REQUEST_METHOD"} {
		t.Setenv(name, "")
	}
	for _, redirect := range []bool{false, true} {
		name := "direct"
		if redirect {
			name = "redirect"
		}
		t.Run(name, func(t *testing.T) {
			var originHits, targetHits atomic.Int32
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				targetHits.Add(1)
				w.WriteHeader(http.StatusNotFound)
			}))
			defer target.Close()
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				originHits.Add(1)
				if redirect {
					http.Redirect(w, r, target.URL, http.StatusFound)
					return
				}
				_, _ = w.Write([]byte(`{"id":"did:plc:abcdefghijklmnopqrstuvwx"}`))
			}))
			defer origin.Close()
			directory := NewDefaultDirectory(1)
			base := directory.Inner.(*identity.BaseDirectory)
			base.PLCURL = "http://192.0.2.12"
			transport := base.HTTPClient.Transport.(*http.Transport)
			// Map only the origin's documentation address to the fixture. Leave
			// the actual client proxy and redirect policies in place.
			transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
				if address == "192.0.2.12:80" {
					address = origin.Listener.Addr().String()
				}
				return (&net.Dialer{}).DialContext(ctx, network, address)
			}
			defer transport.CloseIdleConnections()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := directory.LookupDID(ctx, syntax.DID("did:plc:abcdefghijklmnopqrstuvwx"))
			if (!redirect && err != nil) || (redirect && !errors.Is(err, identity.ErrDIDResolutionFailed)) || originHits.Load() != 1 || targetHits.Load() != 0 || proxyHits.Load() != 0 {
				t.Fatalf("factory policy: redirect=%t failed=%t origin=%d target=%d proxy=%d", redirect, err != nil, originHits.Load(), targetHits.Load(), proxyHits.Load())
			}
		})
	}
}

func TestDefaultDirectoryDoesNotDialAdvertisedNameservers(t *testing.T) {
	t.Parallel()

	dns, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	var txtQueries, nsQueries, httpAttempts atomic.Int32
	done := make(chan struct{})
	go func() {
		defer close(done)
		packet := make([]byte, 4096)
		for {
			n, address, err := dns.ReadFrom(packet)
			if err != nil {
				return
			}
			if n < 12 {
				continue
			}
			position := 12
			for position < n && packet[position] != 0 {
				position += int(packet[position]) + 1
			}
			if position+5 > n {
				continue
			}
			switch binary.BigEndian.Uint16(packet[position+1 : position+3]) {
			case 16:
				txtQueries.Add(1)
			case 2:
				nsQueries.Add(1)
			}
			response := append([]byte(nil), packet[:n]...)
			response[2], response[3] = 0x81, 0x83 // Recursive NXDOMAIN response.
			_, _ = dns.WriteTo(response, address)
		}
	}()
	defer func() {
		_ = dns.Close()
		<-done
	}()
	directory := NewDefaultDirectory(1)
	base := directory.Inner.(*identity.BaseDirectory)
	base.Resolver = net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "udp", dns.LocalAddr().String())
	}}
	base.HTTPClient.Transport = &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		httpAttempts.Add(1)
		return nil, errors.New("HTTPS fixture unavailable")
	}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err = directory.LookupHandle(ctx, syntax.Handle("writer.example.com"))
	if err == nil || txtQueries.Load() == 0 || nsQueries.Load() != 0 || httpAttempts.Load() == 0 {
		t.Fatalf("handle policy: failed=%t TXT=%d NS=%d HTTPS=%d", err != nil, txtQueries.Load(), nsQueries.Load(), httpAttempts.Load())
	}
}
