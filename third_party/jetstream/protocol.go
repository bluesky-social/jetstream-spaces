package jetstream

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	api "github.com/bluesky-social/jetstream/api/jetstream"
	"github.com/bluesky-social/jetstream/internal/endpoint"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/gt"
)

const protocolVersionHeader = "Jetstream-Protocol-Version"
const formatVersionHeader = "Jetstream-Format-Version"

// A zero version selects logical version 1 without protocolVersion fields:
// definitive legacy discovery, or an explicitly allowed pre-discovery live feed.
type negotiatedProtocol struct {
	version   int
	formats   uint8
	kinds     map[Kind]bool
	endpoints endpoint.Family
}

func negotiateProtocol(ctx context.Context, xc *xrpc.Client) (negotiatedProtocol, error) {
	discovery := &xrpc.Client{Host: xc.Host, HTTPClient: xc.HTTPClient, UserAgent: xc.UserAgent,
		Retry: gt.Some(xrpc.RetryPolicy{MaxAttempts: gt.Some(1)})}
	caps, err := api.JetstreamGetCapabilities(ctx, discovery)
	if err != nil {
		var rpcErr *xrpc.Error
		if errors.As(err, &rpcErr) && (rpcErr.StatusCode == 400 || rpcErr.StatusCode == 404 || rpcErr.StatusCode == 501) {
			switch rpcErr.Name {
			case "MethodNotImplemented", "MethodNotFound", "UnknownMethod":
				return negotiatedProtocol{formats: 1 << 1}, nil
			}
		}
		return negotiatedProtocol{}, fmt.Errorf("jetstream: getCapabilities: %w", err)
	}
	if caps.RequiredProtocolVersion < 1 || len(caps.ProtocolVersions) == 0 || len(caps.FormatVersions) == 0 || len(caps.EventKinds) == 0 {
		return negotiatedProtocol{}, errors.New("jetstream: malformed capabilities: missing required versions or event kinds")
	}
	var selected int64
	for _, v := range caps.ProtocolVersions {
		if v < 1 {
			return negotiatedProtocol{}, errors.New("jetstream: malformed protocolVersions")
		}
		if v <= 2 && v >= caps.RequiredProtocolVersion && v > selected {
			selected = v
		}
	}
	if selected == 0 {
		return negotiatedProtocol{}, fmt.Errorf("jetstream: no supported protocol meets requiredProtocolVersion=%d", caps.RequiredProtocolVersion)
	}
	p := negotiatedProtocol{version: int(selected), kinds: make(map[Kind]bool, len(caps.EventKinds))}
	for _, v := range caps.FormatVersions {
		if v < 1 {
			return negotiatedProtocol{}, errors.New("jetstream: malformed formatVersions")
		}
		if v <= 2 {
			p.formats |= 1 << uint(v)
		}
	}
	if p.formats == 0 {
		return negotiatedProtocol{}, errors.New("jetstream: no supported archive format")
	}
	for _, kind := range caps.EventKinds {
		p.kinds[Kind(kind)] = true
	}
	if p.version == 2 && !p.kinds[KindScope] {
		return negotiatedProtocol{}, errors.New("jetstream: protocol 2 capabilities missing scope events")
	}
	return p, nil
}

func (e *replayEngine) negotiate(ctx context.Context) error {
	if e.negotiated {
		return nil
	}
	p := negotiatedProtocol{version: 2, formats: (1 << 1) | (1 << 2), endpoints: e.cfg.Endpoints}
	if e.cfg.Endpoints == endpoint.Public {
		var err error
		p, err = negotiateProtocol(ctx, e.cfg.publicClient())
		if err != nil {
			var rpcErr *xrpc.Error
			if !e.cfg.LegacyLiveFallback || !errors.As(err, &rpcErr) || rpcErr.StatusCode != http.StatusNotFound || rpcErr.Name != "" {
				return err
			}
			p = negotiatedProtocol{formats: 1 << 1}
		}
	}
	for _, kind := range e.cfg.Request.Kinds {
		if p.version == 0 && kind == KindScope || p.kinds != nil && !p.kinds[kind] {
			return fmt.Errorf("jetstream: server does not support selected event kind %q", kind)
		}
	}
	e.protocol = p
	e.negotiated = true
	e.planner.protocolVersion = p.version
	e.planner.formats = p.formats
	if p.version != 0 {
		bulk := e.cfg.bulkClient()
		e.cfg.XRPC = versionedXRPC(e.cfg.XRPC, p)
		e.cfg.BulkXRPC = versionedXRPC(bulk, p)
		e.planner.xc = e.cfg.XRPC
		e.cfg.LiveHTTPClient = versionedHTTP(e.cfg.LiveHTTPClient, p)
	}
	return nil
}

func versionedXRPC(xc *xrpc.Client, p negotiatedProtocol) *xrpc.Client {
	copyClient := &xrpc.Client{Host: xc.Host, UserAgent: xc.UserAgent, Retry: xc.Retry,
		HTTPClient: gt.Some(versionedHTTP(xc.HTTPClient.ValOr(nil), p))}
	if auth := xc.Auth(); auth != nil {
		copyClient.SetAuth(auth)
	}
	return copyClient
}

func versionedHTTP(hc *http.Client, p negotiatedProtocol) *http.Client {
	if hc == nil {
		hc = http.DefaultClient
	}
	copyClient := *hc
	transport := hc.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	copyClient.Transport = &protocolTransport{base: transport, protocol: p}
	return &copyClient
}

type protocolTransport struct {
	base     http.RoundTripper
	protocol negotiatedProtocol
}

func (t *protocolTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if (resp.StatusCode < 200 || resp.StatusCode >= 300) && resp.StatusCode != http.StatusSwitchingProtocols {
		return resp, nil
	}
	family := t.protocol.endpoints
	path := req.URL.Path
	if path != family.Path(endpoint.SubscribeEvents) && path != family.Path(endpoint.PlanSnapshot) && path != family.Path(endpoint.ListSegments) && path != family.Path(endpoint.GetSegment) && path != family.Path(endpoint.GetBlock) {
		return resp, nil
	}
	version, err := strconv.Atoi(resp.Header.Get(protocolVersionHeader))
	if err != nil || version != t.protocol.version {
		_ = resp.Body.Close()
		return nil, &permanentError{err: fmt.Errorf("jetstream: missing or mismatched %s (got %q, selected %d)", protocolVersionHeader, resp.Header.Get(protocolVersionHeader), t.protocol.version)}
	}
	if path == family.Path(endpoint.GetSegment) || path == family.Path(endpoint.GetBlock) {
		format, err := strconv.Atoi(resp.Header.Get(formatVersionHeader))
		if err != nil || format < 1 || format > 2 || t.protocol.formats&(1<<uint(format)) == 0 || version < format {
			_ = resp.Body.Close()
			return nil, &permanentError{err: fmt.Errorf("jetstream: unsupported or missing %s %q", formatVersionHeader, resp.Header.Get(formatVersionHeader))}
		}
		if expected, ok := req.Context().Value(expectedFormatKey{}).(uint16); ok && int(expected) != format {
			_ = resp.Body.Close()
			return nil, &permanentError{err: fmt.Errorf("jetstream: artifact formatVersion header %d does not match plan %d", format, expected)}
		}
	}
	return resp, nil
}

type expectedFormatKey struct{}

func withExpectedFormat(ctx context.Context, version uint16) context.Context {
	if version == 0 {
		return ctx
	}
	return context.WithValue(ctx, expectedFormatKey{}, version)
}
