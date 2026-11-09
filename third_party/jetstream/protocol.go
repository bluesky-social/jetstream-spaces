package jetstream

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
)

const protocolVersionHeader = "Jetstream-Protocol-Version"
const formatVersionHeader = "Jetstream-Format-Version"

// spacesHTTP validates the fixed Spaces contract only on its archive routes.
func spacesHTTP(hc *http.Client, planPath, segmentPath, blockPath string) *http.Client {
	if hc == nil {
		hc = http.DefaultClient
	}
	copyClient := *hc
	base := hc.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	copyClient.Transport = &spacesTransport{base: base, planPath: planPath, segmentPath: segmentPath, blockPath: blockPath}
	return &copyClient
}

type spacesTransport struct {
	base                             http.RoundTripper
	planPath, segmentPath, blockPath string
}

func (t *spacesTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	path := req.URL.Path
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || (path != t.planPath && path != t.segmentPath && path != t.blockPath) {
		return resp, nil
	}
	if resp.Header.Get(protocolVersionHeader) != "2" {
		_ = resp.Body.Close()
		return nil, &permanentError{err: fmt.Errorf("jetstream: missing or mismatched %s (got %q, selected 2)", protocolVersionHeader, resp.Header.Get(protocolVersionHeader))}
	}
	if path == t.segmentPath || path == t.blockPath {
		format, err := strconv.Atoi(resp.Header.Get(formatVersionHeader))
		if err != nil || format < 1 || format > 2 {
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
