package xrpcapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"

	"github.com/jcalabro/atmos/xrpcserver"
)

const formatHeader = "Jetstream-Format-Version"

func validateQuery(r *http.Request, allowed ...string) (url.Values, error) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, xrpcserver.InvalidRequest("invalid query string")
	}
	for name, values := range q {
		known := false
		for _, field := range allowed {
			if field == name {
				known = true
				break
			}
		}
		if !known {
			return nil, xrpcserver.InvalidRequest("unsupported query parameter: " + name)
		}
		if len(values) != 1 || values[0] == "" {
			return nil, xrpcserver.InvalidRequest(name + " must be one nonempty value")
		}
	}
	return q, nil
}

func withQueryContract(h xrpcserver.Handler, fields ...string) xrpcserver.Handler {
	return xrpcserver.HandlerFunc(func(ctx context.Context, w http.ResponseWriter, r *xrpcserver.Request) error {
		if _, err := validateQuery(r.HTTPReq, fields...); err != nil {
			return err
		}
		return h.ServeXRPC(ctx, w, r)
	})
}

func withPlanContract(h xrpcserver.Handler) xrpcserver.Handler {
	return xrpcserver.HandlerFunc(func(ctx context.Context, w http.ResponseWriter, r *xrpcserver.Request) error {
		if _, err := validateQuery(r.HTTPReq); err != nil {
			return err
		}
		body, err := io.ReadAll(io.LimitReader(r.HTTPReq.Body, (2<<20)+1))
		if err != nil || len(body) > 2<<20 {
			return xrpcserver.InvalidRequest("invalid or oversized request body")
		}
		// The generated types deliberately preserve unknown fields. Validate the
		// request object before decoding them, without constraining record payloads.
		dec := json.NewDecoder(bytes.NewReader(body))
		token, err := dec.Token()
		if err != nil || token != json.Delim('{') {
			return xrpcserver.InvalidRequest("request body must be an object")
		}
		seen := make(map[string]bool, 7)
		for dec.More() {
			token, err := dec.Token()
			if err != nil {
				return xrpcserver.InvalidRequest("invalid request body")
			}
			name, ok := token.(string)
			if !ok || seen[name] {
				return xrpcserver.InvalidRequest("duplicate or invalid request field")
			}
			seen[name] = true
			var value json.RawMessage
			if err := dec.Decode(&value); err != nil {
				return xrpcserver.InvalidRequest("invalid request body")
			}
			switch name {
			case "kinds", "dids", "collections", "afterSeq", "beforeSeq":
				if bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
					return xrpcserver.InvalidRequest(name + " must not be null")
				}
			case "$type":
				var typ string
				if err := json.Unmarshal(value, &typ); err != nil || (typ != "network.bsky.jetstream.planSnapshot" && typ != "network.bsky.jetstream.planSnapshot#input") {
					return xrpcserver.InvalidRequest("unsupported request $type")
				}
			default:
				return xrpcserver.InvalidRequest("unsupported request field: " + name)
			}
		}
		if _, err := dec.Token(); err != nil {
			return xrpcserver.InvalidRequest("invalid request body")
		}
		if _, err := dec.Token(); err != io.EOF {
			return xrpcserver.InvalidRequest("trailing request data")
		}
		r.HTTPReq.Body = io.NopCloser(bytes.NewReader(body))
		return h.ServeXRPC(ctx, w, r)
	})
}
