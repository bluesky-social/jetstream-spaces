package xrpcapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/bluesky-social/jetstream/api/jetstream"
	"github.com/jcalabro/atmos/xrpcserver"
)

const protocolHeader = "Jetstream-Protocol-Version"
const formatHeader = "Jetstream-Format-Version"

func protocolVersion(raw string, present bool, required int) (int, error) {
	version := 1
	if present {
		var err error
		version, err = strconv.Atoi(raw)
		if err != nil || version < 1 || version > 2 {
			return 0, xrpcserver.InvalidRequest("protocolVersion must be 1 or 2")
		}
	}
	if version < required {
		return 0, xrpcserver.InvalidRequest(fmt.Sprintf("this archive requires protocolVersion=%d", required))
	}
	return version, nil
}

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

func withQueryContract(required int, versioned bool, h xrpcserver.Handler, fields ...string) xrpcserver.Handler {
	if versioned {
		fields = append(fields, "protocolVersion")
	}
	return xrpcserver.HandlerFunc(func(ctx context.Context, w http.ResponseWriter, r *xrpcserver.Request) error {
		q, err := validateQuery(r.HTTPReq, fields...)
		if err != nil {
			return err
		}
		if versioned {
			_, present := q["protocolVersion"]
			version, err := protocolVersion(q.Get("protocolVersion"), present, required)
			if err != nil {
				return err
			}
			w.Header().Set(protocolHeader, strconv.Itoa(version))
		}
		return h.ServeXRPC(ctx, w, r)
	})
}

func withPlanContract(required int, h xrpcserver.Handler) xrpcserver.Handler {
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
		version := 1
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
			case "protocolVersion":
				var v int
				if err := json.Unmarshal(value, &v); err != nil {
					return xrpcserver.InvalidRequest("protocolVersion must be 1 or 2")
				}
				version, err = protocolVersion(strconv.Itoa(v), true, required)
				if err != nil {
					return err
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
		if version < required {
			return xrpcserver.InvalidRequest(fmt.Sprintf("this archive requires protocolVersion=%d", required))
		}
		r.HTTPReq.Body = io.NopCloser(bytes.NewReader(body))
		w.Header().Set(protocolHeader, strconv.Itoa(version))
		return h.ServeXRPC(ctx, w, r)
	})
}

func newGetCapabilitiesHandler(required int) xrpcserver.Handler {
	return xrpcserver.Query(func(context.Context, xrpcserver.Params) (*jetstream.JetstreamGetCapabilities_Output, error) {
		return &jetstream.JetstreamGetCapabilities_Output{
			ProtocolVersions: []int64{1, 2}, FormatVersions: []int64{1, 2},
			RequiredProtocolVersion: int64(required), EventKinds: []string{"commit", "identity", "account", "sync", "scope"},
		}, nil
	})
}
