package jetstreamspaces

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/bluesky-social/jetstream-spaces/internal/appwire"
	"github.com/bluesky-social/jetstream-spaces/protocol"
)

// testAppCaller adapts existing multi-purpose HTTP fixtures to the app RPC contract.
// It is not a production app transport.
type testAppCaller struct {
	root  string
	token string
}

var testAppHTTPClient = appwire.HTTPClient(15 * time.Second)

func (c testAppCaller) Call(ctx context.Context, method string, params, result any) error {
	body, err := json.Marshal(params)
	if err != nil {
		return err
	}
	endpoint, err := url.Parse(c.root)
	if err != nil {
		return err
	}
	endpoint.Path = "/_test/app." + method
	verb := http.MethodPost
	if method == "listManagedSpaces" {
		var input protocol.ListManagedSpacesParams
		if err := json.Unmarshal(body, &input); err != nil {
			return err
		}
		query := endpoint.Query()
		if input.Limit != 0 {
			query.Set("limit", strconv.Itoa(input.Limit))
		}
		if input.Cursor != "" {
			query.Set("cursor", input.Cursor)
		}
		endpoint.RawQuery = query.Encode()
		verb = http.MethodGet
		body = nil
	}
	req, err := http.NewRequestWithContext(ctx, verb, endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	response, err := testAppHTTPClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return &protocol.Error{Code: "Unavailable"}
	}
	defer func() { _ = response.Body.Close() }()
	const limit = 4 << 20
	data, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return &protocol.Error{Code: "Unavailable"}
	}
	if response.StatusCode != http.StatusOK {
		code := "InvalidRequest"
		switch {
		case response.StatusCode == http.StatusBadRequest:
			code = "InvalidRequest"
			var failure struct {
				Error string `json:"error"`
			}
			if json.Unmarshal(data, &failure) == nil && failure.Error != "" {
				code = failure.Error
			}
		case response.StatusCode == http.StatusNotFound || response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500 || response.StatusCode >= 300 && response.StatusCode < 400:
			code = "Unavailable"
		}
		return &protocol.Error{Code: code}
	}
	trimmed := bytes.TrimSpace(data)
	if len(data) > limit || len(trimmed) == 0 || trimmed[0] != '{' || json.Unmarshal(trimmed, result) != nil {
		return ErrInvalidProviderResponse
	}
	return nil
}

func testHTTPAuthorizationSource(root *url.URL, secret string) (AuthorizationSource, error) {
	if root == nil {
		return nil, errors.New("missing fixture root")
	}
	if _, err := appwire.RootURL(root.String()); err != nil {
		return nil, err
	}
	if secret == "" || strings.ContainsAny(secret, "\r\n") {
		return nil, errors.New("invalid fixture secret")
	}
	return NewAuthorizationSource(testAppCaller{root: root.String(), token: secret}), nil
}
