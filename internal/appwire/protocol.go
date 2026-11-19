package appwire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"unicode/utf8"

	"github.com/bluesky-social/jetstream-spaces/protocol"
)

// Caller sends a request on one connection. Requests are never replayed.
type Caller interface {
	Call(context.Context, string, any, any) error
}

// Handler handles one request. A successful respond call writes the response
// before it returns. Handlers must return when their context is canceled.
type Handler func(context.Context, string, json.RawMessage, func(any) error) error

// ValidSecret reports whether a secret is a nonempty ASCII bearer token.
func ValidSecret(secret string) bool {
	if secret == "" {
		return false
	}
	for i := range len(secret) {
		if secret[i] <= ' ' || secret[i] >= 127 {
			return false
		}
	}
	return true
}

func handlerCode(err error) string {
	var remote *protocol.Error
	if errors.As(err, &remote) && remote != nil {
		return remote.Error()
	}
	return protocol.CodeInternalServerError
}

func unavailable() error { return &protocol.Error{Code: protocol.CodeUnavailable} }

// Decode reads one JSON object and rejects null, duplicate, or unknown fields and trailing values.
func Decode(raw []byte, dst any) error {
	if !isObject(raw) || !utf8.Valid(raw) {
		return &protocol.Error{Code: protocol.CodeInvalidRequest}
	}
	if err := uniqueJSON(raw); err != nil {
		return &protocol.Error{Code: protocol.CodeInvalidRequest}
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return &protocol.Error{Code: protocol.CodeInvalidRequest}
	}
	return nil
}

// The token pass detects duplicates at every depth, including inside arrays.
func uniqueJSON(raw []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := uniqueValue(decoder); err != nil {
		return err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return errors.New("appwire: extra JSON value")
	}
	return nil
}

func uniqueValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	switch token {
	case nil:
		return errors.New("appwire: null JSON value")
	case json.Delim('{'):
		keys := make(map[string]struct{})
		for decoder.More() {
			key, err := decoder.Token()
			if err != nil {
				return err
			}
			name, ok := key.(string)
			if !ok {
				return errors.New("appwire: invalid JSON key")
			}
			if _, exists := keys[name]; exists {
				return errors.New("appwire: duplicate JSON key")
			}
			keys[name] = struct{}{}
			if err := uniqueValue(decoder); err != nil {
				return err
			}
		}
		_, err = decoder.Token()
		return err
	case json.Delim('['):
		for decoder.More() {
			if err := uniqueValue(decoder); err != nil {
				return err
			}
		}
		_, err = decoder.Token()
		return err
	}
	return nil
}

func isObject(raw []byte) bool {
	raw = bytes.TrimSpace(raw)
	return len(raw) >= 2 && raw[0] == '{' && raw[len(raw)-1] == '}'
}

type envelope struct {
	id     uint64
	method string
	params json.RawMessage
	result json.RawMessage
	code   string
}

// Decode fields separately so duplicate keys cannot hide invalid envelopes.
func parseEnvelope(raw []byte) (envelope, error) {
	var message envelope
	invalid := &protocol.Error{Code: protocol.CodeInvalidRequest}
	if !utf8.Valid(raw) {
		return message, invalid
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	first, err := decoder.Token()
	if err != nil || first != json.Delim('{') {
		return message, invalid
	}
	fields := make(map[string]json.RawMessage, 5)
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return message, invalid
		}
		key, ok := token.(string)
		if !ok {
			return message, invalid
		}
		switch key {
		case "id", "method", "params", "result", "error":
		default:
			return message, invalid
		}
		if _, exists := fields[key]; exists {
			return message, invalid
		}
		var value json.RawMessage
		if decoder.Decode(&value) != nil {
			return message, invalid
		}
		fields[key] = value
	}
	if end, err := decoder.Token(); err != nil || end != json.Delim('}') {
		return message, invalid
	}
	if decoder.Decode(new(any)) != io.EOF {
		return message, invalid
	}
	var id string
	if json.Unmarshal(fields["id"], &id) != nil || len(id) == 0 || id[0] < '1' || id[0] > '9' {
		return message, invalid
	}
	for i := 1; i < len(id); i++ {
		if id[i] < '0' || id[i] > '9' {
			return message, invalid
		}
	}
	message.id, err = strconv.ParseUint(id, 10, 64)
	if err != nil {
		return message, invalid
	}
	_, request := fields["method"]
	_, result := fields["result"]
	_, remoteError := fields["error"]
	switch {
	case request && !result && !remoteError && len(fields) == 3:
		if json.Unmarshal(fields["method"], &message.method) != nil || message.method == "" || !isObject(fields["params"]) {
			return message, invalid
		}
		message.params = fields["params"]
	case result && !request && !remoteError && len(fields) == 2:
		if !isObject(fields["result"]) {
			return message, invalid
		}
		message.result = fields["result"]
	case remoteError && !request && !result && len(fields) == 2:
		if json.Unmarshal(fields["error"], &message.code) != nil || !protocol.IsErrorCode(message.code) {
			return message, invalid
		}
	default:
		return message, invalid
	}
	return message, nil
}
