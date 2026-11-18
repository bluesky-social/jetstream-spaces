// Package protocol defines the public jetstream-spaces app WebSocket contract.
// It contains messages, method names, error codes, and connection limits, with
// no client, server, or synchronization logic. The language-independent contract
// is documented in docs/APP_WEBSOCKET_PROTOCOL.md in this repository.
package protocol

import (
	"encoding/json"
	"time"
)

const (
	Path            = "/app"
	Subprotocol     = "jetstreamspaces.app.v1"
	MaxMessageBytes = 4 << 20
	MaxOperations   = 256
	RequestTimeout  = 12 * time.Second
	PingInterval    = 20 * time.Second
	PongTimeout     = 10 * time.Second
)

const (
	MethodListManagedSpaces    = "listManagedSpaces"
	MethodGetAuthorization     = "getAuthorization"
	MethodNotifySpaceAvailable = "notifySpaceAvailable"
)

const (
	CodeInvalidRequest      = "InvalidRequest"
	CodeMethodNotFound      = "MethodNotFound"
	CodeInternalServerError = "InternalServerError"
	CodeUnavailable         = "Unavailable"
	CodeSpaceNotManaged     = "SpaceNotManaged"
	CodeNoEligibleGrant     = "NoEligibleGrant"
	CodeInsufficientScope   = "InsufficientScope"
)

// Request is one call. ID is a strictly increasing nonzero decimal uint64 string.
// Params must contain one JSON object. Each connection has two independent ID
// sequences, one for requests from each endpoint.
type Request struct {
	ID     string          `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

// SuccessResponse completes the matching outgoing call. Result is a JSON object.
type SuccessResponse struct {
	ID     string          `json:"id"`
	Result json.RawMessage `json:"result"`
}

// ErrorResponse completes the matching outgoing call with a defined error code.
// Error contains a code only, never an upstream error message or credentials.
type ErrorResponse struct {
	ID    string `json:"id"`
	Error string `json:"error"`
}

// Error reports a protocol failure to a Go caller. Unknown codes are sanitized.
// Use errors.As to inspect Code. ErrorResponse is the corresponding wire shape.
type Error struct {
	Code string
}

func (e *Error) Error() string {
	if e == nil || !IsErrorCode(e.Code) {
		return CodeInternalServerError
	}
	return e.Code
}

// IsErrorCode reports whether code belongs to this version of the protocol.
func IsErrorCode(code string) bool {
	switch code {
	case CodeInvalidRequest, CodeMethodNotFound, CodeInternalServerError,
		CodeUnavailable, CodeSpaceNotManaged, CodeNoEligibleGrant, CodeInsufficientScope:
		return true
	default:
		return false
	}
}
