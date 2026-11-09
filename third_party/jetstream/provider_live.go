package jetstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/bluesky-social/jetstream/internal/zstddict"
	"github.com/coder/websocket"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/klauspost/compress/zstd"
)

// wsConn allows transport tests to substitute a socket. Each stream has one reader.
type wsConn interface {
	Read(context.Context) (websocket.MessageType, []byte, error)
	Close(websocket.StatusCode, string) error
	SetReadLimit(int64)
}

type dialFunc func(context.Context, string) (wsConn, error)

// liveTransport captures a provider's fixed live wire contract and transport tuning.
type liveTransport struct {
	host       string
	path       string
	scoped     bool
	httpClient *http.Client
	dial       dialFunc
	mode       recordDecodeMode
	readLimit  int64
}

func (t liveTransport) SubscribeEvents(ctx context.Context, request subscribeRequest) (eventStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	limit := t.readLimit
	if limit <= 0 {
		limit = defaultLiveReadLimit
	}
	var decoder *zstd.Decoder
	var dictID uint32
	if request.ZstdDictionary != nil {
		var err error
		dictID, err = zstddict.ParseID(request.ZstdDictionary)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errInvalidDictionary, err)
		}
		decoder, err = newZstdDecoder(request.ZstdDictionary, limit)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errInvalidDictionary, err)
		}
	}
	rawURL := t.subscribeURL(request, dictID)
	var conn wsConn
	var err error
	if t.dial != nil {
		conn, err = t.dial(ctx, rawURL)
	} else {
		conn, err = dialWebsocket(ctx, rawURL, t.httpClient, t.scoped)
	}
	if err != nil {
		if conn != nil {
			_ = closeLiveSocket(conn)
		}
		if decoder != nil {
			decoder.Close()
		}
		return nil, err
	}
	conn.SetReadLimit(limit)
	return &liveEventStream{conn: conn, decoder: decoder, mode: t.mode, scoped: t.scoped}, nil
}

func (t liveTransport) subscribeURL(request subscribeRequest, dictID uint32) string {
	u, _ := url.Parse(t.host) // factories receive a normalized host
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	}
	u.Path = t.path
	q := url.Values{}
	if !request.FromTip {
		q.Set("cursor", strconv.FormatUint(request.Cursor, 10))
	}
	for _, kind := range request.Kinds {
		q.Add("kinds", string(kind))
	}
	for _, did := range request.DIDs {
		q.Add("dids", did)
	}
	for _, collection := range request.Collections {
		q.Add("collections", collection)
	}
	if request.ZstdDictionary != nil {
		q.Set("zstdDictionary", strconv.FormatUint(uint64(dictID), 10))
	}
	if t.scoped {
		q.Set("protocolVersion", "2")
	}
	if request.Progress {
		q.Set("progress", "true")
	}
	u.RawQuery = q.Encode()
	return u.String()
}

// Closing the socket precedes decoder cleanup, so it never waits on a blocked
// reader. The mutex protects decoder teardown from an in-flight DecodeAll.
type liveEventStream struct {
	conn      wsConn
	mode      recordDecodeMode
	scoped    bool
	mu        sync.Mutex
	decoder   *zstd.Decoder
	closed    bool
	closeOnce sync.Once
	closeErr  error
}

func (s *liveEventStream) Read(ctx context.Context) (Event, *liveInfo, error) {
	if err := ctx.Err(); err != nil {
		return Event{}, nil, err
	}
	typ, data, err := s.conn.Read(ctx)
	if err != nil {
		return Event{}, nil, fmt.Errorf("read: %w", err)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return Event{}, nil, net.ErrClosed
	}
	compressed := s.decoder != nil
	if compressed && typ == websocket.MessageBinary {
		data, err = s.decoder.DecodeAll(data, nil)
	}
	s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Event{}, nil, err
	}
	if err != nil {
		return Event{}, nil, &frameError{err: fmt.Errorf("jetstream: zstd frame decode: %w", err)}
	}
	if (compressed && typ != websocket.MessageBinary) || (!compressed && typ != websocket.MessageText) {
		return Event{}, nil, fmt.Errorf("%w: unexpected websocket message type %d for negotiated compression", errLiveInvalidRequest, typ)
	}
	ev, info, err := decodeLiveFrame(data, s.mode)
	if err := ctx.Err(); err != nil {
		return Event{}, nil, err
	}
	if errors.Is(err, errSkipFrame) {
		return ev, info, err
	}
	var terminal *liveStreamError
	if errors.As(err, &terminal) {
		if terminal.Code == errNameInvalidRequest {
			return Event{}, nil, fmt.Errorf("%w: %s", errLiveInvalidRequest, terminal.Message)
		}
		return Event{}, nil, terminal
	}
	if err != nil {
		return Event{}, nil, &frameError{err: err}
	}
	if !s.scoped && (ev.Space != "" || ev.Kind == KindScope) {
		return Event{}, nil, fmt.Errorf("%w: received scoped event without protocolVersion=2", errLiveInvalidRequest)
	}
	return ev, info, nil
}

func (s *liveEventStream) Close() error {
	s.closeOnce.Do(func() {
		s.closeErr = closeLiveSocket(s.conn)
		s.mu.Lock()
		s.closed = true
		if s.decoder != nil {
			s.decoder.Close()
			s.decoder = nil
		}
		s.mu.Unlock()
	})
	return s.closeErr
}

func closeLiveSocket(conn wsConn) error {
	// A graceful close waits for the peer. Resource cleanup must unblock Read
	// even when that peer no longer responds.
	if immediate, ok := conn.(interface{ CloseNow() error }); ok {
		return immediate.CloseNow()
	}
	return conn.Close(websocket.StatusNormalClosure, "client closing")
}

func newZstdDecoder(dict []byte, readLimit int64) (*zstd.Decoder, error) {
	return zstd.NewReader(nil,
		zstd.WithDecoderDicts(dict),
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxMemory(uint64(readLimit)))
}

const subscribeSubprotocol = "xrpc.v1.json"

func liveDialOptions(hc *http.Client) *websocket.DialOptions {
	return &websocket.DialOptions{
		CompressionMode: websocket.CompressionDisabled,
		HTTPClient:      hc,
		Subprotocols:    []string{subscribeSubprotocol},
	}
}

const (
	errNameCursorTooOld    = "CursorTooOld"
	errNameUnknownZstdDict = "UnknownZstdDictionary"
	errNameInvalidRequest  = "InvalidRequest"
)

// liveHandshakeError retains both the existing classified message and every
// transport/XRPC cause without adding classification text to the error message.
type liveHandshakeError struct {
	causes [3]error
}

func (e *liveHandshakeError) Error() string   { return e.causes[0].Error() }
func (e *liveHandshakeError) Unwrap() []error { return e.causes[:] }

func dialWebsocket(ctx context.Context, rawURL string, hc *http.Client, scoped bool) (wsConn, error) {
	conn, resp, err := websocket.Dial(ctx, rawURL, liveDialOptions(hc))
	if err != nil {
		if resp == nil {
			return nil, err
		}
		xerr := &xrpc.Error{StatusCode: resp.StatusCode}
		if resp.Request != nil && resp.Request.URL != nil {
			xerr.Host = resp.Request.URL.Host
		} else if requested, parseErr := url.Parse(rawURL); parseErr == nil {
			xerr.Host = requested.Host
		}
		var body []byte
		if resp.Body != nil {
			body, _ = io.ReadAll(io.LimitReader(resp.Body, 1024))
			_ = resp.Body.Close()
		}
		var envelope struct {
			Error   string `json:"error"`
			Message string `json:"message"`
		}
		if json.Unmarshal(body, &envelope) == nil && envelope.Error != "" {
			xerr.Name, xerr.Message = envelope.Error, envelope.Message
		} else {
			xerr.Message = strings.TrimSpace(string(body))
		}
		classified := err
		if resp.StatusCode == http.StatusBadRequest {
			var sentinel error
			switch xerr.Name {
			case errNameCursorTooOld:
				sentinel = ErrLiveCursorTooOld
			case errNameUnknownZstdDict:
				sentinel = errLiveDictRejected
			case errNameInvalidRequest:
				sentinel = errLiveInvalidRequest
			}
			if sentinel != nil {
				classified = fmt.Errorf("%w: %s", sentinel, xerr.Message)
				return nil, &liveHandshakeError{causes: [3]error{classified, xerr, err}}
			}
		}
		cause := &liveHandshakeError{causes: [3]error{classified, xerr, err}}
		if !retryableStatus(resp.StatusCode) {
			return nil, &permanentError{err: cause}
		}
		return nil, cause
	}
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if echoed := conn.Subprotocol(); echoed != "" && echoed != subscribeSubprotocol {
		_ = conn.CloseNow()
		return nil, fmt.Errorf("%w: server selected unoffered subprotocol %q", errLiveInvalidRequest, echoed)
	}
	requested, parseErr := url.Parse(rawURL)
	if parseErr == nil && requested.Query().Get("progress") == "true" && (resp == nil || resp.Header.Get("Jetstream-Progress") != "true") {
		_ = conn.CloseNow()
		return nil, fmt.Errorf("%w: source did not acknowledge ordered progress", errLiveInvalidRequest)
	}
	if scoped && (resp == nil || resp.Header.Get(protocolVersionHeader) != "2") {
		_ = conn.CloseNow()
		got := ""
		if resp != nil {
			got = resp.Header.Get(protocolVersionHeader)
		}
		return nil, &permanentError{err: fmt.Errorf("jetstream: missing or mismatched %s (got %q, selected 2)", protocolVersionHeader, got)}
	}
	return conn, nil
}
