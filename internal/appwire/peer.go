package appwire

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/bluesky-social/jetstream-spaces/protocol"
	"github.com/coder/websocket"
)

type reply struct {
	result json.RawMessage
	err    error
}

type outbound struct {
	ctx    context.Context
	method string
	params json.RawMessage
	reply  chan reply
	// The peer mutex protects id and retired.
	id      uint64
	retired bool
}

type writeTask struct {
	request *outbound
	ctx     context.Context
	data    []byte
	done    chan error
	cancel  context.CancelFunc
}

// Peer carries requests and replies on one WebSocket connection.
type Peer struct {
	conn       *websocket.Conn
	handler    Handler
	ctx        context.Context
	cancel     context.CancelFunc
	stopOnce   sync.Once
	done       chan struct{}
	writerDone chan struct{}
	pingDone   chan struct{}
	writes     chan writeTask
	outgoing   chan struct{}
	incoming   chan struct{}
	handlers   sync.WaitGroup

	mu          sync.Mutex
	lastSent    uint64
	pending     map[uint64]*outbound
	lastInbound uint64 // Only the reader accesses this field.
}

// NewPeer constructs a peer. Call Start exactly once before sending requests.
func NewPeer(ctx context.Context, conn *websocket.Conn, handler Handler) *Peer {
	ctx, cancel := context.WithCancel(ctx)
	conn.SetReadLimit(protocol.MaxMessageBytes)
	return &Peer{
		conn: conn, handler: handler, ctx: ctx, cancel: cancel,
		done: make(chan struct{}), writerDone: make(chan struct{}), pingDone: make(chan struct{}),
		writes:   make(chan writeTask, 2*protocol.MaxOperations),
		outgoing: make(chan struct{}, protocol.MaxOperations), incoming: make(chan struct{}, protocol.MaxOperations),
		pending: make(map[uint64]*outbound),
	}
}

// Start starts the reader, writer, and heartbeat for this connection.
func (p *Peer) Start() {
	go func() {
		defer close(p.done)
		go p.writeLoop()
		go p.pingLoop()
		p.readLoop()
		p.Close()
		<-p.writerDone
		<-p.pingDone
		p.handlers.Wait()
	}()
}

// Close cancels operations and closes the socket. Done waits for full shutdown.
func (p *Peer) Close() {
	p.stopOnce.Do(func() {
		p.cancel()
		_ = p.conn.CloseNow()
		p.mu.Lock()
		clear(p.pending)
		p.mu.Unlock()
	})
}

// Done closes after the peer's transport goroutines and handlers stop.
func (p *Peer) Done() <-chan struct{} { return p.done }

// Closed reports whether the connection is canceled.
func (p *Peer) Closed() bool { return p.ctx.Err() != nil }

func (p *Peer) Call(ctx context.Context, method string, params any, result any) error {
	ctx, cancel := context.WithTimeout(ctx, protocol.RequestTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.ctx.Err() != nil {
		return unavailable()
	}
	select {
	case p.outgoing <- struct{}{}:
		defer func() { <-p.outgoing }()
	default:
		return unavailable()
	}
	encoded, err := json.Marshal(params)
	if err != nil || !isObject(encoded) || method == "" {
		return &protocol.Error{Code: protocol.CodeInvalidRequest}
	}
	if len(encoded) > protocol.MaxMessageBytes {
		return &protocol.Error{Code: protocol.CodeInvalidRequest}
	}
	request := &outbound{ctx: ctx, method: method, params: encoded, reply: make(chan reply, 1)}
	defer func() {
		p.mu.Lock()
		request.retired = true
		delete(p.pending, request.id)
		p.mu.Unlock()
	}()
	select {
	case <-p.ctx.Done():
		return unavailable()
	case p.writes <- writeTask{request: request}:
	default:
		return unavailable()
	}
	select {
	case response := <-request.reply:
		if err := ctx.Err(); err != nil {
			return err
		}
		if response.err != nil {
			return response.err
		}
		if result == nil {
			return nil
		}
		if err := json.Unmarshal(response.result, result); err != nil {
			return err
		}
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	case <-p.ctx.Done():
		return unavailable()
	}
}

func (p *Peer) writeLoop() {
	defer close(p.writerDone)
	defer func() {
		for {
			select {
			case task := <-p.writes:
				if task.cancel != nil {
					task.cancel()
				}
			default:
				return
			}
		}
	}()
	for {
		select {
		case <-p.ctx.Done():
			return
		case task := <-p.writes:
			if p.ctx.Err() != nil {
				if task.cancel != nil {
					task.cancel()
				}
				return
			}
			if task.request != nil {
				if !p.writeRequest(task.request) {
					return
				}
				continue
			}
			err := task.ctx.Err()
			started := err == nil
			if started {
				err = p.conn.Write(task.ctx, websocket.MessageText, task.data)
			}
			if task.cancel != nil {
				task.cancel()
			}
			if task.done != nil {
				task.done <- err
			}
			if err != nil && started {
				p.Close()
				return
			}
		}
	}
}

func (p *Peer) writeRequest(request *outbound) bool {
	p.mu.Lock()
	if request.retired || request.ctx.Err() != nil {
		p.mu.Unlock()
		return true
	}
	if p.lastSent == math.MaxUint64 {
		p.mu.Unlock()
		p.Close()
		return false
	}
	id := p.lastSent + 1
	data, err := json.Marshal(protocol.Request{ID: strconv.FormatUint(id, 10), Method: request.method, Params: request.params})
	if err != nil || len(data) > protocol.MaxMessageBytes {
		p.mu.Unlock()
		request.reply <- reply{err: &protocol.Error{Code: protocol.CodeInvalidRequest}}
		return true
	}
	p.lastSent = id
	request.id = id
	p.pending[id] = request
	p.mu.Unlock()

	// A short caller deadline must not cancel the shared socket. The caller can
	// stop waiting, but an in-progress write has its own bounded deadline.
	ctx, cancel := context.WithTimeout(p.ctx, protocol.RequestTimeout)
	err = p.conn.Write(ctx, websocket.MessageText, data)
	cancel()
	if err != nil {
		p.Close()
		return false
	}
	return true
}

// sendReply waits for the physical write, even if the request expires. This
// keeps a backend policy guard held until no response can still be written.
func (p *Peer) sendReply(ctx context.Context, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(data) > protocol.MaxMessageBytes {
		return &protocol.Error{Code: protocol.CodeInternalServerError}
	}
	task := writeTask{ctx: ctx, data: data, done: make(chan error, 1)}
	select {
	case <-p.ctx.Done():
		return unavailable()
	case p.writes <- task:
	default:
		return unavailable()
	}
	select {
	case err := <-task.done:
		return err
	case <-p.writerDone:
		return unavailable()
	}
}

func (p *Peer) pingLoop() {
	defer close(p.pingDone)
	ticker := time.NewTicker(protocol.PingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(p.ctx, protocol.PongTimeout)
			err := p.conn.Ping(ctx)
			cancel()
			if err != nil {
				p.Close()
				return
			}
		}
	}
}

func (p *Peer) readLoop() {
	for {
		typ, data, err := p.conn.Read(p.ctx)
		if err != nil {
			return
		}
		if typ != websocket.MessageText {
			_ = p.conn.Close(websocket.StatusUnsupportedData, "text messages required")
			return
		}
		message, err := parseEnvelope(data)
		if err != nil {
			_ = p.conn.Close(websocket.StatusProtocolError, "invalid app message")
			return
		}
		if message.method == "" {
			p.mu.Lock()
			if message.id > p.lastSent {
				p.mu.Unlock()
				_ = p.conn.Close(websocket.StatusProtocolError, "unsent response ID")
				return
			}
			request := p.pending[message.id]
			delete(p.pending, message.id)
			p.mu.Unlock()
			if request != nil {
				response := reply{result: message.result}
				if message.code != "" {
					response.err = &protocol.Error{Code: message.code}
				}
				request.reply <- response
			}
			continue
		}
		if message.id <= p.lastInbound {
			_ = p.conn.Close(websocket.StatusProtocolError, "reused request ID")
			return
		}
		p.lastInbound = message.id
		select {
		case p.incoming <- struct{}{}:
			p.handlers.Go(func() { p.handle(message) })
		default:
			// Do not block the reader or launch a goroutine for a rejected call.
			data, _ := json.Marshal(protocol.ErrorResponse{ID: strconv.FormatUint(message.id, 10), Error: protocol.CodeUnavailable})
			ctx, cancel := context.WithTimeout(p.ctx, protocol.RequestTimeout)
			task := writeTask{ctx: ctx, data: data, cancel: cancel}
			select {
			case p.writes <- task:
			default:
				cancel()
				_ = p.conn.Close(websocket.StatusTryAgainLater, "request limit reached")
				return
			}
		}
	}
}

func (p *Peer) handle(message envelope) {
	defer func() { <-p.incoming }()
	ctx, cancel := context.WithTimeout(p.ctx, protocol.RequestTimeout)
	defer cancel()
	var mu sync.Mutex
	active, responded := true, false
	respond := func(value any) error {
		mu.Lock()
		defer mu.Unlock()
		if !active || responded {
			return errors.New("appwire: response is no longer available")
		}
		encoded, err := json.Marshal(value)
		if err != nil || !isObject(encoded) {
			return &protocol.Error{Code: protocol.CodeInternalServerError}
		}
		data, err := json.Marshal(protocol.SuccessResponse{ID: strconv.FormatUint(message.id, 10), Result: encoded})
		if err != nil || len(data) > protocol.MaxMessageBytes {
			return &protocol.Error{Code: protocol.CodeInternalServerError}
		}
		responded = true
		return p.sendReply(ctx, data)
	}
	var err error
	if p.handler == nil {
		err = &protocol.Error{Code: protocol.CodeMethodNotFound}
	} else {
		err = invokeHandler(p.handler, ctx, message.method, message.params, respond)
	}
	mu.Lock()
	defer mu.Unlock()
	active = false
	if responded {
		return
	}
	data, _ := json.Marshal(protocol.ErrorResponse{ID: strconv.FormatUint(message.id, 10), Error: handlerCode(err)})
	_ = p.sendReply(ctx, data)
}

func invokeHandler(handler Handler, ctx context.Context, method string, params json.RawMessage, respond func(any) error) (err error) {
	defer func() {
		if recover() != nil {
			err = &protocol.Error{Code: protocol.CodeInternalServerError}
		}
	}()
	return handler(ctx, method, params, respond)
}
