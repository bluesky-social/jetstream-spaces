// This fixture serves a real Spaces archive and live stream to the TypeScript
// stream client: the daemon's own embedded Jetstream runtime
// (jetstream/archive, the one jetstreamspaces feeds), with segments
// sealed every few events so the archive endpoints have data to plan and
// download. It writes a known history through the runtime's sink, then
// appends a live batch when asked ("live" on stdin). It reports what it wrote
// as one JSON object per line on stdout.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
)

const (
	owner = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
	alice = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"
	bob   = "did:plc:cccccccccccccccccccccccc"
	carol = "did:plc:dddddddddddddddddddddddd"

	boardA = "at://" + owner + "/space/com.example.board/one"
	boardB = "at://" + owner + "/space/com.example.board/two"
	boardC = "at://" + owner + "/space/com.example.board/three"
	forum  = "at://" + owner + "/space/com.example.forum/one"

	rev     = "3l3qo2vutsw2b"
	note    = "com.example.note"
	perSeal = 4 // events per block; every full block seals a segment
)

// upstream hands the runtime's steady-state sink to main.
type upstream struct{ sinks chan *archive.Sink }

func (u *upstream) Start(context.Context, *archive.State) error    { return nil }
func (u *upstream) Bootstrap(context.Context, *archive.Sink) error { return nil }
func (u *upstream) CatchUp(context.Context, *archive.Sink) error   { return nil }
func (u *upstream) Close() error                                   { return nil }
func (u *upstream) Run(ctx context.Context, s *archive.Sink) error {
	select {
	case u.sinks <- s:
	case <-ctx.Done():
	}
	<-ctx.Done()
	return ctx.Err()
}

type written struct {
	Label string `json:"label"`
	Seq   uint64 `json:"seq"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	encoder := json.NewEncoder(os.Stdout)
	write := func(value any) { _ = encoder.Encode(value) }
	fail := func(step string, err error) {
		write(map[string]string{"kind": "failure", "step": step, "error": err.Error()})
		os.Exit(1)
	}

	dir, err := os.MkdirTemp("", "jetstream-spaces-stream-")
	if err != nil {
		fail("tempdir", err)
	}
	defer os.RemoveAll(dir)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fail("listen", err)
	}
	u := &upstream{sinks: make(chan *archive.Sink, 1)}
	runtime, err := archive.New(archive.Config{
		DataDir:           dir,
		Listener:          listener,
		Upstream:          u,
		LogOutput:         io.Discard,
		MaxEventsPerBlock: perSeal,
		MaxSegmentBytes:   1,
		ShutdownTimeout:   5 * time.Second,
	})
	if err != nil {
		fail("runtime", err)
	}
	done := make(chan error, 1)
	go func() { done <- runtime.Run(ctx) }()
	var sink *archive.Sink
	select {
	case sink = <-u.sinks:
	case err := <-done:
		fail("run", err)
	}
	if err := runtime.WaitReady(ctx); err != nil {
		fail("ready", err)
	}
	root := "http://" + listener.Addr().String()

	apply := func(batch []labeled) []written {
		out := make([]written, 0, len(batch))
		for _, ev := range batch {
			seq, err := sink.Apply(ctx, rows(ev.event), nil)
			if err != nil {
				fail("apply "+ev.label, err)
			}
			out = append(out, written{Label: ev.label, Seq: seq})
		}
		return out
	}

	sealed := apply(history())
	tip := sealed[len(sealed)-1].Seq
	if err := waitSealed(ctx, root, tip); err != nil {
		fail("seal", err)
	}
	write(map[string]any{"kind": "ready", "root": root, "events": sealed, "sealedTip": tip})

	commands := bufio.NewScanner(os.Stdin)
	for commands.Scan() {
		switch commands.Text() {
		case "live":
			write(map[string]any{"kind": "live", "events": apply(liveBatch())})
		default:
			fail("command", fmt.Errorf("unknown command %q", commands.Text()))
		}
	}
	stop()
	_ = runtime.Close()
	<-done
}

type labeled struct {
	label string
	event segment.Event
}

func rows(ev segment.Event) iter.Seq2[segment.Event, error] {
	return func(yield func(segment.Event, error) bool) { yield(ev, nil) }
}

func cbor(value map[string]any) []byte {
	payload, err := atdata.MarshalCBOR(value)
	if err != nil {
		panic(err)
	}
	return payload
}

func record(kind segment.Kind, space, did, rkey string, value any) segment.Event {
	return segment.Event{
		Kind: kind, Space: space, DID: did, Collection: note, Rkey: rkey, Rev: rev,
		WitnessedAt: time.Now().UnixMicro(),
		Payload:     cbor(map[string]any{"$type": note, "text": value}),
	}
}

func scope(space, did string, data segment.ScopeData) segment.Event {
	payload, err := segment.MarshalScope(data)
	if err != nil {
		panic(err)
	}
	return segment.Event{Kind: segment.KindScope, Space: space, DID: did, WitnessedAt: time.Now().UnixMicro(), Payload: payload}
}

func account(did string, active bool, status string) segment.Event {
	value := map[string]any{"did": did, "active": active, "seq": int64(7), "time": "2026-11-10T12:00:00Z"}
	if status != "" {
		value["status"] = status
	}
	return segment.Event{Kind: segment.KindAccount, DID: did, WitnessedAt: time.Now().UnixMicro(), Payload: cbor(value)}
}

// history is sealed: a multiple of perSeal events.
func history() []labeled {
	sync := segment.Event{
		Kind: segment.KindSync, Space: boardB, DID: alice, Rev: rev, WitnessedAt: time.Now().UnixMicro(),
		Payload: cbor(map[string]any{"did": alice, "rev": rev, "seq": int64(0), "time": "2026-11-10T12:00:00Z"}),
	}
	return []labeled{
		{"n1", record(segment.KindCreate, boardA, alice, "3l3qo2vuowo22", "first")},
		{"n2", record(segment.KindCreate, boardA, bob, "3l3qo2vuowo23", "second")},
		{"forum", record(segment.KindCreate, forum, alice, "3l3qo2vuowo24", "elsewhere")},
		{"n1-update", record(segment.KindUpdate, boardA, alice, "3l3qo2vuowo22", "first, edited")},
		{"sync", sync},
		{"resync", record(segment.KindCreateResync, boardB, alice, "3l3qo2vuowo25", "replacement")},
		{"c1", record(segment.KindCreate, boardC, bob, "3l3qo2vuowo26", "doomed")},
		{"n2-invalid", record(segment.KindUpdate, boardA, bob, "3l3qo2vuowo23", 42)},
		{"repoRemoved", scope(boardB, alice, segment.ScopeData{Operation: "repoRemoved", Cause: "catalogueWithdrawn", LastKnownRev: rev})},
		{"account", account(carol, false, "takendown")},
		{"spaceDeleted", scope(boardC, "", segment.ScopeData{Operation: "spaceDeleted", Cause: "authenticatedAuthority"})},
		{"n2-delete", segment.Event{Kind: segment.KindDelete, Space: boardA, DID: bob, Collection: note, Rkey: "3l3qo2vuowo23", Rev: rev, WitnessedAt: time.Now().UnixMicro()}},
	}
}

// liveBatch stays below perSeal events: it is only on the live tail.
func liveBatch() []labeled {
	return []labeled{
		{"n4", record(segment.KindCreate, boardA, alice, "3l3qo2vuowo27", "live")},
		{"account-live", account(alice, true, "")},
		{"forum-live", record(segment.KindCreate, forum, bob, "3l3qo2vuowo32", "elsewhere")},
	}
}

// waitSealed polls planSnapshot until the sealed tip reaches tip.
func waitSealed(ctx context.Context, root string, tip uint64) error {
	deadline := time.Now().Add(15 * time.Second)
	for {
		res, err := http.Post(root+"/xrpc/network.bsky.jetstream.spaces.planSnapshot", "application/json", bytes.NewReader([]byte(`{}`)))
		if err == nil {
			var plan struct {
				SealedTipSeq uint64 `json:"sealedTipSeq"`
			}
			err = json.NewDecoder(res.Body).Decode(&plan)
			_ = res.Body.Close()
			if err == nil && plan.SealedTipSeq >= tip {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("sealed tip did not reach %d: %v", tip, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}
