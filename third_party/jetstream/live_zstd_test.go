package jetstream

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/coder/websocket"
	kpdict "github.com/klauspost/compress/dict"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

// TestLiveConsumerZstd_DecodesBinaryFrames pins the client half of the v2
// dict-zstd contract: with zstdDict set, the consumer sends the parsed
// dictionary ID on the wire and decompresses BINARY frames before decode.
// The dictionary is generated with klauspost's dict builder (any valid
// structured dictionary works — the test only needs encoder/decoder
// symmetry, not ratio).
func TestLiveConsumerZstd_DecodesBinaryFrames(t *testing.T) {
	t.Parallel()

	dict := buildKPDict(t, 424242)

	enc, err := zstd.NewWriter(nil, zstd.WithEncoderDict(dict), zstd.WithEncoderConcurrency(1))
	require.NoError(t, err)

	f1 := enc.EncodeAll(liveCommitFrame(t, 1, "did:plc:a", "create", "c", "r1", true), nil)
	f2 := enc.EncodeAll(liveCommitFrame(t, 2, "did:plc:a", "create", "c", "r2", true), nil)

	conn := &scriptedConn{steps: []readStep{
		{data: f1, msgType: websocket.MessageBinary},
		{data: f2, msgType: websocket.MessageBinary},
	}}
	var (
		mu   sync.Mutex
		urls []string
	)
	dial := capturingDialer(&urls, &mu, conn)

	events, errs := runConsumer(t, liveConfig{provider: testLiveProvider(dial), fromTip: true, zstdDict: dict}, 2)
	require.Empty(t, errs)
	require.Equal(t, []uint64{1, 2}, seqs(events))

	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, urls)
	require.Contains(t, urls[0], "zstdDictionary=424242",
		"the wire opt-in must carry the ID parsed from the dictionary header")
}

// TestLiveConsumerZstd_MalformedFrameSurfacesAndContinues pins never-crash:
// a corrupt binary frame emits an error and the tail keeps going.
func TestLiveConsumerZstd_MalformedFrameSurfacesAndContinues(t *testing.T) {
	t.Parallel()

	dict := buildKPDict(t, 424243)
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderDict(dict), zstd.WithEncoderConcurrency(1))
	require.NoError(t, err)
	defer func() { _ = enc.Close() }()
	good := enc.EncodeAll(liveCommitFrame(t, 1, "did:plc:a", "create", "c", "r1", true), nil)
	progress := enc.EncodeAll([]byte(`{"$type":"message","payload":{"$type":"network.bsky.jetstream.subscribeEvents#progress","throughSeq":10,"caughtUp":true}}`), nil)

	conn := &scriptedConn{steps: []readStep{
		{data: []byte("not zstd at all"), msgType: websocket.MessageBinary},
		{data: progress, msgType: websocket.MessageBinary},
		{data: good, msgType: websocket.MessageBinary},
	}}
	dial, dials := scriptedDialer(conn)
	var controls, blocked int
	events, errs := runConsumer(t, liveConfig{
		provider: testLiveProvider(dial), fromTip: true, zstdDict: dict, progress: true,
		emitProgress:  func(uint64, bool) bool { controls++; return true },
		blockProgress: func() { blocked++ },
	}, 1)
	require.Equal(t, []uint64{1}, seqs(events), "the good frame after the bad one must still deliver")
	require.NotEmpty(t, errs, "the malformed frame must surface as an error")
	require.Contains(t, errs[0].Error(), "zstd frame decode")
	require.Equal(t, 1, *dials)
	require.Equal(t, 1, blocked)
	require.Zero(t, controls, "a corrupt compressed frame must block later coverage")
	var classified *frameError
	require.False(t, errors.As(errs[0], &classified), "the consumer reports the underlying cause")
}

// TestLiveConsumerZstd_InvalidDictFallsBackUncompressed pins the documented
// degradation: an unparseable dictionary logs and falls back to plain text
// frames (no zstdDictionary param on the wire).
func TestLiveConsumerZstd_InvalidDictFallsBackUncompressed(t *testing.T) {
	t.Parallel()

	conn := &scriptedConn{steps: []readStep{
		{data: liveCommitFrame(t, 1, "did:plc:a", "create", "c", "r1", true)},
	}}
	var (
		mu   sync.Mutex
		urls []string
	)
	dial := capturingDialer(&urls, &mu, conn)

	events, _ := runConsumer(t, liveConfig{provider: testLiveProvider(dial), fromTip: true, zstdDict: []byte("junk")}, 1)
	require.Equal(t, []uint64{1}, seqs(events))

	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, urls)
	require.NotContains(t, urls[0], "zstdDictionary=",
		"an invalid dictionary must not put an opt-in on the wire")
}

// TestLiveConsumerZstd_DictRotationRefetches pins the recovery path for a
// server-side dictionary rotation: the first dial is refused with the
// dict-rejected 400 marker, the consumer refetches the CURRENT dictionary,
// and the reconnect negotiates the new ID and decodes frames compressed
// with it.
func TestLiveConsumerZstd_DictRotationRefetches(t *testing.T) {
	t.Parallel()

	oldDict := buildKPDict(t, 424244)
	newDict := buildKPDict(t, 424245)

	enc, err := zstd.NewWriter(nil, zstd.WithEncoderDict(newDict), zstd.WithEncoderConcurrency(1))
	require.NoError(t, err)
	frame := enc.EncodeAll(liveCommitFrame(t, 1, "did:plc:a", "create", "c", "r1", true), nil)

	conn := &scriptedConn{steps: []readStep{{data: frame, msgType: websocket.MessageBinary}}}
	var (
		mu   sync.Mutex
		urls []string
	)
	dial := func(ctx context.Context, rawURL string) (wsConn, error) {
		mu.Lock()
		defer mu.Unlock()
		urls = append(urls, rawURL)
		if len(urls) == 1 {
			// Mirror the server's rotation refusal, as mapped by dialWebsocket.
			return nil, fmt.Errorf("%w: unknown zstd dictionary id 424244; current dictionary id is 424245", errLiveDictRejected)
		}
		return conn, nil
	}

	events, errs := runConsumer(t, liveConfig{
		provider: testLiveProvider(dial), fromTip: true, zstdDict: oldDict,
		refetchDict: func(context.Context) []byte { return newDict },
	}, 1)
	require.Equal(t, []uint64{1}, seqs(events), "the rotated-dictionary frame must decode after refetch")
	require.NotEmpty(t, errs, "the rejected dial must surface as a reconnect error")

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, urls, 2)
	require.Contains(t, urls[0], "zstdDictionary=424244")
	require.Contains(t, urls[1], "zstdDictionary=424245",
		"the reconnect must negotiate the refetched dictionary's ID")
}

// TestLiveConsumerZstd_DictRejectedFallsBackUncompressed pins the degradation
// when no refetch hook is wired (or it keeps failing): after a dict-rejected
// dial the consumer sheds the opt-in and tails uncompressed rather than
// 400-looping forever.
func TestLiveConsumerZstd_DictRejectedFallsBackUncompressed(t *testing.T) {
	t.Parallel()

	dict := buildKPDict(t, 424246)
	conn := &scriptedConn{steps: []readStep{
		{data: liveCommitFrame(t, 1, "did:plc:a", "create", "c", "r1", true)},
	}}
	var (
		mu   sync.Mutex
		urls []string
	)
	dial := func(ctx context.Context, rawURL string) (wsConn, error) {
		mu.Lock()
		defer mu.Unlock()
		urls = append(urls, rawURL)
		if len(urls) == 1 {
			return nil, fmt.Errorf("%w: unknown zstd dictionary id 424246", errLiveDictRejected)
		}
		return conn, nil
	}

	events, _ := runConsumer(t, liveConfig{provider: testLiveProvider(dial), fromTip: true, zstdDict: dict}, 1)
	require.Equal(t, []uint64{1}, seqs(events), "the tail must keep flowing uncompressed")

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, urls, 2)
	require.Contains(t, urls[0], "zstdDictionary=424246")
	require.NotContains(t, urls[1], "zstdDictionary=",
		"after a rejected dial with no refetch, the opt-in must come off the wire")
}

// TestLiveConsumerZstd_DecodeBoundedByReadLimit pins the decompression-bomb
// guard: a frame whose decoded size exceeds the connection read limit is
// rejected by the decoder (surfaced as a frame error), not allocated — the
// read limit bounds logical frame size on both compressed and uncompressed
// connections.
func TestLiveConsumerZstd_DecodeBoundedByReadLimit(t *testing.T) {
	t.Parallel()

	dict := buildKPDict(t, 424247)
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderDict(dict), zstd.WithEncoderConcurrency(1))
	require.NoError(t, err)

	// Highly compressible 1 MiB payload; tiny on the wire, huge decoded.
	bomb := enc.EncodeAll(bytes.Repeat([]byte("a"), 1<<20), nil)
	require.Less(t, len(bomb), 64<<10, "the bomb must fit the compressed read limit")
	good := enc.EncodeAll(liveCommitFrame(t, 1, "did:plc:a", "create", "c", "r1", true), nil)

	conn := &scriptedConn{steps: []readStep{
		{data: bomb, msgType: websocket.MessageBinary},
		{data: good, msgType: websocket.MessageBinary},
	}}
	dial, _ := scriptedDialer(conn)

	events, errs := runConsumer(t, liveConfig{
		provider: liveTestProvider{transport: liveTransport{
			host: "https://h", path: "/xrpc/network.bsky.jetstream.subscribeEvents", dial: dial,
			readLimit: 64 << 10,
		}}, fromTip: true, zstdDict: dict,
	}, 1)
	require.Equal(t, []uint64{1}, seqs(events), "the good frame after the bomb must still deliver")
	require.NotEmpty(t, errs, "the oversize decode must surface as an error")
	require.Contains(t, errs[0].Error(), "zstd frame decode")
}

func TestLiveTransportRejectsUnusableDictionaryBeforeDial(t *testing.T) {
	t.Parallel()
	valid := buildKPDict(t, 424270)
	for _, blob := range [][]byte{[]byte("junk"), valid[:8]} {
		var dials int
		transport := liveTransport{host: "https://h", path: "/live",
			dial: func(context.Context, string) (wsConn, error) {
				dials++
				return &scriptedConn{}, nil
			}}
		stream, err := transport.SubscribeEvents(context.Background(), subscribeRequest{ZstdDictionary: blob})
		require.Nil(t, stream)
		require.ErrorIs(t, err, errInvalidDictionary)
		require.Zero(t, dials, "a provider must reject an unusable dictionary rather than silently downgrade")
	}
}

func TestLiveConsumerZstdRejectsRepeatedDictionaryIDs(t *testing.T) {
	t.Parallel()
	oldDict := buildKPDict(t, 424271)
	newDict := buildKPDict(t, 424272)
	for _, tc := range []struct {
		name         string
		replacements [][]byte
		wantIDs      []string
	}{
		{name: "same ID", replacements: [][]byte{oldDict}, wantIDs: []string{"424271", ""}},
		{name: "unparseable replacement", replacements: [][]byte{[]byte("junk")}, wantIDs: []string{"424271", ""}},
		{name: "unusable decoder", replacements: [][]byte{newDict[:8]}, wantIDs: []string{"424271", ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ids []string
			var refetches int
			conn := &scriptedConn{steps: []readStep{{data: liveAccountFrame(1, "did:plc:a", true, "")}}}
			dial := func(_ context.Context, rawURL string) (wsConn, error) {
				parsed, err := url.Parse(rawURL)
				require.NoError(t, err)
				id := parsed.Query().Get("zstdDictionary")
				ids = append(ids, id)
				if id != "" {
					return nil, errLiveDictRejected
				}
				return conn, nil
			}
			events, errs := runConsumer(t, liveConfig{
				provider: testLiveProvider(dial), zstdDict: oldDict,
				refetchDict: func(context.Context) []byte {
					i := refetches
					refetches++
					if i < len(tc.replacements) {
						return tc.replacements[i]
					}
					return nil
				},
			}, 1)
			require.Equal(t, []uint64{1}, seqs(events))
			require.Equal(t, tc.wantIDs, ids)
			require.Equal(t, len(tc.replacements), refetches)
			for _, err := range errs {
				require.True(t, errors.Is(err, errLiveDictRejected), "only actual rejected upgrades reach the caller")
			}
		})
	}
}

var kpDictTemplate struct {
	once sync.Once
	dict []byte
	err  error
}

// buildKPDict returns a small valid structured zstd dictionary with the given
// ID. Training is deliberately shared: the ID is an independent header field,
// while every test uses the same corpus and dictionary body.
func buildKPDict(t *testing.T, id uint32) []byte {
	t.Helper()
	kpDictTemplate.once.Do(func() {
		samples := make([][]byte, 0, 128)
		for i := range 128 {
			frame := liveCommitFrameJSON(uint64(i+1), "did:plc:traindata", "app.bsky.feed.post", strings.Repeat("r", i%7+1))
			samples = append(samples, []byte(frame))
		}
		kpDictTemplate.dict, kpDictTemplate.err = kpdict.BuildZstdDict(samples, kpdict.Options{
			MaxDictSize: 8 << 10,
			HashBytes:   6,
			ZstdDictID:  1,
		})
	})
	require.NoError(t, kpDictTemplate.err)
	require.GreaterOrEqual(t, len(kpDictTemplate.dict), 8)
	d := append([]byte(nil), kpDictTemplate.dict...)
	binary.LittleEndian.PutUint32(d[4:8], id)
	gotID := binary.LittleEndian.Uint32(d[4:8])
	require.Equal(t, id, gotID)
	return d
}
