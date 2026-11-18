package segment

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/testvfs"
	"github.com/jcalabro/atmos/cbor"
	"github.com/stretchr/testify/require"
)

func v2Collection() string {
	return strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 63) + "." + strings.Repeat("d", 63) + "." + strings.Repeat("e", 61)
}

func scopePayload(t *testing.T, operation string) []byte {
	t.Helper()
	payload, err := MarshalScope(ScopeData{Operation: operation, Cause: "authorityNotification", LastKnownRev: "3l3qo2vutsw2b"})
	require.NoError(t, err)
	return payload
}

func sealVersionFixture(t *testing.T, version uint16, events []Event, capacity int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "segment.jss")
	w, err := New(Config{Path: path, FormatVersion: version, MaxEventsPerBlock: capacity})
	require.NoError(t, err)
	for _, ev := range events {
		full, err := w.Append(ev)
		require.NoError(t, err)
		if full {
			require.NoError(t, w.Flush())
		}
	}
	_, err = w.Seal()
	require.NoError(t, err)
	return path
}

func readVersionFixture(t *testing.T, path string, version uint16) ([]Event, Header, []BlockInfo) {
	t.Helper()
	r, err := Open(ReaderConfig{Path: path})
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	h := r.Header()
	require.Equal(t, version, h.Version)
	require.NoError(t, VerifySealedMetadata(r))
	var all []Event
	for i := range r.Blocks() {
		rows, err := r.DecodeBlock(i)
		require.NoError(t, err)
		frame, err := ReadBlockFrame(r.file, h, i)
		require.NoError(t, err)
		actual, err := BlockFrameVersion(frame)
		require.NoError(t, err)
		require.Equal(t, version, actual)
		rawRows, err := DecodeBlockFrameVersion(frame, version)
		require.NoError(t, err)
		require.Equal(t, rows, rawRows)
		all = append(all, rows...)
	}
	return all, h, r.Blocks()
}

func TestFormatV2FullAddressAndKindsRoundtrip(t *testing.T) {
	t.Parallel()
	collection, rkey := v2Collection(), strings.Repeat("k", 512)
	require.Len(t, collection, 317)
	payload := []byte{0xa1, 0x61, 'v', 0x42, 0x00, 0xff}
	events := []Event{
		{Seq: 1, WitnessedAt: 10, IndexedAt: 9, Kind: KindCreate, Space: "space:a", DID: "did:plc:author", Collection: collection, Rkey: rkey, Rev: "real-rev", Payload: payload},
		{Seq: 2, WitnessedAt: 20, Kind: KindUpdate, Space: "space:b", DID: "did:plc:author", Collection: collection, Rkey: rkey, Rev: "new-rev", Payload: []byte{0xa1, 0x61, 'v', 0x01}},
		{Seq: 3, WitnessedAt: 30, Kind: KindDelete, Space: "space:a", DID: "did:plc:author", Collection: collection, Rkey: rkey, Rev: "delete-rev"},
		{Seq: 4, WitnessedAt: 40, Kind: KindIdentity, DID: "did:plc:author", Payload: []byte{0xa0}},
		{Seq: 5, WitnessedAt: 50, Kind: KindAccount, DID: "did:plc:author", Payload: []byte{0xa0}},
		{Seq: 6, WitnessedAt: 60, Kind: KindSync, Space: "space:b", DID: "did:plc:author", Rev: "real-rev", Payload: []byte{0xa0}},
		{Seq: 7, WitnessedAt: 70, Kind: KindCreateResync, Space: "space:b", DID: "did:plc:author", Collection: collection, Rkey: rkey, Rev: "real-rev", Payload: payload},
		{Seq: 8, WitnessedAt: 80, Kind: KindScope, Space: "space:a", DID: "did:plc:author", Payload: scopePayload(t, "repoRemoved")},
		{Seq: 9, WitnessedAt: 90, Kind: KindScope, Space: "space:b", Payload: scopePayload(t, "spaceDeleted")},
	}
	path := sealVersionFixture(t, FormatVersion2, events, 4)
	got, _, _ := readVersionFixture(t, path, FormatVersion2)
	require.Equal(t, events, got)
	frame, err := EncodeBlockFrameVersion(events, FormatVersion2)
	require.NoError(t, err)
	got, err = DecodeBlockFrame(frame)
	require.NoError(t, err)
	require.Equal(t, events, got)
	_, err = DecodeBlockFrameVersion(frame, FormatVersion1)
	require.ErrorIs(t, err, ErrCorruptSegment)
}

func TestFormatWidthBoundariesAndV1Rejection(t *testing.T) {
	t.Parallel()
	for _, width := range []int{255, 256, 317, 512, math.MaxUint16} {
		t.Run(fmt.Sprint(width), func(t *testing.T) {
			ev := Event{Seq: 1, Kind: KindCreate, Collection: strings.Repeat("c", width), Rkey: strings.Repeat("k", width), Payload: []byte{0x00, 0xff}}
			frame, err := EncodeBlockFrameVersion([]Event{ev}, FormatVersion2)
			require.NoError(t, err)
			rows, err := DecodeBlockFrame(frame)
			require.NoError(t, err)
			require.Equal(t, []Event{ev}, rows)
			_, err = encodeBlock([]Event{ev})
			if width <= math.MaxUint8 {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrFieldTooLong)
			}
		})
	}
	for _, mutate := range []func(*Event){
		func(ev *Event) { ev.Space = strings.Repeat("s", math.MaxUint16+1) },
		func(ev *Event) { ev.Collection = strings.Repeat("c", math.MaxUint16+1) },
		func(ev *Event) { ev.Rkey = strings.Repeat("k", math.MaxUint16+1) },
	} {
		ev := Event{Kind: KindCreate}
		mutate(&ev)
		require.ErrorIs(t, ValidateEventVersion(ev, FormatVersion2), ErrFieldTooLong)
	}
	private := Event{Kind: KindCreate, Space: "space:a"}
	require.ErrorIs(t, ValidateEvent(private), ErrUnrepresentableEvent)
	_, err := encodeBlock([]Event{private})
	require.ErrorIs(t, err, ErrUnrepresentableEvent)
	w, err := New(Config{Path: filepath.Join(t.TempDir(), "v1.jss")})
	require.NoError(t, err)
	_, err = w.Append(private)
	require.ErrorIs(t, err, ErrUnrepresentableEvent)
	require.Zero(t, w.Pending())
	require.NoError(t, w.Close())
	public := []Event{{Seq: 1, WitnessedAt: 10, Kind: KindCreate, DID: "did:plc:public", Collection: "app.bsky.feed.post", Rkey: "key", Payload: []byte{0xa0}}}
	got, _, _ := readVersionFixture(t, sealVersionFixture(t, 0, public, 2), FormatVersion1)
	require.Equal(t, public, got)
}

func TestFormatV2DictionaryIDsAndInterning(t *testing.T) {
	t.Parallel()
	var events []Event
	for i := range 300 {
		events = append(events, Event{Seq: uint64(i + 1), Kind: KindCreate, Space: fmt.Sprintf("space:%03d", i), DID: "did:plc:author", Collection: "a.b.c", Rkey: "same", Payload: []byte{byte(i)}})
	}
	events = append(events, Event{Seq: 301, Kind: KindCreate, Space: "space:299", DID: "did:plc:author"}, Event{Seq: 302, Kind: KindCreate})
	body, err := encodeBlockVersion(events, FormatVersion2)
	require.NoError(t, err)
	le := binary.LittleEndian
	require.EqualValues(t, 301, le.Uint32(body[12:16]), "dictionary includes one public entry, not one full string per row")
	off := 16
	for range 301 {
		size := int(le.Uint16(body[off : off+2]))
		off += 2 + size
	}
	ids := off + len(events)*(8+8+8+1)
	require.EqualValues(t, 300, le.Uint32(body[ids+299*4:ids+300*4]))
	require.EqualValues(t, 300, le.Uint32(body[ids+300*4:ids+301*4]))
	require.Zero(t, le.Uint32(body[ids+301*4:ids+302*4]))
	got, err := decodeBlock(body)
	require.NoError(t, err)
	require.Equal(t, events, got)
}

func TestFormatV2ActiveResumePreparedAndTornTail(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "active.jss")
	cfg := Config{Path: path, FormatVersion: FormatVersion2, MaxEventsPerBlock: 2}
	w, err := New(cfg)
	require.NoError(t, err)
	events := []Event{
		{Seq: 1, WitnessedAt: 10, Kind: KindCreate, Space: "space:a", DID: "did:plc:author", Collection: v2Collection(), Rkey: strings.Repeat("k", 512), Payload: []byte{0xa0}},
		{Seq: 2, WitnessedAt: 20, Kind: KindSync, Space: "space:b", DID: "did:plc:author", Rev: "source-rev"},
	}
	for _, ev := range events {
		_, err := w.Append(ev)
		require.NoError(t, err)
	}
	snapshot := w.SnapshotPending()
	require.Equal(t, events, snapshot)
	prepared, err := w.PrepareFlush()
	require.NoError(t, err)
	frame := CompressPreparedBlock(prepared)
	require.NoError(t, w.CommitPreparedFlush(prepared, frame))
	blocks := w.Blocks()
	var ranged []Event
	require.NoError(t, WalkActiveRange(path, blocks[0].Offset, blocks[0].Offset+8+uint64(blocks[0].CompressedSize), func(rows []Event) error { ranged = append(ranged, rows...); return nil }))
	require.Equal(t, events, ranged)
	require.NoError(t, w.Close())
	maxSeq, found, err := ScanMaxSeq(path)
	require.NoError(t, err)
	require.True(t, found)
	require.EqualValues(t, 2, maxSeq)
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	_, err = New(Config{Path: path})
	require.ErrorIs(t, err, ErrInvalidConfig)
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after, "format mismatch must not modify the active file")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	require.NoError(t, err)
	_, err = f.Write([]byte{1, 2, 3})
	require.NoError(t, err)
	require.NoError(t, f.Close())
	w, err = New(cfg)
	require.NoError(t, err)
	last := Event{Seq: 3, WitnessedAt: 30, Kind: KindScope, Space: "space:a", Payload: scopePayload(t, "spaceDeleted")}
	_, err = w.Append(last)
	require.NoError(t, err)
	require.Equal(t, []Event{last}, w.SnapshotPending())
	require.Equal(t, events, snapshot, "resetting the dictionary cannot change a retained snapshot")
	_, err = w.Seal()
	require.NoError(t, err)
	got, _, _ := readVersionFixture(t, path, FormatVersion2)
	require.Equal(t, append(events, last), got)
}

func TestFormatV2RewritePatchAndEmptyTopology(t *testing.T) {
	t.Parallel()
	collection, rkey := v2Collection(), strings.Repeat("k", 512)
	events := []Event{
		{Seq: 1, WitnessedAt: 10, Kind: KindCreate, Space: "space:a", DID: "did:plc:author", Collection: collection, Rkey: rkey, Payload: []byte{0xa0}},
		{Seq: 2, WitnessedAt: 20, Kind: KindUpdate, Space: "space:a", DID: "did:plc:author", Collection: collection, Rkey: rkey, Payload: []byte{0x01}},
		{Seq: 3, WitnessedAt: 30, Kind: KindCreate, Space: "space:b", DID: "did:plc:author", Collection: collection, Rkey: rkey, Payload: []byte{0x02}},
		{Seq: 4, WitnessedAt: 40, Kind: KindScope, Space: "space:a", DID: "did:plc:author", Payload: scopePayload(t, "repoRemoved")},
		{Seq: 5, WitnessedAt: 50, Kind: KindScope, Space: "space:a", Payload: scopePayload(t, "spaceDeleted")},
		{Seq: 6, WitnessedAt: 60, Kind: KindSync, DID: "did:plc:author", Rev: "source-rev"},
	}
	path := sealVersionFixture(t, FormatVersion2, events, 2)
	_, original, origBlocks := readVersionFixture(t, path, FormatVersion2)
	result, err := Rewrite(path, func(ev *Event) RowDecision {
		if ev.Space == "space:a" && ev.Kind.IsMaterialization() {
			return RowDrop
		}
		return RowKeep
	}, RewriteOptions{})
	require.NoError(t, err)
	require.True(t, result.Rewritten)
	require.EqualValues(t, 2, result.RowsDropped)
	got, h, blocks := readVersionFixture(t, path, FormatVersion2)
	require.Equal(t, events[2:], got)
	require.Len(t, blocks, len(origBlocks))
	require.Zero(t, blocks[0].EventCount)
	require.NotEqual(t, original.Checksum, h.Checksum)
	for i := range blocks {
		require.Equal(t, origBlocks[i].MinSeq, blocks[i].MinSeq)
		require.Equal(t, origBlocks[i].MaxSeq, blocks[i].MaxSeq)
		require.Equal(t, origBlocks[i].MinWitnessedAt, blocks[i].MinWitnessedAt)
		require.Equal(t, origBlocks[i].MaxWitnessedAt, blocks[i].MaxWitnessedAt)
	}
	patch, err := Patch(path, func(ev *Event) bool { ev.IndexedAt = 999; return true }, PatchOptions{})
	require.NoError(t, err)
	require.True(t, patch.Patched)
	for i := range got {
		got[i].IndexedAt = 999
	}
	patched, _, patchedBlocks := readVersionFixture(t, path, FormatVersion2)
	require.Equal(t, got, patched)
	require.Zero(t, patchedBlocks[0].EventCount)
	_, err = Patch(path, func(ev *Event) bool { ev.Space = "space:changed"; return true }, PatchOptions{})
	require.ErrorIs(t, err, ErrInvalidConfig)
	_, err = Rewrite(path, func(*Event) RowDecision { return RowDrop }, RewriteOptions{})
	require.NoError(t, err)
	remaining, emptyHeader, emptyBlocks := readVersionFixture(t, path, FormatVersion2)
	require.Empty(t, remaining)
	require.Len(t, emptyBlocks, len(origBlocks))
	require.Equal(t, original.MinSeq, emptyHeader.MinSeq)
	require.Equal(t, original.MaxSeq, emptyHeader.MaxSeq)
	require.Equal(t, original.MinWitnessedAt, emptyHeader.MinWitnessedAt)
	require.Equal(t, original.MaxWitnessedAt, emptyHeader.MaxWitnessedAt)
	for _, block := range emptyBlocks {
		require.Zero(t, block.EventCount)
	}
}

func TestFormatV2ScopeMarkersBypassDIDPruning(t *testing.T) {
	t.Parallel()
	marker := Event{Seq: 2, WitnessedAt: 20, Kind: KindScope, Space: "space:a", Payload: scopePayload(t, "spaceDeleted")}
	path := sealVersionFixture(t, FormatVersion2, []Event{{Seq: 1, WitnessedAt: 10, Kind: KindCreate, DID: "did:plc:other"}, marker}, 1)
	r, err := Open(ReaderConfig{Path: path})
	require.NoError(t, err)
	require.True(t, r.HasScopeMarkers())
	require.False(t, r.BlockHasScopeMarkers(0))
	require.True(t, r.BlockHasScopeMarkers(1))
	selected, err := r.BlocksContainingDID("did:plc:absent")
	require.NoError(t, err)
	require.Contains(t, selected, 1)
	require.True(t, blockHasCollectionName(t, r, 1, SentinelCollectionScope))
	require.NoError(t, r.Close())
	result, err := Rewrite(path, func(ev *Event) RowDecision {
		if ev.Space == "space:a" {
			return RowDrop
		}
		return RowKeep
	}, RewriteOptions{CandidateDIDs: []string{"did:plc:absent"}})
	require.NoError(t, err)
	require.True(t, result.Rewritten, "an absent author cannot prune a scope-wide purge marker")
	require.EqualValues(t, 1, result.RowsDropped)
	got, _, _ := readVersionFixture(t, path, FormatVersion2)
	require.Len(t, got, 1)
	require.EqualValues(t, 1, got[0].Seq)
}

func TestScopeCanonicalPayloadAndRejection(t *testing.T) {
	t.Parallel()
	data := ScopeData{Operation: "repoRemoved", Cause: "withdrawal", LastKnownRev: "3l3qo2vutsw2b"}
	payload, err := MarshalScope(data)
	require.NoError(t, err)
	canonical, err := cbor.Marshal(map[string]any{"operation": data.Operation, "cause": data.Cause, "lastKnownRev": data.LastKnownRev})
	require.NoError(t, err)
	require.Equal(t, canonical, payload)
	got, err := UnmarshalScope(payload)
	require.NoError(t, err)
	require.Equal(t, data, got)
	_, err = MarshalScope(ScopeData{Operation: "invented"})
	require.Error(t, err)
	for _, bad := range [][]byte{nil, {0xa0}, append(append([]byte(nil), payload...), 0x00), {0xa1, 0x61, 'x', 0x61, 'y'}} {
		_, err := UnmarshalScope(bad)
		require.Error(t, err)
	}
	for _, ev := range []Event{
		{Kind: KindScope, Payload: scopePayload(t, "spaceDeleted")},
		{Kind: KindScope, Space: "space:a", DID: "did:plc:fake-author", Payload: scopePayload(t, "spaceDeleted")},
		{Kind: KindScope, Space: "space:a", Payload: scopePayload(t, "repoRemoved")},
		{Kind: KindScope, Space: "space:a", DID: "did:plc:author", Rev: "fake-removal-rev", Payload: scopePayload(t, "repoRemoved")},
	} {
		require.Error(t, ValidateEventVersion(ev, FormatVersion2))
	}
}

func TestFormatV2MalformedFramesAndVersionErrors(t *testing.T) {
	t.Parallel()
	events := []Event{{Seq: 1, Kind: KindCreate, Space: "space:a", DID: "did:plc:author", Collection: v2Collection(), Rkey: strings.Repeat("k", 512), Payload: []byte{0xa0}}}
	body, err := encodeBlockVersion(events, FormatVersion2)
	require.NoError(t, err)
	for cut := range body {
		_, err := decodeBlock(body[:cut])
		require.Error(t, err, "truncation at %d must never return partial rows", cut)
	}
	le := binary.LittleEndian
	tableEnd := 16
	for range int(le.Uint32(body[12:16])) {
		size := int(le.Uint16(body[tableEnd : tableEnd+2]))
		tableEnd += 2 + size
	}
	for name, corrupt := range map[string]func([]byte){
		"unknown version":            func(b []byte) { le.PutUint16(b[4:6], 99) },
		"reserved bits":              func(b []byte) { b[6] = 1 },
		"no public dictionary entry": func(b []byte) { le.PutUint32(b[12:16], 0) },
		"hostile dictionary count":   func(b []byte) { le.PutUint32(b[12:16], math.MaxUint32) },
		"unknown space id":           func(b []byte) { le.PutUint32(b[tableEnd+25:tableEnd+29], math.MaxUint32) },
		"invalid kind":               func(b []byte) { b[tableEnd+24] = 255 },
		"collection overflow":        func(b []byte) { le.PutUint16(b[tableEnd+29:tableEnd+31], math.MaxUint16) },
		"dictionary length overflow": func(b []byte) { le.PutUint16(b[18:20], math.MaxUint16) },
	} {
		t.Run(name, func(t *testing.T) {
			bad := append([]byte(nil), body...)
			corrupt(bad)
			_, err := DecodeBlockFrame(blockEncoder.EncodeAll(bad, nil))
			require.Error(t, err)
			if name == "unknown version" {
				require.ErrorIs(t, err, ErrUnsupportedFormatVersion)
			}
		})
	}
	frame, err := EncodeBlockFrameVersion(events, FormatVersion2)
	require.NoError(t, err)
	frame[len(frame)-1] ^= 1
	_, err = DecodeBlockFrame(frame)
	require.Error(t, err, "zstd content checksum must remain enabled")
	_, err = EncodeBlockFrameVersion(events, 99)
	require.ErrorIs(t, err, ErrUnsupportedFormatVersion)
	_, err = New(Config{Path: filepath.Join(t.TempDir(), "unsupported.jss"), FormatVersion: 99})
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.ErrorIs(t, err, ErrUnsupportedFormatVersion)
	_, err = DecodeBlockFrameVersion(blockEncoder.EncodeAll(body, nil), 99)
	require.ErrorIs(t, err, ErrUnsupportedFormatVersion)

	// A v2 active header may not authorize a v1 body, even if that body is
	// otherwise perfectly valid. Every active/recovery entry point checks it.
	path := filepath.Join(t.TempDir(), "mixed.jss")
	header := make([]byte, ReservedHeaderBytes)
	copy(header, segmentMagic)
	le.PutUint16(header[12:14], FormatVersion2)
	v1, err := EncodeBlockFrameVersion([]Event{{Seq: 1, Kind: KindCreate}}, FormatVersion1)
	require.NoError(t, err)
	contents := le.AppendUint64(header, uint64(len(v1)))
	contents = append(contents, v1...)
	require.NoError(t, os.WriteFile(path, contents, 0o644))
	_, _, err = ScanMaxSeq(path)
	require.ErrorIs(t, err, ErrCorruptSegment)
	_, err = New(Config{Path: path, FormatVersion: FormatVersion2})
	require.ErrorIs(t, err, ErrCorruptSegment)
	err = WalkActive(path, func([]Event) error { t.Fatal("must not deliver mixed-version rows"); return nil })
	require.ErrorIs(t, err, ErrCorruptSegment)
	err = WalkActiveRange(path, ReservedHeaderBytes, uint64(len(contents)), func([]Event) error { t.Fatal("must not deliver mixed-version rows"); return nil })
	require.ErrorIs(t, err, ErrCorruptSegment)

	sealed := sealVersionFixture(t, FormatVersion2, events, 1)
	f, err := os.OpenFile(sealed, os.O_RDWR, 0)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte{99, 0}, 12)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	_, err = Open(ReaderConfig{Path: sealed})
	require.ErrorIs(t, err, ErrUnsupportedFormatVersion)
}

func TestFormatV2ActiveEmptyBlockDoesNotEndScanOrSeal(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "active.jss")
	w, err := New(Config{Path: path, FormatVersion: FormatVersion2})
	require.NoError(t, err)
	require.NoError(t, w.Close())
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	require.NoError(t, err)
	first := Event{Seq: 1, WitnessedAt: 10, Kind: KindCreate, Space: "space:a"}
	last := Event{Seq: 2, WitnessedAt: 20, Kind: KindScope, Space: "space:a", Payload: scopePayload(t, "spaceDeleted")}
	for _, rows := range [][]Event{{first}, nil, {last}} {
		var frame []byte
		if rows == nil {
			frame = blockEncoder.EncodeAll(encodeEmptyBlockVersion(FormatVersion2), nil)
		} else {
			frame, err = EncodeBlockFrameVersion(rows, FormatVersion2)
			require.NoError(t, err)
		}
		wire := binary.LittleEndian.AppendUint64(nil, uint64(len(frame)))
		_, err = f.Write(append(wire, frame...))
		require.NoError(t, err)
	}
	require.NoError(t, f.Close())
	maxSeq, found, err := ScanMaxSeq(path)
	require.NoError(t, err)
	require.True(t, found)
	require.EqualValues(t, 2, maxSeq)
	var batches [][]Event
	require.NoError(t, WalkActive(path, func(rows []Event) error { batches = append(batches, rows); return nil }))
	require.Len(t, batches, 3)
	require.Empty(t, batches[1])
	require.Equal(t, []Event{last}, batches[2])
	w, err = New(Config{Path: path, FormatVersion: FormatVersion2})
	require.NoError(t, err)
	require.Len(t, w.Blocks(), 3)
	_, err = w.Seal()
	require.NoError(t, err)
	got, _, blocks := readVersionFixture(t, path, FormatVersion2)
	require.Equal(t, []Event{first, last}, got)
	require.Len(t, blocks, 3)
	require.Zero(t, blocks[1].EventCount)
}

func TestFormatV2StrictMemDurability(t *testing.T) {
	t.Parallel()
	fs := testvfs.New()
	require.NoError(t, fs.MkdirAll("/segments", 0o755))
	syncStrictTestDir(t, fs, "/")
	path := "/segments/active.jss"
	w, err := New(Config{Path: path, FS: fs, FormatVersion: FormatVersion2, MaxEventsPerBlock: 1})
	require.NoError(t, err)
	first := Event{Seq: 1, Kind: KindCreate, Space: "space:durable", Collection: v2Collection(), Rkey: strings.Repeat("k", 512), Payload: []byte{0xa0}}
	_, err = w.Append(first)
	require.NoError(t, err)
	require.NoError(t, w.Flush())
	fs.SetIgnoreSyncs(true)
	_, err = w.Append(Event{Seq: 2, Kind: KindCreate, Space: "space:unsynced"})
	require.NoError(t, err)
	require.NoError(t, w.Flush())
	crashed := fs.CrashClone()
	require.NoError(t, w.Close())
	fs = crashed
	var got []Event
	require.NoError(t, WalkActiveFS(fs, path, func(rows []Event) error { got = append(got, rows...); return nil }))
	require.Equal(t, []Event{first}, got)
	w, err = New(Config{Path: path, FS: fs, FormatVersion: FormatVersion2})
	require.NoError(t, err)
	require.NoError(t, w.Close())
}

func TestFormatV2DictionaryIDsCrossUint16Boundary(t *testing.T) {
	t.Parallel()
	// Space IDs are uint32, independent of the uint16 string byte lengths.
	events := make([]Event, math.MaxUint16+1)
	for i := range events {
		events[i] = Event{Seq: uint64(i + 1), Kind: KindCreate, Space: fmt.Sprintf("s:%d", i)}
	}
	frame, err := EncodeBlockFrameVersion(events, FormatVersion2)
	require.NoError(t, err)
	decoded, err := DecodeBlockFrame(frame)
	require.NoError(t, err)
	require.Equal(t, events, decoded)
}
