package spaces

import (
	"bytes"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testCID(t *testing.T, data []byte, codec uint64) cid.Cid {
	t.Helper()
	c, err := cid.NewPrefixV1(codec, multihash.SHA2_256).Sum(data)
	require.NoError(t, err)
	return c
}

func testRecord(t *testing.T, value int64) []byte {
	t.Helper()
	data, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "value": value})
	require.NoError(t, err)
	return data
}

func TestVerifyRecordIntegrityAndProfile(t *testing.T) {
	t.Parallel()
	data := testRecord(t, 1)
	c := testCID(t, data, cid.DagCBOR)
	require.NoError(t, VerifyRecord(data, c))
	parsed, err := parseRecordCID(c.String())
	require.NoError(t, err)
	assert.True(t, parsed.Equals(c))
	for _, expected := range []cid.Cid{cid.Undef, testCID(t, data, cid.Raw), testCID(t, testRecord(t, 2), cid.DagCBOR)} {
		assert.Error(t, VerifyRecord(data, expected))
	}
	short, err := (cid.Prefix{Version: 1, Codec: cid.DagCBOR, MhType: multihash.SHA2_256, MhLength: 16}).Sum(data)
	require.NoError(t, err)
	assert.Error(t, VerifyRecord(data, short))
	sha512, err := (cid.Prefix{Version: 1, Codec: cid.DagCBOR, MhType: multihash.SHA2_512, MhLength: 64}).Sum(data)
	require.NoError(t, err)
	assert.Error(t, VerifyRecord(data, sha512))
	v0, err := (cid.Prefix{Version: 0, Codec: cid.DagProtobuf, MhType: multihash.SHA2_256, MhLength: 32}).Sum(data)
	require.NoError(t, err)
	assert.Error(t, validateRecordCID(v0))
	_, err = parseRecordCID("not-a-cid")
	assert.Error(t, err)
	// Every malformed datum is assigned its true CID, so failure is about the
	// CBOR/data profile, not merely the content-address check.
	for _, bad := range [][]byte{
		{0x81, 0x01},                             // not an object
		{0xa1, 0x61, 'x', 0xf9, 0x3e, 0x00},      // float 1.5
		{0xa1, 0x61, 'x', 0x18, 0x01},            // nonminimal integer 1
		{0xa2, 0x61, 'b', 0x01, 0x61, 'a', 0x02}, // noncanonical keys
		{0xa2, 0x61, 'a', 0x01, 0x61, 'a', 0x02}, // duplicate keys
		append(bytes.Clone(data), 0),
		data[:len(data)-1],
	} {
		assert.Error(t, VerifyRecord(bad, testCID(t, bad, cid.DagCBOR)), "accepted malformed record %x", bad)
	}
}

type failReader struct{ err error }

func (r failReader) Read([]byte) (int, error) { return 0, r.err }

func TestDecodeRecordJSONStrictness(t *testing.T) {
	t.Parallel()
	// Preserves exact 64-bit integers beyond float64's 2^53 boundary.
	obj, err := decodeRecordJSON([]byte(`{"$type":"com.example.record","big":9007199254740993,"neg":-9007199254740993,"arr":[]}`))
	require.NoError(t, err)
	assert.Equal(t, int64(9007199254740993), obj["big"])
	assert.Equal(t, int64(-9007199254740993), obj["neg"])
	assert.Equal(t, []any{}, obj["arr"])

	for _, bad := range []string{
		`{"$type":"com.example.record","a":1,"a":2}`,
		`{"$type":"com.example.record","f":1.0}`,
		`{"$type":"com.example.record","f":1.5}`,
		`{"$type":""}`,
		`{"$type":null}`,
		`{"$bytes":"AA=="}`,
		`{"$bytes":"AA","extra":1}`,
		`{"$link":"not-a-cid"}`,
		`{"$type":"com.example.record"} trailing`,
		`[1,2,3]`,
	} {
		_, err := decodeRecordJSON([]byte(bad))
		assert.Error(t, err, "accepted malformed record JSON: %s", bad)
	}
}
