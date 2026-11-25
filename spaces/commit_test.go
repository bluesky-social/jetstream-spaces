package spaces

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/hyphacoop/go-dasl/drisl"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cbg "github.com/whyrusleeping/cbor-gen"
)

const testSpace syntax.SpaceRef = "at:space/did:web:authority.example/com.example.space/skey"
const testAuthor syntax.DID = "did:web:author.example"
const testRevision syntax.TID = "3mtwwsccuqy22"

// Build a complete RFC 9421 base independently of the client parser.
func referenceAuthentication(c *Commit) *MACVerification {
	a := &MACVerification{kind: repoMACType, signatureParams: `("atproto-space-commit";sf);tag="atproto-space-commit"`}
	for i := range a.sharedSecret {
		a.sharedSecret[i] = byte(i)
	}
	a.header = fmt.Sprintf(`ver=%d, repo=%q, space=%q, rev=%q, data=:%s:`, c.Version, c.Repo, c.Space, c.Revision, base64.StdEncoding.EncodeToString(c.Data[:]))
	base := `"atproto-space-commit";sf: ` + a.header + "\n\"@signature-params\": " + a.signatureParams
	mac := hmac.New(sha256.New, a.sharedSecret[:])
	mac.Write([]byte(base))
	copy(a.mac[:], mac.Sum(nil))
	return a
}

func independentCommit(t *testing.T, digest [32]byte) (*Commit, *MACVerification) {
	t.Helper()
	c := &Commit{Version: 1, Repo: testAuthor, Space: testSpace, Revision: testRevision, Data: digest}
	return c, referenceAuthentication(c)
}

func TestCommitHTTPHeaderBindingAndAuthentication(t *testing.T) {
	t.Parallel()
	c, authentication := independentCommit(t, sha256.Sum256([]byte("independent repository digest")))
	require.NoError(t, c.Verify(testSpace, testAuthor, authentication))
	for _, field := range []string{"data", "repo", "space", "rev", "ver", "secret", "mac", "header", "params"} {
		t.Run(field, func(t *testing.T) {
			changed, auth := *c, *authentication
			switch field {
			case "data":
				changed.Data[0] ^= 1
			case "repo":
				changed.Repo = "did:web:other.example"
			case "space":
				changed.Space += "2"
			case "rev":
				changed.Revision = "3mtwwsccuqy23"
			case "ver":
				changed.Version = 2
			case "secret":
				auth.sharedSecret[0] ^= 1
			case "mac":
				auth.mac[0] ^= 1
			case "header":
				auth.header += " "
			case "params":
				auth.signatureParams += `;created=1`
			}
			require.Error(t, changed.Verify(testSpace, testAuthor, &auth))
		})
	}
}

func independentCommitJSON(t *testing.T, c *Commit) map[string]any {
	t.Helper()
	return map[string]any{
		"ver":   c.Version,
		"repo":  string(c.Repo),
		"space": string(c.Space),
		"rev":   string(c.Revision),
		"data":  map[string]string{"$bytes": base64.RawStdEncoding.EncodeToString(c.Data[:])},
	}
}

func independentCommitCBOR(t *testing.T, c *Commit, order []string) []byte {
	t.Helper()
	return independentCommitCBORType(t, c, order, "com.atproto.space.defs#commit")
}

func independentCommitCBORType(t *testing.T, c *Commit, order []string, typeName string) []byte {
	t.Helper()
	var out bytes.Buffer
	cw := cbg.NewCborWriter(&out)
	require.NoError(t, cw.WriteMajorTypeHeader(cbg.MajMap, uint64(len(order))))
	for _, field := range order {
		require.NoError(t, testCBORText(cw, field))
		var err error
		switch field {
		case "data":
			err = cbg.WriteByteArray(cw, c.Data[:])
		case "rev":
			err = testCBORText(cw, string(c.Revision))
		case "ver":
			err = cw.WriteMajorTypeHeader(cbg.MajUnsignedInt, uint64(c.Version))
		case "repo":
			err = testCBORText(cw, string(c.Repo))
		case "space":
			err = testCBORText(cw, string(c.Space))
		case "$type":
			err = testCBORText(cw, typeName)
		case "sig":
			err = cbg.WriteByteArray(cw, make([]byte, 64))
		default:
			err = cbg.WriteByteArray(cw, make([]byte, 32))
		}
		require.NoError(t, err)
	}
	return out.Bytes()
}

func TestCommitJSONRoundTripAndValidation(t *testing.T) {
	t.Parallel()
	c, authentication := independentCommit(t, sha256.Sum256([]byte("wire fixture")))
	for _, withType := range []bool{false, true} {
		obj := independentCommitJSON(t, c)
		if withType {
			obj["$type"] = "com.atproto.space.defs#commit"
		}
		fixture, err := json.Marshal(obj)
		require.NoError(t, err)
		var decoded Commit
		require.NoError(t, json.Unmarshal(fixture, &decoded))
		assert.Equal(t, *c, decoded)
		require.NoError(t, decoded.Verify(testSpace, testAuthor, authentication))
	}
	encoded, err := json.Marshal(c)
	require.NoError(t, err)
	var jsonObj map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encoded, &jsonObj))
	assert.Len(t, jsonObj, 5)
	assert.Contains(t, string(jsonObj["data"]), `"$bytes"`)
}

func TestCommitMalformedJSON(t *testing.T) {
	t.Parallel()
	c, _ := independentCommit(t, [32]byte{})
	for _, field := range []string{"ver", "repo", "space", "rev", "data"} {
		for _, value := range []any{nil, true, []int{1}, map[string]string{"bad": "value"}} {
			obj := independentCommitJSON(t, c)
			obj[field] = value
			data, _ := json.Marshal(obj)
			var out Commit
			assert.Error(t, json.Unmarshal(data, &out), "accepted malformed %s", field)
		}
		obj := independentCommitJSON(t, c)
		delete(obj, field)
		data, _ := json.Marshal(obj)
		var out Commit
		assert.Error(t, json.Unmarshal(data, &out), "accepted missing %s", field)
	}
	for _, size := range []int{0, 31, 33, 64} {
		obj := independentCommitJSON(t, c)
		obj["data"] = map[string]string{"$bytes": base64.RawStdEncoding.EncodeToString(make([]byte, size))}
		data, _ := json.Marshal(obj)
		var out Commit
		assert.Error(t, json.Unmarshal(data, &out), "accepted data length %d", size)
	}
	for _, change := range []func(map[string]any){
		func(o map[string]any) { o["ver"] = 2 },
		func(o map[string]any) { o["rev"] = "bad" },
		func(o map[string]any) { o["repo"] = "author" },
		func(o map[string]any) { o["space"] = string(testSpace) + "/extra" },
		func(o map[string]any) { o["$type"] = nil },
		func(o map[string]any) { o["$type"] = "com.atproto.space.defs#signedCommit" },
		func(o map[string]any) { o["$type"] = "atproto-space-repo" },
		func(o map[string]any) { o["data"] = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" },
		func(o map[string]any) { o["data"] = map[string]any{"$bytes": strings.Repeat("A", 43), "extra": true} },
		func(o map[string]any) { o["data"] = map[string]string{"$bytes": strings.Repeat("A", 43) + "="} },
	} {
		obj := independentCommitJSON(t, c)
		change(obj)
		data, _ := json.Marshal(obj)
		var out Commit
		assert.Error(t, json.Unmarshal(data, &out))
	}
	for _, legacy := range []string{"hash", "ikm", "mac", "sig"} {
		obj := independentCommitJSON(t, c)
		obj[legacy] = map[string]string{"$bytes": strings.Repeat("A", 43)}
		data, _ := json.Marshal(obj)
		var out Commit
		assert.Error(t, json.Unmarshal(data, &out), "accepted obsolete field %s", legacy)
	}
	fixture, _ := json.Marshal(independentCommitJSON(t, c))
	for _, data := range [][]byte{
		append(bytes.Clone(fixture), []byte(" true")...),
		[]byte(strings.Replace(string(fixture), `"ver":1`, `"ver":1.0`, 1)),
		[]byte(strings.Replace(string(fixture), `"ver":1`, `"ver":1,"ver":1`, 1)),
		[]byte(strings.Replace(string(fixture), `"$bytes":`, `"$bytes":"ignored","$bytes":`, 1)),
		[]byte(strings.Replace(string(fixture), `"ver":1`, `"VER":1`, 1)),
	} {
		var out Commit
		assert.Error(t, out.UnmarshalJSON(data))
	}
	original := *c
	assert.Error(t, c.UnmarshalJSON([]byte(`{"ver":2}`)))
	assert.Equal(t, original, *c, "failed JSON decode must not mutate receiver")
}

func TestDecodeSTARCommitMetaDRISL(t *testing.T) {
	t.Parallel()
	c, _ := independentCommit(t, sha256.Sum256([]byte("star-meta")))
	encoded, err := drisl.Marshal(map[string]any{
		"$type": repoArchiveType,
		"ver":   c.Version,
		"repo":  c.Repo.String(),
		"space": c.Space.String(),
		"rev":   c.Revision.String(),
		"data":  c.Data[:],
	})
	require.NoError(t, err)
	decoded, err := decodeSTARCommitMeta(encoded)
	require.NoError(t, err)
	assert.Equal(t, *c, *decoded)

	// Array instead of byte string for data must fail.
	var dataArray [32]int
	arrayEncoded, err := drisl.Marshal(map[string]any{
		"$type": repoArchiveType,
		"ver":   c.Version,
		"repo":  c.Repo.String(),
		"space": c.Space.String(),
		"rev":   c.Revision.String(),
		"data":  dataArray[:],
	})
	require.NoError(t, err)
	_, err = decodeSTARCommitMeta(arrayEncoded)
	assert.Error(t, err)

	// Wrong-cased key must fail.
	wrongCase, err := drisl.Marshal(map[string]any{
		"$type": repoArchiveType,
		"VER":   c.Version,
		"repo":  c.Repo.String(),
		"space": c.Space.String(),
		"rev":   c.Revision.String(),
		"data":  c.Data[:],
	})
	require.NoError(t, err)
	_, err = decodeSTARCommitMeta(wrongCase)
	assert.Error(t, err)
}

func TestCommitConstruction(t *testing.T) {
	t.Parallel()
	c, err := NewCommit(sha256.Sum256([]byte("repo")), testRevision, testSpace, testAuthor)
	require.NoError(t, err)
	auth := referenceAuthentication(c)
	require.NoError(t, c.Verify(testSpace, testAuthor, auth))
	_, err = json.Marshal(c)
	require.NoError(t, err)
	for _, invalid := range []struct {
		space    syntax.SpaceRef
		author   syntax.DID
		revision syntax.TID
	}{{"invalid", testAuthor, testRevision}, {testSpace, "invalid", testRevision}, {testSpace, testAuthor, "invalid"}} {
		_, err := NewCommit([32]byte{}, invalid.revision, invalid.space, invalid.author)
		assert.Error(t, err)
	}
	var missing *Commit
	assert.Error(t, missing.Verify(testSpace, testAuthor, auth))
}

func testCBORText(w *cbg.CborWriter, value string) error {
	if err := w.WriteMajorTypeHeader(cbg.MajTextString, uint64(len(value))); err != nil {
		return err
	}
	_, err := w.Write([]byte(value))
	return err
}

func TestCommitStaticBytesJSONVector(t *testing.T) {
	t.Parallel()
	const fixture = `{"ver":1,"repo":"did:web:author.example","space":"at:space/did:web:authority.example/com.example.space/skey","rev":"3mtwwsccuqy22","data":{"$bytes":"vKXsJ5KymUrpNSNk/CdsSpo4M5wckYJAZTYEZOR6jMM"}}`
	var c Commit
	require.NoError(t, json.Unmarshal([]byte(fixture), &c))
	assert.Equal(t, "bca5ec2792b2994ae9352364fc276c4a9a38339c1c91824065360464e47a8cc3", fmt.Sprintf("%x", c.Data))
	encoded, err := json.Marshal(c)
	require.NoError(t, err)
	obj, err := atdata.UnmarshalJSON(encoded)
	require.NoError(t, err)
	got, ok := obj["data"].(atdata.Bytes)
	require.True(t, ok)
	assert.Equal(t, c.Data[:], []byte(got))
}
