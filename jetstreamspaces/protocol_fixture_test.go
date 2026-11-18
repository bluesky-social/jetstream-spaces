package jetstreamspaces

import (
	"bytes"
	"crypto/ecdh"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/syntax"
	lexutil "github.com/bluesky-social/indigo/lex/util"
	"github.com/dunglas/httpsfv"
	"github.com/ipfs/go-cid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Each upstream fixture owns its KEM key. Reused author DIDs in independent
// tests therefore cannot replace another server's authentication material.
type fixtureHost struct {
	t   *testing.T
	kem *ecdh.PrivateKey
}

func newFixtureHost(t *testing.T) *fixtureHost {
	t.Helper()
	key, err := ecdh.P256().GenerateKey(rand.Reader)
	require.NoError(t, err)
	return &fixtureHost{t: t, kem: key}
}

func (h *fixtureHost) identity(did syntax.DID, host string, signer atcrypto.PrivateKey) identity.Identity {
	h.t.Helper()
	kem, err := atcrypto.ParsePublicUncompressedBytesP256(h.kem.PublicKey().Bytes())
	require.NoError(h.t, err)
	public, err := signer.PublicKey()
	require.NoError(h.t, err)
	return identity.ParseIdentity(&identity.DIDDocument{
		DID: did,
		VerificationMethod: []identity.DocVerificationMethod{
			{ID: did.String() + "#atproto", Controller: did.String(), Type: "Multikey", PublicKeyMultibase: public.Multibase()},
			{ID: did.String() + "#atproto_kem", Controller: did.String(), Type: "Multikey", PublicKeyMultibase: kem.Multibase()},
		},
		Service: []identity.DocService{{ID: "#atproto_pds", Type: "AtprotoPersonalDataServer", ServiceEndpoint: host}},
	})
}

func fixtureCommitContext(ref syntax.SpaceRef, did syntax.DID, rev syntax.TID, data [32]byte) []byte {
	return []byte(fmt.Sprintf(`ver=1, repo=%q, space=%q, rev=%q, data=:%s:`, did, ref, rev, base64.StdEncoding.EncodeToString(data[:])))
}
func fixtureRecordContext(uri syntax.SpaceURI, recordCID cid.Cid) []byte {
	return []byte(fmt.Sprintf(`uri=%q, cid=%q`, uri, recordCID))
}

const fixtureMACFaultHeader = "Fixture-Mac-Fault"

// Faults are explicit so the response middleware never repairs an intentionally
// missing or bad MAC. This private control header is never sent over HTTP.
func fixtureMACFault(w http.ResponseWriter, fault string) {
	w.Header().Set(fixtureMACFaultHeader, fault)
}

// Compute the host side independently: P-256 ECDH, RFC 9180 labeled HKDF
// extract/expand, then the protocol HMAC. No SDK MAC or shared-secret helpers.
func (h *fixtureHost) setMAC(w http.ResponseWriter, req *http.Request, kind string, message []byte) {
	h.t.Helper()
	fault := w.Header().Get(fixtureMACFaultHeader)
	w.Header().Del(fixtureMACFaultHeader)
	if fault == "missing" {
		w.Header().Del("Signature")
		return
	}
	dictionary, err := httpsfv.UnmarshalDictionary(req.Header.Values("Accept-Signature"))
	if !assert.NoError(h.t, err) {
		return
	}
	member, ok := dictionary.Get("mac")
	if !assert.True(h.t, ok) {
		return
	}
	params := member.(httpsfv.InnerList)
	tag, _ := params.Params.Get("tag")
	require.Equal(h.t, kind, tag)
	keyID, _ := params.Params.Get("keyid")
	key, err := atcrypto.ParsePublicDIDKey(keyID.(string))
	require.NoError(h.t, err)
	public, err := ecdh.P256().NewPublicKey(key.UncompressedBytes())
	require.NoError(h.t, err)
	dh, err := h.kem.ECDH(public)
	require.NoError(h.t, err)
	secret := fixtureHPKEExport(dh, public.Bytes(), h.kem.PublicKey().Bytes())
	signatureParams := strings.TrimPrefix(req.Header.Get("Accept-Signature"), "mac=")
	base := `"` + kind + `";sf: ` + string(message) + "\n\"@signature-params\": " + signatureParams
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(base))
	value := mac.Sum(nil)
	if fault == "bad" {
		value[0] ^= 1
	}
	w.Header().Set(kind, string(message))
	w.Header().Set("Signature-Input", "fixture-mac="+signatureParams)
	w.Header().Set("Signature", "fixture-mac=:"+base64.StdEncoding.EncodeToString(value)+":")
	w.Header().Set("Vary", "Accept-Signature")
}

func fixtureHPKEExport(dh, enc, author []byte) []byte {
	extract := func(id string, salt []byte, label string, value []byte) []byte {
		mac := hmac.New(sha256.New, salt)
		mac.Write([]byte("HPKE-v1" + id + label))
		mac.Write(value)
		return mac.Sum(nil)
	}
	expand := func(id string, key []byte, label string, info []byte) []byte {
		mac := hmac.New(sha256.New, key)
		mac.Write([]byte{0, 32})
		mac.Write([]byte("HPKE-v1" + id + label))
		mac.Write(info)
		mac.Write([]byte{1})
		return mac.Sum(nil)
	}
	const kem = "KEM\x00\x10"
	const suite = "HPKE\x00\x10\x00\x01\xff\xff"
	kemSecret := expand(kem, extract(kem, nil, "eae_prk", dh), "shared_secret", append(append([]byte(nil), enc...), author...))
	context := append([]byte{0}, extract(suite, nil, "psk_id_hash", nil)...)
	context = append(context, extract(suite, nil, "info_hash", []byte("atproto-mac"))...)
	exporter := expand(suite, extract(suite, kemSecret, "secret", nil), "exp", context)
	return expand(suite, exporter, "sec", nil)
}

func fixtureSTARSnapshot(ref syntax.SpaceRef, did syntax.DID, rev syntax.TID, digest [32]byte, records []fixtureRecord) ([]byte, error) {
	metadata, err := atdata.MarshalCBOR(map[string]any{
		"$type": "atproto-space-repo", "ver": int64(1), "repo": did.String(),
		"space": ref.String(), "rev": rev.String(), "data": atdata.Bytes(digest[:]),
	})
	if err != nil {
		return nil, err
	}
	ordered := append([]fixtureRecord(nil), records...)
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].collection.String()+"/"+ordered[i].rkey.String() < ordered[j].collection.String()+"/"+ordered[j].rkey.String()
	})
	out := []byte{0x2a, 0x6c, 0x01, 0x00}
	out = binary.AppendUvarint(out, uint64(len(metadata)))
	out = append(out, metadata...)
	for _, record := range ordered {
		out = append(out, 1)
		path := record.collection.String() + "/" + record.rkey.String()
		out = binary.AppendUvarint(out, uint64(len(path)))
		out = append(out, path...)
		out = binary.AppendUvarint(out, uint64(len(record.data)))
		out = append(out, record.data...)
	}
	return append(out, 0), nil
}

func fixtureSTARCommit(body []byte) (*spaces.Commit, error) {
	if len(body) < 5 || !bytes.Equal(body[:4], []byte{0x2a, 0x6c, 0x01, 0x00}) {
		return nil, fmt.Errorf("missing STAR magic")
	}
	size, n := binary.Uvarint(body[4:])
	if n <= 0 || size > uint64(len(body)-4-n) {
		return nil, fmt.Errorf("invalid STAR metadata length")
	}
	metadata, err := atdata.UnmarshalCBOR(body[4+n : 4+n+int(size)])
	if err != nil {
		return nil, err
	}
	data, ok := metadata["data"].(atdata.Bytes)
	if !ok || len(data) != 32 {
		return nil, fmt.Errorf("invalid STAR metadata digest")
	}
	return &spaces.Commit{Version: 1, Space: syntax.SpaceRef(metadata["space"].(string)), Repo: syntax.DID(metadata["repo"].(string)), Revision: syntax.TID(metadata["rev"].(string)), Data: [32]byte(data)}, nil
}

// Authenticate from the first metadata frame, not EOF. Preserve Flush so tests
// can hold a complete archive open without publishing its staged records.
type fixtureSTARWriter struct {
	http.ResponseWriter
	host    *fixtureHost
	req     *http.Request
	status  int
	started bool
}

func (w *fixtureSTARWriter) WriteHeader(status int) {
	if w.started || w.status != 0 {
		return
	}
	w.status = status
	if status < 200 || status >= 300 {
		w.started = true
		w.ResponseWriter.WriteHeader(status)
	}
}

func (w *fixtureSTARWriter) Write(p []byte) (int, error) {
	if !w.started {
		if w.status == 0 {
			w.status = http.StatusOK
		}
		if w.Header().Get("Signature") == "" {
			if commit, err := fixtureSTARCommit(p); err == nil {
				w.host.setMAC(w, w.req, "atproto-space-commit", fixtureCommitContext(commit.Space, commit.Repo, commit.Revision, commit.Data))
			}
		}
		w.Header().Del(fixtureMACFaultHeader)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.started = true
		w.ResponseWriter.WriteHeader(w.status)
	}
	return w.ResponseWriter.Write(p)
}

func (w *fixtureSTARWriter) Flush() {
	if !w.started {
		_, _ = w.Write(nil)
	}
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

// JSON responses authenticate the actual returned head or URI/CID. Snapshots
// retain streaming and clean-EOF semantics instead of buffering whole archives.
func (h *fixtureHost) handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/xrpc/com.atproto.space.getRepo" {
			stream := &fixtureSTARWriter{ResponseWriter: w, host: h, req: req}
			next.ServeHTTP(stream, req)
			if !stream.started {
				_, _ = stream.Write(nil)
			}
			return
		}
		response := httptest.NewRecorder()
		next.ServeHTTP(response, req)
		if response.Code >= 200 && response.Code < 300 && req.Header.Get("Accept-Signature") != "" && response.Header().Get("Signature") == "" {
			var commit *spaces.Commit
			var err error
			switch req.URL.Path {
			case "/xrpc/com.atproto.space.listRepoOps", "/xrpc/com.atproto.space.getLatestCommit":
				var page struct {
					Commit *spaces.Commit `json:"commit"`
				}
				err = json.Unmarshal(response.Body.Bytes(), &page)
				commit = page.Commit
			case "/xrpc/com.atproto.space.getRecord":
				var record struct {
					URI syntax.SpaceURI `json:"uri"`
					CID string          `json:"cid"`
				}
				err = json.Unmarshal(response.Body.Bytes(), &record)
				if err == nil {
					var recordCID cid.Cid
					recordCID, err = cid.Decode(record.CID)
					if err == nil {
						h.setMAC(response, req, "atproto-space-record", fixtureRecordContext(record.URI, recordCID))
					}
				}
			}
			if err == nil && commit != nil {
				h.setMAC(response, req, "atproto-space-commit", fixtureCommitContext(commit.Space, commit.Repo, commit.Revision, commit.Data))
			}
		}
		response.Header().Del(fixtureMACFaultHeader)
		for key, values := range response.Header() {
			w.Header()[key] = values
		}
		w.WriteHeader(response.Code)
		_, _ = w.Write(response.Body.Bytes())
	})
}

type fixtureWriter struct {
	Did, RepoRev, SpaceRev string
	Data                   lexutil.LexBytes
	Removed                bool
}
type fixtureWriterPage struct {
	Repos  []fixtureWriter
	Cursor *string
}

func (p fixtureWriterPage) MarshalJSON() ([]byte, error) {
	out := atproto.SpaceListWriters_Output{Repos: make([]atproto.SpaceListWriters_Output_Repos_Elem, 0, len(p.Repos)), Cursor: p.Cursor}
	for _, entry := range p.Repos {
		var update atproto.SpaceListWriters_Output_Repos_Elem
		if entry.Removed {
			update.SpaceDefs_RepoRemoved = &atproto.SpaceDefs_RepoRemoved{Repo: entry.Did, SpaceRev: entry.SpaceRev}
		} else {
			update.SpaceDefs_RepoWrite = &atproto.SpaceDefs_RepoWrite{Repo: entry.Did, RepoRev: entry.RepoRev, SpaceRev: entry.SpaceRev, Data: entry.Data}
		}
		out.Repos = append(out.Repos, update)
	}
	return json.Marshal(out)
}

func fixtureNotificationBody(t *testing.T, m *Manager, input repoNotification) []byte {
	t.Helper()
	revision := input.RepoRev
	if input.SpaceRev != nil {
		revision = *input.SpaceRev
	}
	body, err := json.Marshal(map[string]any{"space": input.Space, "token": m.notificationToken(syntax.SpaceRef(input.Space)), "update": map[string]any{
		"$type": "com.atproto.space.defs#repoWrite", "repo": input.Repo, "repoRev": input.RepoRev, "data": input.Data, "spaceRev": revision, "prevSpaceRev": input.PrevSpaceRev,
	}})
	require.NoError(t, err)
	return body
}
