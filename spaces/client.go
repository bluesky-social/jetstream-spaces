package spaces

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
	"net/http"

	"github.com/bluesky-social/indigo/api/agnostic"
	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	lexutil "github.com/bluesky-social/indigo/lex/util"
	"github.com/ipfs/go-cid"
)

const (
	maxErrorBodySize       = 64 << 10
	maxCommitResponseSize  = 64 << 10
	maxRecordResponseSize  = atdata.MAX_JSON_RECORD_SIZE + (64 << 10)
	maxOpsPageResponseSize = 64 << 20
)

// Client provides stateless protocol operations. Consumers own credential
// replacement, pagination, checkpoints, scheduling, and retry policy.
type Client struct {
	directory  identity.Directory
	httpClient *http.Client
	headers    http.Header
}

// Space and its Repo handles retain the credential supplied at construction.
// Constructing either handle performs no resolution or credential exchange.
type Space struct {
	client     *Client
	ref        syntax.SpaceRef
	credential *Credential
}

type Repo struct {
	space  *Space
	author syntax.DID
}

// NewClient performs no network requests. Nil transport and directory options
// select Indigo's existing HTTP and identity defaults.
func NewClient(opts ClientOptions) *Client {
	base := atclient.NewAPIClient("")
	for name, values := range opts.Headers.Clone() {
		base.Headers[http.CanonicalHeaderKey(name)] = values
	}
	dir := opts.Directory
	if dir == nil {
		dir = identity.DefaultDirectory()
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = base.Client
	}
	return &Client{directory: dir, httpClient: httpClient, headers: base.Headers}
}

// Space accepts nil credentials for resolution-only use.
func (c *Client) Space(ref syntax.SpaceRef, credential *Credential) *Space {
	return &Space{client: c, ref: ref, credential: credential}
}

func (s *Space) Repo(author syntax.DID) *Repo {
	return &Repo{space: s, author: author}
}

func (c *Client) ResolveSpaceHost(ctx context.Context, ref syntax.SpaceRef) (string, error) {
	ident, err := c.directory.LookupDID(ctx, ref.SpaceAuthority())
	if err != nil {
		return "", err
	}
	host := ident.PDSEndpoint()
	if host == "" {
		return "", fmt.Errorf("space authority does not declare a PDS host: %s", ref.SpaceAuthority())
	}
	return host, nil
}

func (c *Client) ResolveRepoHost(ctx context.Context, author syntax.DID) (string, error) {
	ident, err := c.directory.LookupDID(ctx, author)
	if err != nil {
		return "", err
	}
	host := ident.PDSEndpoint()
	if host == "" {
		return "", fmt.Errorf("repo account does not declare a PDS host: %s", author)
	}
	return host, nil
}

func (s *Space) ResolveHost(ctx context.Context) (string, error) {
	return s.client.ResolveSpaceHost(ctx, s.ref)
}

func (r *Repo) ResolveHost(ctx context.Context) (string, error) {
	return r.space.client.ResolveRepoHost(ctx, r.author)
}

func (c *Client) apiClient(host string, auth atclient.AuthMethod) *atclient.APIClient {
	return &atclient.APIClient{
		Client: c.httpClient, Host: host, Headers: c.headers, Auth: auth,
	}
}

func (s *Space) authenticatedClient(ctx context.Context) (*atclient.APIClient, error) {
	if s.credential == nil || s.credential.signer == nil || s.credential.token == "" {
		return nil, ErrMissingCredential
	}
	host, err := s.ResolveHost(ctx)
	if err != nil {
		return nil, err
	}
	return s.client.apiClient(host, &credentialAuth{
		credential: s.credential, audience: s.ref.SpaceAuthority(),
	}), nil
}

func (r *Repo) authenticatedClient(ctx context.Context) (*atclient.APIClient, error) {
	rpc, _, err := r.requestClient(ctx, "")
	return rpc, err
}

func (r *Repo) requestClient(ctx context.Context, macType string) (*atclient.APIClient, *macRequest, error) {
	if r.space.credential == nil || r.space.credential.signer == nil || r.space.credential.token == "" {
		return nil, nil, ErrMissingCredential
	}
	ident, err := r.space.client.directory.LookupDID(ctx, r.author)
	if err != nil {
		return nil, nil, err
	}
	host := ident.PDSEndpoint()
	if host == "" {
		return nil, nil, fmt.Errorf("repo account does not declare a PDS host: %s", r.author)
	}
	var request *macRequest
	if macType != "" {
		key, err := kemPublicKey(ident)
		if err != nil {
			return nil, nil, fmt.Errorf("resolving repo KEM key for %s: %w", r.author, err)
		}
		request, err = newMACRequest(key, macType)
		if err != nil {
			return nil, nil, err
		}
	}
	return r.space.client.apiClient(host, &credentialAuth{
		credential: r.space.credential, audience: r.author,
	}), request, nil
}

func kemPublicKey(ident *identity.Identity) (*atcrypto.PublicKeyP256, error) {
	if ident == nil {
		return nil, identity.ErrKeyNotDeclared
	}
	vm, ok := ident.Keys["atproto_kem"]
	if !ok {
		return nil, identity.ErrKeyNotDeclared
	}
	if vm.Type != "Multikey" {
		return nil, fmt.Errorf("#atproto_kem key must have type Multikey")
	}
	pub, err := ident.GetPublicKey("atproto_kem")
	if err != nil {
		return nil, err
	}
	p256, ok := pub.(*atcrypto.PublicKeyP256)
	if !ok {
		return nil, fmt.Errorf("#atproto_kem key must use P-256")
	}
	return p256, nil
}

func (s *Space) ListWriters(ctx context.Context, opts ListWritersOptions) (*WriterPage, error) {
	rpc, err := s.authenticatedClient(ctx)
	if err != nil {
		return nil, err
	}
	params := map[string]any{"space": s.ref.String()}
	if opts.Cursor != nil {
		params["cursor"] = *opts.Cursor
	}
	if opts.Limit != nil {
		params["limit"] = *opts.Limit
	}
	var out atproto.SpaceListWriters_Output
	if err := rpc.LexDo(ctx, lexutil.Query, "", "com.atproto.space.listWriters", params, nil, &out); err != nil {
		return nil, err
	}
	if out.Repos == nil {
		return nil, fmt.Errorf("repo discovery response is missing the required repos array")
	}
	page := &WriterPage{Repos: make([]WriterInfo, len(out.Repos)), Cursor: out.Cursor}
	for i, entry := range out.Repos {
		var repo, revision string
		var info WriterInfo
		switch {
		case entry == nil:
			return nil, fmt.Errorf("unsupported writer-set update")
		case entry.SpaceDefs_RepoWrite != nil:
			update := entry.SpaceDefs_RepoWrite
			repo, revision = update.Repo, update.SpaceRev
			parsed, err := syntax.ParseTID(update.RepoRev)
			if err != nil {
				return nil, fmt.Errorf("invalid writer repoRev: %w", err)
			}
			if len(update.Data) != 32 {
				return nil, fmt.Errorf("writer digest must be 32 bytes")
			}
			info.RepoRev, info.Data = parsed, [32]byte(update.Data)
		case entry.SpaceDefs_RepoRemoved != nil:
			update := entry.SpaceDefs_RepoRemoved
			repo, revision, info.Removed = update.Repo, update.SpaceRev, true
		default:
			return nil, fmt.Errorf("unsupported writer-set update")
		}
		var err error
		info.Author, err = syntax.ParseDID(repo)
		if err != nil {
			return nil, fmt.Errorf("invalid writer repo: %w", err)
		}
		info.SpaceRev, err = syntax.ParseTID(revision)
		if err != nil {
			return nil, fmt.Errorf("invalid writer spaceRev: %w", err)
		}
		page.Repos[i] = info
	}
	return page, nil
}

// GetRepo returns a raw STAR stream and its response authentication material.
// Pass Authentication to VerifyRepo before accepting the archive. The caller
// owns the successful stream; failures close their bodies and retain APIError.
func (r *Repo) GetRepo(ctx context.Context) (*RepoDownload, error) {
	rpc, request, err := r.requestClient(ctx, repoMACType)
	if err != nil {
		return nil, err
	}
	req := r.streamRequest("com.atproto.space.getRepo", "application/vnd.dasl.star")
	req.Headers.Set(wantMACHeader, request.header)
	resp, err := doResponse(ctx, rpc, req)
	if err != nil {
		return nil, err
	}
	authentication, err := request.verification(resp.Header)
	if err != nil {
		_ = resp.Body.Close()
		return nil, err
	}
	return &RepoDownload{ReadCloser: resp.Body, Authentication: authentication}, nil
}

func (r *Repo) ListOps(ctx context.Context, opts ListOpsOptions) (*OpsPage, error) {
	req := r.streamRequest("com.atproto.space.listRepoOps", "application/json")
	// Transport cursors are opaque and take precedence over since revisions.
	if opts.Cursor != nil {
		req.QueryParams.Set("cursor", *opts.Cursor)
	} else if opts.Since != nil {
		req.QueryParams.Set("since", opts.Since.String())
	}
	if opts.Limit != nil {
		req.QueryParams.Set("limit", fmt.Sprint(*opts.Limit))
	}
	if opts.ExcludeValues != nil {
		req.QueryParams.Set("excludeValues", fmt.Sprint(*opts.ExcludeValues))
	}
	var out struct {
		Commit *Commit                              `json:"commit,omitempty"`
		Cursor *string                              `json:"cursor,omitempty"`
		Ops    []*agnostic.SpaceListRepoOps_OpEntry `json:"ops"`
	}
	authentication, err := r.getMACJSON(ctx, req, repoMACType, maxOpsPageResponseSize, &out)
	if err != nil {
		return nil, err
	}
	if out.Ops == nil {
		return nil, fmt.Errorf("repo ops response is missing the required ops array")
	}
	if out.Commit == nil {
		return nil, fmt.Errorf("repo ops response is missing the required commit")
	}
	page := &OpsPage{Ops: make([]Operation, len(out.Ops)), Cursor: out.Cursor, Head: out.Commit}
	for i, entry := range out.Ops {
		if entry == nil {
			return nil, fmt.Errorf("invalid null operation entry")
		}
		rev, err := syntax.ParseTID(entry.Rev)
		if err != nil {
			return nil, fmt.Errorf("invalid operation revision: %w", err)
		}
		collection, err := syntax.ParseNSID(entry.Collection)
		if err != nil {
			return nil, fmt.Errorf("invalid operation collection: %w", err)
		}
		rkey, err := syntax.ParseRecordKey(entry.Rkey)
		if err != nil {
			return nil, fmt.Errorf("invalid operation record key: %w", err)
		}
		current, err := optionalRecordCID(entry.Cid)
		if err != nil {
			return nil, fmt.Errorf("invalid operation CID: %w", err)
		}
		prev, err := optionalRecordCID(entry.Prev)
		if err != nil {
			return nil, fmt.Errorf("invalid previous operation CID: %w", err)
		}
		page.Ops[i] = Operation{
			Revision: rev, Collection: collection, Rkey: rkey, CID: current, Prev: prev,
			Value: optionalRawValue(entry.Value),
		}
	}
	if err := page.Head.Verify(r.space.ref, r.author, authentication); err != nil {
		return nil, err
	}
	return page, nil
}

func (r *Repo) GetRecord(ctx context.Context, collection syntax.NSID, rkey syntax.RecordKey) (*Record, error) {
	req := r.streamRequest("com.atproto.space.getRecord", "application/json")
	req.QueryParams.Set("collection", collection.String())
	req.QueryParams.Set("rkey", rkey.String())
	var out agnostic.SpaceGetRecord_Output
	authentication, err := r.getMACJSON(ctx, req, recordMACType, maxRecordResponseSize, &out)
	if err != nil {
		return nil, err
	}
	uri, err := syntax.ParseSpaceURI(out.Uri)
	if err != nil {
		return nil, fmt.Errorf("invalid returned space record URI: %w", err)
	}
	if uri != NewSpaceURI(r.space.ref, r.author, collection, rkey) {
		return nil, fmt.Errorf("returned space record URI does not match the request")
	}
	recordCID, err := parseRecordCID(out.Cid)
	if err != nil {
		return nil, fmt.Errorf("invalid returned record CID: %w", err)
	}
	if err := verifyRecordMAC(uri, recordCID, authentication); err != nil {
		return nil, err
	}
	raw := optionalRawValue(out.Value)
	object, err := decodeRecordJSON(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid returned record: %w", err)
	}
	encoded, err := atdata.MarshalCBOR(object)
	if err != nil {
		return nil, err
	}
	if err := verifyBlockIntegrity(encoded, recordCID); err != nil {
		return nil, err
	}
	return &Record{URI: uri, CID: recordCID, Value: raw}, nil
}

func (r *Repo) GetLatestCommit(ctx context.Context) (*Commit, error) {
	req := r.streamRequest("com.atproto.space.getLatestCommit", "application/json")
	var out struct {
		Commit *Commit `json:"commit"`
	}
	authentication, err := r.getMACJSON(ctx, req, repoMACType, maxCommitResponseSize, &out)
	if err != nil {
		return nil, err
	}
	if out.Commit == nil {
		return nil, fmt.Errorf("latest commit response is missing the required commit")
	}
	if err := out.Commit.Verify(r.space.ref, r.author, authentication); err != nil {
		return nil, err
	}
	return out.Commit, nil
}

// GetBlob returns an unverified blob stream. The caller must close it on success.
func (r *Repo) GetBlob(ctx context.Context, blobCID cid.Cid) (io.ReadCloser, error) {
	if err := validateBlobCID(blobCID); err != nil {
		return nil, err
	}
	rpc, err := r.authenticatedClient(ctx)
	if err != nil {
		return nil, err
	}
	req := r.streamRequest("com.atproto.space.getBlob", "*/*")
	req.QueryParams.Set("cid", blobCID.String())
	return getStream(ctx, rpc, req)
}

func (r *Repo) streamRequest(endpoint syntax.NSID, accept string) *atclient.APIRequest {
	req := atclient.NewAPIRequest(http.MethodGet, endpoint, nil)
	req.Headers.Set("Accept", accept)
	req.QueryParams.Set("space", r.space.ref.String())
	req.QueryParams.Set("repo", r.author.String())
	return req
}

func getStream(ctx context.Context, rpc *atclient.APIClient, req *atclient.APIRequest) (io.ReadCloser, error) {
	resp, err := doResponse(ctx, rpc, req)
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

func doResponse(ctx context.Context, rpc *atclient.APIClient, req *atclient.APIRequest) (*http.Response, error) {
	resp, err := rpc.Do(ctx, req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp, nil
	}
	defer func() { _ = resp.Body.Close() }()
	var body atclient.ErrorBody
	if err := jsonv2.UnmarshalRead(io.LimitReader(resp.Body, maxErrorBodySize), &body); err != nil {
		return nil, &atclient.APIError{StatusCode: resp.StatusCode}
	}
	return nil, body.APIError(resp.StatusCode)
}

func (r *Repo) getMACJSON(ctx context.Context, req *atclient.APIRequest, kind string, limit int64, out any) (*MACVerification, error) {
	rpc, request, err := r.requestClient(ctx, kind)
	if err != nil {
		return nil, err
	}
	req.Headers.Set(wantMACHeader, request.header)
	resp, err := doResponse(ctx, rpc, req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	// Authenticate the response MAC headers before reading or decoding the body.
	authentication, err := request.verification(resp.Header)
	if err != nil {
		return nil, err
	}
	data, err := readLimited(resp.Body, limit)
	if err != nil {
		return nil, fmt.Errorf("reading Spaces response: %w", err)
	}
	if err := jsonv2.Unmarshal(data, out); err != nil {
		return nil, fmt.Errorf("decoding Spaces response: %w", err)
	}
	return authentication, nil
}

func readLimited(r io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("response exceeds %d byte limit", limit)
	}
	return data, nil
}

func optionalRecordCID(encoded *string) (*cid.Cid, error) {
	if encoded == nil {
		return nil, nil
	}
	parsed, err := parseRecordCID(*encoded)
	if err != nil {
		return nil, err
	}
	return &parsed, nil
}

func optionalRawValue(value *json.RawMessage) json.RawMessage {
	if value == nil {
		return nil
	}
	return *value
}
