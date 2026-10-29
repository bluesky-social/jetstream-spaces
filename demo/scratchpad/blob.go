package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
)

type noteBlob struct {
	Type string `json:"$type"`
	Ref  struct {
		Link string `json:"$link"`
	} `json:"ref"`
	MIMEType string `json:"mimeType"`
	Size     int64  `json:"size"`
}

func rawBlobCID(encoded string) (cid.Cid, error) {
	c, err := cid.Decode(encoded)
	if err != nil {
		return cid.Undef, err
	}
	p := c.Prefix()
	if p.Version != 1 || p.Codec != cid.Raw || p.MhType != multihash.SHA2_256 || p.MhLength != sha256.Size {
		return cid.Undef, errors.New("invalid raw SHA-256 blob CID")
	}
	return c, nil
}

func verifyNoteBytes(data []byte, expected cid.Cid, size int64) error {
	if size < 0 || size > maxNoteBytes || int64(len(data)) != size || !utf8.Valid(data) {
		return errors.New("invalid note size or UTF-8")
	}
	actual, err := expected.Prefix().Sum(data)
	if err != nil {
		return err
	}
	if !actual.Equals(expected) {
		return errors.New("note blob integrity mismatch")
	}
	return nil
}

// Validate all local addresses before touching OAuth, identity resolution or a host.
func (a *App) noteAddress(viewer *Viewer, space ManagedSpace) (syntax.SpaceRef, error) {
	if viewer == nil {
		return "", ErrNotSignedIn
	}
	if viewer.DID != space.Owner {
		return "", errors.New("note belongs to another owner")
	}
	if _, err := syntax.ParseDID(space.Owner); err != nil {
		return "", err
	}
	ref, err := syntax.ParseSpaceRef(space.Space)
	if err != nil {
		return "", err
	}
	expected := "at://" + space.Owner + "/space/" + a.cfg.SpaceType + "/self"
	if ref.String() != expected {
		return "", errors.New("note space is not the owner's managed space")
	}
	if _, err := syntax.ParseNSID(a.cfg.Collection); err != nil {
		return "", err
	}
	return ref, nil
}

func (a *App) saveNote(ctx context.Context, viewer *Viewer, space ManagedSpace, text string) (string, error) {
	ref, err := a.noteAddress(viewer, space)
	if err != nil {
		return "", err
	}
	if len(text) > maxNoteBytes || !utf8.ValidString(text) {
		return "", errors.New("invalid note size or UTF-8")
	}
	session, grant, err := a.viewerSession(ctx, viewer)
	if err != nil {
		return "", err
	}
	api := session.APIClient() // Preserve the SDK's OAuth transport.
	req := atclient.NewAPIRequest(http.MethodPost, "com.atproto.repo.uploadBlob", strings.NewReader(text))
	req.Headers.Set("Content-Type", "text/plain")
	req.Headers.Set("Accept", "application/json")
	resp, err := api.Do(ctx, req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil {
		return "", err
	}
	if len(data) > 1<<20 {
		return "", errors.New("blob response too large")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", &atclient.APIError{StatusCode: resp.StatusCode}
	}
	var uploaded struct {
		Blob noteBlob `json:"blob"`
	}
	if err := json.Unmarshal(data, &uploaded); err != nil {
		return "", err
	}
	blob := uploaded.Blob
	c, err := rawBlobCID(blob.Ref.Link)
	if err != nil {
		return "", err
	}
	if blob.Type != "blob" || blob.MIMEType != "text/plain" {
		return "", errors.New("invalid uploaded blob MIME type")
	}
	if err := verifyNoteBytes([]byte(text), c, blob.Size); err != nil {
		return "", err
	}
	current, err := a.store.GrantCurrent(ctx, grant)
	if err != nil {
		return "", err
	}
	if !current {
		return "", ErrNoGrant
	}
	record, err := json.Marshal(struct {
		Type      string   `json:"$type"`
		Body      noteBlob `json:"body"`
		UpdatedAt string   `json:"updatedAt"`
	}{a.cfg.Collection, blob, time.Now().UTC().Format(time.RFC3339Nano)})
	if err != nil {
		return "", err
	}
	var result atproto.SpacePutRecord_Output
	err = nativeRPC(ctx, api, "com.atproto.space.putRecord", nil, &atproto.SpacePutRecord_Input{Space: ref.String(), Repo: space.Owner, Collection: a.cfg.Collection, Rkey: noteKey, Record: record}, &result)
	if err != nil {
		return "", err
	}
	expected := syntax.NewSpaceURI(ref, syntax.DID(space.Owner), syntax.NSID(a.cfg.Collection), syntax.RecordKey(noteKey))
	if result.Uri != expected.String() {
		return "", errors.New("host returned another record URI")
	}
	recordCID, err := cid.Decode(result.Cid)
	if err != nil {
		return "", err
	}
	p := recordCID.Prefix()
	if p.Version != 1 || p.Codec != cid.DagCBOR || p.MhType != multihash.SHA2_256 || p.MhLength != sha256.Size {
		return "", errors.New("invalid record CID")
	}
	return result.Cid, nil
}

func (a *App) deleteNote(ctx context.Context, viewer *Viewer, space ManagedSpace) error {
	ref, err := a.noteAddress(viewer, space)
	if err != nil {
		return err
	}
	session, _, err := a.viewerSession(ctx, viewer)
	if err != nil {
		return err
	}
	return nativeRPC(ctx, session.APIClient(), "com.atproto.space.deleteRecord", nil, struct {
		Space      string `json:"space"`
		Repo       string `json:"repo"`
		Collection string `json:"collection"`
		Rkey       string `json:"rkey"`
	}{ref.String(), space.Owner, a.cfg.Collection, noteKey}, nil)
}

func (a *App) readNoteBlob(ctx context.Context, viewer *Viewer, space ManagedSpace, note Note) (string, Grant, error) {
	ref, err := a.noteAddress(viewer, space)
	if err != nil {
		return "", Grant{}, err
	}
	if note.Space != space.Space || note.DID != space.Owner || note.Collection != a.cfg.Collection || note.Rkey != noteKey || note.MIMEType != "text/plain" || note.Size < 0 || note.Size > maxNoteBytes {
		return "", Grant{}, errors.New("invalid note reference")
	}
	recordCID, err := cid.Decode(note.CID)
	if err != nil {
		return "", Grant{}, err
	}
	p := recordCID.Prefix()
	if p.Version != 1 || p.Codec != cid.DagCBOR || p.MhType != multihash.SHA2_256 || p.MhLength != sha256.Size {
		return "", Grant{}, errors.New("invalid note record CID")
	}
	blobCID, err := rawBlobCID(note.BlobCID)
	if err != nil {
		return "", Grant{}, err
	}
	session, grant, err := a.viewerSession(ctx, viewer)
	if err != nil {
		return "", Grant{}, err
	}
	token, err := spaces.GetDelegationToken(ctx, session.APIClient(), ref)
	if err != nil {
		return "", Grant{}, err
	}
	signer, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		return "", Grant{}, err
	}
	opts := spaces.CredentialExchangeOptions{}
	if a.oauth.Config.IsConfidential() {
		attestation, err := a.oauth.Config.NewClientAttestation(ref.SpaceAuthority())
		if err != nil {
			return "", Grant{}, err
		}
		if attestation == "" {
			return "", Grant{}, errors.New("empty client attestation")
		}
		opts.ClientAttestation = &attestation
	}
	credential, err := a.spaceClient.ExchangeCredential(ctx, ref, token, signer, opts)
	if err != nil {
		return "", Grant{}, err
	}
	body, err := a.spaceClient.Space(ref, credential).Repo(syntax.DID(space.Owner)).GetBlob(ctx, blobCID)
	if err != nil {
		return "", Grant{}, err
	}
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(io.LimitReader(body, note.Size+1))
	if err != nil {
		return "", Grant{}, err
	}
	if err := verifyNoteBytes(data, blobCID, note.Size); err != nil {
		return "", Grant{}, err
	}
	current, err := a.store.GrantCurrent(ctx, grant)
	if err != nil {
		return "", Grant{}, err
	}
	if !current {
		return "", Grant{}, ErrNoGrant
	}
	return string(data), grant, nil
}
