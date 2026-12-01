package spaces

import (
	"crypto/ecdh"
	"crypto/hmac"
	"crypto/hpke"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/dunglas/httpsfv"
	"github.com/ipfs/go-cid"
)

const (
	repoMACType   = "atproto-space-commit"
	recordMACType = "atproto-space-record"
	wantMACHeader = "Accept-Signature"
)

// MACVerification contains opaque authentication material for one HTTP response.
// Pass the value returned by GetRepo to VerifyRepo; it is not serialized in a repo.
type MACVerification struct {
	sharedSecret    [32]byte
	mac             [32]byte
	kind            string
	header          string
	signatureParams string
}

// String redacts sensitive authentication material.
func (*MACVerification) String() string {
	return "[redacted spaces MACVerification]"
}

// LogValue redacts sensitive authentication material in structured logs.
func (*MACVerification) LogValue() slog.Value {
	return slog.StringValue("[redacted spaces MACVerification]")
}

type macRequest struct {
	sharedSecret [32]byte
	kind         string
	keyID        string
	header       string
}

func newMACRequest(author *atcrypto.PublicKeyP256, kind string) (*macRequest, error) {
	if author == nil {
		return nil, fmt.Errorf("missing Spaces author KEM key")
	}
	if kind != repoMACType && kind != recordMACType {
		return nil, fmt.Errorf("unsupported Spaces MAC type: %s", kind)
	}
	hpkePub, err := hpke.DHKEM(ecdh.P256()).NewPublicKey(author.UncompressedBytes())
	if err != nil {
		return nil, fmt.Errorf("constructing HPKE public key: %w", err)
	}
	enc, sender, err := hpke.NewSender(hpkePub, hpke.HKDFSHA256(), hpke.ExportOnly(), []byte("atproto-mac"))
	if err != nil {
		return nil, fmt.Errorf("constructing HPKE sender: %w", err)
	}
	exported, err := sender.Export("", 32)
	if err != nil {
		return nil, fmt.Errorf("exporting HPKE shared secret: %w", err)
	}
	if len(exported) != 32 {
		return nil, fmt.Errorf("unexpected HPKE shared secret length: %d", len(exported))
	}
	share, err := atcrypto.ParsePublicUncompressedBytesP256(enc)
	if err != nil {
		return nil, err
	}
	keyID := share.DIDKey()
	return &macRequest{
		sharedSecret: [32]byte(exported),
		kind:         kind,
		keyID:        keyID,
		header:       `mac=("` + kind + `";sf);keyid="` + keyID + `";tag="` + kind + `"`,
	}, nil
}

func (request *macRequest) verification(headers http.Header) (*MACVerification, error) {
	inputs, err := httpsfv.UnmarshalDictionary(headers.Values("Signature-Input"))
	if err != nil {
		return nil, fmt.Errorf("invalid Signature-Input: %w", err)
	}
	var label string
	var selected httpsfv.InnerList
	for _, name := range inputs.Names() {
		member, _ := inputs.Get(name)
		list, ok := member.(httpsfv.InnerList)
		if !ok {
			continue
		}
		tag, _ := list.Params.Get("tag")
		if tag != request.kind {
			continue
		}
		if label != "" {
			return nil, fmt.Errorf("multiple Spaces MAC signatures with tag %s", request.kind)
		}
		label, selected = name, list
	}
	if label == "" {
		return nil, fmt.Errorf("missing Spaces MAC signature with tag %s", request.kind)
	}
	if len(selected.Items) != 1 || selected.Items[0].Value != request.kind {
		return nil, fmt.Errorf("incorrect Spaces MAC covered components")
	}
	sf, ok := selected.Items[0].Params.Get("sf")
	if !ok || sf != true || len(selected.Items[0].Params.Names()) != 1 {
		return nil, fmt.Errorf("spaces MAC component requires only the sf flag")
	}
	if key, ok := selected.Params.Get("keyid"); ok && key != request.keyID {
		return nil, fmt.Errorf("spaces MAC keyid does not match request")
	}
	if alg, ok := selected.Params.Get("alg"); ok && alg != "hmac-sha256" {
		return nil, fmt.Errorf("unsupported Spaces MAC algorithm")
	}
	signatureParams, err := httpsfv.Marshal(selected)
	if err != nil {
		return nil, err
	}
	dictionary, err := httpsfv.UnmarshalDictionary(headers.Values(request.kind))
	if err != nil || len(dictionary.Names()) == 0 {
		return nil, fmt.Errorf("missing or invalid %s header", request.kind)
	}
	covered, err := httpsfv.Marshal(dictionary)
	if err != nil {
		return nil, err
	}
	signatures, err := httpsfv.UnmarshalDictionary(headers.Values("Signature"))
	if err != nil {
		return nil, fmt.Errorf("invalid Signature: %w", err)
	}
	value, _ := signatures.Get(label)
	item, ok := value.(httpsfv.Item)
	if !ok {
		return nil, fmt.Errorf("missing Spaces MAC signature value")
	}
	mac, ok := item.Value.([]byte)
	if !ok || len(mac) != sha256.Size || len(item.Params.Names()) != 0 {
		return nil, fmt.Errorf("spaces response MAC must be a 32-byte sequence")
	}
	result := &MACVerification{
		sharedSecret:    request.sharedSecret,
		mac:             [32]byte(mac),
		kind:            request.kind,
		header:          covered,
		signatureParams: signatureParams,
	}
	if err := result.verify(); err != nil {
		return nil, err
	}
	return result, nil
}

func (a *MACVerification) verify() error {
	if a == nil || a.kind == "" || a.header == "" || a.signatureParams == "" {
		return fmt.Errorf("missing Spaces response authentication")
	}
	base := `"` + a.kind + `";sf: ` + a.header + "\n\"@signature-params\": " + a.signatureParams
	mac := hmac.New(sha256.New, a.sharedSecret[:])
	_, _ = mac.Write([]byte(base))
	if !hmac.Equal(mac.Sum(nil), a.mac[:]) {
		return fmt.Errorf("spaces response MAC mismatch")
	}
	return nil
}

func requiredMACItem(dictionary *httpsfv.Dictionary, name string) (httpsfv.Item, error) {
	member, ok := dictionary.Get(name)
	if ok {
		if item, ok := member.(httpsfv.Item); ok {
			return item, nil
		}
	}
	return httpsfv.Item{}, fmt.Errorf("missing or invalid Spaces response field %s", name)
}

func (a *MACVerification) commit() (*Commit, error) {
	if err := a.verify(); err != nil {
		return nil, err
	}
	if a.kind != repoMACType {
		return nil, fmt.Errorf("expected Spaces commit MAC")
	}
	dictionary, err := httpsfv.UnmarshalDictionary([]string{a.header})
	if err != nil {
		return nil, err
	}
	stringValue := func(name string) (string, error) {
		item, err := requiredMACItem(dictionary, name)
		if err != nil {
			return "", err
		}
		value, ok := item.Value.(string)
		if !ok {
			return "", fmt.Errorf("invalid Spaces commit %s", name)
		}
		return value, nil
	}
	repo, err := stringValue("repo")
	if err != nil {
		return nil, err
	}
	space, err := stringValue("space")
	if err != nil {
		return nil, err
	}
	rev, err := stringValue("rev")
	if err != nil {
		return nil, err
	}
	ver, err := requiredMACItem(dictionary, "ver")
	if err != nil {
		return nil, err
	}
	version, ok := ver.Value.(int64)
	if !ok {
		return nil, fmt.Errorf("invalid Spaces commit version")
	}
	data, err := requiredMACItem(dictionary, "data")
	if err != nil {
		return nil, err
	}
	digest, ok := data.Value.([]byte)
	if !ok || len(digest) != 32 {
		return nil, fmt.Errorf("invalid Spaces commit digest")
	}
	commit := &Commit{
		Version:  version,
		Repo:     syntax.DID(repo),
		Space:    syntax.SpaceRef(space),
		Revision: syntax.TID(rev),
		Data:     [32]byte(digest),
	}
	return commit, commit.validate()
}

func verifyRecordMAC(uri syntax.SpaceURI, recordCID cid.Cid, authentication *MACVerification) error {
	if err := authentication.verify(); err != nil {
		return err
	}
	if authentication.kind != recordMACType {
		return fmt.Errorf("expected Spaces record MAC")
	}
	dictionary, err := httpsfv.UnmarshalDictionary([]string{authentication.header})
	if err != nil {
		return err
	}
	address, err := requiredMACItem(dictionary, "uri")
	if err != nil {
		return err
	}
	encodedCID, err := requiredMACItem(dictionary, "cid")
	if err != nil {
		return err
	}
	value, ok := encodedCID.Value.(string)
	if !ok {
		return fmt.Errorf("invalid Spaces record CID header")
	}
	actual, err := parseRecordCID(value)
	if err != nil {
		return err
	}
	if address.Value != uri.String() || !actual.Equals(recordCID) {
		return fmt.Errorf("spaces record header does not match response")
	}
	return nil
}
