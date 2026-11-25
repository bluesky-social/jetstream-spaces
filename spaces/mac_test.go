package spaces

import (
	"crypto/ecdh"
	"crypto/hmac"
	"crypto/hpke"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"strings"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/dunglas/httpsfv"
	"github.com/stretchr/testify/require"
)

func TestSharedSecretIndependentP256Vector(t *testing.T) {
	t.Parallel()
	// Constructed outside Go with independent affine P-256 arithmetic and
	// HMAC-SHA256 Extract/Expand, using syncer scalar 3 and author scalar 7.
	decode := func(value string) []byte {
		t.Helper()
		data, err := hex.DecodeString(value)
		require.NoError(t, err)
		return data
	}
	syncerPub := decode("045ecbe4d1a6330a44c8f7ef951d4bf165e6c6b721efada985fb41661bc6e7fd6c8734640c4998ff7e374b06ce1a64a2ecd82ab036384fb83d9a79b127a27d5032")
	var authorScalar [32]byte
	authorScalar[31] = 7
	authorECDH, err := ecdh.P256().NewPrivateKey(authorScalar[:])
	require.NoError(t, err)
	authorHPKE, err := hpke.NewDHKEMPrivateKey(authorECDH)
	require.NoError(t, err)
	recipient, err := hpke.NewRecipient(syncerPub, authorHPKE, hpke.HKDFSHA256(), hpke.ExportOnly(), []byte("atproto-mac"))
	require.NoError(t, err)
	secret, err := recipient.Export("", 32)
	require.NoError(t, err)
	require.Equal(t, "6d5583f6c99086921a36ba07358a13195fd4a1da7beb30eff853f05691108baf", hex.EncodeToString(secret))

	// Round-trip newMACRequest (sender) against stdlib HPKE recipient.
	authorPub, err := atcrypto.ParsePublicUncompressedBytesP256(authorECDH.PublicKey().Bytes())
	require.NoError(t, err)
	req, err := newMACRequest(authorPub, repoMACType)
	require.NoError(t, err)
	dict, err := httpsfv.UnmarshalDictionary([]string{req.header})
	require.NoError(t, err)
	member, ok := dict.Get("mac")
	require.True(t, ok)
	keyID, ok := member.(httpsfv.InnerList).Params.Get("keyid")
	require.True(t, ok)
	share, err := atcrypto.ParsePublicDIDKey(keyID.(string))
	require.NoError(t, err)
	rtRecipient, err := hpke.NewRecipient(share.UncompressedBytes(), authorHPKE, hpke.HKDFSHA256(), hpke.ExportOnly(), []byte("atproto-mac"))
	require.NoError(t, err)
	rtSecret, err := rtRecipient.Export("", 32)
	require.NoError(t, err)
	require.Equal(t, req.sharedSecret[:], rtSecret)
}

// The response is signed without the production serializer or verifier.
func TestHTTPSignatureProfiles(t *testing.T) {
	t.Parallel()
	secret := [32]byte{1, 2, 3}
	keyID := "did:key:test-request-key"
	kind := "atproto-space-commit"
	covered := `ver=1, repo="did:web:author.example", space="at:space/did:web:authority.example/com.example.space/skey", rev="3mtwwsccuqy22", data=:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=:`
	baseParams := `("atproto-space-commit";sf);tag="atproto-space-commit"`
	sign := func(params string) http.Header {
		base := `"atproto-space-commit";sf: ` + covered + "\n\"@signature-params\": " + params
		mac := hmac.New(sha256.New, secret[:])
		mac.Write([]byte(base))
		return http.Header{
			"Atproto-Space-Commit": {covered},
			"Signature-Input":      {"renamed=" + params},
			"Signature":            {"renamed=:" + base64.StdEncoding.EncodeToString(mac.Sum(nil)) + ":"},
		}
	}
	request := &macRequest{sharedSecret: secret, kind: kind, keyID: keyID}
	for _, tc := range []struct {
		name, params string
		mutate       func(http.Header)
		valid        bool
	}{
		{name: "arbitrary label", params: baseParams, valid: true},
		{name: "matching keyid", params: baseParams + `;keyid="` + keyID + `"`, valid: true},
		{name: "explicit algorithm", params: baseParams + `;alg="hmac-sha256"`, valid: true},
		{name: "other parameters are signed", params: baseParams + `;created=100;expires=200`, valid: true},
		{name: "normalized dictionary", params: baseParams, mutate: func(h http.Header) { h.Set(kind, strings.ReplaceAll(covered, ", ", ",")) }, valid: true},
		{name: "unrelated signatures", params: baseParams, mutate: func(h http.Header) {
			h.Add("Signature-Input", `other=("date");tag="another-protocol"`)
			h.Add("Signature", `other=:AA==:`)
		}, valid: true},
		{name: "wrong keyid", params: baseParams + `;keyid="other"`},
		{name: "wrong algorithm", params: baseParams + `;alg="ecdsa-p256-sha256"`},
		{name: "missing sf", params: `("atproto-space-commit");tag="atproto-space-commit"`},
		{name: "false sf", params: `("atproto-space-commit";sf=?0);tag="atproto-space-commit"`},
		{name: "extra component parameter", params: `("atproto-space-commit";sf;req);tag="atproto-space-commit"`},
		{name: "wrong covered header", params: `("date";sf);tag="atproto-space-commit"`},
		{name: "extra component", params: `("atproto-space-commit";sf "date");tag="atproto-space-commit"`},
		{name: "wrong tag", params: `("atproto-space-commit";sf);tag="atproto-space-record"`},
		{name: "missing tag", params: `("atproto-space-commit";sf)`},
		{name: "two matching signatures", params: baseParams, mutate: func(h http.Header) { h.Add("Signature-Input", "second="+baseParams) }},
		{name: "missing signature", params: baseParams, mutate: func(h http.Header) { h.Del("Signature") }},
		{name: "missing covered header", params: baseParams, mutate: func(h http.Header) { h.Del(kind) }},
		{name: "changed covered value", params: baseParams, mutate: func(h http.Header) { h.Set(kind, strings.Replace(covered, "ver=1", "ver=2", 1)) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			headers := sign(tc.params)
			if tc.mutate != nil {
				tc.mutate(headers)
			}
			_, err := request.verification(headers)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}
