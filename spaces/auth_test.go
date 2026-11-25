package spaces

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/auth/oauth"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type credentialFailedPublicKey struct {
	atcrypto.PrivateKey
	err error
}

func (s *credentialFailedPublicKey) PublicKey() (atcrypto.PublicKey, error) {
	return nil, s.err
}

func TestNewCredentialRequiresP256ButDoesNotIssueOrCertifyToken(t *testing.T) {
	t.Parallel()
	signer := clientTestSigner(t)
	cred, err := NewCredential("not-a-jwt-but-already-issued", signer)
	require.NoError(t, err)
	assert.Equal(t, "not-a-jwt-but-already-issued", cred.Token())
	assert.Same(t, signer, cred.signer, "an opaque signer must not be replaced or exported")
	_, err = NewCredential("token", nil)
	assert.Error(t, err)
	_, err = NewCredential("", signer)
	assert.Error(t, err)
	_, err = NewCredential("token\nsecond-header", signer)
	assert.Error(t, err)
	k256, err := atcrypto.GeneratePrivateKeyK256()
	require.NoError(t, err)
	_, err = NewCredential("token", &clientOpaqueSigner{PrivateKey: k256})
	assert.Error(t, err)
	keyErr := errors.New("opaque signer unavailable")
	_, err = NewCredential("token", &credentialFailedPublicKey{err: keyErr})
	assert.ErrorIs(t, err, keyErr)
	_, err = NewCredential("token", &credentialFailedPublicKey{})
	assert.Error(t, err)
}

func TestExplicitDelegationAndExchangeUseCallerClientsAndSigners(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	ref := clientTestRef()
	signer := clientTestSigner(t)
	public, err := signer.PublicKey()
	require.NoError(t, err)
	secondSigner := clientTestSigner(t)
	secondPublic, err := secondSigner.PublicKey()
	require.NoError(t, err)
	var pdsCalls, exchanges atomic.Int64
	pds := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		pdsCalls.Add(1)
		assert.Equal(t, "/xrpc/com.atproto.space.getDelegationToken", req.URL.Path)
		assert.Equal(t, "Bearer oauth-access", req.Header.Get("Authorization"))
		assert.Empty(t, req.Header.Get("Signature"), "delegation uses the existing PDS client's authentication")
		assert.Equal(t, ref.String(), req.URL.Query().Get("space"))
		_, _ = io.WriteString(w, `{"token":"delegation-token"}`)
	}))
	defer pds.Close()
	attestation := "caller-created-client-attestation"
	authority := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		call := exchanges.Add(1)
		requestPublic := public
		if call > 1 {
			requestPublic = secondPublic
		}
		assert.Equal(t, "/xrpc/com.atproto.space.authorizeSpaceSync", req.URL.Path)
		assert.Empty(t, req.Header.Get("Authorization"))
		assert.Empty(t, req.Header.Get("Signature"))
		assert.Empty(t, req.Header.Get("Signature-Input"))
		assert.Empty(t, req.Header.Get("Atproto-Space-Audience"))
		assert.Equal(t, "snapshot", req.Header.Get("X-Caller"))
		var input map[string]json.RawMessage
		assert.NoError(t, json.NewDecoder(req.Body).Decode(&input))
		assert.JSONEq(t, fmt.Sprintf("%q", ref.String()), string(input["space"]))
		assert.JSONEq(t, fmt.Sprintf("%q", requestPublic.DIDKey()), string(input["credentialKey"]))
		assert.JSONEq(t, `"delegation-token"`, string(input["delegationToken"]))
		if call == 1 {
			assert.NotContains(t, input, "clientAttestation", "omitted attestation must remain omitted")
		} else {
			assert.JSONEq(t, fmt.Sprintf("%q", attestation), string(input["clientAttestation"]))
		}
		_, _ = fmt.Fprintf(w, `{"credential":"issued-%d"}`, call)
	}))
	defer authority.Close()
	pdsClient := atclient.NewAPIClient(pds.URL)
	pdsClient.Client = pds.Client()
	pdsClient.Headers.Set("Authorization", "Bearer oauth-access")
	token, err := GetDelegationToken(ctx, pdsClient, ref)
	require.NoError(t, err)
	assert.Equal(t, "delegation-token", token)
	assert.Equal(t, "Bearer oauth-access", pdsClient.Headers.Get("Authorization"), "caller client is unchanged")
	headers := http.Header{"X-Caller": {"snapshot"}, "Atproto-Space-Audience": {"did:web:stale.example"}}
	client := NewClient(ClientOptions{Directory: clientTestDirectory(authority.URL), HTTPClient: authority.Client(), Headers: headers})
	first, err := client.ExchangeCredential(ctx, ref, token, signer, CredentialExchangeOptions{})
	require.NoError(t, err)
	headers.Set("X-Caller", "mutated")
	second, err := client.ExchangeCredential(ctx, ref, token, secondSigner, CredentialExchangeOptions{ClientAttestation: &attestation})
	require.NoError(t, err)
	assert.Equal(t, "issued-1", first.Token())
	assert.Equal(t, "issued-2", second.Token())
	assert.Same(t, signer, first.signer)
	assert.Same(t, secondSigner, second.signer)
	assert.EqualValues(t, 1, pdsCalls.Load(), "exchange must not fetch delegation itself")
	assert.EqualValues(t, 2, exchanges.Load())
}

func TestExchangeNamedFailureDoesNotRetryOrReplaceCredential(t *testing.T) {
	t.Parallel()
	cred, _ := clientTestCredential(t, "existing-token")
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"error":"AppNotAuthorized","message":"caller must decide"}`)
	}))
	defer server.Close()
	client := NewClient(ClientOptions{Directory: clientTestDirectory(server.URL), HTTPClient: server.Client()})
	space := client.Space(clientTestRef(), cred)
	_, err := client.ExchangeCredential(t.Context(), clientTestRef(), "delegation-token", clientTestSigner(t), CredentialExchangeOptions{})
	apiErr, ok := errors.AsType[*atclient.APIError](err)
	require.True(t, ok)
	assert.Equal(t, http.StatusForbidden, apiErr.StatusCode)
	assert.Equal(t, "AppNotAuthorized", apiErr.Name)
	assert.Equal(t, "existing-token", space.credential.Token())
	assert.EqualValues(t, 1, calls.Load())
	_, err = client.ExchangeCredential(t.Context(), clientTestRef(), "delegation-token", nil, CredentialExchangeOptions{})
	assert.Error(t, err)
	assert.EqualValues(t, 1, calls.Load(), "invalid signer fails before issuance")
}

func TestCredentialExchangeAllowsPublicAndAppOnlySpaces(t *testing.T) {
	t.Parallel()
	for _, attestation := range []*string{nil, new("client-attestation")} {
		t.Run(fmt.Sprint(attestation != nil), func(t *testing.T) {
			signer := clientTestSigner(t)
			public, err := signer.PublicKey()
			require.NoError(t, err)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				assert.Empty(t, req.Header.Get("Authorization"))
				assert.Empty(t, req.Header.Get("Signature"))
				var body map[string]json.RawMessage
				assert.NoError(t, json.NewDecoder(req.Body).Decode(&body))
				assert.NotContains(t, body, "delegationToken")
				assert.JSONEq(t, fmt.Sprintf("%q", public.DIDKey()), string(body["credentialKey"]))
				if attestation == nil {
					assert.NotContains(t, body, "clientAttestation")
				} else {
					assert.JSONEq(t, fmt.Sprintf("%q", *attestation), string(body["clientAttestation"]))
				}
				_, _ = io.WriteString(w, `{"credential":"public-or-app-only-credential"}`)
			}))
			defer server.Close()
			client := NewClient(ClientOptions{Directory: clientTestDirectory(server.URL), HTTPClient: server.Client(), Headers: http.Header{
				"Authorization": {"stale-oauth-token"}, "Signature": {"stale-signature"},
			}})
			credential, err := client.ExchangeCredential(t.Context(), clientTestRef(), "", signer, CredentialExchangeOptions{ClientAttestation: attestation})
			require.NoError(t, err)
			assert.Equal(t, "public-or-app-only-credential", credential.Token())
		})
	}
}

func TestAuthorizationRegistersNotifyAndReturnsSpaceRevision(t *testing.T) {
	t.Parallel()
	ref := clientTestRef()
	revision := syntax.NewTIDFromInteger(100)
	registration := &NotifyRegistration{Endpoint: "https://syncer.example/base", Token: "per-space-secret"}
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		calls.Add(1)
		assert.Equal(t, "/xrpc/com.atproto.space.authorizeSpaceSync", req.URL.Path)
		assert.Empty(t, req.Header.Get("Authorization"))
		var input struct {
			Notify NotifyRegistration `json:"notify"`
		}
		assert.NoError(t, json.NewDecoder(req.Body).Decode(&input))
		assert.Equal(t, *registration, input.Notify)
		_, _ = fmt.Fprintf(w, `{"credential":"issued","spaceRev":%q}`, revision)
	}))
	defer server.Close()
	client := NewClient(ClientOptions{Directory: clientTestDirectory(server.URL), HTTPClient: server.Client()})
	credential, err := client.ExchangeCredential(t.Context(), ref, "", clientTestSigner(t), CredentialExchangeOptions{Notify: registration})
	require.NoError(t, err)
	require.NotNil(t, credential.SpaceRevision())
	assert.Equal(t, revision, *credential.SpaceRevision())
	*credential.SpaceRevision() = "invalid"
	assert.Equal(t, revision, *credential.SpaceRevision())
	for _, endpoint := range []string{"http://syncer.example", "https://", "https://user:password@syncer.example", "https://syncer.example/base?", "https://syncer.example/#fragment"} {
		_, err := client.ExchangeCredential(t.Context(), ref, "", clientTestSigner(t), CredentialExchangeOptions{Notify: &NotifyRegistration{Endpoint: endpoint, Token: "token"}})
		require.Error(t, err)
	}
	assert.EqualValues(t, 1, calls.Load())
}

func TestIndependentHTTPSignatureVerifierAcceptsHighS(t *testing.T) {
	t.Parallel()
	signer := clientTestSigner(t)
	public, err := signer.PublicKey()
	require.NoError(t, err)
	base := "\"authorization\": Atproto-Space-Credential token\n\"atproto-space-audience\": did:web:author.example\n\"@signature-params\": (\"authorization\" \"atproto-space-audience\");tag=\"atproto-space-credential\""
	sig, err := signer.HashAndSign([]byte(base))
	require.NoError(t, err)
	lowS := new(big.Int).SetBytes(sig[32:])
	// P-256 group order, independent of Indigo's verifier.
	order, ok := new(big.Int).SetString("ffffffff00000000ffffffffffffffffbce6faada7179e84f3b9cac2fc632551", 16)
	require.True(t, ok)
	highS := new(big.Int).Sub(order, lowS)
	highS.FillBytes(sig[32:])
	header := "atproto-space-credential=:" + base64.StdEncoding.EncodeToString(sig) + ":"
	assert.NoError(t, clientVerifySignature(header, public, base))
	assert.Error(t, clientVerifySignature(header, public, strings.ReplaceAll(base, "\n", `\n`)), "literal backslash-n is not the signature base")
	assert.Error(t, clientVerifySignature(header, public, strings.Replace(base, `("authorization" "atproto-space-audience")`, `("atproto-space-audience" "authorization")`, 1)), "component order is exact")
}

// Keep credential-auth failures visible instead of silently exchanging a token.
func TestExpiredCredentialReadDoesNotRefresh(t *testing.T) {
	t.Parallel()
	cred, _ := clientTestCredential(t, "expired-token")
	author := syntax.DID("did:web:alice.example")
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		calls.Add(1)
		assert.Equal(t, "/xrpc/com.atproto.space.getLatestCommit", req.URL.Path)
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":"ExpiredToken"}`)
	}))
	defer server.Close()
	repo := NewClient(ClientOptions{Directory: clientTestDirectory(server.URL, author), HTTPClient: server.Client()}).Space(clientTestRef(), cred).Repo(author)
	_, err := repo.GetLatestCommit(t.Context())
	apiErr, ok := errors.AsType[*atclient.APIError](err)
	require.True(t, ok)
	assert.Equal(t, "ExpiredToken", apiErr.Name)
	assert.EqualValues(t, 1, calls.Load())
	assert.Equal(t, "expired-token", cred.Token())
}

func TestCredentialSignatureOverwritesAllAuthHeaderValues(t *testing.T) {
	t.Parallel()
	cred, public := clientTestCredential(t, "issued-token")
	author := syntax.DID("did:web:alice.example")
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://unused.example", nil)
	require.NoError(t, err)
	req.Header["Authorization"] = []string{"first-stale", "second-stale"}
	req.Header["Atproto-Space-Audience"] = []string{"did:web:wrong.example", "did:web:also-wrong.example"}
	transport := credentialCaptureTransport{capture: func(r *http.Request) {
		assert.Len(t, r.Header.Values("Authorization"), 1)
		assert.Len(t, r.Header.Values("Atproto-Space-Audience"), 1)
		assert.NoError(t, clientVerifyRequest(r, public, cred.Token(), author))
	}}
	a := &credentialAuth{credential: cred, audience: author}
	resp, err := a.DoWithAuth(&http.Client{Transport: transport}, req, "com.atproto.space.getRepo")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
}

type credentialCaptureTransport struct {
	capture func(*http.Request)
}

func (tr credentialCaptureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	tr.capture(req)
	return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(nil)), Request: req}, nil
}

func TestClientAttestationIdentityAudienceAndFreshness(t *testing.T) {
	t.Parallel()
	priv, err := atcrypto.GeneratePrivateKeyP256()
	require.NoError(t, err)
	cfg := oauth.NewPublicConfig("https://app.example/client-metadata.json", "https://app.example/callback", []string{"atproto"})
	_, err = NewClientAttestation(&cfg, "did:plc:authority")
	require.Error(t, err, "public client must not sign an attestation")
	_, err = NewClientAttestation(nil, "did:plc:authority")
	require.Error(t, err)
	require.NoError(t, cfg.SetClientSecret(priv, "current"))
	pub, err := priv.PublicKey()
	require.NoError(t, err)
	seen := make(map[string]bool)
	for range 2 {
		raw, err := NewClientAttestation(&cfg, "did:plc:authority")
		require.NoError(t, err)
		claims := &jwt.RegisteredClaims{}
		token, err := jwt.ParseWithClaims(
			raw, claims,
			func(token *jwt.Token) (any, error) { return pub, nil },
			jwt.WithValidMethods([]string{"ES256"}),
			jwt.WithIssuer(cfg.ClientID),
			jwt.WithSubject(cfg.ClientID),
			jwt.WithAudience("did:plc:authority#atproto_pds"),
			jwt.WithExpirationRequired(),
		)
		require.NoError(t, err)
		assert.True(t, token.Valid)
		assert.Equal(t, "atproto-client-attestation+jwt", token.Header["typ"])
		assert.Equal(t, "current", token.Header["kid"])
		assert.Equal(t, time.Minute, claims.ExpiresAt.Sub(claims.IssuedAt.Time))
		assert.NotEmpty(t, claims.ID)
		assert.False(t, seen[claims.ID], "attestation jti was reused")
		seen[claims.ID] = true
	}
	jwks := cfg.PublicJWKS()
	require.Len(t, jwks.Keys, 1)
	assert.Equal(t, "current", *jwks.Keys[0].KeyID)
	_, err = NewClientAttestation(&cfg, "did:plc:authority#fragment")
	require.Error(t, err, "non-DID authority must be rejected")
}

func TestScopeAllowsSpaceReadBoundaries(t *testing.T) {
	t.Parallel()
	space := syntax.SpaceRef("at:space/did:plc:authority/com.example.board/default")
	for _, tc := range []struct {
		name, scope string
		account     syntax.DID
		allowed     bool
	}{
		{"read", "space:com.example.board?authority=*&action=read", "did:plc:user", true},
		{"read_self is not delegation", "space:com.example.board?authority=*&action=read_self", "did:plc:user", false},
		{"default self", "space:com.example.board", "did:plc:authority", true},
		{"default excludes other authority", "space:com.example.board", "did:plc:user", false},
		{"explicit self", "space:com.example.board?authority=self", "did:plc:authority", true},
		{"explicit self excludes others", "space:com.example.board?authority=self", "did:plc:user", false},
		{"exact triple", "space:com.example.board?authority=did:plc:authority&skey=default&action=read", "did:plc:user", true},
		{"wrong key", "space:com.example.board?authority=*&skey=other&action=read", "did:plc:user", false},
		{"wrong type", "space:com.example.other?authority=*&action=read", "did:plc:user", false},
		{"wildcard type default reads", "space:*?authority=*", "did:plc:user", true},
		{"collection never limits reads", "space:com.example.board?authority=*&collection=com.other.record&action=read", "did:plc:user", true},
		{"manage is not read", "space:com.example.board?authority=*&action=read_self&manage=update", "did:plc:user", false},
		{"writes are not read", "space:com.example.board?authority=*&action=create", "did:plc:user", false},
		{"malformed ignored", "space:com.example.board?authority=*&action=read&unknown=bad", "did:plc:user", false},
		{"duplicate authority rejected", "space:com.example.board?authority=*&authority=self", "did:plc:user", false},
		{"unexpanded include ignored", "include:com.example.permissions", "did:plc:user", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.allowed, ScopeAllowsSpaceRead([]string{"atproto", "invalid", tc.scope}, tc.account, space))
		})
	}
	assert.False(t, ScopeAllowsSpaceRead([]string{"space:*?authority=*"}, "did:plc:user", "invalid"))
}

// Verify context cancellation on ExchangeCredential doesn't leak.
func TestExchangeCredentialRespectsContext(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.WriteString(w, `{"credential":"unused"}`)
	}))
	defer server.Close()
	client := NewClient(ClientOptions{Directory: clientTestDirectory(server.URL), HTTPClient: server.Client()})
	_, err := client.ExchangeCredential(ctx, clientTestRef(), "", clientTestSigner(t), CredentialExchangeOptions{})
	require.ErrorIs(t, err, context.Canceled)
}
