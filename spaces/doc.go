// Package spaces implements the draft AT Protocol Spaces client.
// It follows proposal revision 2755e73a31511c54729921b50340944ba8b02c93
// and the alpha schemas at atproto revision
// 83d473dec69bbf19fe95fcbbb20a39842779db82, updated to the at:space/ URI
// syntax from Indigo's atproto/syntax package. Both sources remain drafts.
//
// Client, Credential, Space, and Repo are immutable handles. Construction makes
// no network requests. NewCredential accepts an issued token and its P-256
// signer. It does not authenticate the token issuer. GetDelegationToken obtains
// a delegation through the caller's OAuth client. ExchangeCredential calls
// authorizeSpaceSync with a fresh signer and optional assertions. Public spaces
// can use an empty delegation. Existing handles retain their credential.
//
// CredentialExchangeOptions.Notify registers a base HTTPS endpoint and secret
// token during authorization. The caller serves confirmRegistration and
// notifySpaceUpdate. Use a separate token for each space and keep it stable
// across authorizations. Authorization renews registration until the credential
// expires. Credential.SpaceRevision returns the authority revision at issuance.
//
// Requests use the authority's PDS for space operations and the author's PDS
// for repo operations. Each credential request carries an HTTP Message Signature
// over its authorization and audience. The audience is the authority or author
// DID, respectively. Signers, directories, and HTTP clients belong to the caller.
//
// Response MACs are HTTP Message Signatures requested through Accept-Signature.
// Each request derives a fresh secret with stdlib crypto/hpke (RFC 9180 base
// mode, DHKEM P-256, HKDF-SHA256, export-only) and the author's #atproto_kem
// key resolved via Identity.GetPublicKey("atproto_kem"). The client selects
// signatures by tag, normalizes the covered Structured Field dictionary, and
// compares it with the returned commit or record.
//
// GetRepo returns a STAR stream and response Authentication. Pass both to
// VerifyRepo with the expected Space and Author. VerifyRepo uses Indigo's
// dasl/star reader and go-dasl/drisl metadata decoding to check the commit,
// record order, canonical CBOR, and the final LtHash digest.
package spaces
