package spacesync

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

type notificationIdentity struct {
	origin   string
	did      syntax.DID
	service  string
	document []byte
}

// newNotificationIdentity derives a stable service identity from configuration,
// never from request headers. The current DID resolver supports HTTPS DNS roots
// without non-default ports or DID path components.
func newNotificationIdentity(origin string) (notificationIdentity, error) {
	invalid := errors.New("public origin must be an HTTPS origin with a DNS hostname, no non-default port, credentials, path, query, or fragment")
	u, err := url.Parse(origin)
	if err != nil || !strings.EqualFold(u.Scheme, "https") || u.Host == "" || u.User != nil ||
		u.Opaque != "" || u.RawPath != "" || (u.Path != "" && u.Path != "/") ||
		u.RawQuery != "" || u.ForceQuery || strings.Contains(origin, "#") {
		return notificationIdentity{}, invalid
	}
	host := strings.ToLower(u.Hostname())
	if net.ParseIP(host) != nil || strings.HasSuffix(u.Host, ":") {
		return notificationIdentity{}, invalid
	}
	if port := u.Port(); port != "" && port != "443" {
		return notificationIdentity{}, invalid
	}
	if _, err := syntax.ParseHandle(host); err != nil {
		return notificationIdentity{}, invalid
	}
	did, err := syntax.ParseDID("did:web:" + host)
	if err != nil {
		return notificationIdentity{}, invalid
	}
	result := notificationIdentity{origin: "https://" + host, did: did, service: did.String() + "#space-sync"}
	result.document, err = json.Marshal(struct {
		Context []string `json:"@context"`
		identity.DIDDocument
	}{
		Context: []string{"https://www.w3.org/ns/did/v1"},
		DIDDocument: identity.DIDDocument{
			DID: did,
			Service: []identity.DocService{{
				ID: result.service, Type: "AtprotoSpaceService", ServiceEndpoint: result.origin,
			}},
		},
	})
	if err != nil {
		return notificationIdentity{}, err
	}
	return result, nil
}

func (n *notificationIdentity) serveDIDDocument(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/did+ld+json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(n.document)
}
