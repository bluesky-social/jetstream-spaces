package spacesync

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"github.com/bluesky-social/space-sync/jetstream/archive"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

type notificationIdentity struct {
	origin   string
	did      syntax.DID
	service  string
	document []byte
	secret   []byte
}

// newNotificationIdentity derives a stable service identity from configuration,
// never from request headers. The current DID resolver supports HTTPS DNS roots
// without non-default ports or DID path components. With allowLoopback, the
// development-only http://localhost:<port> origin is also accepted as
// did:web:localhost%3A<port>; atproto resolvers fetch localhost did:web
// documents over HTTP.
func newNotificationIdentity(origin string, allowLoopback bool) (notificationIdentity, error) {
	message := "public origin must be an HTTPS origin with a DNS hostname, no non-default port, credentials, path, query, or fragment"
	if allowLoopback {
		message += ", or http://localhost:<port>"
	}
	invalid := errors.New(message)
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" || u.User != nil || u.Opaque != "" || u.RawPath != "" ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.ForceQuery || strings.Contains(origin, "#") {
		return notificationIdentity{}, invalid
	}
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if allowLoopback && strings.EqualFold(u.Scheme, "http") && host == "localhost" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return notificationIdentity{}, invalid
		}
		port = strconv.FormatUint(n, 10)
		return buildNotificationIdentity("http://localhost:"+port, "did:web:localhost%3A"+port, invalid)
	}
	if !strings.EqualFold(u.Scheme, "https") || net.ParseIP(host) != nil || strings.HasSuffix(u.Host, ":") {
		return notificationIdentity{}, invalid
	}
	if port != "" && port != "443" {
		return notificationIdentity{}, invalid
	}
	if _, err := syntax.ParseHandle(host); err != nil {
		return notificationIdentity{}, invalid
	}
	return buildNotificationIdentity("https://"+host, "did:web:"+host, invalid)
}

func buildNotificationIdentity(origin, rawDID string, invalid error) (notificationIdentity, error) {
	did, err := syntax.ParseDID(rawDID)
	if err != nil {
		return notificationIdentity{}, invalid
	}
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return notificationIdentity{}, err
	}
	result := notificationIdentity{origin: origin, did: did, service: did.String() + "#space-sync", secret: secret}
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

// Notification secrets survive restarts. Each space gets a different stable
// opaque token, even if credentials rotate or the authority changes hosts.
func (m *Manager) restoreNotificationSecret(state *archive.State) error {
	key := []byte("source/notificationSecret")
	secret, exists, err := state.GetDurable(key)
	if err != nil {
		return err
	}
	if !exists {
		m.mu.Lock()
		secret = m.notification.secret
		m.mu.Unlock()
		if len(secret) != 32 {
			secret = make([]byte, 32)
			if _, err := rand.Read(secret); err != nil {
				return err
			}
		}
		if err := state.Journal([]archive.Mutation{{Key: key, Value: secret}}); err != nil {
			return err
		}
	}
	if len(secret) != 32 {
		return errors.New("invalid durable notification secret")
	}
	m.mu.Lock()
	m.notification.secret = secret
	m.mu.Unlock()
	return nil
}

func (m *Manager) notificationToken(ref syntax.SpaceRef) string {
	m.mu.Lock()
	secret := m.notification.secret
	m.mu.Unlock()
	if len(secret) != 32 {
		return ""
	}
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(ref.String()))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}
