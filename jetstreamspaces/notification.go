package jetstreamspaces

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net"
	"net/url"
	"strconv"
	"strings"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
)

type notificationConfig struct {
	origin string
	secret []byte
}

// newNotificationConfig normalizes the callback origin from configuration.
// With allowLoopback, http://localhost:<port> is also accepted for development.
func newNotificationConfig(origin string, allowLoopback bool) (notificationConfig, error) {
	message := "public origin must be an HTTPS origin with a DNS hostname, no non-default port, credentials, path, query, or fragment"
	if allowLoopback {
		message += ", or http://localhost:<port>"
	}
	invalid := errors.New(message)
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" || u.User != nil || u.Opaque != "" || u.RawPath != "" ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.ForceQuery || strings.Contains(origin, "#") {
		return notificationConfig{}, invalid
	}
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if allowLoopback && strings.EqualFold(u.Scheme, "http") && host == "localhost" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return notificationConfig{}, invalid
		}
		port = strconv.FormatUint(n, 10)
		origin = "http://localhost:" + port
	} else {
		if !strings.EqualFold(u.Scheme, "https") || net.ParseIP(host) != nil || strings.HasSuffix(u.Host, ":") {
			return notificationConfig{}, invalid
		}
		if port != "" && port != "443" {
			return notificationConfig{}, invalid
		}
		if _, err := syntax.ParseHandle(host); err != nil {
			return notificationConfig{}, invalid
		}
		origin = "https://" + host
	}
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return notificationConfig{}, err
	}
	return notificationConfig{origin: origin, secret: secret}, nil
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
