package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/auth/oauth"
)

const (
	oauthClientModeSetting = "oauth_client_mode"
	oauthClientKeySetting  = "oauth_client_key"
	oauthClientIDSetting   = "oauth_client_id"
	// The demo keeps exactly one confidential signing key, so its identifier
	// must stay stable across restarts and mode switches.
	oauthClientKeyID = "space-sync-scratchpad"
)

func normalizeOAuthClientMode(mode string) (string, error) {
	switch mode {
	case "":
		return "confidential", nil
	case "public", "confidential":
		return mode, nil
	default:
		return "", errors.New("OAuth client mode must be public or confidential")
	}
}

// configureOAuthClient saves the mode, key, and client identity together.
// A different metadata URL prevents cached client authentication settings from
// crossing a mode change or a replacement signing key.
func configureOAuthClient(ctx context.Context, store *Store, cfg Config) (*oauth.ClientConfig, error) {
	normalized, err := normalizeOAuthClientMode(cfg.OAuthClientMode)
	if err != nil {
		return nil, err
	}
	tx, err := store.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }() // Commit or the original error determines the result.

	savedMode, err := readClientModeSetting(ctx, tx, oauthClientModeSetting)
	if err != nil {
		return nil, err
	}
	if savedMode == "" {
		// Databases created before mode selection existed were public clients.
		savedMode = "public"
	} else if savedMode != "public" && savedMode != "confidential" {
		return nil, fmt.Errorf("saved OAuth client mode %q is invalid", savedMode)
	}

	savedKey, err := readClientModeSetting(ctx, tx, oauthClientKeySetting)
	if err != nil {
		return nil, err
	}
	var key *atcrypto.PrivateKeyP256
	if savedKey != "" {
		parsed, err := atcrypto.ParsePrivateMultibase(savedKey)
		if err != nil {
			return nil, fmt.Errorf("saved OAuth client signing key is invalid: %w", err)
		}
		p256, ok := parsed.(*atcrypto.PrivateKeyP256)
		if !ok {
			return nil, errors.New("saved OAuth client signing key is not a P-256 key")
		}
		key = p256
	}
	// Never replace a missing confidential key: that would silently discard
	// the identity that existing sessions and proofs rely on.
	if savedMode == "confidential" && key == nil {
		return nil, errors.New("saved confidential OAuth client mode has no signing key")
	}
	if normalized == "confidential" && key == nil {
		key, err = atcrypto.GeneratePrivateKeyP256()
		if err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO settings(key,value) VALUES(?,?)`,
			oauthClientKeySetting, key.Multibase()); err != nil {
			return nil, err
		}
	}
	config := oauth.NewPublicConfig(cfg.PublicURL+"/oauth-client-metadata/public.json", cfg.PublicURL+"/oauth/callback", nil)
	if normalized == "confidential" {
		publicKey, err := key.PublicKey()
		if err != nil {
			return nil, err
		}
		config.ClientID = cfg.PublicURL + "/oauth-client-metadata/confidential/" + publicKey.Multibase() + ".json"
		if err := config.SetClientSecret(key, oauthClientKeyID); err != nil {
			return nil, err
		}
	}
	savedClientID, err := readClientModeSetting(ctx, tx, oauthClientIDSetting)
	if err != nil {
		return nil, err
	}
	if savedMode != normalized || savedClientID != config.ClientID {
		// Saved OAuth state belongs to the client identity that created it.
		for _, table := range []string{"oauth_requests", "oauth_browsers", "oauth_grants"} {
			if _, err := tx.ExecContext(ctx, `DELETE FROM `+table); err != nil {
				return nil, err
			}
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO settings(key,value) VALUES(?,?),(?,?)
ON CONFLICT(key) DO UPDATE SET value=excluded.value`, oauthClientModeSetting, normalized, oauthClientIDSetting, config.ClientID); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &config, nil
}

func readClientModeSetting(ctx context.Context, tx *sql.Tx, key string) (string, error) {
	var value string
	err := tx.QueryRowContext(ctx, `SELECT value FROM settings WHERE key=?`, key).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return value, err
}
