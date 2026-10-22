package spacesync

import (
	"context"

	"github.com/bluesky-social/indigo/atproto/syntax"
)

// Use the same cache invalidation boundary for hosting-scoped account deletion
// and authority-deletion retries. CacheDirectory fences pre-purge DID and handle
// work so the following lookup cannot join or cache an obsolete authority.
func (m *Manager) refreshDID(ctx context.Context, did syntax.DID) error {
	atid, err := syntax.ParseAtIdentifier(did.String())
	if err != nil {
		return localFailureOf(err)
	}
	return sourceFailure(m.opts.Directory.Purge(ctx, atid))
}
