package jetstreamspaces

import (
	"context"

	"github.com/bluesky-social/indigo/atproto/syntax"
)

// Use the same cache invalidation boundary for hosting-scoped account deletion
// and authority-deletion retries. The source-owned identitycache directory fences
// pre-purge DID and handle work so later lookups cannot join that work or observe
// obsolete cache entries it publishes. Injected caching directories must do likewise.
func (m *Manager) refreshDID(ctx context.Context, did syntax.DID) error {
	return sourceFailure(m.opts.Directory.Purge(ctx, did.AtIdentifier()))
}
