package jetstreamspaces

import (
	"context"

	"github.com/bluesky-social/indigo/atproto/syntax"
)

// refreshDID evicts a cached DID entry before re-checking account or authority
// deletion. Complex in-flight purge fencing is unnecessary: deletion checks run
// only after contacting a cached host endpoint, and any transient or racing
// resolution error yields a retryable sourceFailure handled by the retry loop.
func (m *Manager) refreshDID(ctx context.Context, did syntax.DID) error {
	return sourceFailure(m.opts.Directory.Purge(ctx, did.AtIdentifier()))
}
