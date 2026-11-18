package orchestrator

import (
	"testing"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/tombstone"
	"github.com/stretchr/testify/require"
)

func TestCompactionCandidatesIncludeScopedReposAndBypassSpaceBlooms(t *testing.T) {
	snap := tombstone.NewSnapshot()
	snap.Records[tombstone.RecordKey{Space: "space:a", DID: "did:plc:record", Collection: "c", Rkey: "r"}] = 10
	snap.Repos[tombstone.RepoKey{Space: "space:b", DID: "did:plc:repo"}] = tombstone.DIDTombstone{Seq: 11, Reason: "sync"}
	snap.DIDs["did:plc:account"] = tombstone.DIDTombstone{Seq: 12, Reason: "account"}
	require.ElementsMatch(t, []string{"did:plc:record", "did:plc:repo", "did:plc:account"}, compactionCandidateDIDs(snap))
	// Space deletion also removes authorless older scope rows. No set of DID
	// probes can establish absence, so this pass must examine every segment.
	snap.Spaces["space:deleted"] = tombstone.DIDTombstone{Seq: 13, Reason: "space"}
	require.Nil(t, compactionCandidateDIDs(snap))
}
