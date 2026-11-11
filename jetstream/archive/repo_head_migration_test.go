package archive

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHeadEncodingMigrationCannotInventCoverageOrRecreateHeads(t *testing.T) {
	s, st := directSink(t, t.TempDir(), nil)
	defer func() { _ = st.Close() }()
	defer func() { _ = s.writer.Close() }()
	head := testHead("space:a", "did:plc:a")
	_, err := s.Apply(context.Background(), nil, []Mutation{{Key: head, Value: []byte("old encoding")}})
	require.NoError(t, err)
	for _, forbidden := range []Mutation{
		{Key: []byte("source/account/appliedCursor"), Value: []byte("99")},
		{Key: head, Delete: true},
		{Key: testHead("space:b", "did:plc:b"), Value: []byte("new head")},
		{Key: []byte("source/migration/repoHeads/progress/extra"), Value: []byte("99")},
		{Key: []byte("source/migration/repoHeads/version"), Delete: true},
	} {
		err := s.State().MigrateRepoHeads([]Mutation{{Key: head, Value: []byte("new encoding")}, forbidden})
		require.Error(t, err)
		value, found, err := s.State().Get(head)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, "old encoding", string(value), "invalid migration partially promoted applied state")
	}
	_, found, err := s.State().Get([]byte("source/account/appliedCursor"))
	require.NoError(t, err)
	require.False(t, found)
	require.NoError(t, s.State().MigrateRepoHeads([]Mutation{
		{Key: head, Value: []byte("new encoding")},
		{Key: []byte("source/migration/repoHeads/progress"), Delete: true},
		{Key: []byte("source/migration/repoHeads/version"), Value: []byte("1")},
	}))
	value, found, err := s.State().Get(head)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "new encoding", string(value))
}

func TestHeadEncodingMigrationAdvancesPastAcceptedDeletionWithoutRewriting(t *testing.T) {
	for _, scope := range []string{"account", "space"} {
		t.Run(scope, func(t *testing.T) {
			s, st := directSink(t, t.TempDir(), nil)
			defer func() { _ = st.Close() }()
			defer func() { _ = s.writer.Close() }()
			head := testHead("space:a", "did:plc:a")
			_, err := s.Apply(context.Background(), nil, []Mutation{{Key: head, Value: []byte("accepted old encoding")}})
			require.NoError(t, err)
			// Admitted metadata commits only if no deletion was accepted first.
			require.NoError(t, s.writer.DrainDurability(context.Background()))
			flag := "source/deletedAccount/" + encodePart("did:plc:a")
			if scope == "space" {
				flag = "source/deletedSpace/" + encodePart("space:a")
			}
			require.NoError(t, s.State().Journal([]Mutation{{Key: []byte(flag), Value: []byte("1")}}))
			require.False(t, s.coordinator.gate.Ready())
			require.NoError(t, s.State().MigrateRepoHeads([]Mutation{
				{Key: head, Value: []byte("must not rewrite deleted generation")},
				{Key: []byte("source/migration/repoHeads/progress"), Value: head},
				{Key: []byte("source/migration/repoHeads/version"), Value: []byte("1")},
			}))
			value, found, err := s.State().Get(head)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, "accepted old encoding", string(value))
			value, found, err = s.State().Get([]byte("source/migration/repoHeads/version"))
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, "1", string(value))
			require.False(t, s.coordinator.gate.Ready(), "encoding migration reopened pending deletion serving")
		})
	}
}
