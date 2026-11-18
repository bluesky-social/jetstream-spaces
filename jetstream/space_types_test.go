package jetstream

import (
	"context"
	"net/url"
	"strings"
	"testing"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/subscribe"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/stretchr/testify/require"
)

const (
	trailType  = "rehab.syndrome.trailfeed"
	boardType  = "com.example.board"
	trailSpace = "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/rehab.syndrome.trailfeed/self"
	boardSpace = "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/self"
)

func TestSpaceTypeFilterParity(t *testing.T) {
	t.Parallel()
	rows := []segment.Event{
		{Kind: segment.KindCreate, Space: trailSpace, DID: "did:plc:a", Collection: "app.bsky.feed.post"},
		{Kind: segment.KindCreate, Space: boardSpace, DID: "did:plc:a", Collection: "app.bsky.feed.post"},
		{Kind: segment.KindCreate, Space: strings.Replace(trailSpace, "aaaaaaaaaaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbbbbbbbbbb", 1), DID: "did:plc:b", Collection: "app.bsky.feed.post"},
		{Kind: segment.KindCreate, Space: strings.Replace(trailSpace, "/self", "/another", 1), DID: "did:plc:a", Collection: "app.bsky.feed.post"},
		{Kind: segment.KindSync, Space: trailSpace, DID: "did:plc:a"},
		{Kind: segment.KindScope, Space: trailSpace, DID: "did:plc:a"},
		{Kind: segment.KindScope, Space: trailSpace},
		{Kind: segment.KindScope, Space: boardSpace},
		{Kind: segment.KindAccount, DID: "did:plc:a"},
		{Kind: segment.KindIdentity, DID: "did:plc:a"},
		{Kind: segment.KindSync, DID: "did:plc:a"},
		{Kind: segment.KindCreate, DID: "did:plc:a", Collection: "app.bsky.feed.post"},
		{Kind: segment.KindAccount, Space: "malformed", DID: "did:plc:a"},
		{Kind: segment.KindScope},
		{Kind: segment.KindCreate, Space: trailSpace, DID: "did:plc:a", Collection: "app.bsky.feed.like"},
	}
	for _, tc := range []struct {
		name string
		req  planRequest
		want []uint64
	}{
		{"one type", planRequest{SpaceTypes: []string{trailType}}, []uint64{1, 3, 4, 5, 6, 7, 9, 10, 15}},
		{"two types", planRequest{SpaceTypes: []string{trailType, boardType}}, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 15}},
		{"author and collection", planRequest{SpaceTypes: []string{trailType}, DIDs: []string{"did:plc:a"}, Collections: []string{"app.bsky.feed.post"}}, []uint64{1, 4, 5, 6, 7, 9, 10}},
		{"commits only", planRequest{SpaceTypes: []string{trailType}, Kinds: []Kind{KindCommit}, Collections: []string{"app.bsky.feed.post"}}, []uint64{1, 3, 4}},
		{"omitted selector", planRequest{}, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := url.Values{}
			for _, value := range tc.req.SpaceTypes {
				q.Add("spaceTypes", value)
			}
			for _, value := range tc.req.DIDs {
				q.Add("dids", value)
			}
			for _, value := range tc.req.Collections {
				q.Add("collections", value)
			}
			for _, value := range tc.req.Kinds {
				q.Add("kinds", string(value))
			}
			server, err := subscribe.ParseSpacesQueryV2(q)
			require.NoError(t, err)
			client := newMatcher(tc.req)
			var serverSeqs, archiveSeqs, liveSeqs []uint64
			for i, source := range rows {
				source.Seq = uint64(i + 1)
				if server.Wants(&source) {
					serverSeqs = append(serverSeqs, source.Seq)
				}
				if client.wantsSegment(&source) {
					archiveSeqs = append(archiveSeqs, source.Seq)
				}
				ev := Event{Seq: source.Seq, DID: source.DID, Space: source.Space, Kind: publicKind(source.Kind)}
				if source.Kind.IsCommit() {
					ev.Commit = &Commit{Collection: source.Collection}
				}
				if client.wantsEvent(&ev) {
					liveSeqs = append(liveSeqs, source.Seq)
				}
			}
			require.Equal(t, tc.want, serverSeqs, "server")
			require.Equal(t, tc.want, archiveSeqs, "archive")
			require.Equal(t, tc.want, liveSeqs, "live")
		})
	}
}

func TestWithSpaceTypesValidation(t *testing.T) {
	t.Parallel()
	tooMany := make([]string, 101)
	for i := range tooMany {
		tooMany[i] = trailType
	}
	for _, tc := range []struct {
		name      string
		types     []string
		spaces    bool
		wantError bool
	}{
		{"one type", []string{trailType}, true, false},
		{"multiple and duplicate", []string{trailType, boardType, trailType}, true, false},
		{"public provider", []string{trailType}, false, true},
		{"empty", nil, true, true},
		{"empty value", []string{""}, true, true},
		{"wildcard", []string{"rehab.syndrome.*"}, true, true},
		{"space reference", []string{trailSpace}, true, true},
		{"too many duplicates", tooMany, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := defaultConfig()
			WithSpaceTypes(tc.types)(&cfg)
			if tc.spaces {
				WithSpaces()(&cfg)
			}
			err := validateConfig(&cfg)
			if tc.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
	types := []string{trailType}
	cfg := defaultConfig()
	WithSpaceTypes(types)(&cfg)
	types[0] = boardType
	require.Equal(t, []string{trailType}, cfg.spaceTypes)
}

func TestSpaceTypesPreservedOnReconnect(t *testing.T) {
	t.Parallel()
	var queries []url.Values
	dials := 0
	provider := liveTestProvider{transport: liveTransport{
		host: "http://localhost", path: "/xrpc/network.bsky.jetstream.spaces.subscribeEvents", scoped: true,
		dial: func(_ context.Context, rawURL string) (wsConn, error) {
			u, err := url.Parse(rawURL)
			require.NoError(t, err)
			queries = append(queries, u.Query())
			dials++
			return &scriptedConn{steps: []readStep{{data: liveAccountFrame(uint64(dials), "did:plc:a", true, "")}}}, nil
		},
	}}
	consumer := newLiveConsumer(liveConfig{provider: provider, fromTip: true, spaceTypes: []string{trailType, boardType}})
	for range 2 {
		require.ErrorIs(t, consumer.session(t.Context(), func(*Event, error) bool { return true }), errScriptEOF)
	}
	require.Len(t, queries, 2)
	for _, q := range queries {
		require.Equal(t, []string{trailType, boardType}, q["spaceTypes"])
		require.NotContains(t, q, "protocolVersion")
	}
	require.NotContains(t, queries[0], "cursor")
	require.Equal(t, "1", queries[1].Get("cursor"))
}
