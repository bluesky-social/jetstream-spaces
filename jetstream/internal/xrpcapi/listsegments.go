package xrpcapi

import (
	"context"
	"strconv"

	"github.com/bluesky-social/space-sync/jetstream/api/jetstream"
	"github.com/bluesky-social/space-sync/jetstream/internal/ingest"
	"github.com/jcalabro/atmos/xrpcserver"
	"github.com/jcalabro/gt"
)

const (
	listDefaultLimit = 100
	listMaxLimit     = 1000
)

func newListSegmentsHandler(src SegmentSource) xrpcserver.Handler {
	return xrpcserver.Query(func(ctx context.Context, p xrpcserver.Params) (*jetstream.JetstreamListSegments_Output, error) {
		limit := listDefaultLimit
		if p.Has("limit") {
			v, err := p.Int64("limit")
			if err != nil {
				return nil, err // 400 for a present but non-integer limit
			}
			if v <= 0 {
				return nil, xrpcserver.InvalidRequest("limit must be positive")
			}
			limit = int(v)
		}
		if limit > listMaxLimit {
			return nil, xrpcserver.InvalidRequest("limit must be <= 1000")
		}

		var startIdx uint64
		if cur := p.StringOr("cursor", ""); cur != "" {
			parsed, err := strconv.ParseUint(cur, 10, 64)
			if err != nil {
				return nil, xrpcserver.InvalidRequest("invalid cursor")
			}
			startIdx = parsed
		}

		entries, nextIdx, more := src.ListFrom(startIdx, limit)
		for _, entry := range entries {
			if artifactFormatVersion(entry.FormatVersion) > 1 && p.Int64Or("protocolVersion", 1) < 2 {
				return nil, xrpcserver.InvalidRequest("formatVersion=2 inventory requires protocolVersion=2")
			}
		}

		out := &jetstream.JetstreamListSegments_Output{
			Segments: make([]jetstream.JetstreamListSegments_Segment, 0, len(entries)),
		}
		for _, e := range entries {
			out.Segments = append(out.Segments, jetstream.JetstreamListSegments_Segment{
				Name:           ingest.SegmentFilename(e.Idx),
				Index:          int64(e.Idx),
				SizeBytes:      e.SizeBytes,
				Checksum:       checksumHex(e.Checksum),
				FormatVersion:  gt.Some(int64(artifactFormatVersion(e.FormatVersion))),
				EventCount:     int64(e.EventCount),
				MinSeq:         int64(e.MinSeq),
				MaxSeq:         int64(e.MaxSeq),
				MinWitnessedAt: e.MinWitnessedAt,
				MaxWitnessedAt: e.MaxWitnessedAt,
			})
		}
		if more {
			out.Cursor = gt.Some(strconv.FormatUint(nextIdx, 10))
		}
		return out, nil
	})
}
