package jetstream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/bluesky-social/jetstream/internal/zstddict"
)

const (
	// Bound both wire messages and decompressed live frames.
	defaultLiveReadLimit = 32 << 20 // 32 MiB
	liveBackoffMin       = 250 * time.Millisecond
	liveBackoffMax       = 30 * time.Second
)

// liveConfig contains subscription policy, independent of the provider's wire contract.
type liveConfig struct {
	provider dataProvider
	// cursor is inclusive on the wire; dedupFloor is the highest delivered seq.
	// fromTip omits the cursor until an event or certified prefix is received.
	cursor          uint64
	fromTip         bool
	kinds           []Kind
	collections     []string
	dids            []string
	dedupFloor      uint64
	logger          *slog.Logger
	backoffMin      time.Duration
	backoffMax      time.Duration
	zstdDict        []byte
	refetchDict     func(context.Context) []byte
	connectionState func(bool)
	progress        bool
	emitProgress    func(uint64, bool) bool
	blockProgress   func()
}

func (c liveConfig) minBackoff() time.Duration {
	if c.backoffMin > 0 {
		return c.backoffMin
	}
	return liveBackoffMin
}

func (c liveConfig) maxBackoff() time.Duration {
	if c.backoffMax > 0 {
		return c.backoffMax
	}
	return liveBackoffMax
}

// liveConsumer owns reconnects, duplicate removal, and coverage certification.
// Each provider stream owns its connection and decoding resources.
type liveConsumer struct {
	cfg             liveConfig
	lastSeq         uint64
	seenAny         bool
	coveredSeq      uint64
	hasCoverage     bool
	progressBlocked bool
}

// LastSeq reports delivered events, not scan coverage. Read it after Run returns.
func (c *liveConsumer) LastSeq() uint64 { return c.lastSeq }

func (c *liveConsumer) resumeSeq() uint64 { return max(c.lastSeq, c.coveredSeq) }

func (c *liveConsumer) blockCoverage() {
	if !c.cfg.progress || c.progressBlocked {
		return
	}
	c.progressBlocked = true
	if c.cfg.blockProgress != nil {
		c.cfg.blockProgress()
	}
}

func newLiveConsumer(cfg liveConfig) *liveConsumer {
	if cfg.logger == nil {
		cfg.logger = slog.New(slog.NewTextHandler(discardWriter{}, nil))
	}
	return &liveConsumer{cfg: cfg, lastSeq: cfg.dedupFloor}
}

// Run tails until cancellation or an emit stop. Ordinary transport failures
// reconnect with bounded backoff; permanent subscription errors return to the engine.
func (c *liveConsumer) Run(ctx context.Context, emit func(*Event, error) bool) error {
	minB, maxB := c.cfg.minBackoff(), c.cfg.maxBackoff()
	backoff := minB
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		seqBefore := c.lastSeq
		err := c.session(ctx, emit)
		if ctx.Err() != nil || errors.Is(err, errEmitStop) {
			return nil
		}
		var permanent *permanentError
		if errors.Is(err, ErrLiveCursorTooOld) || errors.Is(err, errLiveInvalidRequest) || errors.As(err, &permanent) {
			return err
		}
		if errors.Is(err, errInvalidDictionary) && c.cfg.zstdDict != nil {
			c.cfg.logger.Warn("invalid zstd dictionary; falling back to uncompressed live tail", "err", err)
			c.cfg.zstdDict = nil
			continue
		}
		if errors.Is(err, errLiveDictRejected) {
			c.refreshDict(ctx)
		}
		if c.lastSeq != seqBefore {
			backoff = minB
		}
		if err != nil && !emit(nil, fmt.Errorf("jetstream: live tail reconnecting: %w", err)) {
			return nil
		}
		if !sleep(ctx, backoff) {
			return nil
		}
		backoff = nextBackoff(backoff, maxB)
	}
}

var errEmitStop = errors.New("jetstream: live emit stop")

func (c *liveConsumer) request() subscribeRequest {
	request := subscribeRequest{
		Cursor: c.cfg.cursor, FromTip: c.cfg.fromTip,
		Kinds: c.cfg.kinds, DIDs: c.cfg.dids, Collections: c.cfg.collections,
		Progress: c.cfg.progress, ZstdDictionary: c.cfg.zstdDict,
	}
	if c.seenAny || c.hasCoverage {
		request.Cursor = c.resumeSeq()
		request.FromTip = false
	}
	return request
}

func (c *liveConsumer) session(ctx context.Context, emit func(*Event, error) bool) error {
	stream, err := c.cfg.provider.SubscribeEvents(ctx, c.request())
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer func() { _ = stream.Close() }()
	if c.cfg.connectionState != nil {
		c.cfg.connectionState(true)
		defer c.cfg.connectionState(false)
	}
	for {
		ev, info, err := stream.Read(ctx)
		if errors.Is(err, errSkipFrame) {
			if info != nil && info.hasProgress {
				if c.cfg.progress && !c.progressBlocked {
					if c.cfg.emitProgress != nil && !c.cfg.emitProgress(info.throughSeq, info.caughtUp) {
						return errEmitStop
					}
					c.coveredSeq = max(c.coveredSeq, info.throughSeq)
					c.hasCoverage = true
				}
			} else if info != nil {
				c.cfg.logger.Info("live stream info frame", "name", info.Name, "message", info.Message)
			} else {
				c.blockCoverage()
			}
			continue
		}
		var frameErr *frameError
		if errors.As(err, &frameErr) {
			c.blockCoverage()
			if !emit(nil, frameErr.err) {
				return errEmitStop
			}
			continue
		}
		if err != nil {
			return err
		}
		if ev.Seq <= c.lastSeq {
			continue
		}
		c.lastSeq = ev.Seq
		c.seenAny = true
		if !emit(&ev, nil) {
			return errEmitStop
		}
	}
}

// Refetch a different dictionary ID or fall back to uncompressed messages.
// Decoder validation belongs to the provider; an unusable replacement triggers
// the same uncompressed fallback as an unusable initial dictionary.
func (c *liveConsumer) refreshDict(ctx context.Context) {
	if c.cfg.zstdDict == nil {
		return
	}
	rejected, err := zstddict.ParseID(c.cfg.zstdDict)
	if err != nil {
		c.cfg.zstdDict = nil
		return
	}
	if c.cfg.refetchDict != nil {
		if blob := c.cfg.refetchDict(ctx); blob != nil {
			if id, err := zstddict.ParseID(blob); err == nil && id != rejected {
				c.cfg.zstdDict = blob
				c.cfg.logger.Info("live zstd dictionary rotated; refetched", "rejected_id", rejected, "new_id", id)
				return
			}
		}
	}
	c.cfg.zstdDict = nil
	c.cfg.logger.Warn("live zstd dictionary rejected and refetch unavailable; continuing uncompressed", "rejected_id", rejected)
}

func nextBackoff(d, maxB time.Duration) time.Duration {
	d *= 2
	if d > maxB {
		return maxB
	}
	return d
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }
