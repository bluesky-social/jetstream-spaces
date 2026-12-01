package main

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/protocol"
)

const hintRetryBudget = 3 * time.Second

func (a *App) ownSpaceRef(did string) syntax.SpaceRef {
	return syntax.NewSpaceRef(syntax.DID(did), syntax.NSID(a.cfg.SpaceType), "self")
}

// notifySpaceHint runs after the caller releases policyMu. Hint delivery never
// changes the successful catalogue commit or the response to account creation.
func (a *App) notifySpaceHint(ctx context.Context, ref syntax.SpaceRef) {
	if err := retrySpaceHint(ctx, ref, a.appClient.NotifySpaceAvailable); err != nil && !errors.Is(err, context.Canceled) {
		slog.Warn("space-available hint submission failed", "space", ref.String(), "err", err, "recovery", "periodic catalogue reconciliation")
	}
}

func retrySpaceHint(ctx context.Context, ref syntax.SpaceRef, notify func(context.Context, syntax.SpaceRef) error) error {
	ctx, cancel := context.WithTimeout(ctx, hintRetryBudget)
	defer cancel()
	delay := 100 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := notify(ctx, ref)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		failure, isProtocolErr := errors.AsType[*protocol.Error](err)
		retryable := errors.Is(err, context.DeadlineExceeded) || (isProtocolErr && failure.Code == protocol.CodeUnavailable)
		if !retryable {
			return err
		}
		// Jitter spreads callers across the latter half of each delay window.
		// Each attempt reads the client's current connection after reconnects.
		timer := time.NewTimer(delay/2 + time.Duration(rand.Int64N(int64(delay/2))))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		delay = min(2*delay, time.Second)
	}
}
