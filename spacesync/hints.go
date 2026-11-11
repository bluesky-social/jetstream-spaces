package spacesync

import (
	"context"
	"errors"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/jetstream/archive"
)

func (m *Manager) signalHints() {
	select {
	case m.hintWake <- struct{}{}:
	default:
	}
}

// Catalogue pagination and enrollment never occupy the live receipt drain.
// There is one dispatcher, not a goroutine for each hint or selected space.
func (m *Manager) startHints() {
	m.wg.Go(func() {
		timer := time.NewTicker(5 * time.Second)
		defer timer.Stop()
		for {
			select {
			case <-m.ctx.Done():
				return
			case <-m.hintWake:
			case <-timer.C:
			}
			m.mu.Lock()
			sink := m.sink
			m.mu.Unlock()
			if sink == nil {
				continue
			}
			if err := m.drainHints(m.ctx, sink); err != nil {
				m.backgroundFailure("", err)
				if !retryableSourceFailure(err) {
					return
				}
			} else {
				m.sourceError("", nil)
			}
		}
	})
}

func (m *Manager) drainHints(ctx context.Context, sink *archive.Sink) error {
	hints, err := m.state.Scan([]byte("source/hint/"))
	if err != nil {
		return err
	}
	if len(hints) == 0 {
		return nil
	}
	_, cat, err := m.refreshCatalogue(ctx)
	if err != nil {
		return err
	}
	var failures []error
	for _, hint := range hints {
		ref, err := syntax.ParseSpaceRef(string(hint.Value))
		if err != nil {
			return err
		}
		if err := m.enqueueHint(ctx, sink, ref, cat); err != nil {
			failures = append(failures, err)
			continue
		}
		if _, err := sink.Apply(ctx, events(), []archive.Mutation{{Key: hint.Key, Delete: true}}); err != nil {
			return err
		}
		m.mu.Lock()
		delete(m.pendingHints, ref)
		m.mu.Unlock()
		if m.metrics != nil {
			m.metrics.HintsDrainedTotal.Inc()
		}
		_, catalogued := cat.spaces[ref]
		m.log.Debug("space-available hint drained", "space", ref.String(), "catalogued", catalogued)
	}
	return errors.Join(failures...)
}
