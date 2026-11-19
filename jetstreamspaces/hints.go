package jetstreamspaces

import (
	"context"
	"errors"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
	"github.com/bluesky-social/jetstream-spaces/protocol"
)

func (m *Manager) acceptHint(ctx context.Context, ref syntax.SpaceRef) error {
	// Serialize the journal write and generation update with retirement.
	// When both locks are needed, take hintMu before mu.
	if err := m.hintMu.Acquire(ctx, 1); err != nil {
		return &protocol.Error{Code: protocol.CodeUnavailable}
	}
	defer m.hintMu.Release(1)
	if ctx.Err() != nil {
		return &protocol.Error{Code: protocol.CodeUnavailable}
	}
	m.mu.Lock()
	state, deleted := m.state, m.deletedSpaces[ref]
	_, already := m.pendingHints[ref]
	full := len(m.pendingHints) >= 1024 && !already
	// Release the manager mutex before storage I/O. hintMu still holds admission.
	m.mu.Unlock()
	if state == nil || full {
		return &protocol.Error{Code: protocol.CodeUnavailable}
	}
	if deleted {
		return nil
	}
	if err := state.Journal([]archive.Mutation{{Key: []byte("source/hint/" + encoded(ref.String())), Value: []byte(ref.String())}}); err != nil {
		return &protocol.Error{Code: protocol.CodeUnavailable}
	}
	m.nextHintGeneration++
	m.mu.Lock()
	m.pendingHints[ref] = m.nextHintGeneration
	m.mu.Unlock()
	if m.metrics != nil {
		m.metrics.HintsEnqueuedTotal.Inc()
	}
	m.log.Debug("space-available hint enqueued", "space", ref.String())
	return nil
}

func (m *Manager) restoreHints(ctx context.Context) error {
	// Exclude admission while scanning and rebuilding the pending generations.
	if err := m.hintMu.Acquire(ctx, 1); err != nil {
		return err
	}
	defer m.hintMu.Release(1)
	hints, err := m.state.Scan([]byte("source/hint/"))
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, hint := range hints {
		ref, err := syntax.ParseSpaceRef(string(hint.Value))
		if err != nil {
			return err
		}
		// Admission can run during Start. Preserve generations already assigned
		// by this process, and give recovered hints fresh local generations.
		if _, exists := m.pendingHints[ref]; !exists {
			m.nextHintGeneration++
			m.pendingHints[ref] = m.nextHintGeneration
		}
	}
	return nil
}

func (m *Manager) retireHint(ctx context.Context, sink *archive.Sink, hint archive.Mutation, ref syntax.SpaceRef, cutoff uint64) (bool, error) {
	// Keep the generation check and deletion atomic with respect to admission.
	// mu protects the map, but only hintMu stays held across storage I/O.
	if err := m.hintMu.Acquire(ctx, 1); err != nil {
		return false, err
	}
	defer m.hintMu.Release(1)
	m.mu.Lock()
	generation, pending := m.pendingHints[ref]
	m.mu.Unlock()
	if !pending || generation > cutoff {
		return false, nil
	}
	// A subsequent Journal commits after this deletion, even if Apply is not flushed.
	if _, err := sink.Apply(ctx, noEvents, []archive.Mutation{{Key: hint.Key, Delete: true}}); err != nil {
		return false, err
	}
	m.mu.Lock()
	delete(m.pendingHints, ref)
	m.mu.Unlock()
	return true, nil
}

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
	// Capture rows and cutoff together. Later admissions must get a generation
	// above this cutoff so this drain cannot retire them.
	if err := m.hintMu.Acquire(ctx, 1); err != nil {
		return err
	}
	hints, err := m.state.Scan([]byte("source/hint/"))
	cutoff := m.nextHintGeneration
	// Catalogue requests and enrollment must not block admission on hintMu.
	m.hintMu.Release(1)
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
		retired, err := m.retireHint(ctx, sink, hint, ref, cutoff)
		if err != nil {
			return err
		}
		if !retired {
			continue
		}
		if m.metrics != nil {
			m.metrics.HintsDrainedTotal.Inc()
		}
		_, catalogued := cat.spaces[ref]
		m.log.Debug("space-available hint drained", "space", ref.String(), "catalogued", catalogued)
	}
	return errors.Join(failures...)
}
