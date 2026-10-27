package spacesync

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream/archive"
)

// Fixed stripes serialize competing repairs of the same repo without retaining
// one mutex and map entry for each of millions of writers.
func (m *Manager) lockRepo(ref syntax.SpaceRef, did syntax.DID) func() {
	hash := uint64(14695981039346656037)
	for i := range len(ref) {
		hash = (hash ^ uint64(ref[i])) * 1099511628211
	}
	for i := range len(did) {
		hash = (hash ^ uint64(did[i])) * 1099511628211
	}
	mutex := &m.repoWork[hash%uint64(len(m.repoWork))]
	mutex.Lock()
	return mutex.Unlock
}

func (m *Manager) finishSpace(ctx context.Context, sink *archive.Sink, ref syntax.SpaceRef, w *worker, revision string) error {
	if m.opts.RelayOnly {
		return nil
	}
	// Serialize the first proof with other source mutations. Old completion
	// metadata is never evidence for this runtime or a replacement worker.
	m.apply.Lock()
	defer m.apply.Unlock()
	m.mu.Lock()
	_, selected := m.catalogue.spaces[ref]
	allowed := selected && !m.deletedSpaces[ref] && m.workers[ref] == w && w.ctx.Err() == nil
	proved := w.initialImportToken != ""
	m.mu.Unlock()
	if !allowed || proved {
		return nil
	}
	token := rand.Text()
	value, err := json.Marshal(struct {
		Revision string `json:"revision"`
		Token    string `json:"token"`
	}{revision, token})
	if err != nil {
		return err
	}
	key := []byte(spacePrefix(ref) + "complete")
	through, err := sink.Apply(ctx, events(), []archive.Mutation{{Key: key, Value: value}})
	if errors.Is(err, archive.ErrDeletedScope) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := sink.Flush(ctx); err != nil {
		return err
	}
	durable, exists, err := m.state.GetDurable(key)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, selected := m.catalogue.spaces[ref]; !selected || m.deletedSpaces[ref] || m.workers[ref] != w || w.ctx.Err() != nil {
		return nil
	}
	// A deletion can suppress admitted metadata at commit time. Only the
	// intended fresh mutation, not a pre-existing revision, certifies import.
	if !exists || !bytes.Equal(durable, value) {
		return errors.New("source import completion mutation is not durable")
	}
	w.initialImportToken, w.initialImportThrough = token, through
	m.setCompleteLocked(ref, true)
	return nil
}

func (m *Manager) enqueueHint(ctx context.Context, sink *archive.Sink, ref syntax.SpaceRef, cat catalogue) error {
	if _, present := cat.spaces[ref]; !present {
		return sourceFailure(errors.New("hinted space is not in the app catalogue"))
	}
	w := m.ensureWorker(ref)
	if w == nil {
		return nil
	}
	if err := m.selectSpace(ctx, sink, ref, w); err != nil {
		return err
	}
	w.mu.Lock()
	w.hintGeneration++
	w.mu.Unlock()
	m.schedule(ref, time.Now())
	return nil
}

func (m *Manager) recoverSpace(ctx context.Context, w *worker) error {
	m.mu.Lock()
	sink, complete, revision := m.sink, m.completed[w.ref] && w.initialImportToken != "", m.catalogue.revision
	_, selected := m.catalogue.spaces[w.ref]
	m.mu.Unlock()
	if !selected || sink == nil {
		return nil
	}
	m.signal()
	w.mu.Lock()
	hint := w.hintGeneration
	hinted := hint != w.appliedHint
	w.mu.Unlock()
	if m.opts.RelayOnly {
		// Registration already ran in maintain; completion is recorded there.
		// Only a hint (or the first pass after startup) catches up the writers
		// that already have a head; nothing here snapshots a new writer.
		if err := m.selectSpace(ctx, sink, w.ref, w); err != nil {
			return err
		}
		if hinted {
			if err := w.reconcile(ctx, sink); err != nil {
				return err
			}
			w.mu.Lock()
			w.appliedHint = max(w.appliedHint, hint)
			w.mu.Unlock()
		}
		return nil
	}
	if complete && !hinted {
		return nil
	}
	if err := m.selectSpace(ctx, sink, w.ref, w); err != nil {
		return err
	}
	if err := w.reconcile(ctx, sink); err != nil {
		return err
	}
	if err := m.finishSpace(ctx, sink, w.ref, w, revision); err != nil {
		return err
	}
	w.mu.Lock()
	w.appliedHint = max(w.appliedHint, hint)
	w.mu.Unlock()
	return nil
}

func (m *Manager) backgroundFailure(ref syntax.SpaceRef, err error) {
	if err == nil || errors.Is(err, context.Canceled) {
		return
	}
	m.sourceError(ref, err)
	if !retryableSourceFailure(err) {
		m.log.Error("source background failure", "space", ref.String(), "err", err)
		m.mu.Lock()
		if m.backgroundError == nil {
			m.backgroundError = err
		}
		m.mu.Unlock()
		m.signal()
		return
	}
	m.log.Debug("source background retry", "space", ref.String(), "err", err)
}

// Catalogue fetch+publication is serialized, but a targeted enrollment never
// waits for the potentially hours-long full source reconcile.
func (m *Manager) refreshCatalogue(ctx context.Context) (old, cat catalogue, retErr error) {
	start := time.Now()
	defer func() {
		if m.metrics == nil {
			return
		}
		result := "ok"
		if retErr != nil {
			result = "error"
		}
		m.metrics.CatalogueRefreshTotal.WithLabelValues(result).Inc()
		m.metrics.CatalogueRefreshDuration.Observe(time.Since(start).Seconds())
		if retErr == nil {
			m.metrics.CatalogueLastRefreshTimestamp.SetToCurrentTime()
		}
	}()
	m.catalogueMu.Lock()
	cat, err := fetchCatalogue(ctx, m.opts.AppURL)
	if err != nil {
		m.catalogueMu.Unlock()
		m.log.Warn("catalogue refresh failed", "err", err)
		return catalogue{}, catalogue{}, sourceFailure(err)
	}
	m.mu.Lock()
	if cat.service != m.opts.Service {
		configured := m.opts.Service
		m.mu.Unlock()
		m.catalogueMu.Unlock()
		m.log.Warn("catalogue notification service changed", "service", cat.service, "configured", configured)
		return catalogue{}, catalogue{}, sourceFailure(errors.New("app notification service changed; restart with its new identity"))
	}
	old = m.catalogue
	m.catalogue = cat
	changed := old.revision != cat.revision || len(old.spaces) != len(cat.spaces)
	// Invalidate enrollment immediately at catalogue publication, even if a
	// targeted re-enrollment races the later durable scope retirement.
	for ref := range old.spaces {
		if _, present := cat.spaces[ref]; !present {
			if w := m.workers[ref]; w != nil {
				w.cancel()
				delete(m.workers, ref)
			}
			m.setCompleteLocked(ref, false)
		}
	}
	if changed {
		m.statusSpaces = nil
		m.statusCountsValid = false
		for ref := range cat.spaces {
			m.knownSpaces[ref] = true
		}
	}
	m.mu.Unlock()
	m.catalogueMu.Unlock()
	if m.metrics != nil {
		result := "unchanged"
		if changed {
			result = "changed"
		}
		m.metrics.CatalogueChangesTotal.WithLabelValues(result).Inc()
	}
	if changed {
		m.log.Info("catalogue changed", "revision", cat.revision, "spaces", len(cat.spaces))
	} else {
		m.log.Debug("catalogue unchanged", "revision", cat.revision, "spaces", len(cat.spaces))
	}
	return old, cat, nil
}

func (m *Manager) withdrawSpace(ctx context.Context, sink *archive.Sink, ref syntax.SpaceRef) error {
	// Keep catalogue publication out until applied scope retirement finishes.
	// A new targeted enrollment must not be erased by an older withdrawal.
	m.catalogueMu.Lock()
	defer m.catalogueMu.Unlock()
	m.mu.Lock()
	if _, present := m.catalogue.spaces[ref]; present {
		m.mu.Unlock()
		return nil
	}
	w := m.workers[ref]
	delete(m.workers, ref)
	m.setCompleteLocked(ref, false)
	delete(m.errors, ref.String())
	for id := range m.retryAt {
		if id.space == ref {
			delete(m.retryAt, id)
		}
	}
	m.mu.Unlock()
	if w != nil {
		w.cancel()
	}
	m.unschedule(ref)
	if err := m.removeSpaceRepos(ctx, sink, ref, "catalogueWithdrawn"); err != nil {
		return err
	}
	m.log.Debug("space withdrawn from catalogue", "space", ref.String())
	m.metrics.spaceWithdrawal()
	m.apply.Lock()
	defer m.apply.Unlock()
	remaining, err := m.state.Scan([]byte(spacePrefix(ref)))
	if err != nil {
		return err
	}
	mutations := make([]archive.Mutation, 0, len(remaining)+1)
	for _, row := range remaining {
		// Accepted payloads and lookup pointers belong to receipt admission,
		// not to the applied catalogue generation being withdrawn.
		if bytes.Contains(row.Key, []byte("/receipt/")) {
			continue
		}
		mutations = append(mutations, archive.Mutation{Key: row.Key, Delete: true})
	}
	mutations = append(mutations, archive.Mutation{Key: []byte("source/catalogue/" + encoded(ref.String())), Delete: true})
	_, err = sink.Apply(ctx, events(), mutations)
	return err
}

// Caller holds m.mu. Totals are cached after the first status page and changed
// only by actual coverage/membership changes, not rebuilt per page at 1M spaces.
func (m *Manager) setCompleteLocked(ref syntax.SpaceRef, complete bool) {
	if m.completed[ref] == complete {
		return
	}
	if m.statusCountsValid {
		if _, selected := m.catalogue.spaces[ref]; selected {
			if complete {
				m.statusCompleted++
			} else {
				m.statusCompleted--
			}
		}
	}
	if complete {
		if m.completed == nil {
			m.completed = make(map[syntax.SpaceRef]bool)
		}
		m.completed[ref] = true
	} else {
		delete(m.completed, ref)
	}
}
