package jetstreamspaces

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"net/url"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
)

type scheduledSpace struct {
	ref   syntax.SpaceRef
	due   time.Time
	index int
}
type spaceHeap []*scheduledSpace

func (h spaceHeap) Len() int           { return len(h) }
func (h spaceHeap) Less(i, j int) bool { return h[i].due.Before(h[j].due) }
func (h spaceHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].index = i; h[j].index = j }
func (h *spaceHeap) Push(value any) {
	entry := value.(*scheduledSpace)
	entry.index = len(*h)
	*h = append(*h, entry)
}
func (h *spaceHeap) Pop() any {
	old := *h
	entry := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	return entry
}

type maintenanceScheduler struct {
	mu      sync.Mutex
	heap    spaceHeap
	entries map[syntax.SpaceRef]*scheduledSpace
	wake    chan struct{}
}

func (s *maintenanceScheduler) len() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.heap)
}

func (m *Manager) startScheduler() {
	m.mu.Lock()
	if m.scheduler != nil {
		m.mu.Unlock()
		return
	}
	s := &maintenanceScheduler{entries: make(map[syntax.SpaceRef]*scheduledSpace), wake: make(chan struct{}, 1)}
	m.scheduler = s
	m.mu.Unlock()
	m.log.Debug("maintenance scheduler started", "workers", m.opts.MaxConcurrentSpaces)
	jobs := make(chan syntax.SpaceRef)
	for range m.opts.MaxConcurrentSpaces {
		m.wg.Go(func() {
			for {
				select {
				case <-m.ctx.Done():
					return
				case ref := <-jobs:
					m.mu.Lock()
					w := m.workers[ref]
					m.mu.Unlock()
					if w == nil || w.ctx.Err() != nil {
						continue
					}
					w.mu.Lock()
					now := time.Now()
					if w.registered.space != nil && !now.Before(w.registered.expiresAt) {
						if w.lifetime != nil {
							w.lifetime.retire()
							w.lifetime = nil
						}
						w.registered.space = nil
						w.registered.expiresAt = time.Time{}
						w.registered.renewAt = time.Time{}
						w.rejectedReplacement = false
						if w.maintenanceError == nil {
							w.authorization = authStateIdle
						}
					}
					renew, retry, expiry := w.registered.renewAt, w.retry, w.registered.expiresAt
					w.mu.Unlock()
					if now.Before(retry) {
						m.schedule(ref, minTime(retry, expiry))
						continue
					}
					if now.Before(renew) && retry.IsZero() {
						m.schedule(ref, minTime(renew, expiry))
						if err := m.recoverSpace(w.ctx, w); err != nil {
							m.backgroundFailure(ref, err)
							if retryableSourceFailure(err) && !authorizationStop(err) {
								m.schedule(ref, time.Now().Add(5*time.Second))
							}
						}
						continue
					}
					if err := w.maintain(); err != nil && w.ctx.Err() == nil {
						if !retryableSourceFailure(err) {
							m.backgroundFailure(ref, err)
							continue
						}
						m.log.Debug("space maintenance failed", "space", ref.String(), "err", err)
						if !authorizationStop(err) {
							m.sourceError(ref, err)
							m.schedule(ref, time.Now().Add(time.Duration(float64(5*time.Second)*(0.8+rand.Float64()*0.4))))
						}
						continue
					}
					if err := m.recoverSpace(w.ctx, w); err != nil {
						m.backgroundFailure(ref, err)
						if retryableSourceFailure(err) && !authorizationStop(err) {
							m.schedule(ref, time.Now().Add(5*time.Second))
						}
					}
				}
			}
		})
	}
	m.wg.Go(func() {
		timer := time.NewTimer(time.Hour)
		defer timer.Stop()
		for {
			s.mu.Lock()
			var next *scheduledSpace
			if len(s.heap) > 0 {
				next = s.heap[0]
			}
			if next != nil && !time.Now().Before(next.due) {
				heap.Pop(&s.heap)
				delete(s.entries, next.ref)
				s.mu.Unlock()
				select {
				case jobs <- next.ref:
				case <-m.ctx.Done():
					return
				}
				continue
			}
			delay := time.Hour
			if next != nil {
				delay = max(time.Duration(0), time.Until(next.due))
			}
			s.mu.Unlock()
			timer.Reset(delay)
			select {
			case <-m.ctx.Done():
				return
			case <-s.wake:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
			case <-timer.C:
			}
		}
	})
}
func (m *Manager) schedule(ref syntax.SpaceRef, due time.Time) {
	if due.IsZero() {
		return
	}
	m.mu.Lock()
	s, deleted := m.scheduler, m.deletedSpaces[ref]
	m.mu.Unlock()
	if s == nil || deleted {
		return
	}
	s.mu.Lock()
	if entry := s.entries[ref]; entry != nil {
		if due.Before(entry.due) {
			entry.due = due
			heap.Fix(&s.heap, entry.index)
		}
	} else {
		entry := &scheduledSpace{ref: ref, due: due}
		s.entries[ref] = entry
		heap.Push(&s.heap, entry)
	}
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// The admission clock has no burst allowance, including at startup. Reservations
// are made only after the previous caller has actually entered its acquisition.
func (m *Manager) limitAcquisition(ctx context.Context) error {
	start := time.Now()
	defer func() { m.metrics.observeAcquisitionWait(start) }()
	m.acquisitionMu.Lock()
	defer m.acquisitionMu.Unlock()
	if rate := m.opts.MaxAcquisitionsPerSecond; rate > 0 {
		timer := time.NewTimer(max(time.Duration(0), time.Until(m.nextAcquisition)))
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
		m.nextAcquisition = time.Now().Add(time.Second / time.Duration(rate))
	}
	return ctx.Err()
}

type hostGate struct {
	sem   chan struct{}
	users int
}
type operationGate struct {
	mu     sync.Mutex
	global chan struct{}
	hosts  map[string]*hostGate
}

func (g *operationGate) initLocked(maxSpaces int) {
	if g.global == nil {
		g.global = make(chan struct{}, max(1, maxSpaces))
		g.hosts = make(map[string]*hostGate)
	}
}

func (m *Manager) globalPermit(ctx context.Context) (func(), error) {
	start := time.Now()
	defer func() { m.metrics.observePermitWait("global", start) }()
	g := &m.gate
	g.mu.Lock()
	g.initLocked(m.opts.MaxConcurrentSpaces)
	global := g.global
	g.mu.Unlock()
	select {
	case global <- struct{}{}:
		return func() { <-global }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (m *Manager) permit(ctx context.Context, host string) (func(), error) {
	start := time.Now()
	defer func() { m.metrics.observePermitWait("host", start) }()
	parsed, err := url.Parse(host)
	if err != nil || parsed.Host == "" {
		return nil, sourceFailure(errors.New("invalid source host"))
	}
	key := parsed.Host
	g := &m.gate
	g.mu.Lock()
	g.initLocked(m.opts.MaxConcurrentSpaces)
	h := g.hosts[key]
	if h == nil {
		h = &hostGate{sem: make(chan struct{}, max(1, m.opts.MaxConcurrentPerHost))}
		g.hosts[key] = h
	}
	h.users++
	g.mu.Unlock()
	drop := func() {
		g.mu.Lock()
		h.users--
		if h.users == 0 {
			delete(g.hosts, key)
		}
		g.mu.Unlock()
	}
	select {
	case h.sem <- struct{}{}:
	case <-ctx.Done():
		drop()
		return nil, ctx.Err()
	}
	select {
	case g.global <- struct{}{}:
	case <-ctx.Done():
		<-h.sem
		drop()
		return nil, ctx.Err()
	}
	return func() { <-g.global; <-h.sem; drop() }, nil
}
func (m *Manager) resolveHostPermit(ctx context.Context, errMsg string, resolve func(context.Context) (string, error)) (func(), error) {
	resolved, err := m.globalPermit(ctx)
	if err != nil {
		return nil, err
	}
	host, err := resolve(ctx)
	resolved()
	if err != nil {
		return nil, sourceFailure(errors.New(errMsg))
	}
	return m.permit(ctx, host)
}
func (m *Manager) authorityPermit(ctx context.Context, ref syntax.SpaceRef) (func(), error) {
	return m.resolveHostPermit(ctx, "cannot resolve current space authority", func(ctx context.Context) (string, error) {
		return m.opts.Client.ResolveSpaceHost(ctx, ref)
	})
}
func (m *Manager) readPermit(ctx context.Context, ref syntax.SpaceRef, did syntax.DID) (func(), error) {
	if did == "" {
		return m.authorityPermit(ctx, ref)
	}
	return m.resolveHostPermit(ctx, "cannot resolve current repo host", func(ctx context.Context) (string, error) {
		return m.opts.Client.ResolveRepoHost(ctx, did)
	})
}

type inventoryCheckpoint struct {
	Revision string
	Full     time.Time
}

func (c inventoryCheckpoint) encode() []byte {
	value := make([]byte, 8+len(c.Revision))
	binary.BigEndian.PutUint64(value, uint64(c.Full.UnixNano()))
	copy(value[8:], c.Revision)
	return value
}
func (c *inventoryCheckpoint) decode(raw []byte) error {
	if len(raw) < 8 {
		return errors.New("invalid durable inventory checkpoint")
	}
	c.Full = time.Unix(0, int64(binary.BigEndian.Uint64(raw)))
	c.Revision = string(raw[8:])
	if c.Revision != "" {
		if _, err := syntax.ParseTID(c.Revision); err != nil {
			return err
		}
	}
	return nil
}
func (w *worker) saveInventory(ctx context.Context, sink *archive.Sink, full bool, revision string) error {
	key := []byte(spacePrefix(w.ref) + "inventory")
	raw, exists, err := w.manager.state.Get(key)
	if err != nil {
		return err
	}
	var checkpoint inventoryCheckpoint
	if exists {
		if err := checkpoint.decode(raw); err != nil {
			return localFailureOf(err)
		}
	}
	if full {
		checkpoint.Full = time.Now()
	}
	if revision > checkpoint.Revision {
		checkpoint.Revision = revision
	}
	value := checkpoint.encode()
	if exists && bytes.Equal(value, raw) {
		return nil
	}
	w.manager.apply.Lock()
	defer w.manager.apply.Unlock()
	if !w.manager.allowed(w.ref, "", w) {
		return nil
	}
	_, err = sink.Apply(ctx, noEvents, []archive.Mutation{{Key: key, Value: value}})
	if errors.Is(err, archive.ErrDeletedScope) {
		return nil
	}
	return err
}

func (m *Manager) unschedule(ref syntax.SpaceRef) {
	m.mu.Lock()
	scheduler := m.scheduler
	m.mu.Unlock()
	if scheduler == nil {
		return
	}
	scheduler.mu.Lock()
	if entry := scheduler.entries[ref]; entry != nil {
		heap.Remove(&scheduler.heap, entry.index)
		delete(scheduler.entries, ref)
	}
	scheduler.mu.Unlock()
	select {
	case scheduler.wake <- struct{}{}:
	default:
	}
}
