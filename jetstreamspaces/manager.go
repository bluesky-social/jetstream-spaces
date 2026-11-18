// Package jetstreamspaces adapts authenticated Spaces sources to the shared Jetstream archive.
package jetstreamspaces

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstreamspacesapi "github.com/bluesky-social/jetstream-spaces/api/jetstreamspaces"
	"github.com/bluesky-social/jetstream-spaces/identitycache"
	"github.com/bluesky-social/jetstream-spaces/internal/appwire"
	jetstream "github.com/bluesky-social/jetstream-spaces/jetstream"
	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/semaphore"
)

type Options struct {
	// Directory resolves identities. If nil, New uses a bounded source-owned cache.
	// An injected caching directory must fence pre-purge work: later lookups must
	// neither join that work nor observe cache entries it publishes after Purge.
	Directory identity.Directory
	// BrokerSecret authenticates the app on the separate local WebSocket listener.
	// It is required unless App supplies an existing connection.
	BrokerSecret string
	// App overrides the built-in app connection for embedded use.
	App           appCaller
	Authorization AuthorizationSource
	// Client, when injected, must use the same Directory for identity resolution.
	Client *spaces.Client
	// PublicOrigin is the public HTTPS origin registered for token callbacks.
	PublicOrigin                string
	PublicJetstreamURL, DataDir string
	ReconcileInterval           time.Duration
	Diagnostics                 io.Writer
	// Logger, when non-nil, receives structured source logs. If nil, a JSON
	// logger at Info level writes to Diagnostics.
	Logger                   *slog.Logger
	MaxConcurrentSpaces      int
	MaxConcurrentPerHost     int
	MaxAcquisitionsPerSecond int
	FullInventoryInterval    time.Duration
	AllowLoopback            bool
	// MetricsRegisterer, when non-nil, receives the source's Prometheus
	// collectors. It must be unique to this manager: registration panics on a
	// duplicate collector set. Use the same registry as the archive runtime to
	// expose source and Jetstream metrics on one debug /metrics endpoint.
	MetricsRegisterer prometheus.Registerer
	// RelayOnly skips proactive backfill. Startup registers for notifications
	// from every catalogue space in the background; a writer is first
	// snapshotted (verified) when an token-authenticated update names it and the authority confirms membership, and
	// reconciliation catches up and inventories only writers that already have
	// a head. Source completion then means notification registration.
	RelayOnly bool
}

type Manager struct {
	broker       *appBroker
	notification notificationConfig
	opts         Options
	mu           sync.Mutex
	// hintMu precedes mu and serializes hint journaling, snapshots, and retirement.
	// Catalogue requests and enrollment never hold it.
	// A single semaphore slot lets waiters stop when their context ends.
	hintMu                          *semaphore.Weighted
	nextHintGeneration              uint64 // guarded by hintMu
	log                             sourceLogger
	admission                       sync.Mutex
	accountStages                   map[syntax.DID]int // guarded by admission
	receiptMu                       sync.Mutex
	receiptQueue                    []*receiptRequest // guarded by receiptMu
	receiptLeader                   bool              // guarded by receiptMu
	apply                           sync.Mutex
	work                            sync.Mutex
	catalogueMu                     sync.Mutex
	accountDrain                    sync.Mutex
	drain                           sync.Mutex
	repoWork                        [1024]sync.Mutex
	gate                            operationGate
	scheduler                       *maintenanceScheduler
	acquisitionMu                   sync.Mutex
	nextAcquisition                 time.Time
	appWake                         chan struct{}
	headWrites                      atomic.Uint64
	metrics                         *Metrics
	proofs                          usedProofs
	state                           *archive.State
	sink                            *archive.Sink
	archiveID                       string
	workers                         map[syntax.SpaceRef]*worker
	knownSpaces                     map[syntax.SpaceRef]bool
	deletedSpaces                   map[syntax.SpaceRef]bool
	pendingSpaceDeletions           map[syntax.SpaceRef]bool
	deletedAccounts                 map[syntax.DID]bool
	phase                           string
	catalogue                       catalogue
	statusSpaces                    []syntax.SpaceRef
	statusCompleted                 int64
	statusCountsValid               bool
	errors                          map[string]string
	completed                       map[syntax.SpaceRef]bool
	pendingHints                    map[syntax.SpaceRef]uint64 // guarded by mu
	retryAt                         map[repoID]time.Time
	globalError                     string
	backgroundError                 error
	wake                            chan struct{}
	hintWake                        chan struct{}
	ctx                             context.Context
	cancel                          context.CancelFunc
	wg                              sync.WaitGroup
	accountClient                   *jetstream.Client
	accountReceived, accountApplied uint64
	accountError                    string
	accountReplayCursor             uint64
	accountRecovery                 accountRecoveryState
	replayGapAt                     string
	accountErrorCause               error
	started                         bool
	closeOnce                       sync.Once
	closeErr                        error
}

// New is network-free. Listeners are installed by the archive before Start.
func New(opts Options) (*Manager, error) {
	notification, err := newNotificationConfig(opts.PublicOrigin, opts.AllowLoopback)
	if err != nil {
		return nil, err
	}
	opts.PublicOrigin = notification.origin
	var broker *appBroker
	if opts.App == nil {
		broker, err = newAppBroker(opts.BrokerSecret, nil, nil)
		if err != nil {
			return nil, err
		}
		opts.App = broker
	}
	if opts.Authorization == nil {
		opts.Authorization = NewAuthorizationSource(opts.App)
	}
	if opts.PublicJetstreamURL == "" {
		return nil, errors.New("canonical public Jetstream account endpoint is required")
	}
	if _, err := appwire.RootURL(opts.PublicJetstreamURL); err != nil {
		return nil, fmt.Errorf("invalid public Jetstream URL: %w", err)
	}
	if opts.Directory == nil {
		directory := identitycache.NewDefaultDirectory(250_000)
		base := directory.Inner.(*identity.BaseDirectory)
		client := DefaultHTTPClient(opts.AllowLoopback)
		base.HTTPClient = *client
		base.PLCClient = client
		opts.Directory = directory
	}
	if opts.Client == nil {
		opts.Client = spaces.NewClient(spaces.ClientOptions{Directory: opts.Directory, HTTPClient: DefaultHTTPClient(opts.AllowLoopback)})
	}
	if opts.DataDir == "" {
		return nil, errors.New("archive data directory is required")
	}
	if opts.ReconcileInterval <= 0 {
		opts.ReconcileInterval = time.Minute
	}
	if opts.Diagnostics == nil {
		opts.Diagnostics = io.Discard
	}
	if opts.MaxConcurrentSpaces <= 0 {
		opts.MaxConcurrentSpaces = 256
	}
	if opts.MaxConcurrentPerHost <= 0 {
		opts.MaxConcurrentPerHost = 16
	}
	if opts.MaxAcquisitionsPerSecond <= 0 {
		opts.MaxAcquisitionsPerSecond = 100
	}
	if opts.FullInventoryInterval <= 0 {
		opts.FullInventoryInterval = 24 * time.Hour
	}
	m := &Manager{opts: opts, workers: make(map[syntax.SpaceRef]*worker), knownSpaces: make(map[syntax.SpaceRef]bool), deletedSpaces: make(map[syntax.SpaceRef]bool), pendingSpaceDeletions: make(map[syntax.SpaceRef]bool), deletedAccounts: make(map[syntax.DID]bool), phase: "starting", errors: make(map[string]string), completed: make(map[syntax.SpaceRef]bool), pendingHints: make(map[syntax.SpaceRef]uint64), retryAt: make(map[repoID]time.Time), wake: make(chan struct{}, 1), hintWake: make(chan struct{}, 1)}
	m.hintMu = semaphore.NewWeighted(1)
	m.broker = broker
	m.notification = notification
	if broker != nil {
		broker.handler = m.handleAppRequest
		broker.onConnect = m.appConnected
	}
	m.appWake = make(chan struct{}, 1)
	m.initLogging()
	if opts.MetricsRegisterer != nil {
		m.metrics = newMetrics(opts.MetricsRegisterer, m)
	}
	return m, nil
}

func encoded(value string) string            { return base64.RawURLEncoding.EncodeToString([]byte(value)) }
func spacePrefix(ref syntax.SpaceRef) string { return "source/space/" + encoded(ref.String()) + "/" }
func repoPrefix(ref syntax.SpaceRef, did syntax.DID) string {
	return spacePrefix(ref) + "repo/" + encoded(did.String()) + "/"
}
func headIndexKey(ref syntax.SpaceRef, did syntax.DID) string {
	return spacePrefix(ref) + "heads/" + encoded(did.String())
}
func (m *Manager) signal() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

// appConnected schedules a complete catalogue refresh after each app connection.
// It does not block the WebSocket reader or change managed membership.
func (m *Manager) appConnected() {
	select {
	case m.appWake <- struct{}{}:
	default:
	}
}
func (m *Manager) sourceError(ref syntax.SpaceRef, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err == nil {
		delete(m.errors, ref.String())
	} else {
		m.errors[ref.String()] = err.Error()
	}
}
func (m *Manager) setPhase(phase string) {
	m.mu.Lock()
	previous := m.setPhaseLocked(phase)
	m.mu.Unlock()
	m.logPhaseChange(previous, phase)
}

// setPhaseLocked updates the phase and returns the previous value. Callers
// hold m.mu and log the transition after releasing it; logging must not hold
// the manager-wide lock because a slow diagnostics writer would stall status,
// admission, scheduling, and metric scrapes.
func (m *Manager) setPhaseLocked(phase string) (previous string) {
	previous = m.phase
	m.phase = phase
	return previous
}

func (m *Manager) Start(ctx context.Context, state *archive.State) error {
	m.mu.Lock()
	if m.started {
		m.mu.Unlock()
		return errors.New("spaces manager already started")
	}
	m.started = true
	m.state = state
	m.ctx, m.cancel = context.WithCancel(ctx)
	m.mu.Unlock()
	if state == nil {
		return errors.New("archive source state is required")
	}
	if err := m.restoreNotificationSecret(state); err != nil {
		return err
	}
	archiveID, exists, err := state.GetDurable([]byte("source/archiveId"))
	if err != nil {
		return err
	}
	if !exists {
		archiveID = []byte(rand.Text())
		if err := state.Journal([]archive.Mutation{{Key: []byte("source/archiveId"), Value: archiveID}}); err != nil {
			return err
		}
	}
	if len(archiveID) == 0 {
		return errors.New("invalid durable archive identity")
	}
	m.mu.Lock()
	m.archiveID = string(archiveID)
	m.mu.Unlock()
	m.log.Info("source starting",
		"data_dir", m.opts.DataDir,
		"relay_only", m.opts.RelayOnly,
		"notification_endpoint", m.notification.origin,
		"reconcile_interval", m.opts.ReconcileInterval,
	)
	if err := m.migrateRepoHeads(m.ctx); err != nil {
		return err
	}
	// Staging is disposable and never a checkpoint; clear crash leftovers before
	// any producer starts, after the runtime has recovered deletion intents.
	staging := filepath.Join(m.opts.DataDir, "staging")
	if err := os.RemoveAll(staging); err != nil {
		return err
	}
	if err := os.MkdirAll(staging, 0700); err != nil {
		return err
	}
	for _, scope := range []string{"source/deletedSpace/", "source/deletedAccount/"} {
		rows, err := state.Scan([]byte(scope))
		if err != nil {
			return err
		}
		for _, row := range rows {
			if !bytes.Equal(row.Value, []byte("1")) {
				return errors.New("invalid durable accepted deletion flag")
			}
			raw, err := base64.RawURLEncoding.DecodeString(string(row.Key[len(scope):]))
			if err != nil {
				return err
			}
			m.mu.Lock()
			if scope == "source/deletedSpace/" {
				ref, err := syntax.ParseSpaceRef(string(raw))
				if err != nil {
					m.mu.Unlock()
					return err
				}
				m.deletedSpaces[ref] = true
				// This durable flag records previously authenticated acceptance.
				// Recover canonical work even if an older withdrawal lost its receipt;
				// the sink suppresses markers whose deletion already completed.
				m.pendingSpaceDeletions[ref] = true
			} else {
				did, err := syntax.ParseDID(string(raw))
				if err != nil {
					m.mu.Unlock()
					return err
				}
				m.deletedAccounts[did] = true
			}
			m.mu.Unlock()
		}
	}
	known, err := state.Scan([]byte("source/knownSpace/"))
	if err != nil {
		return err
	}
	for _, row := range known {
		raw, err := base64.RawURLEncoding.DecodeString(string(row.Key[len("source/knownSpace/"):]))
		if err != nil {
			return err
		}
		ref, err := syntax.ParseSpaceRef(string(raw))
		if err != nil {
			return err
		}
		m.mu.Lock()
		m.knownSpaces[ref] = true
		m.mu.Unlock()
	}
	// Admission can precede initial selection. Retained authenticated work also
	// establishes historical deletion eligibility after catalogue withdrawal.
	receipts, err := state.Scan([]byte("source/receipts/"))
	if err != nil {
		return err
	}
	for _, row := range receipts {
		spaceKey, _, valid := bytes.Cut(row.Key[len("source/receipts/"):], []byte("/"))
		if !valid {
			return errors.New("invalid receipt lookup index")
		}
		raw, err := base64.RawURLEncoding.DecodeString(string(spaceKey))
		if err != nil {
			return err
		}
		ref, err := syntax.ParseSpaceRef(string(raw))
		if err != nil {
			return err
		}
		m.mu.Lock()
		deleted := m.deletedSpaces[ref]
		m.mu.Unlock()
		if deleted {
			// Independent durable proof already authorizes recovery. Canonical
			// purge retires its receipts, including legacy dangling pointers.
			continue
		}
		payload, exists, err := state.Get(row.Value)
		if err != nil {
			return err
		}
		if !exists {
			return errors.New("receipt lookup index has no durable payload")
		}
		var receipt sourceReceipt
		if err := json.Unmarshal(payload, &receipt); err != nil {
			return err
		}
		if receipt.Space != ref {
			return errors.New("receipt lookup index does not match durable payload space")
		}
		prefix := spacePrefix(ref)
		if receipt.Repo != "" {
			if _, err := syntax.ParseDID(receipt.Repo.String()); err != nil {
				return err
			}
			prefix = repoPrefix(ref, receipt.Repo)
		}
		indexPrefix := "source/receipts/" + encoded(ref.String()) + "/" + encoded(receipt.Repo.String()) + "/"
		if !bytes.HasPrefix(row.Key, []byte(indexPrefix)) || len(row.Key) == len(indexPrefix) || !bytes.Equal(row.Value, []byte(prefix+"receipt/"+string(row.Key[len(indexPrefix):]))) {
			return errors.New("receipt lookup index does not match durable payload scope")
		}
		m.mu.Lock()
		m.knownSpaces[ref] = true
		m.mu.Unlock()
	}
	cat, err := m.initialCatalogue(m.ctx)
	if err != nil {
		return err
	}
	m.log.Info("catalogue loaded", "revision", cat.revision, "spaces", len(cat.spaces), "notification_endpoint", m.notification.origin)
	m.mu.Lock()
	m.catalogue = cat
	m.statusSpaces = nil
	m.statusCountsValid = false
	for ref := range cat.spaces {
		m.knownSpaces[ref] = true
	}
	m.mu.Unlock()
	if err := m.loadAccountCursors(); err != nil {
		return err
	}
	if err := m.restoreHints(m.ctx); err != nil {
		return err
	}
	m.wg.Go(func() { m.consumeAccounts(m.ctx) })
	// One heap and a fixed pool maintain registration leases for all spaces.
	m.startScheduler()
	m.startHints()
	m.mu.Lock()
	pendingHints, knownSpaces := len(m.pendingHints), len(m.knownSpaces)
	m.mu.Unlock()
	m.log.Info("source started", "pending_hints", pendingHints, "known_spaces", knownSpaces)
	return nil
}

func (m *Manager) ensureWorker(ref syntax.SpaceRef) *worker {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.deletedSpaces[ref] {
		return nil
	}
	if w := m.workers[ref]; w != nil {
		return w
	}
	ctx := m.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancel(ctx)
	w := &worker{manager: m, ref: ref, ctx: ctx, cancel: cancel, authorization: "pending"}
	m.workers[ref] = w
	m.setCompleteLocked(ref, false)
	return w
}

func (m *Manager) Bootstrap(ctx context.Context, sink *archive.Sink) error {
	m.log.Info("bootstrap starting", "relay_only", m.opts.RelayOnly)
	var err error
	if m.opts.RelayOnly {
		err = m.relayCoverage(ctx, sink, "bootstrap")
	} else {
		err = m.initialCoverage(ctx, sink, "bootstrap")
	}
	m.logPhaseResult("bootstrap", err)
	return err
}

func (m *Manager) CatchUp(ctx context.Context, sink *archive.Sink) error {
	m.log.Info("catchup starting", "relay_only", m.opts.RelayOnly)
	var err error
	if m.opts.RelayOnly {
		err = m.relayCoverage(ctx, sink, "catchup")
	} else {
		err = m.initialCoverage(ctx, sink, "catchup")
	}
	m.logPhaseResult("catchup", err)
	return err
}

func (m *Manager) Run(ctx context.Context, sink *archive.Sink) (retErr error) {
	defer func() { m.logPhaseResult("steady run", retErr) }()
	m.log.Info("steady state starting", "relay_only", m.opts.RelayOnly)
	m.setPhase("steady")
	if m.opts.RelayOnly {
		m.relayEnroll(sink)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	fatal := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Go(func() {
		timer := time.NewTicker(m.opts.ReconcileInterval)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			case <-m.appWake:
			}
			if err := m.reconcile(ctx, sink); err != nil && !retryableSourceFailure(err) {
				select {
				case fatal <- err:
				default:
				}
				return
			}
		}
	})
	defer func() { cancel(); wg.Wait() }()
	timer := time.NewTicker(time.Second)
	defer timer.Stop()
	for {
		err := m.drainReceipts(ctx, sink)
		m.mu.Lock()
		backgroundError := m.backgroundError
		m.mu.Unlock()
		if backgroundError != nil {
			return backgroundError
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil && !retryableSourceFailure(err) {
			return err
		}
		m.mu.Lock()
		next := "steady"
		if err != nil || len(m.errors) > 0 || m.accountError != "" {
			next = "degraded"
			if err != nil {
				m.globalError = err.Error()
			}
		} else {
			m.globalError = ""
		}
		previous := m.setPhaseLocked(next)
		m.mu.Unlock()
		m.logPhaseChange(previous, next)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-fatal:
			return err
		case <-m.wake:
		case <-timer.C:
		}
	}
}

// awaitAccountFeed captures the public account feed before either producer
// starts crawling.
func (m *Manager) awaitAccountFeed(ctx context.Context, phase string) error {
	for {
		m.setPhase(phase)
		err := m.waitAccountReady(ctx)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !retryableSourceFailure(err) {
			return err
		}
		m.mu.Lock()
		changed := m.globalError != err.Error()
		target := phase + "-incomplete"
		previous := m.setPhaseLocked(target)
		m.globalError = err.Error()
		m.mu.Unlock()
		m.logPhaseChange(previous, target)
		if changed {
			m.log.Warn("phase coverage incomplete; retrying", "phase", phase, "err", err)
		} else {
			m.log.Debug("phase coverage retry", "phase", phase, "err", err)
		}
		if err := m.retryDelay(ctx); err != nil {
			return err
		}
	}
}

// relayCoverage readies the archive once the catalogue is loaded and the
// receiver and account feed are open. It never waits for per-space work.
// Background registration starts only in Run: Bootstrap and CatchUp each own a
// writer that closes when the phase ends, so work admitted through their sink
// must finish before they return.
func (m *Manager) relayCoverage(ctx context.Context, sink *archive.Sink, phase string) error {
	if err := m.awaitAccountFeed(ctx, phase); err != nil {
		return err
	}
	m.log.Debug("account feed ready", "phase", phase)
	m.mu.Lock()
	m.sink = sink
	cat := m.catalogue
	m.mu.Unlock()
	m.work.Lock()
	err := m.withdrawUnlisted(ctx, sink, cat, cat)
	m.work.Unlock()
	if err != nil {
		return err
	}
	m.mu.Lock()
	for ref := range cat.spaces {
		if m.deletedSpaces[ref] {
			m.setCompleteLocked(ref, true)
		}
	}
	m.globalError = ""
	m.mu.Unlock()
	m.log.Info("relay coverage complete", "phase", phase, "spaces", len(cat.spaces))
	return nil
}

// relayEnroll schedules notification registration for every catalogue space
// through the scheduler and acquisition limiter, using the steady sink.
func (m *Manager) relayEnroll(sink *archive.Sink) {
	m.mu.Lock()
	m.sink = sink
	cat := m.catalogue
	m.mu.Unlock()
	m.signalHints()
	now := time.Now()
	for ref := range cat.spaces {
		m.mu.Lock()
		deleted := m.deletedSpaces[ref]
		m.mu.Unlock()
		if deleted {
			continue
		}
		w := m.ensureWorker(ref)
		if w == nil {
			continue
		}
		// The first scheduled pass after registration also catches up writers
		// that already have a head; head-less spaces only register.
		w.mu.Lock()
		w.hintGeneration++
		w.mu.Unlock()
		m.schedule(ref, now)
	}
	m.signal()
	m.log.Info("relay-only enrollment scheduled", "spaces", len(cat.spaces))
}

func (m *Manager) initialCoverage(ctx context.Context, sink *archive.Sink, phase string) error {
	if err := m.awaitAccountFeed(ctx, phase); err != nil {
		return err
	}
	m.mu.Lock()
	m.sink = sink
	m.mu.Unlock()
	m.signalHints()
	stopDrain := make(chan struct{})
	drainDone := make(chan struct{})
	drainFailure := make(chan error, 1)
	go func() {
		defer close(drainDone)
		timer := time.NewTicker(time.Second)
		defer timer.Stop()
		for {
			select {
			case <-stopDrain:
				return
			default:
			}
			if err := m.drainReceipts(ctx, sink); err != nil && !retryableSourceFailure(err) {
				select {
				case drainFailure <- err:
				default:
				}
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-stopDrain:
				return
			case <-timer.C:
			case <-m.wake:
			}
		}
	}()
	// Stop between drains. Canceling an active canonical Apply/Purge during a
	// successful phase handoff can leave the archive's serving fence closed.
	defer func() { close(stopDrain); <-drainDone }()
	for {
		m.setPhase(phase)
		err := m.waitAccountReady(ctx)
		err = errors.Join(err, m.drainReceipts(ctx, sink), m.reconcile(ctx, sink), m.drainReceipts(ctx, sink))
		m.mu.Lock()
		backgroundError := m.backgroundError
		m.mu.Unlock()
		if backgroundError != nil {
			return backgroundError
		}
		select {
		case fatal := <-drainFailure:
			return fatal
		default:
		}
		if err == nil {
			m.mu.Lock()
			m.globalError = ""
			m.mu.Unlock()
			m.log.Info("phase coverage complete", "phase", phase)
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !retryableSourceFailure(err) {
			return err
		}
		m.mu.Lock()
		changed := m.globalError != err.Error()
		target := phase + "-incomplete"
		previous := m.setPhaseLocked(target)
		m.globalError = err.Error()
		m.mu.Unlock()
		m.logPhaseChange(previous, target)
		if changed {
			m.log.Warn("phase coverage incomplete; retrying", "phase", phase, "err", err)
		} else {
			m.log.Debug("phase coverage retry", "phase", phase, "err", err)
		}
		if err := m.retryDelay(ctx); err != nil {
			return err
		}
	}
}

func (m *Manager) retryDelay(ctx context.Context) error {
	timer := time.NewTimer(min(5*time.Second, m.opts.ReconcileInterval))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (m *Manager) initialCatalogue(ctx context.Context) (catalogue, error) {
	for {
		start := time.Now()
		cat, err := fetchCatalogue(ctx, m.opts.App)
		if m.metrics != nil {
			result := "ok"
			if err != nil {
				result = "error"
			}
			m.metrics.CatalogueRefreshTotal.WithLabelValues(result).Inc()
			m.metrics.CatalogueRefreshDuration.Observe(time.Since(start).Seconds())
			if err == nil {
				m.metrics.CatalogueLastRefreshTimestamp.SetToCurrentTime()
			}
		}
		if err == nil {
			m.mu.Lock()
			m.globalError = ""
			m.mu.Unlock()
			return cat, nil
		}
		if ctx.Err() != nil {
			return catalogue{}, ctx.Err()
		}
		m.mu.Lock()
		changed := m.globalError != err.Error()
		previous := m.setPhaseLocked("discovery-incomplete")
		m.globalError = err.Error()
		m.mu.Unlock()
		m.logPhaseChange(previous, "discovery-incomplete")
		if changed {
			m.log.Warn("catalogue discovery failed; retrying", "err", err)
		} else {
			m.log.Debug("catalogue discovery retry", "err", err)
		}
		if err := m.retryDelay(ctx); err != nil {
			return catalogue{}, err
		}
	}
}

func (m *Manager) selectSpace(ctx context.Context, sink *archive.Sink, ref syntax.SpaceRef, w *worker) error {
	key := []byte("source/catalogue/" + encoded(ref.String()))
	value, exists, err := m.state.Get(key)
	if err != nil {
		return err
	}
	if exists && string(value) == ref.String() {
		return nil
	}
	m.apply.Lock()
	defer m.apply.Unlock()
	if !m.allowed(ref, "", w) {
		return nil
	}
	_, err = sink.Apply(ctx, events(), []archive.Mutation{{Key: []byte(spacePrefix(ref) + "discovery"), Value: []byte(ref.String())}, {Key: key, Value: []byte(ref.String())}, {Key: []byte("source/knownSpace/" + encoded(ref.String())), Value: []byte("1")}})
	if errors.Is(err, archive.ErrDeletedScope) {
		return nil
	}
	return err
}

func (m *Manager) reconcile(ctx context.Context, sink *archive.Sink) (retErr error) {
	start := time.Now()
	defer func() {
		m.metrics.observeReconcile(start, retErr)
		switch {
		case retErr == nil:
			m.log.Debug("reconcile complete", "duration", time.Since(start))
		case retryableSourceFailure(retErr):
			m.log.Debug("reconcile incomplete", "duration", time.Since(start), "err", retErr)
		default:
			m.log.Error("reconcile failed", "duration", time.Since(start), "err", retErr)
		}
	}()
	m.work.Lock()
	defer m.work.Unlock()
	old, cat, err := m.refreshCatalogue(ctx)
	if err != nil {
		return err
	}
	if err := m.withdrawUnlisted(ctx, sink, old, cat); err != nil {
		return err
	}
	sem := make(chan struct{}, m.opts.MaxConcurrentSpaces)
	var wg sync.WaitGroup
	var errorMu sync.Mutex
	var failures []error
	defer wg.Wait()
	for ref := range cat.spaces {
		m.mu.Lock()
		deleted := m.deletedSpaces[ref]
		if deleted {
			m.setCompleteLocked(ref, true)
		}
		m.mu.Unlock()
		if deleted {
			continue
		}
		w := m.ensureWorker(ref)
		if w == nil {
			continue
		}
		if err := m.selectSpace(ctx, sink, ref, w); err != nil {
			return err
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		wg.Go(func() {
			defer func() { <-sem }()
			err := w.reconcile(ctx, sink)
			m.mu.Lock()
			deleted := m.deletedSpaces[ref]
			m.mu.Unlock()
			if deleted {
				err = nil
			}
			// Relay-only completion is notification registration, recorded by
			// maintainContext; it claims no backfill of the space.
			if err == nil && !deleted && !m.opts.RelayOnly {
				m.finishSpace(ctx, ref, w)
			}
			m.sourceError(ref, err)
			if err != nil && !authorizationStop(err) {
				errorMu.Lock()
				failures = append(failures, fmt.Errorf("space %s: %w", ref, err))
				errorMu.Unlock()
			}
		})
	}
	wg.Wait()
	return errors.Join(failures...)
}

// withdrawUnlisted retires every previously selected space (old catalogue or
// durably discovered) that cat no longer lists. Caller holds m.work.
func (m *Manager) withdrawUnlisted(ctx context.Context, sink *archive.Sink, old, cat catalogue) error {
	selected := make(map[syntax.SpaceRef]struct{})
	for ref := range old.spaces {
		selected[ref] = struct{}{}
	}
	discovered, err := m.state.Scan([]byte("source/catalogue/"))
	if err != nil {
		return err
	}
	for _, row := range discovered {
		ref, err := syntax.ParseSpaceRef(string(row.Value))
		if err != nil {
			return err
		}
		selected[ref] = struct{}{}
	}
	// Catalogue withdrawal is a service-scope removal, never space-deletion proof.
	for ref := range selected {
		if _, present := cat.spaces[ref]; present {
			continue
		}
		if err := m.withdrawSpace(ctx, sink, ref); err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) Close() error {
	m.closeOnce.Do(func() {
		m.mu.Lock()
		started := m.started
		if m.cancel != nil {
			m.cancel()
		}
		for _, worker := range m.workers {
			worker.cancel()
			worker.mu.Lock()
			if worker.lifetime != nil {
				worker.lifetime.retire()
				worker.lifetime = nil
			}
			worker.registered = registeredCredential{}
			worker.mu.Unlock()
		}
		client := m.accountClient
		m.mu.Unlock()
		if m.broker != nil {
			m.closeErr = m.broker.Close()
		}
		if started {
			m.log.Info("source stopping")
		}
		if client != nil {
			m.closeErr = errors.Join(m.closeErr, client.Close())
		}
		m.wg.Wait()
		if started {
			m.log.Info("source stopped")
		}
	})
	return m.closeErr
}

func (m *Manager) allowed(ref syntax.SpaceRef, did syntax.DID, w *worker) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return !m.deletedSpaces[ref] && !m.deletedAccounts[did] && m.workers[ref] == w && w.ctx.Err() == nil
}

func events(rows ...segment.Event) func(func(segment.Event, error) bool) {
	return func(yield func(segment.Event, error) bool) {
		for _, row := range rows {
			if !yield(row, nil) {
				return
			}
		}
	}
}

func (m *Manager) removeSpaceRepos(ctx context.Context, sink *archive.Sink, ref syntax.SpaceRef, cause string) error {
	rows, err := m.state.Scan([]byte(spacePrefix(ref) + "heads/"))
	if err != nil {
		return err
	}
	for _, row := range rows {
		did, err := syntax.ParseDID(string(row.Value))
		if err != nil {
			return err
		}
		head, err := m.loadHead(ref, did)
		if err != nil {
			return err
		}
		if head == nil {
			return errors.New("author lookup index has no applied head")
		}
		if err := m.removeRepo(ctx, sink, ref, did, cause, head.Rev, nil); err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) removeRepo(ctx context.Context, sink *archive.Sink, ref syntax.SpaceRef, did syntax.DID, cause, rev string, consume []archive.Mutation) error {
	unlock := m.lockRepo(ref, did)
	defer unlock()
	return m.removeRepoLocked(ctx, sink, ref, did, cause, rev, consume)
}

// removeRepoLocked requires the repo work lock, including for confirmed empty repos.
func (m *Manager) removeRepoLocked(ctx context.Context, sink *archive.Sink, ref syntax.SpaceRef, did syntax.DID, cause, rev string, consume []archive.Mutation) (retErr error) {
	defer func() {
		if retErr == nil {
			m.metrics.repoRemoval(cause)
			m.log.Debug("repo withdrawn", "space", ref.String(), "did", did.String(), "cause", cause)
		}
	}()

	payload, err := segment.MarshalScope(segment.ScopeData{Operation: "repoRemoved", Cause: cause, LastKnownRev: rev})
	if err != nil {
		return err
	}
	rows, err := m.state.Scan([]byte(repoPrefix(ref, did)))
	if err != nil {
		return err
	}
	mutations := make([]archive.Mutation, 0, len(rows)+1+len(consume))
	for _, row := range rows {
		if bytes.Contains(row.Key, []byte("/receipt/")) {
			continue
		}
		mutations = append(mutations, archive.Mutation{Key: row.Key, Delete: true})
	}
	mutations = append(mutations, archive.Mutation{Key: []byte(headIndexKey(ref, did)), Delete: true})
	if cause == "authorityInventoryWithdrawn" {
		mutations = append(mutations, archive.Mutation{Key: []byte(repoPrefix(ref, did) + "withdrawn"), Value: []byte(rev)})
	}
	// Receipt admission is independent of inventory observation. Only work
	// captured by this drain can be retired; later authenticated hints survive.
	mutations = append(mutations, consume...)
	m.apply.Lock()
	defer m.apply.Unlock()
	_, err = sink.Apply(ctx, events(segment.Event{Kind: segment.KindScope, Space: ref.String(), DID: did.String(), WitnessedAt: time.Now().UnixMicro(), Payload: payload}), mutations)
	if errors.Is(err, archive.ErrDeletedScope) {
		return nil
	}
	return err
}

func optionalString(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func (m *Manager) statusPage(after string, limit int) *jetstreamspacesapi.JetstreamSpacesGetStatus_Output {
	m.mu.Lock()
	defer m.mu.Unlock()
	connected := m.accountClient != nil && m.accountClient.Stats().LiveConnected
	refs := m.statusSpaces
	if refs == nil {
		refs = make([]syntax.SpaceRef, 0, len(m.catalogue.spaces))
		for ref := range m.catalogue.spaces {
			refs = append(refs, ref)
		}
		sort.Slice(refs, func(i, j int) bool { return refs[i] < refs[j] })
		m.statusSpaces = refs
	}
	if !m.statusCountsValid {
		m.statusCompleted = 0
		for _, ref := range refs {
			if m.completed[ref] {
				m.statusCompleted++
			}
		}
		m.statusCountsValid = true
	}
	completed := m.statusCompleted
	start := sort.Search(len(refs), func(i int) bool { return refs[i].String() > after })
	end := len(refs)
	if limit > 0 {
		end = min(end, start+limit)
	}
	out := &jetstreamspacesapi.JetstreamSpacesGetStatus_Output{
		Phase: m.phase, Error: optionalString(m.globalError), KnownSpaces: int64(len(refs)), CompletedSpaces: completed,
		ArchiveId: optionalString(m.archiveID),
		Sources:   make([]jetstreamspacesapi.JetstreamSpacesGetStatus_Source, 0, end-start),
		Account:   jetstreamspacesapi.JetstreamSpacesGetStatus_Account{Connected: connected, ReceivedCursor: fmt.Sprint(m.accountReceived), AppliedCursor: fmt.Sprint(m.accountApplied), Error: optionalString(m.accountError), ReplayGapAt: optionalString(m.replayGapAt)},
	}
	for _, ref := range refs[start:end] {
		state := "idle"
		if m.deletedSpaces[ref] {
			state = "spaceDeleted"
		}
		var expiry *string
		if w := m.workers[ref]; w != nil {
			w.mu.Lock()
			if w.authorization != "" {
				state = w.authorization
			}
			if w.registered.space != nil && time.Now().Before(w.registered.expiresAt) {
				value := w.registered.expiresAt.UTC().Format(time.RFC3339Nano)
				expiry = &value
			}
			w.mu.Unlock()
		}
		source := jetstreamspacesapi.JetstreamSpacesGetStatus_Source{Space: ref.String(), Complete: m.completed[ref], Error: optionalString(m.errors[ref.String()]), Authorization: &state, CredentialExpiresAt: expiry}
		out.Sources = append(out.Sources, source)
	}
	if end < len(refs) && end > start {
		out.Cursor = optionalString(encoded(refs[end-1].String()))
	}
	return out
}

var _ archive.Upstream = (*Manager)(nil)
