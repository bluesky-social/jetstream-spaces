//go:build loadtest

package spacesync

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/spaces/lthash"
	"github.com/bluesky-social/indigo/atproto/syntax"
	lexutil "github.com/bluesky-social/indigo/lex/util"
	jetstream "github.com/bluesky-social/space-sync/jetstream"
	"github.com/bluesky-social/space-sync/jetstream/archive"
	"github.com/bluesky-social/space-sync/jetstream/segment"
	"github.com/bluesky-social/space-sync/protocol"
	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	loadSpaces                = 1_000_000
	loadWriters               = 3
	loadRepos                 = loadSpaces * loadWriters
	loadRecords               = 1
	loadHosts                 = 16
	loadAcquisitionsPerSecond = 10_000
	loadWritesPerSecond       = 200
	loadWriteDuration         = 5 * time.Minute
	loadWrites                = loadWritesPerSecond * int(loadWriteDuration/time.Second)
	loadHotSpaces             = 10_000
	loadService               = "did:web:load-app.example#space-sync"
	loadBrokerSecret          = "load-test-local-broker"
	loadCollection            = "com.example.load"
	loadBlockLimit            = 1 << 20
	loadRSSLimit              = 12_000_000_000
)

// TestLoad is deliberately not a small benchmark or a scheduler model. Every
// catalogue space is authorized and all 3M records enter the real verified
// source, staging, synced metadata and segment path. Only remote services and DID
// resolution are synthetic. No population or duration environment overrides exist.
//
// Run on Linux, on a filesystem with room for the full archive and its metadata:
//
// go test -tags loadtest -run '^TestLoad$' -timeout=0 -v ./spacesync
//
// The full durable backfill can exceed the ordinary go test deadline. The
// timeout override above is recommended, never used to reduce the population.
//
//nolint:paralleltest // Each million-space stress test needs exclusive CPU, memory and disk capacity.
func TestLoad(t *testing.T) {
	require.False(t, testing.Short(), "unexercised prerequisite: TestLoad requires the full 1M-space/3M-repo run; remove -short")
	if _, err := loadResidentBytes(); err != nil {
		t.Fatalf("unexercised prerequisite: Linux resident-memory accounting through /proc/self/statm: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := newLoadFixture(t, ctx)
	defer f.close()
	root, err := url.Parse(f.app.URL)
	require.NoError(t, err)
	provider, err := testHTTPAuthorizationSource(root, loadBrokerSecret)
	require.NoError(t, err)
	audit := &loadAcquisitionAudit{failed: make(chan error, 1)}
	// Audit the actual AuthorizationSource invocation, not HTTP arrival times:
	// independent network scheduling must not create a false apparent burst.
	source := func(ctx context.Context, req AuthorizationRequest) (*Authorization, error) {
		audit.start()
		return provider(ctx, req)
	}
	m, err := New(Options{PublicOrigin: "https://load-app.example", Directory: f.directory, Authorization: source,
		App: testAppCaller{root: f.app.URL}, PublicJetstreamURL: f.public.URL,
		DataDir: t.TempDir(), AllowLoopback: true, Diagnostics: io.Discard,
		MaxConcurrentSpaces: 256, MaxConcurrentPerHost: 16,
		MaxAcquisitionsPerSecond: loadAcquisitionsPerSecond,
		ReconcileInterval:        365 * 24 * time.Hour, FullInventoryInterval: 365 * 24 * time.Hour})
	require.NoError(t, err)
	upstream := &loadUpstream{Manager: m}
	r, err := archive.New(archive.Config{
		DataDir: m.opts.DataDir, Addr: "127.0.0.1:0", Upstream: upstream,
		Routes: append(m.Routes(), m.PublicRoutes()...), LogOutput: io.Discard, ShutdownTimeout: time.Minute,
		// Default byte rotation, as Jetstream runs. Blocks follow Jetstream's
		// 4096-event policy, so the block-count limit is checked, not forced.
		CompactionInterval: 365 * 24 * time.Hour,
	})
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			cancel()
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
			assert.NoError(t, r.Close())
		})
	}
	defer stop()
	ready := make(chan error, 1)
	go func() { ready <- r.WaitReady(ctx) }()
	progress := time.NewTicker(time.Second)
	defer progress.Stop()
	backfilled := false
	for !backfilled {
		select {
		case err := <-ready:
			require.NoError(t, err, "real manager backfill: %v", err)
			backfilled = true
		case err := <-audit.failed:
			t.Fatalf("credential acquisition rate, including boot: %v", err)
		case err := <-done:
			// Preserve the terminal result for the single shutdown owner.
			done <- err
			t.Fatalf("real archive stopped before backfill completed: %v", err)
		case <-progress.C:
			f.check(t)
			m.mu.Lock()
			phase, failure := m.phase, m.globalError
			if failure == "" {
				failure = m.accountError
			}
			if failure == "" {
				for ref, sourceError := range m.errors {
					failure = fmt.Sprintf("space %s: %s", ref, sourceError)
					break
				}
			}
			m.mu.Unlock()
			require.Empty(t, failure, "unexpected %s failure in healthy full-scale fixture: %s", phase, failure)
		}
	}
	if got := f.snapshots.Load(); got != loadRepos {
		t.Fatalf("real backfill snapshot requests=%d, want exactly %d", got, loadRepos)
	}
	audit.check(t, "boot/backfill")

	stopRSS := loadMonitorResidentMemory(t, cancel)
	defer func() { stop(); stopRSS() }()
	settle := time.NewTimer(30 * time.Second)
	defer settle.Stop()
	select {
	case <-settle.C:
	case <-ctx.Done():
		t.Fatalf("post-backfill settling interrupted: %v", ctx.Err())
	}
	t.Logf("real backfill: spaces=%d repos=%d records=%d; RSS monitoring continues through reconcile and live writes", loadSpaces, loadRepos, loadRepos*loadRecords)

	beforeHeads := loadHeadDigest(t, m, f.initial)
	beforeWrites, beforeHostCalls := m.headWrites.Load(), f.repoCalls.Load()
	beforeInventories := f.inventories.Load()
	if err := m.reconcile(ctx, upstream.sink.Load()); err != nil {
		t.Fatalf("no-write reconcile: %v", err)
	}
	if calls := f.inventories.Load() - beforeInventories; calls < loadSpaces {
		t.Fatalf("no-write reconcile did not visit the full population: inventory calls=%d want >=%d", calls, loadSpaces)
	}
	if calls := f.repoCalls.Load() - beforeHostCalls; calls != 0 {
		t.Errorf("no-write reconcile called repo hosts %d times", calls)
	}
	if writes := m.headWrites.Load() - beforeWrites; writes != 0 {
		t.Errorf("no-write reconcile submitted %d repo head writes", writes)
	}
	if after := loadHeadDigest(t, m, f.initial); after != beforeHeads {
		t.Error("no-write reconcile changed binary durable heads")
	}
	audit.check(t, "no-write reconcile")

	loadUntrackedDeletion(t, ctx, m, r, f)
	loadWarmReaders(t, ctx, m, r, f)
	loadWriteLatency(t, ctx, m, r, f)
	audit.check(t, "live writes")
	f.check(t)

	// Graceful shutdown seals the active tail. Decode every sealed block below,
	// including the final tail, rather than excluding it with snapshot-only.
	stop()
	t.Logf("entire post-backfill workload peak RSS=%d bytes (<%d)", stopRSS(), uint64(loadRSSLimit))
	loadVerifyArchive(t, m.opts.DataDir, f)
}

// TestLoadRelayOnly runs relay-only mode against the same 1M-space and
// 3M-writer population, with no reduced overrides. No writer is backfilled:
// startup registers notifications for every space, and each first notified write
// takes one verified snapshot. RSS monitoring covers the whole run.
//
// go test -tags loadtest -run '^TestLoadRelayOnly$' -timeout=0 -v ./spacesync
//
//nolint:paralleltest // Each million-space stress test needs exclusive CPU, memory and disk capacity.
func TestLoadRelayOnly(t *testing.T) {
	require.False(t, testing.Short(), "unexercised prerequisite: TestLoadRelayOnly requires the full 1M-space/3M-writer population; remove -short")
	if _, err := loadResidentBytes(); err != nil {
		t.Fatalf("unexercised prerequisite: Linux resident-memory accounting through /proc/self/statm: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopRSS := loadMonitorResidentMemory(t, cancel)
	defer stopRSS()
	f := newLoadFixture(t, ctx)
	defer f.close()
	root, err := url.Parse(f.app.URL)
	require.NoError(t, err)
	provider, err := testHTTPAuthorizationSource(root, loadBrokerSecret)
	require.NoError(t, err)
	audit := &loadAcquisitionAudit{failed: make(chan error, 1)}
	source := func(ctx context.Context, req AuthorizationRequest) (*Authorization, error) {
		audit.start()
		return provider(ctx, req)
	}
	m, err := New(Options{PublicOrigin: "https://load-app.example", Directory: f.directory, Authorization: source,
		App: testAppCaller{root: f.app.URL}, PublicJetstreamURL: f.public.URL,
		DataDir: t.TempDir(), AllowLoopback: true, Diagnostics: io.Discard, RelayOnly: true,
		MaxConcurrentSpaces: 256, MaxConcurrentPerHost: 16,
		MaxAcquisitionsPerSecond: loadAcquisitionsPerSecond,
		ReconcileInterval:        365 * 24 * time.Hour, FullInventoryInterval: 365 * 24 * time.Hour})
	require.NoError(t, err)
	r, err := archive.New(archive.Config{
		DataDir: m.opts.DataDir, Addr: "127.0.0.1:0", Upstream: m,
		Routes: append(m.Routes(), m.PublicRoutes()...), LogOutput: io.Discard, ShutdownTimeout: time.Minute,
		CompactionInterval: 365 * 24 * time.Hour,
	})
	require.NoError(t, err)
	started := time.Now()
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			cancel()
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
			assert.NoError(t, r.Close())
		})
	}
	defer stop()
	if err := r.WaitReady(ctx); err != nil {
		t.Fatalf("relay-only readiness: %v", err)
	}
	ready := time.Since(started)
	progress := time.NewTicker(time.Second)
	defer progress.Stop()
	deadline := time.NewTimer(30 * time.Minute)
	defer deadline.Stop()
	for f.registrations.Load() < uint64(loadSpaces) {
		select {
		case err := <-audit.failed:
			t.Fatalf("credential acquisition rate, including boot: %v", err)
		case err := <-done:
			done <- err
			t.Fatalf("real archive stopped before registration completed: %v", err)
		case <-deadline.C:
			t.Fatalf("only %d/%d spaces registered for notifications", f.registrations.Load(), loadSpaces)
		case <-ctx.Done():
			t.Fatalf("relay-only registration interrupted: %v", ctx.Err())
		case <-progress.C:
			f.check(t)
			m.mu.Lock()
			failure := m.globalError
			if failure == "" {
				failure = m.accountError
			}
			for ref, sourceError := range m.errors {
				if failure == "" {
					failure = fmt.Sprintf("space %s: %s", ref, sourceError)
				}
			}
			m.mu.Unlock()
			require.Empty(t, failure, "unexpected relay-only failure in healthy full-scale fixture: %s", failure)
		}
	}
	registered := time.Since(started)
	if snapshots, calls, inventories := f.snapshots.Load(), f.repoCalls.Load(), f.inventories.Load(); snapshots != 0 || calls != 0 || inventories != 0 {
		t.Fatalf("relay-only startup backfilled: getRepo=%d repo-host calls=%d listWriters=%d, want 0", snapshots, calls, inventories)
	}
	audit.check(t, "relay-only registration")
	t.Logf("relay-only startup: spaces=%d writers=%d ready=%s all registered=%s", loadSpaces, loadRepos, ready, registered)

	loadUntrackedDeletion(t, ctx, m, r, f)
	loadWriteLatency(t, ctx, m, r, f)
	audit.check(t, "relay-only live writes")
	f.check(t)
	if snapshots, want := f.snapshots.Load(), uint64(loadHotSpaces*loadWriters); snapshots != want {
		t.Fatalf("relay-only first-write snapshots=%d, want one per written writer (%d)", snapshots, want)
	}
	stop()
	t.Logf("entire relay-only workload peak RSS=%d bytes (<%d)", stopRSS(), uint64(loadRSSLimit))
	loadVerifyRelayArchive(t, m.opts.DataDir, f)
}

// loadVerifyRelayArchive decodes every block. A relay-only archive holds only
// relayed writes: the first write of each writer as a verified snapshot (#sync
// plus its records), later writes as ordinary updates.
func loadVerifyRelayArchive(t *testing.T, dir string, f *loadFixture) {
	t.Helper()
	stats := loadSegmentStats(t, dir)
	seenWrites := make([]bool, loadWrites)
	synced := make(map[int]bool)
	var previousSeq uint64
	maximumBlocks := loadVisitArchive(t, stats, func(row segment.Event) {
		if row.Seq <= previousSeq {
			t.Fatal("archive sequence is not strictly increasing")
		}
		previousSeq = row.Seq
		repo, err := loadRepoIndex(syntax.DID(row.DID))
		if err != nil || row.Space != loadRef(repo/loadWriters).String() || row.Rev == f.initialRev.String() {
			t.Fatalf("relay-only archive holds a non-relayed or misattributed row: seq=%d kind=%d", row.Seq, row.Kind)
		}
		var update *loadUpdate
		for _, candidate := range f.updates[repo] {
			if candidate.rev.String() == row.Rev {
				update = candidate
				break
			}
		}
		if update == nil {
			t.Fatalf("relay-only archive has an unknown revision: seq=%d", row.Seq)
		}
		switch row.Kind {
		case segment.KindSync:
			if synced[repo] {
				t.Fatalf("repeated first-write snapshot for repo %d", repo)
			}
			synced[repo] = true
			return
		case segment.KindCreateResync, segment.KindUpdate:
		default:
			t.Fatalf("unexpected relay-only archive kind=%d", row.Kind)
		}
		if seenWrites[update.number] || row.Collection != loadCollection || row.Rkey != "r000" || !bytes.Equal(row.Payload, update.data) {
			t.Fatalf("relay-only archive changed/lost/duplicated a write: seq=%d", row.Seq)
		}
		seenWrites[update.number] = true
	})
	for number, seen := range seenWrites {
		require.True(t, seen, "relay-only archive lost write %d", number)
	}
	if len(synced) != loadHotSpaces*loadWriters {
		t.Fatalf("relay-only first-write snapshots in archive=%d, want %d", len(synced), loadHotSpaces*loadWriters)
	}
	t.Logf("relay-only archive verified: writes=%d first-write snapshots=%d segments=%d maximum blocks=%d limit=%d", loadWrites, len(synced), len(stats), maximumBlocks, loadBlockLimit)
}

// This transparent wrapper only captures the sink for the explicitly requested
// no-write cycle. All five archive lifecycle methods still execute Manager code.
// In particular it does not replace Bootstrap or Run with fixture refresh loops.
type loadUpstream struct {
	*Manager
	sink atomic.Pointer[archive.Sink]
}

func (u *loadUpstream) Bootstrap(ctx context.Context, sink *archive.Sink) error {
	u.sink.Store(sink)
	return u.Manager.Bootstrap(ctx, sink)
}

type loadAcquisitionAudit struct {
	mu        sync.Mutex
	last      time.Time
	count     uint64
	recent    [loadAcquisitionsPerSecond]time.Time
	minGap    time.Duration
	violation error
	failed    chan error
}

func (a *loadAcquisitionAudit) start() {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now()
	if !a.last.IsZero() {
		gap := now.Sub(a.last)
		if a.minGap == 0 || gap < a.minGap {
			a.minGap = gap
		}
	}
	// A strict sliding window rejects bursts, including a boot-time token
	// bucket burst. Pairwise gaps are diagnostic only: goroutine scheduling
	// between admission and provider invocation may compress adjacent starts.
	slot := a.count % loadAcquisitionsPerSecond
	if a.count >= loadAcquisitionsPerSecond && now.Sub(a.recent[slot]) < time.Second && a.violation == nil {
		a.violation = fmt.Errorf("%d acquisition starts in a rolling second, configured maximum is %d/s", loadAcquisitionsPerSecond+1, loadAcquisitionsPerSecond)
		a.failed <- a.violation
	}
	a.recent[slot] = now
	a.count++
	a.last = now
}
func (a *loadAcquisitionAudit) check(t *testing.T, phase string) {
	t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.violation != nil {
		t.Fatalf("%s: %v", phase, a.violation)
	}
	if a.count < loadSpaces {
		t.Fatalf("%s: acquisitions=%d, full population was not acquired", phase, a.count)
	}
	t.Logf("%s: credential acquisitions=%d minimum monotonic inter-start gap=%s configured=%d/s", phase, a.count, a.minGap, loadAcquisitionsPerSecond)
}

func loadResidentBytes() (uint64, error) {
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0, err
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0, errors.New("statm has no resident field")
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0, err
	}
	return pages * uint64(os.Getpagesize()), nil
}

func loadRef(i int) syntax.SpaceRef {
	return syntax.NewSpaceRef(syntax.DID(fmt.Sprintf("did:web:authority-%02d.load.example", i%loadHosts)), "com.example.loadspace", syntax.RecordKey(fmt.Sprintf("%07d", i)))
}
func loadDID(i int) syntax.DID { return syntax.DID(fmt.Sprintf("did:web:writer-%07d.load.example", i)) }
func loadSpaceIndex(ref syntax.SpaceRef) (int, error) {
	parts := strings.Split(ref.String(), "/")
	if len(parts) == 0 {
		return 0, errors.New("empty space ref")
	}
	i, err := strconv.Atoi(parts[len(parts)-1])
	if err != nil || i < 0 || i >= loadSpaces || loadRef(i) != ref {
		return 0, errors.New("unknown synthetic space")
	}
	return i, nil
}
func loadRepoIndex(did syntax.DID) (int, error) {
	const prefix = "did:web:writer-"
	const suffix = ".load.example"
	if len(did) != len(prefix)+7+len(suffix) || !strings.HasPrefix(did.String(), prefix) || !strings.HasSuffix(did.String(), suffix) {
		return 0, identity.ErrDIDNotFound
	}
	i, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(did.String(), prefix), suffix))
	if err != nil || i < 0 || i >= loadRepos {
		return 0, identity.ErrDIDNotFound
	}
	return i, nil
}

// Generate identities on demand: a three-million-entry fixture directory would
// itself distort the memory target. Network endpoints and signing keys are real;
// different synthetic writers deliberately share this fixture-only signing key.
type loadDirectory struct {
	authorities [loadHosts]string
	pds         [loadHosts]string
	host        *fixtureHost
	signer      atcrypto.PrivateKey
}

func (d *loadDirectory) LookupDID(ctx context.Context, did syntax.DID) (*identity.Identity, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	services := make(map[string]identity.ServiceEndpoint, 1)
	if i, err := loadRepoIndex(did); err == nil {
		services["atproto_pds"] = identity.ServiceEndpoint{Type: "AtprotoPersonalDataServer", URL: d.pds[i%loadHosts]}
	} else {
		found := false
		for i := range loadHosts {
			if did == loadRef(i).SpaceAuthority() {
				services["atproto_pds"] = identity.ServiceEndpoint{Type: "AtprotoPersonalDataServer", URL: d.authorities[i]}
				found = true
				break
			}
		}
		if !found {
			return nil, identity.ErrDIDNotFound
		}
	}
	id := d.host.identity(did, services["atproto_pds"].URL, d.signer)
	id.Services = services
	return &id, nil
}
func (d *loadDirectory) LookupHandle(context.Context, syntax.Handle) (*identity.Identity, error) {
	return nil, identity.ErrHandleNotFound
}
func (d *loadDirectory) Lookup(ctx context.Context, id syntax.AtIdentifier) (*identity.Identity, error) {
	if id.IsDID() {
		did, err := id.AsDID()
		if err != nil {
			return nil, err
		}
		return d.LookupDID(ctx, did)
	}
	return nil, identity.ErrHandleNotFound
}
func (d *loadDirectory) Purge(context.Context, syntax.AtIdentifier) error { return nil }

type loadSnapshot struct {
	records []fixtureRecord
	cids    []cid.Cid
	hash    [32]byte
	lanes   [2048]byte
}

func loadContentCID(data []byte) (cid.Cid, error) {
	return (cid.Prefix{Version: 1, Codec: cid.DagCBOR, MhType: multihash.SHA2_256, MhLength: 32}).Sum(data)
}
func newLoadSnapshot(records []fixtureRecord) (*loadSnapshot, error) {
	s := &loadSnapshot{records: records, cids: make([]cid.Cid, len(records))}
	// Keep only the source records and digest lanes; STAR records stream directly
	// to the response without allocating a second complete snapshot body.
	hash := lthash.New()
	for i, record := range records {
		c, err := loadContentCID(record.data)
		if err != nil {
			return nil, err
		}
		s.cids[i] = c
		path := record.collection.String() + "/" + record.rkey.String()
		hash.Add([]byte(path + "/" + c.String()))
	}
	s.hash, s.lanes = hash.Sum256(), hash.Export()
	return s, nil
}
func (s *loadSnapshot) commit(ref syntax.SpaceRef, did syntax.DID, rev syntax.TID) (*spaces.Commit, error) {
	return spaces.NewCommit(s.hash, rev, ref, did)
}
func (s *loadSnapshot) writeSTAR(w io.Writer, ref syntax.SpaceRef, did syntax.DID, rev syntax.TID) error {
	metadata, err := atdata.MarshalCBOR(map[string]any{
		"$type": "atproto-space-repo", "ver": int64(1), "repo": did.String(),
		"space": ref.String(), "rev": rev.String(), "data": atdata.Bytes(s.hash[:]),
	})
	if err != nil {
		return err
	}
	header := binary.AppendUvarint([]byte{0x2a, 0x6c, 0x01, 0x00}, uint64(len(metadata)))
	if _, err := w.Write(header); err != nil {
		return err
	}
	if _, err := w.Write(metadata); err != nil {
		return err
	}
	var framing [binary.MaxVarintLen64]byte
	for _, record := range s.records {
		if _, err := w.Write([]byte{1}); err != nil {
			return err
		}
		path := record.collection.String() + "/" + record.rkey.String()
		n := binary.PutUvarint(framing[:], uint64(len(path)))
		if _, err := w.Write(framing[:n]); err != nil {
			return err
		}
		if _, err := io.WriteString(w, path); err != nil {
			return err
		}
		n = binary.PutUvarint(framing[:], uint64(len(record.data)))
		if _, err := w.Write(framing[:n]); err != nil {
			return err
		}
		if _, err := w.Write(record.data); err != nil {
			return err
		}
	}
	_, err = w.Write([]byte{0})
	return err
}

type loadUpdate struct {
	repo    int
	number  int
	rev     syntax.TID
	data    []byte
	raw     json.RawMessage
	cid     cid.Cid
	hash    [32]byte
	commit  *spaces.Commit
	started time.Time
}
type loadFixture struct {
	notifyTokens                                   sync.Map
	ctx                                            context.Context
	host                                           *fixtureHost
	directory                                      *loadDirectory
	signer                                         atcrypto.PrivateKey
	initial                                        *loadSnapshot
	initialRev                                     syntax.TID
	app, public                                    *httptest.Server
	servers                                        []*httptest.Server
	accounts                                       chan []byte
	mu                                             sync.RWMutex
	updates                                        map[int][]*loadUpdate
	failure                                        error
	snapshots, repoCalls, inventories, statusCalls atomic.Uint64
	delegations, registrations                     atomic.Uint64
}

func newLoadFixture(t *testing.T, ctx context.Context) *loadFixture {
	t.Helper()
	signer, err := atcrypto.GeneratePrivateKeyP256()
	require.NoError(t, err)
	records := make([]fixtureRecord, loadRecords)
	for i := range records {
		data, err := atdata.MarshalCBOR(map[string]any{"$type": loadCollection, "initial": int64(i)})
		require.NoError(t, err)
		records[i] = fixtureRecord{syntax.NSID(loadCollection), syntax.RecordKey(fmt.Sprintf("r%03d", i)), data}
	}
	initial, err := newLoadSnapshot(records)
	require.NoError(t, err)
	host := newFixtureHost(t)
	f := &loadFixture{host: host, ctx: ctx, signer: signer, initial: initial, initialRev: syntax.NewTIDFromInteger(1000), directory: &loadDirectory{host: host, signer: signer}, accounts: make(chan []byte, 1), updates: make(map[int][]*loadUpdate)}
	for i := range loadHosts {
		authority := httptest.NewServer(http.HandlerFunc(f.authority))
		pds := httptest.NewServer(http.HandlerFunc(f.pds))
		f.directory.authorities[i], f.directory.pds[i] = authority.URL, pds.URL
		f.servers = append(f.servers, authority, pds)
	}
	f.app = httptest.NewServer(http.HandlerFunc(f.application))
	f.public = httptest.NewServer(http.HandlerFunc(f.publicAccounts))
	return f
}
func (f *loadFixture) close() {
	f.app.Close()
	f.public.Close()
	for _, s := range f.servers {
		s.Close()
	}
}
func (f *loadFixture) fail(w http.ResponseWriter, err error) {
	f.mu.Lock()
	if f.failure == nil {
		f.failure = err
	}
	f.mu.Unlock()
	http.Error(w, "synthetic upstream contract failure", http.StatusInternalServerError)
}
func (f *loadFixture) check(t *testing.T) {
	t.Helper()
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.failure != nil {
		t.Fatalf("synthetic upstream contract: %v", f.failure)
	}
}
func loadJWT(claims jwt.MapClaims) (string, error) {
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte("load-fixture-only-token-signing-key"))
}
func (f *loadFixture) application(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/xrpc/network.bsky.spacesync.listManagedSpaces":
		start := 0
		if cursor := r.URL.Query().Get("cursor"); cursor != "" {
			if !strings.HasPrefix(cursor, "load-v1:") {
				f.fail(w, errors.New("catalogue cursor lost snapshot revision"))
				return
			}
			var err error
			start, err = strconv.Atoi(strings.TrimPrefix(cursor, "load-v1:"))
			if err != nil || start < 0 || start >= loadSpaces {
				f.fail(w, errors.New("invalid catalogue cursor"))
				return
			}
		}
		limit := 1000
		if requested := r.URL.Query().Get("limit"); requested != "" {
			n, err := strconv.Atoi(requested)
			if err != nil || n <= 0 {
				f.fail(w, errors.New("invalid catalogue limit"))
				return
			}
			limit = min(limit, n)
		}
		end := min(start+limit, loadSpaces)
		page := protocol.ListManagedSpacesResult{Revision: "load-v1", Spaces: make([]string, 0, end-start)}
		// The catalogue orders full refs, so group by authority before the
		// zero-padded numeric key. Numeric space IDs alone are not ref order.
		for i := start; i < end; i++ {
			host, ordinal := i/(loadSpaces/loadHosts), i%(loadSpaces/loadHosts)
			page.Spaces = append(page.Spaces, loadRef(ordinal*loadHosts+host).String())
		}
		if end < loadSpaces {
			page.Cursor = new("load-v1:" + strconv.Itoa(end))
		}
		_ = json.NewEncoder(w).Encode(page)
	case "/xrpc/network.bsky.spacesync.getAuthorization":
		if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer "+loadBrokerSecret {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var input protocol.GetAuthorizationParams
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			f.fail(w, err)
			return
		}
		ref, err := syntax.ParseSpaceRef(input.Space)
		if err != nil {
			f.fail(w, err)
			return
		}
		if _, err := loadSpaceIndex(ref); err != nil {
			f.fail(w, err)
			return
		}
		if len(input.ExcludeGrantIDs) != 0 {
			f.fail(w, errors.New("unexpected excluded grant in successful synthetic provider"))
			return
		}
		n := f.delegations.Add(1)
		token, err := loadJWT(jwt.MapClaims{"iss": "did:web:load-provider.example", "sub": loadDID(0).String(), "aud": ref.SpaceAuthority().String(), "space": ref.String(), "exp": time.Now().Add(time.Minute).Unix(), "jti": strconv.FormatUint(n, 10)})
		if err != nil {
			f.fail(w, err)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(protocol.GetAuthorizationResult{Space: ref.String(), DelegationToken: token, GrantID: "load-grant"})
	default:
		f.fail(w, fmt.Errorf("unexpected app method %s", r.URL.Path))
	}
}
func (f *loadFixture) authority(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/xrpc/com.atproto.space.authorizeSpaceSync":
		var input atproto.SpaceAuthorizeSpaceSync_Input
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			f.fail(w, err)
			return
		}
		ref, err := syntax.ParseSpaceRef(input.Space)
		if err != nil {
			f.fail(w, err)
			return
		}
		if _, err := loadSpaceIndex(ref); err != nil {
			f.fail(w, err)
			return
		}
		if r.Method != http.MethodPost || r.Header.Get("Signature") != "" || r.Header.Get("Signature-Input") != "" || r.Header.Get("Authorization") != "" {
			f.fail(w, errors.New("credential exchange must use an unauthenticated POST"))
			return
		}
		boundKey, err := atcrypto.ParsePublicDIDKey(input.CredentialKey)
		if err != nil {
			f.fail(w, err)
			return
		}
		if _, ok := boundKey.(*atcrypto.PublicKeyP256); !ok {
			f.fail(w, errors.New("credential bound key must be P-256"))
			return
		}
		if input.DelegationToken == nil || *input.DelegationToken == "" {
			f.fail(w, errors.New("credential exchange omitted body delegation token"))
			return
		}
		claims := jwt.MapClaims{}
		delegation, err := jwt.ParseWithClaims(*input.DelegationToken, claims, func(token *jwt.Token) (any, error) {
			return []byte("load-fixture-only-token-signing-key"), nil
		}, jwt.WithValidMethods([]string{"HS256"}), jwt.WithExpirationRequired(), jwt.WithIssuer("did:web:load-provider.example"), jwt.WithAudience(ref.SpaceAuthority().String()))
		if err != nil || !delegation.Valid || claims["space"] != ref.String() || claims["sub"] != loadDID(0).String() {
			f.fail(w, errors.New("credential exchange supplied invalid body delegation token"))
			return
		}
		token, err := loadJWT(jwt.MapClaims{"space": ref.String(), "cnf": map[string]any{"kid": input.CredentialKey}, "exp": time.Now().Add(15 * time.Minute).Unix()})
		if err != nil {
			f.fail(w, err)
			return
		}
		if input.Notify == nil || input.Notify.Token == "" {
			f.fail(w, errors.New("missing notification token"))
			return
		}
		f.notifyTokens.Store(ref, input.Notify.Token)
		f.registrations.Add(1)
		_ = json.NewEncoder(w).Encode(atproto.SpaceAuthorizeSpaceSync_Output{Credential: token})
	case "/xrpc/com.atproto.space.listWriters":
		f.inventories.Add(1)
		ref, err := syntax.ParseSpaceRef(r.URL.Query().Get("space"))
		if err != nil {
			f.fail(w, err)
			return
		}
		i, err := loadSpaceIndex(ref)
		if err != nil {
			f.fail(w, err)
			return
		}
		if r.Header.Get("Atproto-Space-Audience") != ref.SpaceAuthority().String() {
			f.fail(w, errors.New("authority inventory audience mismatch"))
			return
		}
		if r.URL.Query().Get("limit") != "1000" {
			f.fail(w, errors.New("inventory did not use limit=1000"))
			return
		}
		out := fixtureWriterPage{Repos: make([]fixtureWriter, 0, loadWriters)}
		cursor := r.URL.Query().Get("cursor")
		for writer := range loadWriters {
			repo := i*loadWriters + writer
			rev, digest := f.initialRev, f.initial.hash
			spaceRev := syntax.NewTIDFromInteger(uint64(1001 + writer))
			f.mu.RLock()
			updates := f.updates[repo]
			if len(updates) > 0 {
				last := updates[len(updates)-1]
				rev, digest, spaceRev = last.rev, last.hash, last.rev
			}
			f.mu.RUnlock()
			if cursor != "" && spaceRev.String() <= cursor {
				continue
			}
			out.Repos = append(out.Repos, fixtureWriter{Did: loadDID(repo).String(), RepoRev: rev.String(), SpaceRev: spaceRev.String(), Data: digest[:]})
		}
		sort.Slice(out.Repos, func(i, j int) bool { return out.Repos[i].SpaceRev < out.Repos[j].SpaceRev })
		// Real listWriters cursors are revisions. Return a terminal watermark,
		// followed by an empty page when the caller asks after that watermark.
		if len(out.Repos) > 0 {
			out.Cursor = new(out.Repos[len(out.Repos)-1].SpaceRev)
		}
		_ = json.NewEncoder(w).Encode(out)
	default:
		f.fail(w, fmt.Errorf("unexpected authority method %s", r.URL.Path))
	}
}
func (f *loadFixture) pds(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/xrpc/com.atproto.sync.getRepoStatus" {
		f.statusCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"did": r.URL.Query().Get("did"), "active": false, "status": "deleted"})
		return
	}
	f.repoCalls.Add(1)
	ref, err := syntax.ParseSpaceRef(r.URL.Query().Get("space"))
	if err != nil {
		f.fail(w, err)
		return
	}
	did, err := syntax.ParseDID(r.URL.Query().Get("repo"))
	if err != nil {
		f.fail(w, err)
		return
	}
	repo, err := loadRepoIndex(did)
	if err != nil {
		f.fail(w, err)
		return
	}
	if loadRef(repo/loadWriters) != ref || r.Header.Get("Atproto-Space-Audience") != did.String() {
		f.fail(w, errors.New("repo request crossed space/author identity"))
		return
	}
	f.mu.RLock()
	updates := append([]*loadUpdate(nil), f.updates[repo]...)
	f.mu.RUnlock()
	switch r.URL.Path {
	case "/xrpc/com.atproto.space.getRepo":
		f.snapshots.Add(1)
		snapshot := f.initial
		rev := f.initialRev
		if len(updates) > 0 {
			last := updates[len(updates)-1]
			records := append([]fixtureRecord(nil), f.initial.records...)
			records[0].data = last.data
			snapshot, err = newLoadSnapshot(records)
			if err != nil {
				f.fail(w, err)
				return
			}
			rev = last.rev
		}
		f.host.setMAC(w, r, "atproto-space-commit", fixtureCommitContext(ref, did, rev, snapshot.hash))
		w.Header().Set("Content-Type", "application/octet-stream")
		if err := snapshot.writeSTAR(w, ref, did, rev); err != nil {
			f.mu.Lock()
			if f.failure == nil {
				f.failure = err
			}
			f.mu.Unlock()
		}
	case "/xrpc/com.atproto.space.listRepoOps":
		ops := make([]map[string]any, 0, len(updates))
		previous := f.initial.cids[0]
		var terminal *spaces.Commit
		for _, update := range updates {
			if update.rev.String() > r.URL.Query().Get("since") {
				ops = append(ops, map[string]any{"rev": update.rev.String(), "collection": loadCollection, "rkey": "r000", "cid": update.cid.String(), "prev": previous.String(), "value": update.raw})
			}
			previous, terminal = update.cid, update.commit
		}
		if terminal == nil {
			terminal, err = f.initial.commit(ref, did, f.initialRev)
			if err != nil {
				f.fail(w, err)
				return
			}
		}
		f.host.setMAC(w, r, "atproto-space-commit", fixtureCommitContext(ref, did, terminal.Revision, terminal.Data))
		_ = json.NewEncoder(w).Encode(map[string]any{"ops": ops, "commit": terminal})
	case "/xrpc/com.atproto.space.getLatestCommit":
		terminal, err := f.initial.commit(ref, did, f.initialRev)
		if err != nil {
			f.fail(w, err)
			return
		}
		if len(updates) > 0 {
			terminal = updates[len(updates)-1].commit
		}
		f.host.setMAC(w, r, "atproto-space-commit", fixtureCommitContext(ref, did, terminal.Revision, terminal.Data))
		_ = json.NewEncoder(w).Encode(map[string]any{"commit": terminal})
	case "/xrpc/com.atproto.space.getRecord":
		collection, rkey := r.URL.Query().Get("collection"), r.URL.Query().Get("rkey")
		for i, record := range f.initial.records {
			if record.collection.String() != collection || record.rkey.String() != rkey {
				continue
			}
			data, recordCID := record.data, f.initial.cids[i]
			if i == 0 && len(updates) > 0 {
				last := updates[len(updates)-1]
				data, recordCID = last.data, last.cid
			}
			value, err := atdata.UnmarshalCBOR(data)
			if err != nil {
				f.fail(w, err)
				return
			}
			uri := syntax.NewSpaceURI(ref, did, record.collection, record.rkey)
			f.host.setMAC(w, r, "atproto-space-record", fixtureRecordContext(uri, recordCID))
			_ = json.NewEncoder(w).Encode(map[string]any{"uri": uri.String(), "cid": recordCID.String(), "value": value})
			return
		}
		http.NotFound(w, r)
	default:
		f.fail(w, fmt.Errorf("unexpected PDS method %s", r.URL.Path))
	}
}
func (f *loadFixture) publicAccounts(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/xrpc/network.bsky.jetstream.getCapabilities", "/xrpc/network.bsky.jetstream.getZstdDictionary":
		http.NotFound(w, r)
	case "/xrpc/network.bsky.jetstream.subscribeEvents":
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"xrpc.v1.json"}})
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		for {
			select {
			case frame := <-f.accounts:
				if err := conn.Write(f.ctx, websocket.MessageText, frame); err != nil {
					return
				}
			case <-f.ctx.Done():
				return
			case <-r.Context().Done():
				return
			}
		}
	default:
		f.fail(w, fmt.Errorf("unexpected public feed method %s", r.URL.Path))
	}
}

func loadHeadDigest(t *testing.T, m *Manager, initial *loadSnapshot) [32]byte {
	t.Helper()
	hash := sha256.New()
	initialRev := syntax.NewTIDFromInteger(1000).String()
	for space := range loadSpaces {
		ref := loadRef(space)
		for writer := range loadWriters {
			did := loadDID(space*loadWriters + writer)
			key := []byte(repoPrefix(ref, did) + "head")
			data, found, err := m.state.Get(key)
			require.False(t, err != nil || !found, "full-population head %s/%s: found=%t err=%v", ref, did, found, err)
			head, err := unmarshalRepoHead(data)
			require.False(t, err != nil || head.Author != did || head.Rev != initialRev || head.Hash != initial.hash || head.Lanes != initial.lanes, "verified binary head %s/%s does not match signed snapshot: err=%v", ref, did, err)
			require.True(t, bytes.Equal(data, marshalRepoHead(head)), "head %s/%s is not canonical binary", ref, did)
			_, _ = hash.Write(key)
			_, _ = hash.Write(data)
		}
	}
	var digest [32]byte
	copy(digest[:], hash.Sum(nil))
	return digest
}

func loadUntrackedDeletion(t *testing.T, ctx context.Context, m *Manager, r *archive.Runtime, f *loadFixture) {
	t.Helper()
	const absent = "did:web:untracked.load.example"
	before := loadSegmentStats(t, m.opts.DataDir)
	beforeHostCalls, beforeWrites := f.statusCalls.Load(), m.headWrites.Load()
	timestamp := time.Now().UTC().Format(time.RFC3339Nano)
	frame, err := json.Marshal(map[string]any{"$type": "message", "payload": map[string]any{"$type": "network.bsky.jetstream.subscribeEvents#account", "seq": 1, "did": absent, "time": timestamp, "account": map[string]any{"did": absent, "seq": 1, "time": timestamp, "active": false, "status": "deleted"}}})
	require.NoError(t, err)
	select {
	case f.accounts <- frame:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	loadEventually(t, ctx, time.Minute, "untracked public account receive/apply coverage", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.accountReceived == 1 && m.accountApplied == 1
	})
	assert.Equal(t, beforeHostCalls, f.statusCalls.Load(), "untracked account deletion contacted a PDS")
	assert.Equal(t, beforeWrites, m.headWrites.Load(), "untracked account deletion rewrote a repo head")
	for _, prefix := range []string{"source/account/receipt/", "source/account/status/", "source/deletedAccount/"} {
		rows, err := m.state.Scan([]byte(prefix))
		require.False(t, err != nil || len(rows) != 0, "untracked account was journaled or retained: prefix=%s rows=%d err=%v", prefix, len(rows), err)
	}
	if after := loadSegmentStats(t, m.opts.DataDir); !equalLoadSegmentStats(before, after) {
		t.Error("untracked deletion changed archive files (purge/marker must not run)")
	}
	if err := r.WaitReady(ctx); err != nil {
		t.Fatalf("untracked deletion closed serving: %v", err)
	}
}

type loadFileStat struct {
	name     string
	size     int64
	modified time.Time
	info     os.FileInfo
}

func loadSegmentStats(t *testing.T, dir string) []loadFileStat {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "segments", "*.jss"))
	require.NoError(t, err)
	require.NotEmpty(t, files, "real archive has no segment files")
	stats := make([]loadFileStat, 0, len(files))
	for _, path := range files {
		info, err := os.Stat(path)
		require.NoError(t, err)
		stats = append(stats, loadFileStat{path, info.Size(), info.ModTime(), info})
	}
	return stats
}
func equalLoadSegmentStats(a, b []loadFileStat) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].name != b[i].name || a[i].size != b[i].size || a[i].modified != b[i].modified || !os.SameFile(a[i].info, b[i].info) {
			return false
		}
	}
	return true
}
func loadEventually(t *testing.T, ctx context.Context, timeout time.Duration, what string, predicate func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !predicate() {
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", what, ctx.Err())
		case <-ticker.C:
		}
	}
}

func loadPostNotification(ctx context.Context, client *http.Client, address string, ref syntax.SpaceRef, did syntax.DID, rev syntax.TID, digest [32]byte, token string) error {
	body, err := json.Marshal(map[string]any{"space": ref.String(), "token": token, "update": map[string]any{"$type": "com.atproto.space.defs#repoWrite", "repo": did.String(), "repoRev": rev.String(), "spaceRev": rev.String(), "data": lexutil.LexBytes(digest[:])}})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+"/xrpc/com.atproto.space.notifySpaceUpdate", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, err = io.Copy(io.Discard, resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("notifySpaceUpdate: HTTP %d", resp.StatusCode)
	}
	return nil
}
func loadNotifyTokens(t *testing.T, f *loadFixture, lifetime time.Duration) func(syntax.SpaceRef) string {
	return func(ref syntax.SpaceRef) string {
		token, ok := f.notifyTokens.Load(ref)
		require.True(t, ok)
		return token.(string)
	}
}
func loadWarmReaders(t *testing.T, ctx context.Context, m *Manager, r *archive.Runtime, f *loadFixture) {
	t.Helper()
	// Initial backfill can take many credential lifetimes. Warm the documented
	// active working set through real authenticated receipts, not worker fields.
	tokens := loadNotifyTokens(t, f, 10*time.Minute)
	client := DefaultHTTPClient(true)
	for i := range loadHotSpaces {
		require.NoError(t, loadPostNotification(ctx, client, r.Addr(), loadRef(i), loadDID(i*loadWriters), f.initialRev, f.initial.hash, tokens(loadRef(i))))
	}
	loadEventually(t, ctx, 15*time.Minute, "10k-space active working set receipts", func() bool {
		rows, err := m.state.Scan([]byte("source/receipts/"))
		if err != nil {
			t.Fatal(err)
		}
		return len(rows) == 0
	})
	f.check(t)
}

func (f *loadFixture) update(number int) (*loadUpdate, error) {
	// Two writes per repo over five minutes. The 150s separation prevents
	// legitimate oplog coalescing from hiding an unobserved intermediate write.
	repo := number % (loadHotSpaces * loadWriters)
	value := map[string]any{"$type": loadCollection, "write": int64(number)}
	data, err := atdata.MarshalCBOR(value)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	c, err := loadContentCID(data)
	if err != nil {
		return nil, err
	}
	hash := lthash.Load(f.initial.lanes)
	hash.Remove([]byte(loadCollection + "/r000/" + f.initial.cids[0].String()))
	hash.Add([]byte(loadCollection + "/r000/" + c.String()))
	u := &loadUpdate{repo: repo, number: number, rev: syntax.NewTIDFromInteger(uint64(10_000 + number)), data: data, raw: raw, cid: c, hash: hash.Sum256()}
	u.commit, err = spaces.NewCommit(u.hash, u.rev, loadRef(repo/loadWriters), loadDID(repo))
	if err != nil {
		return nil, err
	}
	return u, nil
}

func loadWriteLatency(t *testing.T, ctx context.Context, m *Manager, r *archive.Runtime, f *loadFixture) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := jetstream.Subscribe("http://"+r.Addr(), jetstream.WithSpaces(), jetstream.WithBatchSize(1), jetstream.WithCollection(loadCollection), jetstream.WithHTTPClient(DefaultHTTPClient(true)))
	require.NoError(t, err)
	defer func() { _ = stream.Close() }()
	latencies := make([]time.Duration, 0, loadWrites)
	observed := make([]bool, loadWrites)
	observations := make(chan time.Duration, loadWrites)
	failures := make(chan error, 1)
	report := func(err error) {
		select {
		case failures <- err:
		default:
		}
	}
	go func() {
		for batch, err := range stream.Events(ctx) {
			if err != nil {
				if ctx.Err() == nil {
					report(err)
				}
				return
			}
			for _, event := range batch.Events() {
				if event.Commit == nil || event.Commit.Rev == f.initialRev.String() {
					continue
				}
				rev, err := syntax.ParseTID(event.Commit.Rev)
				if err != nil {
					report(err)
					return
				}
				f.mu.RLock()
				repo, parseErr := loadRepoIndex(syntax.DID(event.DID))
				var update *loadUpdate
				for _, u := range f.updates[repo] {
					if u.rev == rev {
						update = u
						break
					}
				}
				f.mu.RUnlock()
				if parseErr != nil || update == nil {
					report(errors.New("archive published an unknown live revision"))
					return
				}
				if event.Space != loadRef(repo/loadWriters).String() || event.Commit.Collection != loadCollection || event.Commit.Rkey != "r000" || !bytes.Equal(event.Commit.RecordCBOR, update.data) || event.Commit.CID != update.cid.String() {
					report(errors.New("live archive changed signed record identity/CID/CBOR"))
					return
				}
				if observed[update.number] {
					report(errors.New("duplicate live archive revision"))
					return
				}
				// Reading a live row alone must not mistake a pre-fsync readable
				// tail or an admitted-but-undurable transaction for a durable
				// archive commit, so the head is read from committed state only.
				headKey := []byte(repoPrefix(loadRef(repo/loadWriters), loadDID(repo)) + "head")
				for {
					data, found, err := m.state.GetDurable(headKey)
					if err != nil {
						report(err)
						return
					}
					if found {
						head, err := unmarshalRepoHead(data)
						if err != nil {
							report(err)
							return
						}
						if head.Rev >= rev.String() {
							break
						}
					}
					select {
					case <-ctx.Done():
						return
					case <-time.After(time.Millisecond):
					}
				}
				observed[update.number] = true
				observations <- time.Since(update.started)
			}
		}
	}()
	loadEventually(t, ctx, time.Minute, "real archive live subscriber connection", func() bool { return stream.Stats().LiveConnected })
	tokens := loadNotifyTokens(t, f, 10*time.Minute)
	// Offered load is open-loop: each latency is measured from generation, so
	// queueing behind a slow acknowledgement still counts. Five seconds of
	// in-flight senders keep a transient durable-ack stall from capping the
	// offered rate; the generator still fails if that backlog fills.
	const senderCount = 5 * loadWritesPerSecond
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: senderCount}}
	jobs := make(chan *loadUpdate, senderCount)
	var senders sync.WaitGroup
	for range senderCount {
		senders.Go(func() {
			for u := range jobs {
				if err := loadPostNotification(ctx, client, r.Addr(), loadRef(u.repo/loadWriters), loadDID(u.repo), u.rev, u.hash, tokens(loadRef(u.repo/loadWriters))); err != nil {
					report(err)
					return
				}
			}
		})
	}
	start := time.Now()
	for number := range loadWrites {
		due := start.Add(time.Duration(number) * time.Second / loadWritesPerSecond)
		if delay := time.Until(due); delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case err := <-failures:
				timer.Stop()
				close(jobs)
				senders.Wait()
				t.Fatal(err)
			case <-ctx.Done():
				timer.Stop()
				close(jobs)
				senders.Wait()
				t.Fatal(ctx.Err())
			}
		}
		u, err := f.update(number)
		if err != nil {
			close(jobs)
			senders.Wait()
			t.Fatal(err)
		}
		u.started = time.Now()
		f.mu.Lock()
		f.updates[u.repo] = append(f.updates[u.repo], u)
		f.mu.Unlock()
		select {
		case jobs <- u:
		case err := <-failures:
			close(jobs)
			senders.Wait()
			t.Fatal(err)
		default:
			close(jobs)
			senders.Wait()
			t.Fatal("load generator cannot sustain the required 200 writes/s; no writes were dropped or population reduced")
		}
	}
	close(jobs)
	senders.Wait()
	if elapsed := time.Since(start); elapsed > loadWriteDuration+time.Second {
		t.Fatalf("offered %d writes in %s, did not sustain 200 writes/s", loadWrites, elapsed)
	}
	drain, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	for len(latencies) < loadWrites {
		select {
		case latency := <-observations:
			latencies = append(latencies, latency)
		case err := <-failures:
			t.Fatal(err)
		case <-drain.Done():
			t.Fatalf("only %d/%d notifications reached durable archive: %v", len(latencies), loadWrites, drain.Err())
		}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p99 := latencies[(99*len(latencies)+99)/100-1]
	t.Logf("real notifySpaceUpdate -> readable and durable archive: writes=%d offered=200/s duration=%s p99=%s max=%s", len(latencies), loadWriteDuration, p99, latencies[len(latencies)-1])
	require.Less(t, p99, 5*time.Second, "notifySpaceUpdate -> durable archive p99=%s, must be <5s at 200 writes/s", p99)
}

// loadVisitArchive decodes every block of every segment in sequence order and
// enforces the block-count limit. A clean shutdown flushes and syncs the active
// tail without sealing it, so the active segment is walked frame by frame.
func loadVisitArchive(t *testing.T, stats []loadFileStat, visit func(segment.Event)) uint32 {
	t.Helper()
	var maximumBlocks uint32
	for _, file := range stats {
		reader, err := segment.Open(segment.ReaderConfig{Path: file.name})
		if errors.Is(err, segment.ErrActiveSegment) {
			var blocks uint32
			if err := segment.WalkActive(file.name, func(rows []segment.Event) error {
				blocks++
				for _, row := range rows {
					visit(row)
				}
				return nil
			}); err != nil {
				t.Fatalf("active archive tail %s: %v", file.name, err)
			}
			if blocks > loadBlockLimit {
				t.Fatalf("segment %s blocks=%d limit=%d", file.name, blocks, loadBlockLimit)
			}
			maximumBlocks = max(maximumBlocks, blocks)
			continue
		}
		if err != nil {
			t.Fatalf("sealed archive integrity/block limit %s: %v", file.name, err)
		}
		header := reader.Header()
		maximumBlocks = max(maximumBlocks, header.BlockCount)
		if header.BlockCount > loadBlockLimit {
			_ = reader.Close()
			t.Fatalf("segment %s blocks=%d limit=%d", file.name, header.BlockCount, loadBlockLimit)
		}
		for block := range int(header.BlockCount) {
			rows, err := reader.DecodeBlock(block)
			if err != nil {
				_ = reader.Close()
				t.Fatal(err)
			}
			for _, row := range rows {
				visit(row)
			}
		}
		require.NoError(t, reader.Close())
	}
	return maximumBlocks
}

func loadVerifyArchive(t *testing.T, dir string, f *loadFixture) {
	t.Helper()
	stats := loadSegmentStats(t, dir)
	seenRecords := make([]uint64, loadRepos)
	seenSync := make([]bool, loadRepos)
	seenWrites := make([]bool, loadWrites)
	var totalRecords, totalSync, totalWrites, previousSeq uint64
	lastAuthor, lastSpace, lastRepo := "", "", -1
	maximumBlocks := loadVisitArchive(t, stats, func(row segment.Event) {
		if row.Seq <= previousSeq {
			t.Fatal("archive sequence is not strictly increasing")
		}
		previousSeq = row.Seq
		if lastRepo < 0 || row.DID != lastAuthor {
			repo, err := loadRepoIndex(syntax.DID(row.DID))
			if err != nil {
				t.Fatalf("archive has unknown author: seq=%d", row.Seq)
			}
			lastAuthor, lastSpace, lastRepo = row.DID, loadRef(repo/loadWriters).String(), repo
		}
		if row.Space != lastSpace {
			t.Fatalf("archive row crossed signed space/author identity: seq=%d", row.Seq)
		}
		repo := lastRepo
		switch row.Kind {
		case segment.KindSync:
			if seenSync[repo] || row.Rev != f.initialRev.String() {
				t.Fatalf("unexpected or repeated snapshot boundary for repo %d", repo)
			}
			seenSync[repo] = true
			totalSync++
		case segment.KindCreateResync:
			ordinal, err := strconv.Atoi(strings.TrimPrefix(row.Rkey, "r"))
			if err != nil || ordinal < 0 || ordinal >= loadRecords || row.Collection != loadCollection || row.Rev != f.initialRev.String() || !bytes.Equal(row.Payload, f.initial.records[ordinal].data) {
				t.Fatalf("archive changed signed initial record: seq=%d", row.Seq)
			}
			mask := uint64(1) << ordinal
			if seenRecords[repo]&mask != 0 {
				t.Fatalf("duplicate initial record for repo %d key %s", repo, row.Rkey)
			}
			seenRecords[repo] |= mask
			totalRecords++
		case segment.KindUpdate:
			var update *loadUpdate
			for _, candidate := range f.updates[repo] {
				if candidate.rev.String() == row.Rev {
					update = candidate
					break
				}
			}
			if update == nil || seenWrites[update.number] || row.Collection != loadCollection || row.Rkey != "r000" || !bytes.Equal(row.Payload, update.data) {
				t.Fatalf("archive changed/lost/duplicated live record: seq=%d", row.Seq)
			}
			seenWrites[update.number] = true
			totalWrites++
		default:
			t.Fatalf("unexpected archive lifecycle kind=%d; untracked account deletion must not publish a marker or purge", row.Kind)
		}
	})
	for repo, records := range seenRecords {
		if records != (uint64(1)<<loadRecords)-1 || !seenSync[repo] {
			t.Fatalf("incomplete verified snapshot in real archive: repo=%d records=%d sync=%t", repo, records, seenSync[repo])
		}
	}
	if totalSync != loadRepos || totalRecords != loadRepos*loadRecords || totalWrites != uint64(loadWrites) {
		t.Fatalf("real archive totals: snapshots=%d records=%d writes=%d; want %d/%d/%d", totalSync, totalRecords, totalWrites, loadRepos, loadRepos*loadRecords, loadWrites)
	}
	t.Logf("all archive rows verified: snapshots=%d initial records=%d live updates=%d segments=%d maximum blocks=%d limit=%d", totalSync, totalRecords, totalWrites, len(stats), maximumBlocks, loadBlockLimit)
}

func loadMonitorResidentMemory(t *testing.T, cancelLoad context.CancelFunc) func() uint64 {
	t.Helper()
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	var peak atomic.Uint64
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			rss, err := loadResidentBytes()
			if err != nil {
				t.Errorf("monitored RSS measurement: %v", err)
				cancelLoad()
				return
			}
			peak.Store(max(peak.Load(), rss))
			if rss >= loadRSSLimit {
				t.Errorf("monitored resident memory=%d bytes, must be <%d", rss, uint64(loadRSSLimit))
				cancelLoad()
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return func() uint64 { stop(); <-done; return peak.Load() }
}

// Exercise the load fixtures' real HTTP profiles without the million-space run.
func TestLoadProtocolCompatibility(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	fixture := newLoadFixture(t, ctx)
	defer fixture.close()
	credential, err := spaces.NewCredential("load-smoke-credential", fixture.signer)
	require.NoError(t, err)
	ref, did := loadRef(0), loadDID(0)
	client := spaces.NewClient(spaces.ClientOptions{Directory: fixture.directory, HTTPClient: DefaultHTTPClient(true)})
	repo := client.Space(ref, credential).Repo(did)
	download, err := repo.GetRepo(ctx)
	require.NoError(t, err)
	verified, err := spaces.VerifyRepo(ctx, download, spaces.RepoVerificationOptions{Space: ref, Author: did, Authentication: download.Authentication}, nil)
	require.NoError(t, err)
	require.NoError(t, download.Close())
	require.Equal(t, fixture.initial.hash, verified.Commit.Data)
	require.Len(t, verified.Index, len(fixture.initial.records))
	latest, err := repo.GetLatestCommit(ctx)
	require.NoError(t, err)
	require.Equal(t, verified.Commit, latest)
	ops, err := repo.ListOps(ctx, spaces.ListOpsOptions{})
	require.NoError(t, err)
	require.Equal(t, latest, ops.Head)
	first := fixture.initial.records[0]
	record, err := repo.GetRecord(ctx, first.collection, first.rkey)
	require.NoError(t, err)
	require.True(t, record.CID.Equals(fixture.initial.cids[0]))
}
