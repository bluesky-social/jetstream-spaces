package spacesync

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/auth"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream/archive"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/bluesky-social/space-sync/internal/appwire"
	"github.com/bluesky-social/space-sync/protocol"
)

const receiverBodyLimit = 32 * 1024

type sourceReceipt struct {
	Space        syntax.SpaceRef                 `json:"space"`
	Repo         syntax.DID                      `json:"repo,omitempty"`
	Deleted      bool                            `json:"deleted,omitempty"`
	Notification *atproto.SpaceNotifyWrite_Input `json:"notification,omitempty"`
}

// AppRoutes returns the app WebSocket route for the separate local listener.
// With an injected app connection, the manager has no WebSocket server to mount.
func (m *Manager) AppRoutes() []archive.Route {
	if m.broker == nil {
		return nil
	}
	return []archive.Route{{Pattern: protocol.Path, Handler: m.broker}}
}

// Routes returns the private status API beside the archive stream and replay.
func (m *Manager) Routes() []archive.Route {
	routes := []archive.Route{
		{Pattern: "/xrpc/network.bsky.spacesync.getStatus", Handler: http.HandlerFunc(m.getStatus)},
	}
	for i := range routes {
		routes[i].Handler = m.instrument(routes[i].Pattern, routes[i].Handler)
	}
	return routes
}

// PublicRoutes serves the daemon's DID document and signed authority callbacks.
// Each callback verifies the authority's signature and journals its receipt.
func (m *Manager) PublicRoutes() []archive.Route {
	routes := []archive.Route{
		{Pattern: "GET /.well-known/did.json", Handler: http.HandlerFunc(m.notification.serveDIDDocument)},
		{Pattern: "/xrpc/com.atproto.space.notifyWrite", Handler: http.HandlerFunc(m.notifyWrite)},
		{Pattern: "/xrpc/com.atproto.space.notifySpaceDeleted", Handler: http.HandlerFunc(m.notifySpaceDeleted)},
	}
	for i := range routes {
		routes[i].Handler = m.instrument(routes[i].Pattern, routes[i].Handler)
	}
	return routes
}

func (m *Manager) knows(ref syntax.SpaceRef) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, known := m.catalogue.spaces[ref]
	return known && !m.deletedSpaces[ref]
}
func (m *Manager) notificationAuth(w http.ResponseWriter, r *http.Request, ref syntax.SpaceRef, endpoint syntax.NSID) bool {
	deletion := endpoint == "com.atproto.space.notifySpaceDeleted"
	knows := func() bool {
		if !deletion {
			return m.knows(ref)
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		_, current := m.catalogue.spaces[ref]
		return current || m.knownSpaces[ref] || m.deletedSpaces[ref]
	}
	if !knows() {
		receiverError(w, http.StatusBadRequest, "SpaceNotFound", "Unknown space")
		return false
	}
	token, ok := receiverBearer(r)
	if !ok {
		receiverError(w, http.StatusUnauthorized, "AuthenticationRequired", "Invalid notification authorization")
		return false
	}
	if deletion {
		if err := m.refreshDID(r.Context(), ref.SpaceAuthority()); err != nil {
			receiverError(w, http.StatusServiceUnavailable, "Unavailable", "Cannot confirm current authority identity")
			return false
		}
	}
	validator := auth.ServiceAuthValidator{Audience: m.notification.service, Dir: m.opts.Directory}
	if spaces.VerifyNotificationAuth(r.Context(), &validator, token, endpoint, ref.SpaceAuthority()) != nil {
		receiverError(w, http.StatusUnauthorized, "AuthenticationRequired", "Invalid notification authorization")
		return false
	}
	if !knows() {
		receiverError(w, http.StatusBadRequest, "SpaceNotFound", "Unknown space")
		return false
	}
	return true
}

func (m *Manager) notifyWrite(w http.ResponseWriter, r *http.Request) {
	if !receiverMethod(w, r, http.MethodPost) || !receiverNoQuery(w, r) {
		return
	}
	var input atproto.SpaceNotifyWrite_Input
	if !receiverDecode(w, r, &input) {
		return
	}
	ref, err := syntax.ParseSpaceRef(input.Space)
	if err != nil {
		receiverError(w, 400, "InvalidRequest", "Invalid space reference")
		return
	}
	did, err := syntax.ParseDID(input.Repo)
	if err != nil {
		receiverError(w, 400, "InvalidRequest", "Invalid repo DID")
		return
	}
	if _, err := syntax.ParseTID(input.RepoRev); err != nil {
		receiverError(w, 400, "InvalidRequest", "Invalid repo revision")
		return
	}
	for _, rev := range []*string{input.SpaceRev, input.PrevSpaceRev} {
		if rev != nil {
			if _, err := syntax.ParseTID(*rev); err != nil {
				receiverError(w, 400, "InvalidRequest", "Invalid space revision")
				return
			}
		}
	}
	if len(input.Data) != sha256.Size {
		receiverError(w, 400, "InvalidRequest", "Invalid repo data digest")
		return
	}
	if !m.notificationAuth(w, r, ref, "com.atproto.space.notifyWrite") {
		return
	}
	if err := m.receipt(sourceReceipt{Space: ref, Repo: did, Notification: &input}); err != nil {
		receiverError(w, 503, "Unavailable", err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
func (m *Manager) notifySpaceDeleted(w http.ResponseWriter, r *http.Request) {
	if !receiverMethod(w, r, http.MethodPost) || !receiverNoQuery(w, r) {
		return
	}
	var input atproto.SpaceNotifySpaceDeleted_Input
	if !receiverDecode(w, r, &input) {
		return
	}
	ref, err := syntax.ParseSpaceRef(input.Space)
	if err != nil {
		receiverError(w, 400, "InvalidRequest", "Invalid space reference")
		return
	}
	if !m.notificationAuth(w, r, ref, "com.atproto.space.notifySpaceDeleted") {
		return
	}
	if err := m.receipt(sourceReceipt{Space: ref, Deleted: true}); err != nil {
		receiverError(w, 503, "Unavailable", err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleAppRequest accepts authenticated app requests on the local WebSocket.
// A successful hint response means the hint is durable, not that sync finished.
func (m *Manager) handleAppRequest(ctx context.Context, method string, raw json.RawMessage, respond func(any) error) error {
	if method != "notifySpaceAvailable" {
		return &protocol.Error{Code: "MethodNotFound"}
	}
	var input protocol.NotifySpaceAvailableParams
	if len(raw) > receiverBodyLimit || appwire.Decode(raw, &input) != nil {
		return &protocol.Error{Code: "InvalidRequest"}
	}
	ref, err := syntax.ParseSpaceRef(input.Space)
	if err != nil {
		return &protocol.Error{Code: "InvalidRequest"}
	}
	if err := ctx.Err(); err != nil {
		return &protocol.Error{Code: "Unavailable"}
	}
	m.mu.Lock()
	state := m.state
	deleted := m.deletedSpaces[ref]
	already := m.pendingHints[ref]
	full := len(m.pendingHints) >= 1024 && !already
	if state != nil && !deleted && !full {
		m.pendingHints[ref] = true
	}
	m.mu.Unlock()
	if state == nil || full {
		return &protocol.Error{Code: "Unavailable"}
	}
	if !deleted {
		if err := state.Journal([]archive.Mutation{{Key: []byte("source/hint/" + encoded(ref.String())), Value: []byte(ref.String())}}); err != nil {
			m.mu.Lock()
			if !already {
				delete(m.pendingHints, ref)
			}
			m.mu.Unlock()
			return &protocol.Error{Code: "Unavailable"}
		}
		if m.metrics != nil {
			m.metrics.HintsEnqueuedTotal.Inc()
		}
		m.log.Debug("space-available hint enqueued", "space", ref.String())
	}
	m.signal()
	m.signalHints()
	return respond(struct{}{})
}
func (m *Manager) getStatus(w http.ResponseWriter, r *http.Request) {
	if !receiverMethod(w, r, http.MethodGet) {
		return
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		receiverError(w, 400, "InvalidRequest", "Invalid status query")
		return
	}
	limit, after := 100, ""
	for key, values := range query {
		if len(values) != 1 {
			receiverError(w, 400, "InvalidRequest", "Duplicate status parameter")
			return
		}
		switch key {
		case "limit":
			limit, err = strconv.Atoi(values[0])
			if err != nil || limit < 1 || limit > 1000 {
				receiverError(w, 400, "InvalidRequest", "Status limit must be between 1 and 1000")
				return
			}
		case "cursor":
			raw, err := base64.RawURLEncoding.DecodeString(values[0])
			if err != nil {
				receiverError(w, 400, "InvalidRequest", "Invalid status cursor")
				return
			}
			if _, err := syntax.ParseSpaceRef(string(raw)); err != nil {
				receiverError(w, 400, "InvalidRequest", "Invalid status cursor")
				return
			}
			after = string(raw)
		default:
			receiverError(w, 400, "InvalidRequest", "Unknown status parameter")
			return
		}
	}
	receiverJSON(w, 200, m.statusPage(after, limit))
}

type receiptRequest struct {
	receipt sourceReceipt
	done    chan error
}

// errReceiptLead hands batch leadership to a waiting receipt caller.
var errReceiptLead = errors.New("receipt batch leadership")

// receipt durably admits one authenticated notification before it is
// acknowledged. Concurrent callers share one synced journal commit: one caller
// leads and admits every queued receipt under one admission hold, so account
// filtering still observes each receipt atomically. A leader commits exactly one
// batch, then hands leadership to the oldest waiter.
func (m *Manager) receipt(receipt sourceReceipt) (retErr error) {
	start := time.Now()
	defer func() { m.metrics.observeReceiptDuration(start) }()
	request := &receiptRequest{receipt: receipt, done: make(chan error, 1)}
	m.receiptMu.Lock()
	m.receiptQueue = append(m.receiptQueue, request)
	if m.receiptLeader {
		m.receiptMu.Unlock()
		if err := <-request.done; err != errReceiptLead {
			return err
		}
		m.receiptMu.Lock()
	}
	m.receiptLeader = true
	batch := m.receiptQueue
	m.receiptQueue = nil
	m.receiptMu.Unlock()
	m.admitReceipts(batch)
	m.receiptMu.Lock()
	if len(m.receiptQueue) > 0 {
		m.receiptQueue[0].done <- errReceiptLead
	} else {
		m.receiptLeader = false
	}
	m.receiptMu.Unlock()
	return <-request.done
}

func (m *Manager) admitReceipts(batch []*receiptRequest) {
	m.log.Debug("receipt batch admitting", "size", len(batch))
	m.admission.Lock()
	defer m.admission.Unlock()
	defer m.signal()
	for _, request := range batch {
		if request.receipt.Deleted {
			// A space deletion changes admission for later receipts of that
			// space; keep the serial order of the unbatched path.
			for _, one := range batch {
				m.admitReceiptsLocked([]*receiptRequest{one})
			}
			return
		}
	}
	m.admitReceiptsLocked(batch)
}

// admitReceiptsLocked journals a batch in one synced commit. The caller holds
// admission.
func (m *Manager) admitReceiptsLocked(batch []*receiptRequest) {
	m.mu.Lock()
	state := m.state
	m.mu.Unlock()
	admitted := make([]*receiptRequest, 0, len(batch))
	writes := make([][]archive.Mutation, 0, len(batch))
	for _, request := range batch {
		receipt := request.receipt
		if state == nil {
			err := errors.New("source has not started")
			m.metrics.observeReceipt(receiptKind(receipt), err)
			m.log.Warn("receipt rejected", "space", receipt.Space.String(), "kind", receiptKind(receipt), "err", err)
			request.done <- err
			continue
		}
		m.mu.Lock()
		deleted := m.deletedSpaces[receipt.Space] || m.deletedAccounts[receipt.Repo]
		m.mu.Unlock()
		if deleted {
			m.metrics.observeReceipt(receiptKind(receipt), archive.ErrDeletedScope)
			request.done <- nil
			continue
		}
		mutations, err := receiptMutations(receipt)
		if err != nil {
			m.metrics.observeReceipt(receiptKind(receipt), err)
			m.log.Warn("receipt encoding failed", "space", receipt.Space.String(), "kind", receiptKind(receipt), "err", err)
			request.done <- err
			continue
		}
		admitted = append(admitted, request)
		writes = append(writes, mutations)
	}
	if len(admitted) == 0 {
		return
	}
	results := make([]error, len(admitted))
	combined := make([]archive.Mutation, 0, 3*len(admitted))
	for _, mutations := range writes {
		combined = append(combined, mutations...)
	}
	if err := state.Journal(combined); errors.Is(err, archive.ErrDeletedScope) && len(admitted) > 1 {
		// One receipt in a deleted scope must not drop its neighbours.
		for i, mutations := range writes {
			results[i] = state.Journal(mutations)
			m.metrics.observeReceiptBatch(1)
		}
	} else {
		m.metrics.observeReceiptBatch(len(admitted))
		for i := range results {
			results[i] = err
		}
	}
	for i, request := range admitted {
		err := results[i]
		if errors.Is(err, archive.ErrDeletedScope) {
			err = nil
		} else if err == nil && request.receipt.Deleted {
			m.acceptSpaceDeletion(request.receipt.Space)
		}
		m.metrics.observeReceipt(receiptKind(request.receipt), results[i])
		if results[i] != nil && !errors.Is(results[i], archive.ErrDeletedScope) {
			m.log.Warn("receipt admission failed", "space", request.receipt.Space.String(), "kind", receiptKind(request.receipt), "err", results[i])
		}
		request.done <- err
	}
}

func receiptMutations(receipt sourceReceipt) ([]archive.Mutation, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	id := fmt.Sprintf("%020d-", time.Now().UnixNano()) + hex.EncodeToString(nonce[:])
	prefix := spacePrefix(receipt.Space)
	if receipt.Repo != "" {
		prefix = repoPrefix(receipt.Space, receipt.Repo)
	}
	key := []byte(prefix + "receipt/" + id)
	indexKey := []byte("source/receipts/" + encoded(receipt.Space.String()) + "/" + encoded(receipt.Repo.String()) + "/" + id)
	value, err := json.Marshal(receipt)
	if err != nil {
		return nil, err
	}
	mutations := []archive.Mutation{{Key: key, Value: value}, {Key: indexKey, Value: key}}
	if receipt.Deleted {
		mutations = append(mutations, archive.Mutation{Key: []byte("source/deletedSpace/" + encoded(receipt.Space.String())), Value: []byte("1")})
	}
	return mutations, nil
}

// acceptSpaceDeletion records a journaled space deletion in memory. The caller
// holds admission.
func (m *Manager) acceptSpaceDeletion(space syntax.SpaceRef) {
	m.log.Info("space deletion accepted", "space", space.String())
	m.mu.Lock()
	m.deletedSpaces[space] = true
	if m.pendingSpaceDeletions == nil {
		m.pendingSpaceDeletions = make(map[syntax.SpaceRef]bool)
	}
	m.pendingSpaceDeletions[space] = true
	if worker := m.workers[space]; worker != nil {
		worker.cancel()
	}
	delete(m.workers, space)
	for id := range m.retryAt {
		if id.space == space {
			delete(m.retryAt, id)
		}
	}
	m.mu.Unlock()
	m.unschedule(space)
}

type repoID struct {
	space  syntax.SpaceRef
	author syntax.DID
}

// Only a retained authority-authenticated notifyWrite advancing the withdrawn
// head can re-enroll a writer without another inventory. Older/untrusted repair
// hints still need a current authority listing, and failed downloads keep this
// proof pending together with the withdrawal fence.
func (w *worker) advancingWriterReceipt(did syntax.DID, revision string, consume []archive.Mutation) (bool, error) {
	prefix := repoPrefix(w.ref, did) + "receipt/"
	for _, mutation := range consume {
		if !mutation.Delete || !strings.HasPrefix(string(mutation.Key), prefix) {
			continue
		}
		value, exists, err := w.manager.state.Get(mutation.Key)
		if err != nil {
			return false, err
		}
		if !exists {
			continue
		}
		var receipt sourceReceipt
		if err := json.Unmarshal(value, &receipt); err != nil {
			return false, localFailureOf(err)
		}
		if receipt.Space != w.ref || receipt.Repo != did || receipt.Deleted {
			return false, localFailureOf(errors.New("writer repair receipt does not match its scope"))
		}
		if receipt.Notification == nil {
			continue
		}
		if receipt.Notification.Space != w.ref.String() || receipt.Notification.Repo != did.String() {
			return false, localFailureOf(errors.New("writer notification does not match its receipt scope"))
		}
		if _, err := syntax.ParseTID(receipt.Notification.RepoRev); err != nil {
			return false, localFailureOf(err)
		}
		if receipt.Notification.RepoRev > revision {
			return true, nil
		}
	}
	return false, nil
}

func (m *Manager) applySpaceDeletion(ctx context.Context, sink *archive.Sink, ref syntax.SpaceRef, consume []archive.Mutation) error {
	payload, err := segment.MarshalScope(segment.ScopeData{Operation: "spaceDeleted", Cause: "authenticatedAuthority"})
	if err != nil {
		return err
	}
	m.apply.Lock()
	_, err = sink.Apply(ctx, events(segment.Event{Kind: segment.KindScope, Space: ref.String(), WitnessedAt: time.Now().UnixMicro(), Payload: payload}), consume)
	m.apply.Unlock()
	if err != nil && !errors.Is(err, archive.ErrDeletedScope) {
		return err
	}
	if err := sink.PurgeSpace(ctx, ref.String()); err != nil {
		return err
	}
	m.log.Info("space deletion applied", "space", ref.String())
	if m.metrics != nil {
		m.metrics.SpaceDeletionsTotal.Inc()
	}
	m.mu.Lock()
	delete(m.pendingSpaceDeletions, ref)
	m.setCompleteLocked(ref, true)
	delete(m.errors, ref.String())
	m.mu.Unlock()
	return nil
}

func (m *Manager) drainReceipts(ctx context.Context, sink *archive.Sink) error {
	m.drain.Lock()
	defer m.drain.Unlock()
	// Accepted intent is durable deletion proof, not an applied checkpoint.
	// Recovery must finish it even when a legacy withdrawal erased the receipt.
	// Snapshot only under mu; neither admission nor mu spans the streamed Apply.
	m.mu.Lock()
	deletions := make([]syntax.SpaceRef, 0, len(m.pendingSpaceDeletions))
	for ref := range m.pendingSpaceDeletions {
		deletions = append(deletions, ref)
	}
	m.mu.Unlock()
	for _, ref := range deletions {
		if err := m.applySpaceDeletion(ctx, sink, ref, nil); err != nil {
			return err
		}
	}
	rows, err := m.state.Scan([]byte("source/receipts/"))
	if err != nil {
		return err
	}
	groups := make(map[repoID][]archive.Mutation)
	// Accepted space deletions need no new network proof. Apply them BEFORE an
	// ambiguous account signal can wait on current-host HTTP confirmation.
	for _, row := range rows {
		_, pending, err := m.state.Get(row.Key)
		if err != nil {
			return err
		}
		if !pending {
			continue
		}
		payload, exists, err := m.state.Get(row.Value)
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
		consume := []archive.Mutation{{Key: row.Key, Delete: true}, {Key: row.Value, Delete: true}}
		if receipt.Deleted {
			if err := m.applySpaceDeletion(ctx, sink, receipt.Space, consume); err != nil {
				return err
			}
		} else {
			id := repoID{receipt.Space, receipt.Repo}
			groups[id] = append(groups[id], consume...)
		}
	}
	accountErr := m.drainAccounts(ctx, sink)
	if accountErr != nil && !retryableSourceFailure(accountErr) {
		return accountErr
	}
	var failures []error
	if accountErr != nil {
		failures = append(failures, accountErr)
	}
	sem := make(chan struct{}, m.opts.MaxConcurrentSpaces)
	var wg sync.WaitGroup
	var failureMu sync.Mutex
	defer wg.Wait()
	for id, consume := range groups {
		m.mu.Lock()
		deleted := m.deletedSpaces[id.space] || m.deletedAccounts[id.author]
		due := m.retryAt[id]
		currentWorker := m.workers[id.space]
		m.mu.Unlock()
		if deleted {
			if _, err := sink.Apply(ctx, events(), consume); err != nil {
				return err
			}
			continue
		}
		if !m.knows(id.space) {
			continue
		}
		if time.Now().Before(due) {
			if currentWorker != nil {
				currentWorker.mu.Lock()
				stopped := authorizationStop(currentWorker.maintenanceError)
				currentWorker.mu.Unlock()
				if stopped {
					continue
				}
			}
			failureMu.Lock()
			failures = append(failures, sourceFailure(fmt.Errorf("space %s author %s refresh retry pending until %s", id.space, id.author, due.UTC().Format(time.RFC3339Nano))))
			failureMu.Unlock()
			continue
		}
		worker := m.ensureWorker(id.space)
		if worker == nil {
			continue
		}
		if err := m.selectSpace(ctx, sink, id.space, worker); err != nil {
			return err
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			err := worker.refresh(ctx, sink, id.author, consume)
			if err != nil && !authorizationStop(err) && retryableSourceFailure(err) {
				// A writer's error is NOT deletion evidence. Authority absence can only
				// withdraw this replica from service scope, with no fictional author rev.
				inventory, inventoryErr := worker.inventory(ctx)
				if inventoryErr != nil {
					err = errors.Join(err, inventoryErr)
				} else if _, present := inventory[id.author]; !present {
					head, headErr := m.loadHead(id.space, id.author)
					if headErr != nil {
						err = headErr
					} else if head != nil {
						err = m.removeRepo(ctx, sink, id.space, id.author, "authorityInventoryWithdrawn", head.Rev, consume)
					} else {
						_, err = sink.Apply(ctx, events(), consume)
					}
				}
			}
			m.mu.Lock()
			if err != nil {
				m.retryAt[id] = time.Now().Add(min(5*time.Second, m.opts.ReconcileInterval))
				m.errors[id.space.String()] = err.Error()
			} else {
				delete(m.retryAt, id)
				other := false
				for pending := range m.retryAt {
					if pending.space == id.space {
						other = true
						break
					}
				}
				if !other {
					delete(m.errors, id.space.String())
				}
			}
			m.mu.Unlock()
			if err != nil && !authorizationStop(err) {
				failureMu.Lock()
				failures = append(failures, fmt.Errorf("space %s author %s: %w", id.space, id.author, err))
				failureMu.Unlock()
			}
		}()
	}
	wg.Wait()
	return errors.Join(failures...)
}

func receiverBearer(r *http.Request) (string, bool) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	scheme, token, ok := strings.Cut(values[0], " ")
	return token, ok && strings.EqualFold(scheme, "Bearer") && token != "" && !strings.ContainsAny(token, " \t\r\n,")
}
func receiverMethod(w http.ResponseWriter, r *http.Request, method string) bool {
	if r.Method == method {
		return true
	}
	w.Header().Set("Allow", method)
	receiverError(w, 405, "MethodNotAllowed", "Unsupported request method")
	return false
}
func receiverNoQuery(w http.ResponseWriter, r *http.Request) bool {
	if r.URL.RawQuery == "" {
		return true
	}
	receiverError(w, 400, "InvalidRequest", "Query parameters are not supported")
	return false
}
func receiverDecode(w http.ResponseWriter, r *http.Request, input any) bool {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		receiverError(w, 415, "InvalidRequest", "Expected application/json")
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, receiverBodyLimit)
	defer func() { _ = r.Body.Close() }()
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	err = decoder.Decode(input)
	if err == nil {
		var extra any
		if nextErr := decoder.Decode(&extra); nextErr != io.EOF {
			if nextErr == nil {
				err = errors.New("multiple JSON values")
			} else {
				err = nextErr
			}
		}
	}
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			receiverError(w, 413, "InvalidRequest", "Request body too large")
		} else {
			receiverError(w, 400, "InvalidRequest", "Invalid JSON body")
		}
		return false
	}
	return true
}
func receiverError(w http.ResponseWriter, status int, name, message string) {
	receiverJSON(w, status, struct {
		Error   string `json:"error"`
		Message string `json:"message"`
	}{name, message})
}
func receiverJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
