package jetstreamspaces

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/syntax"
	lexutil "github.com/bluesky-social/indigo/lex/util"
	"github.com/bluesky-social/jetstream-spaces/internal/appwire"
	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/bluesky-social/jetstream-spaces/protocol"
)

const receiverBodyLimit = 32 * 1024

type sourceReceipt struct {
	Space         syntax.SpaceRef   `json:"space"`
	Repo          syntax.DID        `json:"repo,omitempty"`
	CheckDeletion bool              `json:"checkDeletion,omitempty"`
	Reauthorize   bool              `json:"reauthorize,omitempty"`
	Reconcile     bool              `json:"reconcile,omitempty"`
	Deleted       bool              `json:"deleted,omitempty"`
	Notification  *repoNotification `json:"notification,omitempty"`
}

// repoNotification retains the durable receipt shape from earlier drafts.
// It is a hint and never proves membership in the authority's writer set.
type repoNotification struct {
	Space        string           `json:"space"`
	Repo         string           `json:"repo"`
	RepoRev      string           `json:"repoRev"`
	Data         lexutil.LexBytes `json:"data"`
	SpaceRev     *string          `json:"spaceRev,omitempty"`
	PrevSpaceRev *string          `json:"prevSpaceRev,omitempty"`
}

// Routes returns app control and private status beside the archive stream and replay.
func (m *Manager) Routes() []archive.Route {
	const statusPattern = "/xrpc/network.bsky.jetstream.spaces.getStatus"
	routes := []archive.Route{
		{Pattern: statusPattern, Handler: m.instrument(statusPattern, http.HandlerFunc(m.getStatus))},
	}
	if m.broker != nil {
		routes = append(routes, archive.Route{Pattern: protocol.Path, Handler: m.broker})
	}
	return routes
}

// PublicRoutes serves token-authenticated callbacks from space authorities.
// Callback tokens authorize a durable prompt, not a write or deletion.
func (m *Manager) PublicRoutes() []archive.Route {
	routes := []archive.Route{
		{Pattern: "/xrpc/com.atproto.space.confirmRegistration", Handler: http.HandlerFunc(m.confirmRegistration)},
		{Pattern: "/xrpc/com.atproto.space.notifySpaceUpdate", Handler: http.HandlerFunc(m.notifySpaceUpdate)},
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
func (m *Manager) notificationAuth(w http.ResponseWriter, r *http.Request, ref syntax.SpaceRef, token string) bool {
	m.mu.Lock()
	_, selected := m.catalogue.spaces[ref]
	known := selected || m.knownSpaces[ref] || m.deletedSpaces[ref]
	m.mu.Unlock()
	if !known {
		receiverError(w, http.StatusBadRequest, "SpaceNotFound", "Unknown space")
		return false
	}
	if token == "" || !hmac.Equal([]byte(token), []byte(m.notificationToken(ref))) {
		receiverError(w, http.StatusUnauthorized, "AuthenticationRequired", "Invalid notification token")
		return false
	}
	return true
}

func (m *Manager) confirmRegistration(w http.ResponseWriter, r *http.Request) {
	if !receiverMethod(w, r, http.MethodPost) || !receiverNoQuery(w, r) {
		return
	}
	var input atproto.SpaceConfirmRegistration_Input
	if !receiverDecode(w, r, &input) {
		return
	}
	ref, err := syntax.ParseSpaceRef(input.Space)
	if err != nil || input.Challenge == "" {
		receiverError(w, http.StatusBadRequest, "InvalidRequest", "Invalid space or challenge")
		return
	}
	if !m.knows(ref) {
		receiverError(w, http.StatusBadRequest, "SpaceNotFound", "Unknown space")
		return
	}
	if !m.notificationAuth(w, r, ref, input.Token) {
		return
	}
	receiverJSON(w, http.StatusOK, atproto.SpaceConfirmRegistration_Output{Challenge: input.Challenge})
}

func (m *Manager) notifySpaceUpdate(w http.ResponseWriter, r *http.Request) {
	if !receiverMethod(w, r, http.MethodPost) || !receiverNoQuery(w, r) {
		return
	}
	var input atproto.SpaceNotifySpaceUpdate_Input
	if !receiverDecode(w, r, &input) {
		return
	}
	ref, err := syntax.ParseSpaceRef(input.Space)
	if err != nil {
		receiverError(w, http.StatusBadRequest, "InvalidRequest", "Invalid space reference")
		return
	}
	if !m.notificationAuth(w, r, ref, input.Token) {
		return
	}
	receipt := sourceReceipt{Space: ref}
	valid := true
	switch {
	case input.Update == nil:
		valid = false
	case input.Update.SpaceDefs_RepoWrite != nil:
		update := input.Update.SpaceDefs_RepoWrite
		did, didErr := syntax.ParseDID(update.Repo)
		_, revErr := syntax.ParseTID(update.RepoRev)
		_, spaceErr := syntax.ParseTID(update.SpaceRev)
		if update.PrevSpaceRev != nil {
			_, err = syntax.ParseTID(*update.PrevSpaceRev)
			if err != nil {
				valid = false
			}
		}
		valid = valid && didErr == nil && revErr == nil && spaceErr == nil && len(update.Data) == sha256.Size
		receipt.Repo = did
		receipt.Notification = &repoNotification{Space: ref.String(), Repo: update.Repo, RepoRev: update.RepoRev, Data: update.Data, SpaceRev: &update.SpaceRev, PrevSpaceRev: update.PrevSpaceRev}
	case input.Update.SpaceDefs_RepoRemoved != nil:
		update := input.Update.SpaceDefs_RepoRemoved
		_, didErr := syntax.ParseDID(update.Repo)
		_, revErr := syntax.ParseTID(update.SpaceRev)
		if update.PrevSpaceRev != nil {
			_, err = syntax.ParseTID(*update.PrevSpaceRev)
			if err != nil {
				valid = false
			}
		}
		valid = valid && didErr == nil && revErr == nil
		receipt.Reconcile = true
	case input.Update.SpaceNotifySpaceUpdate_SpaceDeleted != nil:
		receipt.Reauthorize = true
		receipt.CheckDeletion = true
	case input.Update.SpaceNotifySpaceUpdate_RegistrationExpired != nil:
		_, err := syntax.ParseTID(input.Update.SpaceNotifySpaceUpdate_RegistrationExpired.SpaceRev)
		valid = err == nil
		receipt.Reauthorize = true
	default:
		valid = false
	}
	if !valid {
		receiverError(w, http.StatusBadRequest, "InvalidRequest", "Invalid space update")
		return
	}
	if !m.knows(ref) && !receipt.CheckDeletion {
		receiverError(w, http.StatusBadRequest, "SpaceNotFound", "Space is no longer managed")
		return
	}
	if err := m.receipt(receipt); err != nil {
		receiverError(w, http.StatusServiceUnavailable, "Unavailable", "Cannot retain space update")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleAppRequest accepts authenticated app requests on the local WebSocket.
// A successful hint response means the hint is durable, not that sync finished.
func (m *Manager) handleAppRequest(ctx context.Context, method string, raw json.RawMessage, respond func(any) error) error {
	if method != protocol.MethodNotifySpaceAvailable {
		return &protocol.Error{Code: protocol.CodeMethodNotFound}
	}
	var input protocol.NotifySpaceAvailableParams
	if len(raw) > receiverBodyLimit || appwire.Decode(raw, &input) != nil {
		return &protocol.Error{Code: protocol.CodeInvalidRequest}
	}
	ref, err := syntax.ParseSpaceRef(input.Space)
	if err != nil {
		return &protocol.Error{Code: protocol.CodeInvalidRequest}
	}
	if err := m.acceptHint(ctx, ref); err != nil {
		return err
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
		receiverError(w, http.StatusBadRequest, "InvalidRequest", "Invalid status query")
		return
	}
	limit, after := 100, ""
	for key, values := range query {
		if len(values) != 1 {
			receiverError(w, http.StatusBadRequest, "InvalidRequest", "Duplicate status parameter")
			return
		}
		switch key {
		case "limit":
			limit, err = strconv.Atoi(values[0])
			if err != nil || limit < 1 || limit > 1000 {
				receiverError(w, http.StatusBadRequest, "InvalidRequest", "Status limit must be between 1 and 1000")
				return
			}
		case "cursor":
			raw, err := base64.RawURLEncoding.DecodeString(values[0])
			if err != nil {
				receiverError(w, http.StatusBadRequest, "InvalidRequest", "Invalid status cursor")
				return
			}
			if _, err := syntax.ParseSpaceRef(string(raw)); err != nil {
				receiverError(w, http.StatusBadRequest, "InvalidRequest", "Invalid status cursor")
				return
			}
			after = string(raw)
		default:
			receiverError(w, http.StatusBadRequest, "InvalidRequest", "Unknown status parameter")
			return
		}
	}
	receiverJSON(w, http.StatusOK, m.statusPage(after, limit))
}

type receiptBatcher struct {
	receiptMu     sync.Mutex
	receiptQueue  []*receiptRequest // guarded by receiptMu
	receiptLeader bool              // guarded by receiptMu
	drain         sync.Mutex
}

type receiptRequest struct {
	receipt sourceReceipt
	done    chan error
	lead    chan struct{}
}

// receipt durably admits one authenticated notification before it is
// acknowledged. Concurrent callers share one synced journal commit: one caller
// leads and admits every queued receipt under one admission hold, so account
// filtering still observes each receipt atomically. A leader commits exactly one
// batch, then hands leadership to the oldest waiter.
func (m *Manager) receipt(receipt sourceReceipt) (retErr error) {
	start := time.Now()
	defer func() { m.metrics.observeReceiptDuration(start) }()
	request := &receiptRequest{receipt: receipt, done: make(chan error, 1), lead: make(chan struct{})}
	m.receiptMu.Lock()
	m.receiptQueue = append(m.receiptQueue, request)
	if m.receiptLeader {
		m.receiptMu.Unlock()
		select {
		case err := <-request.done:
			return err
		case <-request.lead:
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
		close(m.receiptQueue[0].lead)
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
	_, _ = rand.Read(nonce[:])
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
	maps.DeleteFunc(m.retryAt, func(id repoID, _ time.Time) bool { return id.space == space })
	m.mu.Unlock()
	m.unschedule(space)
}

type repoID struct {
	space  syntax.SpaceRef
	author syntax.DID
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
	deletions := slices.Collect(maps.Keys(m.pendingSpaceDeletions))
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
	controls := make(map[syntax.SpaceRef][]archive.Mutation)
	reauthorize := make(map[syntax.SpaceRef]bool)
	checkDeletion := make(map[syntax.SpaceRef]bool)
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
		} else if receipt.Reauthorize || receipt.Reconcile {
			controls[receipt.Space] = append(controls[receipt.Space], consume...)
			reauthorize[receipt.Space] = reauthorize[receipt.Space] || receipt.Reauthorize
			checkDeletion[receipt.Space] = checkDeletion[receipt.Space] || receipt.CheckDeletion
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
	for ref, consume := range controls {
		selected := m.knows(ref)
		if !selected && !checkDeletion[ref] {
			continue
		}
		var active *worker
		if selected {
			active = m.ensureWorker(ref)
		} else {
			active = &worker{manager: m, ref: ref, ctx: ctx}
		}
		if active == nil {
			continue
		}
		if checkDeletion[ref] {
			deleted, err := active.confirmSpaceDeletion(ctx)
			if err != nil {
				failures = append(failures, err)
				continue
			}
			if deleted {
				if err := m.applySpaceDeletion(ctx, sink, ref, consume); err != nil {
					return err
				}
				continue
			}
		}
		if !selected {
			if _, err := sink.Apply(ctx, noEvents, consume); err != nil {
				return err
			}
			continue
		}
		if reauthorize[ref] {
			active.mu.Lock()
			active.registered.renewAt = time.Time{}
			active.retry = time.Time{}
			active.mu.Unlock()
			if err := active.acquire(ctx); err != nil {
				m.mu.Lock()
				deleted := m.deletedSpaces[ref]
				m.mu.Unlock()
				if deleted {
					if err := m.applySpaceDeletion(ctx, sink, ref, consume); err != nil {
						return err
					}
					continue
				}
				failures = append(failures, err)
				continue
			}
		}
		active.mu.Lock()
		active.forceFull = true
		active.mu.Unlock()
		if err := active.reconcile(ctx, sink); err != nil {
			failures = append(failures, err)
			continue
		}
		if _, err := sink.Apply(ctx, noEvents, consume); err != nil {
			return err
		}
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
			if _, err := sink.Apply(ctx, noEvents, consume); err != nil {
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
		wg.Go(func() {
			defer func() { <-sem }()
			err := worker.refresh(ctx, sink, id.author, consume)
			if err != nil && !authorizationStop(err) && retryableSourceFailure(err) {
				// A writer's error is NOT deletion evidence. Authority absence can only
				// withdraw this replica from service scope, with no fictional author rev.
				inventory, inventoryErr := worker.inventory(ctx)
				if inventoryErr != nil {
					err = errors.Join(err, inventoryErr)
				} else if info, present := inventory[id.author]; !present || info.Removed {
					head, headErr := m.loadHead(id.space, id.author)
					if headErr != nil {
						err = headErr
					} else if head != nil {
						err = m.removeRepo(ctx, sink, id.space, id.author, "authorityInventoryWithdrawn", head.Rev, consume)
					} else {
						_, err = sink.Apply(ctx, noEvents, consume)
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
		})
	}
	wg.Wait()
	return errors.Join(failures...)
}

func receiverMethod(w http.ResponseWriter, r *http.Request, method string) bool {
	if r.Method == method {
		return true
	}
	w.Header().Set("Allow", method)
	receiverError(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "Unsupported request method")
	return false
}
func receiverNoQuery(w http.ResponseWriter, r *http.Request) bool {
	if r.URL.RawQuery == "" {
		return true
	}
	receiverError(w, http.StatusBadRequest, "InvalidRequest", "Query parameters are not supported")
	return false
}
func receiverDecode(w http.ResponseWriter, r *http.Request, input any) bool {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		receiverError(w, http.StatusUnsupportedMediaType, "InvalidRequest", "Expected application/json")
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, receiverBodyLimit)
	defer func() { _ = r.Body.Close() }()
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	err = decoder.Decode(input)
	if err == nil {
		if nextErr := decoder.Decode(new(any)); nextErr != io.EOF {
			if nextErr == nil {
				err = errors.New("multiple JSON values")
			} else {
				err = nextErr
			}
		}
	}
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			receiverError(w, http.StatusRequestEntityTooLarge, "InvalidRequest", "Request body too large")
		} else {
			receiverError(w, http.StatusBadRequest, "InvalidRequest", "Invalid JSON body")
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
