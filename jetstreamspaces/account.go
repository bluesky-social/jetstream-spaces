package jetstreamspaces

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/jetstream-spaces/jetstream"
	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
)

type accountStreamState struct {
	accountStages       map[syntax.DID]int // guarded by admission
	accountDrain        sync.Mutex
	accountClient       *jetstream.Client
	accountReplayCursor uint64
	accountRecovery     accountRecoveryState
	replayGapAt         string
	accountErrorCause   error
}

type accountReceipt struct {
	Cursor  uint64            `json:"cursor"`
	TimeUS  int64             `json:"time_us"`
	Account jetstream.Account `json:"account"`
}

const accountReceivedKey = "source/account/receivedCursor"
const accountAppliedKey = "source/account/appliedCursor"

// retainAccountStageLocked keeps first-snapshot work eligible for account
// updates until publication or cleanup. The caller must hold m.admission.
func (m *Manager) retainAccountStageLocked(did syntax.DID) {
	if m.accountStages == nil {
		m.accountStages = make(map[syntax.DID]int)
	}
	m.accountStages[did]++
}

func (m *Manager) releaseAccountStage(did syntax.DID) {
	m.admission.Lock()
	defer m.admission.Unlock()
	if count := m.accountStages[did]; count > 1 {
		m.accountStages[did] = count - 1
	} else {
		delete(m.accountStages, did)
	}
}

// hasAccountInterestLocked joins durable private work with bounded in-flight
// stages. Admission orders this lookup against first-stage registration.
func (m *Manager) hasAccountInterestLocked(did syntax.DID) (bool, error) {
	if m.accountStages[did] > 0 {
		return true, nil
	}
	retained, err := m.state.HasAuthor(did.String())
	if err != nil || retained {
		return retained, err
	}
	return m.state.HasSourceAuthor(did.String())
}

func (m *Manager) loadAccountCursors() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, entry := range []struct {
		key    string
		target *uint64
	}{{accountReceivedKey, &m.accountReceived}, {accountAppliedKey, &m.accountApplied}} {
		value, exists, err := m.state.Get([]byte(entry.key))
		if err != nil {
			return err
		}
		if exists {
			cursor, err := strconv.ParseUint(string(value), 10, 64)
			if err != nil {
				return err
			}
			*entry.target = cursor
		}
	}
	return m.loadAccountRecovery()
}

func (m *Manager) accountFailure(err error) {
	if m.metrics != nil {
		kind := "upstream"
		if isLocalFailure(err) {
			kind = "local"
		}
		m.metrics.AccountErrorsTotal.WithLabelValues(kind).Inc()
	}
	m.mu.Lock()
	changed := m.accountError != err.Error()
	m.accountError = err.Error()
	m.accountErrorCause = err
	m.mu.Unlock()
	if changed {
		if retryableSourceFailure(err) {
			m.log.Warn("account stream error", "err", err)
		} else {
			m.log.Error("account stream failed", "err", err)
		}
	} else {
		m.log.Debug("account stream error persists", "err", err)
	}
	m.signal()
}

func (m *Manager) consumeAccounts(ctx context.Context) {
	attempts := 0
	for ctx.Err() == nil {
		if attempts > 0 && m.metrics != nil {
			m.metrics.AccountReconnectsTotal.Inc()
		}
		attempts++
		m.mu.Lock()
		resume := m.accountReplayCursor
		m.mu.Unlock()
		client, err := jetstream.Subscribe(m.opts.PublicJetstreamURL, jetstream.WithKinds([]jetstream.Kind{jetstream.KindAccount}), jetstream.WithLiveCursor(resume), jetstream.WithBatchSize(1), jetstream.WithHTTPClient(DefaultHTTPClient(m.opts.AllowLoopback)))
		if err != nil {
			m.accountFailure(err)
			return
		}
		m.mu.Lock()
		m.accountClient = client
		m.mu.Unlock()
		m.log.Debug("account stream connected", "resume_cursor", resume)
		failed := false
		recovering := false
		for batch, err := range client.Events(ctx) {
			if err != nil {
				if ctx.Err() != nil {
					break
				}
				m.mu.Lock()
				unanchored := m.accountReplayCursor == 0 && m.accountRecovery.GapAt == ""
				m.mu.Unlock()
				if errors.Is(err, jetstream.ErrLiveCursorTooOld) || (unanchored && !errors.Is(err, jetstream.ErrFatal)) {
					if recoveryErr := m.beginAccountRecovery(); recoveryErr != nil {
						m.accountFailure(recoveryErr)
						failed = true
					} else {
						recovering = true
					}
					break
				}
				m.accountFailure(sourceFailure(err))
				if errors.Is(err, jetstream.ErrFatal) {
					failed = true
					break
				}
				continue
			}
			m.admission.Lock()
			mutations := make([]archive.Mutation, 0, len(batch.Events())+1)
			var batchErr error
			for _, event := range batch.Events() {
				if event.Kind != jetstream.KindAccount || event.Account == nil {
					if m.metrics != nil {
						m.metrics.AccountReceiptsDroppedTotal.WithLabelValues("invalid").Inc()
					}
					batchErr = sourceFailure(errors.New("public account subscription returned non-account event"))
					break
				}
				did, err := syntax.ParseDID(event.DID)
				if err != nil || event.Account.DID != event.DID {
					if m.metrics != nil {
						m.metrics.AccountReceiptsDroppedTotal.WithLabelValues("invalid").Inc()
					}
					batchErr = sourceFailure(errors.New("public account payload author mismatch"))
					break
				}
				if m.metrics != nil {
					m.metrics.AccountEventsReceivedTotal.Inc()
					if event.TimeUS > 0 {
						m.metrics.AccountLastEventTimestamp.Set(float64(event.TimeUS) / 1e6)
					}
				}
				m.mu.Lock()
				deleted := m.deletedAccounts[did]
				m.mu.Unlock()
				if deleted {
					if m.metrics != nil {
						m.metrics.AccountReceiptsDroppedTotal.WithLabelValues("deleted").Inc()
					}
					continue
				}
				interested, err := m.hasAccountInterestLocked(did)
				if err != nil {
					batchErr = err
					break
				}
				if !interested {
					if m.metrics != nil {
						m.metrics.AccountReceiptsDroppedTotal.WithLabelValues("notInterested").Inc()
					}
					continue
				}
				receipt := accountReceipt{event.Seq, event.TimeUS, *event.Account}
				value, err := json.Marshal(receipt)
				if err != nil {
					batchErr = err
					break
				}
				key := fmt.Sprintf("source/account/receipt/%020d/%s", event.Seq, encoded(event.DID))
				mutations = append(mutations, archive.Mutation{Key: []byte(key), Value: value})
			}
			if batchErr == nil {
				cursor := batch.LastCursor()
				mutations = append(mutations, archive.Mutation{Key: []byte(accountReceivedKey), Value: []byte(strconv.FormatUint(cursor, 10))})
				mutations = append(mutations, archive.Mutation{Key: []byte(accountLiveKey), Value: []byte(strconv.FormatUint(cursor, 10))})
				batchErr = localFailureOf(m.state.Journal(mutations))
				if batchErr == nil {
					m.mu.Lock()
					m.accountReceived = cursor
					m.accountReplayCursor = cursor
					if m.accountRecovery.GapAt == "" {
						m.accountError = ""
						m.accountErrorCause = nil
					}
					m.mu.Unlock()
				}
			}
			m.admission.Unlock()
			if batchErr != nil {
				m.accountFailure(batchErr)
				failed = true
				break
			}
			m.signal()
		}
		_ = client.Close() // The finished subscription is being discarded.
		m.mu.Lock()
		if m.accountClient == client {
			m.accountClient = nil
		}
		m.mu.Unlock()
		if recovering {
			continue
		}
		m.mu.Lock()
		cause := m.accountErrorCause
		m.mu.Unlock()
		if cause != nil && !retryableSourceFailure(cause) {
			return
		}
		if ctx.Err() != nil {
			return
		}
		if !failed {
			m.accountFailure(sourceFailure(errors.New("public account stream ended unexpectedly")))
		}
		timer := time.NewTimer(5 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (m *Manager) waitAccountReady(ctx context.Context) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		m.mu.Lock()
		client, cause := m.accountClient, m.accountErrorCause
		m.mu.Unlock()
		if cause != nil && !retryableSourceFailure(cause) {
			return cause
		}
		// Capture public account updates before crawling, or replay from the
		// durable receive cursor, without requiring protected archive access.
		if client != nil && client.Stats().LiveConnected {
			return nil
		}
		if cause != nil {
			return cause
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Hosting-scoped deleted signals require fresh current DID/PDS evidence. A
// successful authoritative DID-not-found resolution confirms a genuine deleted
// signal too; resolution/network failures and missing PDS declarations do not.
func (m *Manager) confirmAccountDeletion(ctx context.Context, did syntax.DID) (bool, error) {
	status, err := m.currentAccountStatus(ctx, did)
	if err != nil {
		return false, err
	}
	return !status.Active && status.Status == "deleted", nil
}

func accountPayload(account jetstream.Account) ([]byte, error) {
	object := map[string]any{"did": account.DID, "active": account.Active, "seq": account.Seq, "time": account.Time}
	if account.Status != "" {
		object["status"] = account.Status
	}
	return atdata.MarshalCBOR(object)
}

func (m *Manager) drainAccounts(ctx context.Context, sink *archive.Sink) (retErr error) {
	start := time.Now()
	defer func() {
		if m.metrics != nil {
			m.metrics.AccountDrainDurationSeconds.Observe(time.Since(start).Seconds())
		}
	}()
	m.accountDrain.Lock()
	defer m.accountDrain.Unlock()
	m.mu.Lock()
	recovering := m.accountRecovery.GapAt != ""
	m.mu.Unlock()
	if !recovering {
		return m.drainAccountReceipts(ctx, sink)
	}
	if err := m.drainAccountReceipts(ctx, sink); err != nil {
		return err
	}
	if err := m.sweepAccounts(ctx, sink); err != nil {
		m.accountFailure(err)
		return err
	}
	return m.drainAccountReceipts(ctx, sink)
}

func (m *Manager) drainAccountReceipts(ctx context.Context, sink *archive.Sink) error {
	// Snapshot admission and its receipt work together. Deleted-account updates
	// advance receive coverage without a receipt; later admissions must not be
	// marked applied before their own durable receipts have been processed.
	m.admission.Lock()
	rows, err := m.state.Scan([]byte("source/account/receipt/"))
	m.mu.Lock()
	received, fatal := m.accountReceived, m.accountErrorCause
	m.mu.Unlock()
	m.admission.Unlock()
	if err != nil {
		return err
	}
	if fatal != nil && !retryableSourceFailure(fatal) {
		return fatal
	}
	for _, row := range rows {
		var receipt accountReceipt
		if err := json.Unmarshal(row.Value, &receipt); err != nil {
			return err
		}
		did, err := syntax.ParseDID(receipt.Account.DID)
		if err != nil {
			return err
		}
		m.mu.Lock()
		deleted := m.deletedAccounts[did]
		applied := m.accountApplied
		m.mu.Unlock()
		mutations := []archive.Mutation{{Key: row.Key, Delete: true}, {Key: []byte(accountAppliedKey), Value: []byte(strconv.FormatUint(max(applied, receipt.Cursor), 10))}}
		retireReceipt := func(reason string, cursor uint64) error {
			if m.metrics != nil {
				m.metrics.AccountReceiptsDroppedTotal.WithLabelValues(reason).Inc()
			}
			if _, err := sink.Apply(ctx, noEvents, mutations); err != nil {
				return err
			}
			m.mu.Lock()
			m.accountApplied = cursor
			m.mu.Unlock()
			return nil
		}
		isDeletion := !receipt.Account.Active && receipt.Account.Status == "deleted"
		if receipt.Cursor <= applied || (deleted && !isDeletion) {
			if err := retireReceipt("stale", max(applied, receipt.Cursor)); err != nil {
				return err
			}
			continue
		}
		if isDeletion && !deleted {
			confirmed, err := m.confirmAccountDeletion(ctx, did)
			if err != nil {
				m.accountFailure(err)
				return err
			}
			if !confirmed {
				// An old-host deletion is superseded, not an archive-wide lifecycle fact.
				// Retire its receipt without fabricating a replacement account event.
				if err := retireReceipt("superseded", receipt.Cursor); err != nil {
					return err
				}
				continue
			}
		}
		payload, err := accountPayload(receipt.Account)
		if err != nil {
			return err
		}
		if isDeletion {
			m.admission.Lock()
			flag := archive.Mutation{Key: []byte("source/deletedAccount/" + encoded(did.String())), Value: []byte("1")}
			if err := m.state.Journal([]archive.Mutation{flag}); err != nil {
				m.admission.Unlock()
				return err
			}
			m.mu.Lock()
			m.deletedAccounts[did] = true
			maps.DeleteFunc(m.retryAt, func(id repoID, _ time.Time) bool { return id.author == did })
			m.mu.Unlock()
			m.admission.Unlock()
			mutations = append(mutations, flag, archive.Mutation{Key: []byte("source/account/status/" + encoded(did.String())), Delete: true})
		} else {
			value, err := json.Marshal(receipt.Account)
			if err != nil {
				return err
			}
			mutations = append(mutations, archive.Mutation{Key: []byte("source/account/status/" + encoded(did.String())), Value: value})
		}
		m.apply.Lock()
		_, err = sink.Apply(ctx, events(segment.Event{Kind: segment.KindAccount, DID: did.String(), WitnessedAt: receipt.TimeUS, UpstreamRelayCursor: receipt.Account.Seq, Payload: payload}), mutations)
		m.apply.Unlock()
		// work serializes account drains, the sole owner of account deletion
		// admission. Unscoped lifecycle rows remain admissible through fences;
		// skipping a failed receipt would let final coverage retire unseen work.
		if err != nil {
			return err
		}
		if m.metrics != nil {
			kind := "account"
			if isDeletion {
				kind = "deleted"
				m.metrics.AccountDeletionsTotal.Inc()
			}
			m.metrics.AccountEventsAppliedTotal.WithLabelValues(kind).Inc()
		}
		if isDeletion {
			m.log.Info("account deletion applied", "did", did.String())
		}
		m.mu.Lock()
		m.accountApplied = receipt.Cursor
		m.mu.Unlock()
	}
	m.mu.Lock()
	applied := m.accountApplied
	m.mu.Unlock()
	if received > applied {
		m.apply.Lock()
		_, err := sink.Apply(ctx, noEvents, []archive.Mutation{{Key: []byte(accountAppliedKey), Value: []byte(strconv.FormatUint(received, 10))}})
		m.apply.Unlock()
		if err != nil {
			return err
		}
		m.mu.Lock()
		m.accountApplied = received
		m.mu.Unlock()
	}
	m.mu.Lock()
	client, cause := m.accountClient, m.accountErrorCause
	pendingRecovery := m.accountRecovery.GapAt != ""
	if client != nil && client.Stats().LiveConnected && m.accountRecovery.GapAt == "" {
		m.accountError = ""
		m.accountErrorCause = nil
		cause = nil
	}
	m.mu.Unlock()
	if pendingRecovery && retryableSourceFailure(cause) {
		return nil // accepted receipts must drain before the pending status sweep
	}
	return cause
}
