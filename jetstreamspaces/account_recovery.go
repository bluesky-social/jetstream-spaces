package jetstreamspaces

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atclient"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/jetstream-spaces/jetstream"
	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
)

const accountLiveKey = "source/account/liveCursor"
const accountRecoveryKey = "source/account/recovery"
const accountReplayGapKey = "source/account/replayGapAt"

type accountRecoveryState struct {
	GapAt string `json:"gapAt,omitempty"`
	After string `json:"after,omitempty"`
}

func (m *Manager) loadAccountRecovery() error {
	m.accountReplayCursor = m.accountReceived
	if value, exists, err := m.state.Get([]byte(accountLiveKey)); err != nil {
		return err
	} else if exists {
		cursor, err := strconv.ParseUint(string(value), 10, 64)
		if err != nil {
			return err
		}
		m.accountReplayCursor = cursor
	}
	if value, exists, err := m.state.Get([]byte(accountRecoveryKey)); err != nil {
		return err
	} else if exists {
		if err := json.Unmarshal(value, &m.accountRecovery); err != nil {
			return err
		}
	}
	if value, exists, err := m.state.Get([]byte(accountReplayGapKey)); err != nil {
		return err
	} else if exists {
		if _, err := time.Parse(time.RFC3339Nano, string(value)); err != nil {
			return err
		}
		m.replayGapAt = string(value)
	}
	// A live-tip capture with no event has no replayable coordinate. Neither a
	// completed sweep nor partial progress covers the next process's downtime.
	if m.accountReplayCursor == 0 && m.replayGapAt != "" {
		m.accountRecovery = accountRecoveryState{GapAt: m.replayGapAt}
		value, err := json.Marshal(m.accountRecovery)
		if err != nil {
			return err
		}
		if err := m.state.Journal([]archive.Mutation{{Key: []byte(accountRecoveryKey), Value: value}}); err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) beginAccountRecovery() (retErr error) {
	defer func() {
		if retErr == nil && m.metrics != nil {
			m.metrics.AccountRecoveryStartedTotal.Inc()
		}
	}()
	m.admission.Lock()
	defer m.admission.Unlock()
	recovery := accountRecoveryState{GapAt: time.Now().UTC().Format(time.RFC3339Nano)}
	value, err := json.Marshal(recovery)
	if err != nil {
		return err
	}
	if err := m.state.Journal([]archive.Mutation{
		{Key: []byte(accountRecoveryKey), Value: value},
		{Key: []byte(accountReplayGapKey), Value: []byte(recovery.GapAt)},
		{Key: []byte(accountLiveKey), Value: []byte("0")},
	}); err != nil {
		return err
	}
	m.mu.Lock()
	m.accountReplayCursor = 0
	m.accountRecovery = recovery
	m.replayGapAt = recovery.GapAt
	m.accountError = "public account replay gap: current status reconciliation pending"
	m.accountErrorCause = sourceFailure(errors.New(m.accountError))
	m.mu.Unlock()
	m.log.Warn(fmt.Sprintf("public account replay gap replayGapAt=%s; capturing live before retained-author reconciliation", recovery.GapAt), "replay_gap_at", recovery.GapAt)
	m.signal()
	return nil
}

func (m *Manager) currentAccountStatus(ctx context.Context, did syntax.DID) (account jetstream.Account, retErr error) {
	start := time.Now()
	defer func() {
		if m.metrics == nil {
			return
		}
		result := "success"
		if retErr != nil {
			result = "error"
		}
		m.metrics.AccountStatusChecksTotal.WithLabelValues(result).Inc()
		m.metrics.AccountStatusCheckDuration.Observe(time.Since(start).Seconds())
	}()
	account = jetstream.Account{DID: did.String()}
	if err := m.refreshDID(ctx, did); err != nil {
		return account, sourceFailure(err)
	}
	ident, err := m.opts.Directory.LookupDID(ctx, did)
	if errors.Is(err, identity.ErrDIDNotFound) {
		account.Status = "deleted"
		return account, nil
	}
	if err != nil {
		return account, sourceFailure(fmt.Errorf("resolving retained account current DID: %w", err))
	}
	host := ident.PDSEndpoint()
	if host == "" {
		return account, sourceFailure(errors.New("current DID has no PDS to reconcile account status"))
	}
	client := atclient.NewAPIClient(host)
	client.Client = DefaultHTTPClient(m.opts.AllowLoopback)
	status, err := atproto.SyncGetRepoStatus(ctx, client, did.String())
	if err != nil {
		return account, sourceFailure(fmt.Errorf("checking current PDS account status: %w", err))
	}
	if status.Did != did.String() {
		return account, sourceFailure(errors.New("current PDS returned another DID's status"))
	}
	account.Active = status.Active
	if status.Status != nil {
		account.Status = *status.Status
	}
	return account, nil
}

func (m *Manager) sweepAccounts(ctx context.Context, sink *archive.Sink) (retErr error) {
	start := time.Now()
	defer func() {
		result := "success"
		if retErr != nil {
			result = "error"
		}
		if m.metrics != nil {
			m.metrics.AccountRecoverySweepsTotal.WithLabelValues(result).Inc()
			m.metrics.AccountRecoveryDurationSeconds.Observe(time.Since(start).Seconds())
		}
		switch {
		case retErr == nil:
			m.log.Debug("account recovery sweep complete", "duration", time.Since(start))
		case retryableSourceFailure(retErr):
			m.log.Debug("account recovery sweep retry", "duration", time.Since(start), "err", retErr)
		default:
			m.log.Error("account recovery sweep failed", "duration", time.Since(start), "err", retErr)
		}
	}()
	m.mu.Lock()
	recovery := m.accountRecovery
	connected := m.accountClient != nil && m.accountClient.Stats().LiveConnected
	m.mu.Unlock()
	if recovery.GapAt == "" {
		return nil
	}
	if !connected {
		return sourceFailure(errors.New("account recovery is waiting for fresh live capture"))
	}
	authors, err := m.state.RetainedAuthors()
	if err != nil {
		return err
	}
	for _, raw := range authors {
		// The durable author index is ordered by its encoded DID, not raw DID.
		if encoded(raw) <= recovery.After {
			continue
		}
		did, err := syntax.ParseDID(raw)
		if err != nil {
			return err
		}
		m.mu.Lock()
		deleted := m.deletedAccounts[did]
		m.mu.Unlock()
		{
			account := jetstream.Account{DID: raw, Status: "deleted"}
			if !deleted {
				account, err = m.currentAccountStatus(ctx, did)
				if err != nil {
					return err
				}
			}
			m.admission.Lock()
			m.mu.Lock()
			current := m.accountRecovery.GapAt == recovery.GapAt
			m.mu.Unlock()
			if !current {
				m.admission.Unlock()
				return sourceFailure(errors.New("account recovery capture changed during sweep"))
			}
			if !account.Active && account.Status == "deleted" {
				flag := archive.Mutation{Key: []byte("source/deletedAccount/" + encoded(raw)), Value: []byte("1")}
				if err := m.state.Journal([]archive.Mutation{flag}); err != nil {
					m.admission.Unlock()
					return err
				}
				m.mu.Lock()
				m.deletedAccounts[did] = true
				for id := range m.retryAt {
					if id.author == did {
						delete(m.retryAt, id)
					}
				}
				m.mu.Unlock()
			}
			m.admission.Unlock()
			// This is a present observation, not a reconstruction of lost relay
			// history: the payload intentionally has no upstream seq or time.
			object := map[string]any{"did": raw, "active": account.Active}
			if account.Status != "" {
				object["status"] = account.Status
			}
			payload, err := atdata.MarshalCBOR(object)
			if err != nil {
				return err
			}
			value, err := json.Marshal(account)
			if err != nil {
				return err
			}
			status := archive.Mutation{Key: []byte("source/account/status/" + encoded(raw)), Value: value, Delete: !account.Active && account.Status == "deleted"}
			m.apply.Lock()
			_, err = sink.Apply(ctx, events(segment.Event{Kind: segment.KindAccount, DID: raw, WitnessedAt: time.Now().UnixMicro(), Payload: payload}), []archive.Mutation{status})
			m.apply.Unlock()
			if err != nil {
				return err
			}
		}
		// Durable sweep progress must not lead the admitted status row: a crash
		// would otherwise skip this author on restart.
		if err := sink.Flush(ctx); err != nil {
			return err
		}
		recovery.After = encoded(raw)
		if err := m.saveAccountRecovery(recovery, false); err != nil {
			return err
		}
	}
	return m.saveAccountRecovery(recovery, true)
}

func (m *Manager) saveAccountRecovery(recovery accountRecoveryState, complete bool) error {
	m.admission.Lock()
	defer m.admission.Unlock()
	m.mu.Lock()
	current := m.accountRecovery.GapAt == recovery.GapAt
	m.mu.Unlock()
	if !current {
		return sourceFailure(errors.New("account recovery capture changed during sweep"))
	}
	value, err := json.Marshal(recovery)
	if err != nil {
		return err
	}
	if err := m.state.Journal([]archive.Mutation{{Key: []byte(accountRecoveryKey), Value: value, Delete: complete}}); err != nil {
		return err
	}
	if complete {
		recovery = accountRecoveryState{}
	}
	m.mu.Lock()
	m.accountRecovery = recovery
	m.mu.Unlock()
	if complete {
		m.log.Info("account recovery complete")
	}
	return nil
}
