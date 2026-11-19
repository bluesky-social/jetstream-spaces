package jetstreamspaces

import (
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/prometheus/client_golang/prometheus"
)

const metricsNamespace = "jetstream_spaces"

var (
	metricsFastBuckets = prometheus.ExponentialBuckets(0.001, 2, 16) // 1ms .. ~33s
	metricsSlowBuckets = prometheus.ExponentialBuckets(0.05, 2, 16)  // 50ms .. ~27m
)

const (
	phaseStarting            = "starting"
	phaseDiscoveryIncomplete = "discovery-incomplete"
	phaseBootstrap           = "bootstrap"
	phaseBootstrapIncomplete = "bootstrap-incomplete"
	phaseCatchup             = "catchup"
	phaseCatchupIncomplete   = "catchup-incomplete"
	phaseSteady              = "steady"
	phaseDegraded            = "degraded"
)

// sourcePhases is the bounded set of phase strings the manager can enter.
// The phase gauge emits one series per value so alerts can select a phase
// without a string->number mapping in every dashboard query.
var sourcePhases = []string{
	phaseStarting,
	phaseDiscoveryIncomplete,
	phaseBootstrap,
	phaseBootstrapIncomplete,
	phaseCatchup,
	phaseCatchupIncomplete,
	phaseSteady,
	phaseDegraded,
}

// Metrics owns the Prometheus collectors for the Spaces source. A nil
// *Metrics is valid: every helper is a no-op so tests and embedders can run
// without registering anything.
//
// Cardinality invariant: every label value is a closed enum owned by this
// package. Never label by space, DID, repo, host, or grant ID. Histograms
// multiply their label sets by bucket count, so keep label sets small.
type Metrics struct {
	// Catalogue and manager state.
	CatalogueRefreshTotal         *prometheus.CounterVec
	CatalogueChangesTotal         *prometheus.CounterVec
	CatalogueRefreshDuration      prometheus.Histogram
	CatalogueLastRefreshTimestamp prometheus.Gauge

	// Authorization and worker lifecycle.
	AuthorizationAttemptsTotal   *prometheus.CounterVec
	AuthorizationFailuresTotal   *prometheus.CounterVec
	AuthorizationDurationSeconds prometheus.Histogram
	ProviderRequestsTotal        *prometheus.CounterVec
	ProviderRequestDuration      prometheus.Histogram
	CredentialExchangesTotal     *prometheus.CounterVec
	CredentialExchangeDuration   prometheus.Histogram
	CredentialRejectionsTotal    prometheus.Counter
	NotificationRegistrations    *prometheus.CounterVec
	NotificationRegistrationTime prometheus.Histogram

	// Receiver and HTTP surface.
	HTTPRequestsTotal          *prometheus.CounterVec
	HTTPRequestDurationSeconds *prometheus.HistogramVec
	NotificationsTotal         *prometheus.CounterVec
	ReceiptsTotal              *prometheus.CounterVec
	ReceiptDurationSeconds     prometheus.Histogram
	ReceiptBatchesTotal        prometheus.Counter
	ReceiptBatchSize           prometheus.Histogram
	HintsEnqueuedTotal         prometheus.Counter
	HintsDrainedTotal          prometheus.Counter
	SpaceDeletionsTotal        prometheus.Counter
	SpaceWithdrawalsTotal      prometheus.Counter
	RepoRemovalsTotal          *prometheus.CounterVec

	// Public account stream.
	AccountEventsReceivedTotal     prometheus.Counter
	AccountEventsAppliedTotal      *prometheus.CounterVec
	AccountReceiptsDroppedTotal    *prometheus.CounterVec
	AccountReconnectsTotal         prometheus.Counter
	AccountRecoveryStartedTotal    prometheus.Counter
	AccountRecoverySweepsTotal     *prometheus.CounterVec
	AccountRecoveryDurationSeconds prometheus.Histogram
	AccountStatusChecksTotal       *prometheus.CounterVec
	AccountStatusCheckDuration     prometheus.Histogram
	AccountDeletionsTotal          prometheus.Counter
	AccountErrorsTotal             *prometheus.CounterVec
	AccountDrainDurationSeconds    prometheus.Histogram
	AccountLastEventTimestamp      prometheus.Gauge

	// Repository sync.
	RepoRefreshesTotal       *prometheus.CounterVec
	RepoRefreshDuration      *prometheus.HistogramVec
	RepoSnapshotsTotal       *prometheus.CounterVec
	RepoOplogPagesTotal      prometheus.Counter
	RepoOplogRecordsTotal    prometheus.Counter
	RepoSnapshotRecordsTotal prometheus.Counter
	RepoPublishedEventsTotal *prometheus.CounterVec
	InventoryRunsTotal       *prometheus.CounterVec
	InventoryDuration        *prometheus.HistogramVec
	InventoryPagesTotal      prometheus.Counter
	InventoryReposTotal      prometheus.Counter

	// Scheduler and permits.
	MaintenanceTotal       *prometheus.CounterVec
	MaintenanceDuration    prometheus.Histogram
	AcquisitionWaitSeconds prometheus.Histogram
	PermitWaitSeconds      *prometheus.HistogramVec
	ReconcileTotal         *prometheus.CounterVec
	ReconcileDuration      prometheus.Histogram
}

// newMetrics registers every source collector against reg. Construct once per
// process; the manager state gauges close over m and are scrape-time fresh.
func newMetrics(reg prometheus.Registerer, m *Manager) *Metrics {
	metrics := &Metrics{
		CatalogueRefreshTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "catalogue_refresh_total",
			Help: "App catalogue fetch attempts by result.",
		}, []string{"result"}),
		CatalogueChangesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "catalogue_changes_total",
			Help: "Successful catalogue refreshes that did or did not change the selected set.",
		}, []string{"result"}),
		CatalogueRefreshDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "catalogue_refresh_duration_seconds",
			Help: "Wall-clock seconds spent fetching the app catalogue.", Buckets: metricsSlowBuckets,
		}),
		CatalogueLastRefreshTimestamp: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: metricsNamespace, Name: "catalogue_last_refresh_timestamp_seconds",
			Help: "Unix timestamp of the last successful app catalogue refresh.",
		}),

		AuthorizationAttemptsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "authorization_attempts_total",
			Help: "Space credential acquisition attempts by result.",
		}, []string{"result"}),
		AuthorizationFailuresTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "authorization_failures_total",
			Help: "Failed credential acquisitions by terminal authorization state.",
		}, []string{"state"}),
		AuthorizationDurationSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "authorization_duration_seconds",
			Help: "Wall-clock seconds to obtain and publish one space credential.", Buckets: metricsSlowBuckets,
		}),
		ProviderRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "authorization_provider_requests_total",
			Help: "Host-app authorization provider calls by normalized state.",
		}, []string{"state"}),
		ProviderRequestDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "authorization_provider_request_duration_seconds",
			Help: "Wall-clock seconds spent asking the host app for authorization.", Buckets: metricsSlowBuckets,
		}),
		CredentialExchangesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "credential_exchanges_total",
			Help: "Space authority credential exchanges by result.",
		}, []string{"result"}),
		CredentialExchangeDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "credential_exchange_duration_seconds",
			Help: "Wall-clock seconds spent exchanging a grant at the space authority.", Buckets: metricsSlowBuckets,
		}),
		CredentialRejectionsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "credential_rejections_total",
			Help: "Published credentials rejected by a space authority and retired.",
		}),
		NotificationRegistrations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "notification_registrations_total",
			Help: "Notification registration attempts at space authorities by result.",
		}, []string{"result"}),
		NotificationRegistrationTime: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "notification_registration_duration_seconds",
			Help: "Wall-clock seconds spent authorizing space sync and registering notifications.", Buckets: metricsSlowBuckets,
		}),

		HTTPRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "http_requests_total",
			Help: "Requests to the private receiver routes by endpoint and status code.",
		}, []string{"endpoint", "code"}),
		HTTPRequestDurationSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "http_request_duration_seconds",
			Help: "Private receiver route latency by endpoint and status code.", Buckets: metricsFastBuckets,
		}, []string{"endpoint", "code"}),
		NotificationsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "notifications_total",
			Help: "Signed notification requests by endpoint and result.",
		}, []string{"endpoint", "result"}),
		ReceiptsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "receipts_total",
			Help: "Durable notification receipts by kind and result.",
		}, []string{"kind", "result"}),
		ReceiptDurationSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "receipt_duration_seconds",
			Help: "Wall-clock seconds from notification receipt to durable admission.", Buckets: metricsSlowBuckets,
		}),
		ReceiptBatchesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "receipt_batches_total",
			Help: "Receipt batches committed as one journal write.",
		}),
		ReceiptBatchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "receipt_batch_size",
			Help: "Receipts committed per journal batch.", Buckets: prometheus.ExponentialBuckets(1, 2, 10),
		}),
		HintsEnqueuedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "hints_enqueued_total",
			Help: "Signed space-available hints durably enqueued.",
		}),
		HintsDrainedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "hints_drained_total",
			Help: "Space-available hints retired after enrollment or absence from a complete app catalogue.",
		}),
		SpaceDeletionsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "space_deletions_total",
			Help: "Authenticated space deletions applied to the archive.",
		}),
		SpaceWithdrawalsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "space_withdrawals_total",
			Help: "Catalogue withdrawals that retired every repo in a space.",
		}),
		RepoRemovalsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "repo_removals_total",
			Help: "Repo withdrawals published to the archive by cause.",
		}, []string{"cause"}),

		AccountEventsReceivedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "account_events_received_total",
			Help: "Public account events received from the upstream Jetstream.",
		}),
		AccountEventsAppliedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "account_events_applied_total",
			Help: "Public account events published to the archive by kind.",
		}, []string{"kind"}),
		AccountReceiptsDroppedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "account_receipts_dropped_total",
			Help: "Account receipts retired without publishing an event by reason.",
		}, []string{"reason"}),
		AccountReconnectsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "account_reconnects_total",
			Help: "Public account stream connection attempts after the first.",
		}),
		AccountRecoveryStartedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "account_recovery_started_total",
			Help: "Public account replay-gap recovery sweeps started.",
		}),
		AccountRecoverySweepsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "account_recovery_sweeps_total",
			Help: "Account replay-gap sweep attempts by result.",
		}, []string{"result"}),
		AccountRecoveryDurationSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "account_recovery_sweep_duration_seconds",
			Help: "Wall-clock seconds spent in one account replay-gap sweep.", Buckets: metricsSlowBuckets,
		}),
		AccountStatusChecksTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "account_status_checks_total",
			Help: "Current-PDS account status checks by result.",
		}, []string{"result"}),
		AccountStatusCheckDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "account_status_check_duration_seconds",
			Help: "Wall-clock seconds spent checking a current PDS account status.", Buckets: metricsSlowBuckets,
		}),
		AccountDeletionsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "account_deletions_total",
			Help: "Confirmed public account deletions applied to the archive.",
		}),
		AccountErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "account_errors_total",
			Help: "Public account stream errors by failure class.",
		}, []string{"kind"}),
		AccountDrainDurationSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "account_drain_duration_seconds",
			Help: "Wall-clock seconds spent draining account receipts.", Buckets: metricsSlowBuckets,
		}),
		AccountLastEventTimestamp: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: metricsNamespace, Name: "account_last_event_timestamp_seconds",
			Help: "Unix timestamp of the newest public account event received.",
		}),

		RepoRefreshesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "repo_refreshes_total",
			Help: "Repo refresh attempts by method and result.",
		}, []string{"kind", "result"}),
		RepoRefreshDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "repo_refresh_duration_seconds",
			Help: "Wall-clock seconds spent refreshing one repo, by method.", Buckets: metricsSlowBuckets,
		}, []string{"kind"}),
		RepoSnapshotsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "repo_snapshots_total",
			Help: "Full repo snapshots started by reason.",
		}, []string{"reason"}),
		RepoOplogPagesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "repo_oplog_pages_total",
			Help: "Oplog pages fetched from space authorities.",
		}),
		RepoOplogRecordsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "repo_oplog_records_total",
			Help: "Oplog operations fetched from space authorities.",
		}),
		RepoSnapshotRecordsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "repo_snapshot_records_total",
			Help: "Records read from verified full repo snapshots.",
		}),
		RepoPublishedEventsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "repo_published_events_total",
			Help: "Archive events emitted from repo refreshes by event kind.",
		}, []string{"kind"}),
		InventoryRunsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "inventory_runs_total",
			Help: "Space repo inventory passes by completeness and result.",
		}, []string{"full", "result"}),
		InventoryDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "inventory_duration_seconds",
			Help: "Wall-clock seconds spent inventorying one space, by completeness.", Buckets: metricsSlowBuckets,
		}, []string{"full"}),
		InventoryPagesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "inventory_pages_total",
			Help: "Repo inventory pages fetched from space authorities.",
		}),
		InventoryReposTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "inventory_repos_total",
			Help: "Repo entries returned by space authority inventories.",
		}),

		MaintenanceTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "maintenance_total",
			Help: "Scheduled per-space maintenance passes by result.",
		}, []string{"result"}),
		MaintenanceDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "maintenance_duration_seconds",
			Help: "Wall-clock seconds spent in one scheduled per-space maintenance pass.", Buckets: metricsSlowBuckets,
		}),
		AcquisitionWaitSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "acquisition_wait_seconds",
			Help: "Wall-clock seconds blocked by the credential acquisition rate limit.", Buckets: metricsFastBuckets,
		}),
		PermitWaitSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "permit_wait_seconds",
			Help: "Wall-clock seconds blocked waiting for an operation permit, by scope.", Buckets: metricsFastBuckets,
		}, []string{"scope"}),
		ReconcileTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "reconcile_total",
			Help: "Catalogue reconciliation passes by result.",
		}, []string{"result"}),
		ReconcileDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metricsNamespace, Name: "reconcile_duration_seconds",
			Help: "Wall-clock seconds spent in one catalogue reconciliation.", Buckets: metricsSlowBuckets,
		}),
	}

	reg.MustRegister(
		metrics.CatalogueRefreshTotal, metrics.CatalogueChangesTotal, metrics.CatalogueRefreshDuration, metrics.CatalogueLastRefreshTimestamp,
		metrics.AuthorizationAttemptsTotal, metrics.AuthorizationFailuresTotal, metrics.AuthorizationDurationSeconds,
		metrics.ProviderRequestsTotal, metrics.ProviderRequestDuration, metrics.CredentialExchangesTotal,
		metrics.CredentialExchangeDuration, metrics.CredentialRejectionsTotal, metrics.NotificationRegistrations,
		metrics.NotificationRegistrationTime,
		metrics.HTTPRequestsTotal, metrics.HTTPRequestDurationSeconds, metrics.NotificationsTotal,
		metrics.ReceiptsTotal, metrics.ReceiptDurationSeconds, metrics.ReceiptBatchesTotal, metrics.ReceiptBatchSize,
		metrics.HintsEnqueuedTotal, metrics.HintsDrainedTotal, metrics.SpaceDeletionsTotal,
		metrics.SpaceWithdrawalsTotal, metrics.RepoRemovalsTotal,
		metrics.AccountEventsReceivedTotal, metrics.AccountEventsAppliedTotal, metrics.AccountReceiptsDroppedTotal,
		metrics.AccountReconnectsTotal, metrics.AccountRecoveryStartedTotal, metrics.AccountRecoverySweepsTotal,
		metrics.AccountRecoveryDurationSeconds, metrics.AccountStatusChecksTotal, metrics.AccountStatusCheckDuration,
		metrics.AccountDeletionsTotal, metrics.AccountErrorsTotal, metrics.AccountDrainDurationSeconds,
		metrics.AccountLastEventTimestamp,
		metrics.RepoRefreshesTotal, metrics.RepoRefreshDuration, metrics.RepoSnapshotsTotal,
		metrics.RepoOplogPagesTotal, metrics.RepoOplogRecordsTotal, metrics.RepoSnapshotRecordsTotal,
		metrics.RepoPublishedEventsTotal, metrics.InventoryRunsTotal, metrics.InventoryDuration,
		metrics.InventoryPagesTotal, metrics.InventoryReposTotal,
		metrics.MaintenanceTotal, metrics.MaintenanceDuration, metrics.AcquisitionWaitSeconds, metrics.PermitWaitSeconds,
		metrics.ReconcileTotal, metrics.ReconcileDuration,
	)

	reg.MustRegister(
		// Phase is a bounded label set, emitted as one gauge series per value.
		sourcePhaseCollector{m: m, desc: prometheus.NewDesc(
			prometheus.BuildFQName(metricsNamespace, "", "phase"),
			"1 when the Spaces source is in this phase.",
			[]string{"phase"}, nil,
		)},
		newManagerGauge("catalogue_spaces", "Spaces currently selected by the app catalogue.", func() float64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			return float64(len(m.catalogue.spaces))
		}),
		newManagerGauge("known_spaces", "Spaces known from the current or a previous catalogue.", func() float64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			return float64(len(m.knownSpaces))
		}),
		newManagerGauge("completed_spaces", "Selected spaces whose initial coverage is complete.", func() float64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			count := 0
			for ref := range m.completed {
				if _, selected := m.catalogue.spaces[ref]; selected {
					count++
				}
			}
			return float64(count)
		}),
		newManagerGauge("workers", "Live per-space workers.", func() float64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			return float64(len(m.workers))
		}),
		newManagerGauge("source_errors", "Spaces with a current source error.", func() float64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			return float64(len(m.errors))
		}),
		newManagerGauge("retry_queue", "Spaces waiting for a scheduled retry.", func() float64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			return float64(len(m.retryAt))
		}),
		newManagerGauge("pending_hints", "Space-available hints waiting to be enrolled.", func() float64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			return float64(len(m.pendingHints))
		}),
		newManagerGauge("pending_space_deletions", "Authenticated space deletions waiting to be applied.", func() float64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			return float64(len(m.pendingSpaceDeletions))
		}),
		newManagerGauge("deleted_spaces", "Spaces with an authenticated deletion.", func() float64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			return float64(len(m.deletedSpaces))
		}),
		newManagerGauge("deleted_accounts", "Authors with a confirmed public account deletion.", func() float64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			return float64(len(m.deletedAccounts))
		}),
		newManagerGauge("active_credentials", "Workers holding an unexpired space credential.", func() float64 {
			return m.countWorkers(func(w *worker, now time.Time) bool {
				return w.registered.space != nil && now.Before(w.registered.expiresAt)
			})
		}),
		newManagerGauge("active_notify_registrations", "Workers holding an unexpired notification registration.", func() float64 {
			return m.countWorkers(func(w *worker, now time.Time) bool {
				return w.registered.notifyExpiresAt.After(now)
			})
		}),
		newManagerGauge("receipt_queue", "Notification receipts waiting for batch admission.", func() float64 {
			m.receiptMu.Lock()
			defer m.receiptMu.Unlock()
			return float64(len(m.receiptQueue))
		}),
		newManagerGauge("account_stages", "Repos with an in-flight first-snapshot stage.", func() float64 {
			m.admission.Lock()
			defer m.admission.Unlock()
			return float64(len(m.accountStages))
		}),
		newManagerGauge("account_received_cursor", "Durable public account receive cursor.", func() float64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			return float64(m.accountReceived)
		}),
		newManagerGauge("account_applied_cursor", "Durable public account applied cursor.", func() float64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			return float64(m.accountApplied)
		}),
		newManagerGauge("account_receive_lag_events", "Received minus applied public account cursor.", func() float64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			if m.accountReceived <= m.accountApplied {
				return 0
			}
			return float64(m.accountReceived - m.accountApplied)
		}),
		newManagerGauge("account_connected", "1 when the public account stream reports a live connection.", func() float64 {
			m.mu.Lock()
			client := m.accountClient
			m.mu.Unlock()
			if client != nil && client.Stats().LiveConnected {
				return 1
			}
			return 0
		}),
		newManagerGauge("account_recovery_active", "1 while a public account replay gap is being reconciled.", func() float64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			if m.accountRecovery.GapAt != "" {
				return 1
			}
			return 0
		}),
		newManagerGauge("scheduled_spaces", "Spaces currently scheduled for maintenance.", func() float64 {
			m.mu.Lock()
			s := m.scheduler
			m.mu.Unlock()
			return float64(s.len())
		}),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Namespace: metricsNamespace, Name: "repo_head_writes_total",
			Help: "Repo heads durably published to the archive.",
		}, func() float64 { return float64(m.headWrites.Load()) }),
	)
	return metrics
}

func newManagerGauge(name, help string, f func() float64) prometheus.Collector {
	return prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: metricsNamespace, Name: name, Help: help}, f)
}

func (m *Manager) countWorkers(match func(*worker, time.Time) bool) float64 {
	now := time.Now()
	m.mu.Lock()
	workers := slices.Collect(maps.Values(m.workers))
	m.mu.Unlock()
	count := 0
	for _, w := range workers {
		w.mu.Lock()
		if match(w, now) {
			count++
		}
		w.mu.Unlock()
	}
	return float64(count)
}

func metricResult(err error) string {
	if err != nil {
		return "failure"
	}
	return "success"
}

func (m *Metrics) observeCatalogueRefresh(start time.Time, err error) {
	if m == nil {
		return
	}
	result := "ok"
	if err != nil {
		result = "error"
	}
	m.CatalogueRefreshTotal.WithLabelValues(result).Inc()
	m.CatalogueRefreshDuration.Observe(time.Since(start).Seconds())
	if err == nil {
		m.CatalogueLastRefreshTimestamp.SetToCurrentTime()
	}
}

type sourcePhaseCollector struct {
	m    *Manager
	desc *prometheus.Desc
}

func (c sourcePhaseCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.desc }

func (c sourcePhaseCollector) Collect(ch chan<- prometheus.Metric) {
	c.m.mu.Lock()
	phase := c.m.phase
	c.m.mu.Unlock()
	known := false
	for _, candidate := range sourcePhases {
		if candidate == phase {
			known = true
		}
		value := 0.0
		if candidate == phase {
			value = 1
		}
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, value, candidate)
	}
	if !known {
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, 1, "unknown")
	}
}

func (m *Metrics) observeAuthorization(start time.Time, err error) {
	if m == nil {
		return
	}
	if err != nil {
		m.AuthorizationFailuresTotal.WithLabelValues(authorizationFailureState(err)).Inc()
	}
	m.AuthorizationAttemptsTotal.WithLabelValues(metricResult(err)).Inc()
	m.AuthorizationDurationSeconds.Observe(time.Since(start).Seconds())
}

func authorizationFailureState(err error) string {
	if failure, ok := errors.AsType[*AuthorizationError](err); ok {
		switch failure.State {
		case authStateAppNotAuthorized, authStateAttestationInvalid, authStateAuthorityRefused, authStateAuthorityUnavailable,
			authStateCredentialInvalid, authStateCredentialRejected, authStateDelegationInvalid,
			authStateNoEligibleGrant, authStateNotAuthorized, authStateProviderInvalidResponse, authStateProviderUnavailable,
			authStateSpaceDeleted, authStateSpaceNotManaged, authStateSpaceNotFound, authStateInsufficientScope, authStateUserNotAuthorized:
			return failure.State
		default:
			return "other"
		}
	}
	if isLocalFailure(err) {
		return "localFailure"
	}
	return "upstreamFailure"
}

func (m *Metrics) observeProvider(state string, start time.Time) {
	if m == nil {
		return
	}
	if state == "" {
		state = "ok"
	}
	m.ProviderRequestsTotal.WithLabelValues(state).Inc()
	m.ProviderRequestDuration.Observe(time.Since(start).Seconds())
}

func (m *Metrics) observeCredentialExchange(start time.Time, err error) {
	if m == nil {
		return
	}
	m.CredentialExchangesTotal.WithLabelValues(metricResult(err)).Inc()
	m.CredentialExchangeDuration.Observe(time.Since(start).Seconds())
}

func (m *Metrics) observeNotificationRegistration(start time.Time, err error) {
	if m == nil {
		return
	}
	m.NotificationRegistrations.WithLabelValues(metricResult(err)).Inc()
	m.NotificationRegistrationTime.Observe(time.Since(start).Seconds())
}

func (m *Metrics) observeRepoRefresh(kind string, start time.Time, err error) {
	if m == nil {
		return
	}
	m.RepoRefreshesTotal.WithLabelValues(kind, metricResult(err)).Inc()
	m.RepoRefreshDuration.WithLabelValues(kind).Observe(time.Since(start).Seconds())
}

func (m *Metrics) observeInventory(full bool, start time.Time, err error) {
	if m == nil {
		return
	}
	mode := "incremental"
	if full {
		mode = "full"
	}
	m.InventoryRunsTotal.WithLabelValues(mode, metricResult(err)).Inc()
	m.InventoryDuration.WithLabelValues(mode).Observe(time.Since(start).Seconds())
}

func (m *Metrics) observeMaintenance(start time.Time, err error) {
	if m == nil {
		return
	}
	m.MaintenanceTotal.WithLabelValues(metricResult(err)).Inc()
	m.MaintenanceDuration.Observe(time.Since(start).Seconds())
}

func (m *Metrics) observeReconcile(start time.Time, err error) {
	if m == nil {
		return
	}
	m.ReconcileTotal.WithLabelValues(metricResult(err)).Inc()
	m.ReconcileDuration.Observe(time.Since(start).Seconds())
}

func (m *Metrics) observeReceipt(kind string, err error) {
	if m == nil {
		return
	}
	result := "accepted"
	switch {
	case errors.Is(err, archive.ErrDeletedScope):
		result = "ignored"
	case err != nil:
		result = "error"
	}
	m.ReceiptsTotal.WithLabelValues(kind, result).Inc()
}

func (m *Metrics) observeReceiptDuration(start time.Time) {
	if m != nil {
		m.ReceiptDurationSeconds.Observe(time.Since(start).Seconds())
	}
}

// observeReceiptBatch records one journal write containing size receipts.
// The deletion path commits each receipt separately, so callers report the
// actual commit size rather than the outer notification batch.
func (m *Metrics) observeReceiptBatch(size int) {
	if m != nil && size > 0 {
		m.ReceiptBatchesTotal.Inc()
		m.ReceiptBatchSize.Observe(float64(size))
	}
}

func (m *Metrics) repoSnapshot(reason string) {
	if m != nil {
		m.RepoSnapshotsTotal.WithLabelValues(reason).Inc()
	}
}

func (m *Metrics) repoSnapshotRecords(n int) {
	if m != nil {
		m.RepoSnapshotRecordsTotal.Add(float64(n))
	}
}

func (m *Metrics) repoOplogPage(operations int) {
	if m != nil {
		m.RepoOplogPagesTotal.Inc()
		m.RepoOplogRecordsTotal.Add(float64(operations))
	}
}

func (m *Metrics) inventoryPage(repos int) {
	if m != nil {
		m.InventoryPagesTotal.Inc()
		m.InventoryReposTotal.Add(float64(repos))
	}
}

func (m *Metrics) credentialRejected() {
	if m != nil {
		m.CredentialRejectionsTotal.Inc()
	}
}

func (m *Metrics) spaceWithdrawal() {
	if m != nil {
		m.SpaceWithdrawalsTotal.Inc()
	}
}

func (m *Metrics) repoRemoval(cause string) {
	if m != nil {
		m.RepoRemovalsTotal.WithLabelValues(cause).Inc()
	}
}

func (m *Metrics) observeAcquisitionWait(start time.Time) {
	if m != nil {
		m.AcquisitionWaitSeconds.Observe(time.Since(start).Seconds())
	}
}

func (m *Metrics) observePermitWait(scope string, start time.Time) {
	if m != nil {
		m.PermitWaitSeconds.WithLabelValues(scope).Observe(time.Since(start).Seconds())
	}
}

func receiptKind(receipt sourceReceipt) string {
	if receipt.Deleted {
		return "spaceDeleted"
	}
	return "write"
}

func segmentKindLabel(kind segment.Kind) string {
	switch kind {
	case segment.KindCreate:
		return "create"
	case segment.KindUpdate:
		return "update"
	case segment.KindDelete:
		return "delete"
	case segment.KindAccount:
		return "account"
	case segment.KindSync:
		return "sync"
	case segment.KindCreateResync:
		return "resync"
	case segment.KindScope:
		return "scope"
	default:
		return "other"
	}
}

// instrument wraps one private receiver route with latency/status metrics and
// request logging. These handlers do not stream or upgrade, so the wrapper
// only needs the standard ResponseWriter surface.
func (m *Manager) instrument(pattern string, handler http.Handler) http.Handler {
	endpoint := strings.TrimPrefix(pattern, "/xrpc/")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		recorder := &metricsStatusRecorder{ResponseWriter: w, status: http.StatusOK}
		handler.ServeHTTP(recorder, r)
		code := strconv.Itoa(recorder.status)
		method := metricsMethodLabel(r.Method)
		if m.metrics != nil {
			m.metrics.HTTPRequestsTotal.WithLabelValues(endpoint, code).Inc()
			m.metrics.HTTPRequestDurationSeconds.WithLabelValues(endpoint, code).Observe(time.Since(start).Seconds())
			if strings.Contains(endpoint, "notify") || strings.Contains(endpoint, "confirmRegistration") {
				result := "accepted"
				if recorder.status >= http.StatusMultipleChoices {
					result = "rejected"
				}
				m.metrics.NotificationsTotal.WithLabelValues(endpoint, result).Inc()
			}
		}
		level, message := slog.LevelDebug, "receiver request"
		if recorder.status >= http.StatusInternalServerError {
			level, message = slog.LevelWarn, "receiver request failed"
		}
		m.log.Log(r.Context(), level, message,
			"endpoint", endpoint,
			"method", method,
			"code", recorder.status,
			"duration", time.Since(start),
		)
	})
}

func metricsMethodLabel(method string) string {
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead, http.MethodOptions:
		return method
	default:
		return "other"
	}
}

type metricsStatusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (r *metricsStatusRecorder) WriteHeader(code int) {
	if r.wroteHeader {
		return
	}
	r.status = code
	r.wroteHeader = true
	r.ResponseWriter.WriteHeader(code)
}

func (r *metricsStatusRecorder) Write(data []byte) (int, error) {
	if !r.wroteHeader {
		r.wroteHeader = true
	}
	return r.ResponseWriter.Write(data)
}

func (r *metricsStatusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
