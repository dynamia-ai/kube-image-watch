package tracker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/dynamia-ai/kube-image-watch/internal/config"
	"github.com/dynamia-ai/kube-image-watch/internal/kube"
	"github.com/dynamia-ai/kube-image-watch/internal/matcher"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
	"github.com/dynamia-ai/kube-image-watch/internal/notify"
	"github.com/dynamia-ai/kube-image-watch/internal/state"
)

var retryBackoffSchedule = []time.Duration{
	5 * time.Second,
	15 * time.Second,
	30 * time.Second,
	60 * time.Second,
	300 * time.Second,
}

const stateRetrySaveInterval = 30 * time.Second

// WorkloadSource abstracts kube.Watcher for deterministic coordinator testing.
type WorkloadSource interface {
	StartAndSync(ctx context.Context) error
	EnableLiveUpdates()
	ListMatchedWorkloads(observedAt time.Time) []model.WorkloadSnapshot
	HasRawWorkload(key model.WorkloadKey) bool
	MatchWorkloadRule(key model.WorkloadKey) (matcher.MatchedRule, bool)
	Updates() <-chan kube.WorkloadUpdateEvent
	HealthSnapshot(now time.Time) kube.HealthSnapshot
}

type workloadBaselineMem struct {
	key         model.WorkloadKey
	displayName string
	uid         string
	containers  map[model.ContainerKey]*model.ContainerBaseline
}

func (wb *workloadBaselineMem) toPersisted() model.WorkloadBaseline {
	ctrs := make([]model.ContainerBaseline, 0, len(wb.containers))
	for _, cb := range wb.containers {
		ctrs = append(ctrs, model.ContainerBaseline{
			Name:                cb.Name,
			IsInit:              cb.IsInit,
			SpecImage:           cb.SpecImage,
			LastKnownDigests:    slices.Clone(cb.LastKnownDigests),
			AwaitingFirstDigest: cb.AwaitingFirstDigest,
		})
	}
	model.SortContainerBaselines(ctrs)
	return model.WorkloadBaseline{
		Key:         wb.key,
		DisplayName: wb.displayName,
		UID:         wb.uid,
		Containers:  ctrs,
	}
}

type inFlightTarget struct {
	workload     model.WorkloadKey
	hasContainer bool
	container    model.ContainerKey
}

type pageSendResult struct {
	page model.ChangePage
	err  error
}

type startupSummaryResult struct {
	err error
}

// Options configures a Coordinator instance.
type Options struct {
	ClusterIdentity    model.ClusterIdentity
	TargetsFingerprint string
	TrackerCfg         config.TrackerConfig
	MaxPagesPerFlush   int
	Matcher            *matcher.Matcher
	Source             WorkloadSource
	Notifier           notify.Notifier
	StateStore         state.Store
	Clock              model.Clock
	Logger             *slog.Logger
}

// Coordinator implements the single-goroutine state machine, startup barrier, per-page baseline commit,
// and decoupled asynchronous notification dispatch.
type Coordinator struct {
	clusterIdentity    model.ClusterIdentity
	targetsFingerprint string
	trackerCfg         config.TrackerConfig
	maxPagesPerFlush   int
	matcher            *matcher.Matcher
	source             WorkloadSource
	notifier           notify.Notifier
	stateStore         state.Store
	clock              model.Clock
	logger             *slog.Logger

	observed             map[model.WorkloadKey]model.WorkloadSnapshot
	notified             map[model.WorkloadKey]*workloadBaselineMem
	absentSince          map[model.WorkloadKey]time.Time
	batchSeq             uint64
	activeBatchID        string
	firstDirtyAt         time.Time
	debounceTimer        model.Timer
	retryTimer           model.Timer
	stateSaveTimer       model.Timer
	stateDirty           bool
	inFlight             bool
	inFlightTargets      map[inFlightTarget]struct{}
	flushQueue           []model.ChangePage
	pendingUncertainPage *model.ChangePage
	retryAttempt         int
	permanentConfigErr   bool

	pageResultCh    chan pageSendResult
	summaryResultCh chan startupSummaryResult
	syncReqCh       chan chan struct{}

	idleNotifyMu sync.Mutex
	idleNotifyCh chan struct{}

	snapMu          sync.RWMutex
	bootstrapped    bool
	inFlightSnap    bool
	cachedWorkloads []model.WorkloadSnapshot
	notifierHealth  model.NotifierHealth
}

// NewCoordinator constructs a Coordinator.
func NewCoordinator(opts Options) (*Coordinator, error) {
	if opts.Source == nil {
		return nil, errors.New("workload source is required")
	}
	if opts.Matcher == nil {
		return nil, errors.New("matcher is required")
	}
	clock := opts.Clock
	if clock == nil {
		clock = model.NewRealClock()
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	store := opts.StateStore
	if store == nil {
		store = state.NewNoopStore()
	}
	maxPages := opts.MaxPagesPerFlush
	if maxPages <= 0 {
		maxPages = 5
	}
	initState := model.NotifierStateOK
	if opts.Notifier == nil {
		initState = model.NotifierStateDisabled
	}

	return &Coordinator{
		clusterIdentity:    opts.ClusterIdentity,
		targetsFingerprint: opts.TargetsFingerprint,
		trackerCfg:         opts.TrackerCfg,
		maxPagesPerFlush:   maxPages,
		matcher:            opts.Matcher,
		source:             opts.Source,
		notifier:           opts.Notifier,
		stateStore:         store,
		clock:              clock,
		logger:             logger,
		observed:           make(map[model.WorkloadKey]model.WorkloadSnapshot),
		notified:           make(map[model.WorkloadKey]*workloadBaselineMem),
		absentSince:        make(map[model.WorkloadKey]time.Time),
		inFlightTargets:    make(map[inFlightTarget]struct{}),
		pageResultCh:       make(chan pageSendResult, 4),
		summaryResultCh:    make(chan startupSummaryResult, 2),
		syncReqCh:          make(chan chan struct{}),
		idleNotifyCh:       make(chan struct{}),
		notifierHealth: model.NotifierHealth{
			State: initState,
		},
	}, nil
}

// Snapshot returns an up-to-date read-only ClusterSnapshot without blocking on notification I/O.
func (c *Coordinator) Snapshot() model.ClusterSnapshot {
	now := c.clock.Now()
	hs := c.source.HealthSnapshot(now)

	c.snapMu.RLock()
	bootstrapped := c.bootstrapped
	workloads := cloneWorkloadSlice(c.cachedWorkloads)
	nh := c.notifierHealth
	c.snapMu.RUnlock()

	syncStatus := hs.SyncStatus
	if !bootstrapped {
		syncStatus = model.SyncStatusSyncing
	}

	return model.ClusterSnapshot{
		ClusterName:       c.clusterIdentity.Name,
		SyncStatus:        syncStatus,
		APIReachable:      hs.APIReachable,
		LastAPIProbeAt:    hs.LastAPIProbeAt,
		LastAPIProbeError: hs.LastAPIProbeError,
		UnhealthyStreams:  hs.UnhealthyStreams,
		GeneratedAt:       now,
		NotifierHealth:    nh,
		Workloads:         workloads,
	}
}

// Bootstrap executes the 4-step startup barrier synchronously before Run processes live events.
func (c *Coordinator) Bootstrap(ctx context.Context) error {
	// Step 1: Wait for all required Informer caches to sync, then immediately open live event buffering
	// so no Informer updates occurring during initial snapshot build / state file I/O are dropped.
	if err := c.source.StartAndSync(ctx); err != nil {
		return err
	}
	c.source.EnableLiveUpdates()

	// Step 2: Build complete initial observed snapshot.
	initialList := c.source.ListMatchedWorkloads(c.clock.Now())
	for _, w := range initialList {
		c.observed[w.Key] = w
	}

	// Step 3: Cold-start baseline creation or persisted state verification & recovery.
	persisted, exists, err := c.stateStore.Load(ctx)
	if err != nil {
		return err
	}
	if !exists {
		for _, w := range initialList {
			c.notified[w.Key] = buildSilentWorkloadBaseline(w)
		}
		c.persistBaseline(ctx)
	} else {
		if err := state.ValidatePersistedIdentity(persisted, c.clusterIdentity); err != nil {
			return err
		}
		c.restoreFromPersisted(ctx, persisted)
	}

	// Step 4: Reconcile initial net diff, publish ready state, and trigger optional startup summary.
	c.reconcile(ctx)
	c.publishSnapshotLocked()

	if c.trackerCfg.NotifyOnStartup && c.notifier != nil {
		snap := c.Snapshot()
		go c.sendStartupSummary(ctx, snap)
	}
	return nil
}

func (c *Coordinator) restoreFromPersisted(ctx context.Context, persisted model.PersistedState) {
	fpChanged := persisted.TargetsFingerprint != c.targetsFingerprint
	dirtyPersist := fpChanged

	for _, wb := range persisted.Workloads {
		wObs, inObserved := c.observed[wb.Key]
		if inObserved {
			mem := &workloadBaselineMem{
				key:         wb.Key,
				displayName: wObs.DisplayName,
				uid:         wb.UID,
				containers:  make(map[model.ContainerKey]*model.ContainerBaseline, len(wb.Containers)),
			}
			// Evaluate the live workload's actual rule (including labelSelector) rather than ignoring labels.
			matchedRule, hasRule := c.source.MatchWorkloadRule(wb.Key)
			for _, cb := range wb.Containers {
				if fpChanged && hasRule && !containerStillSelected(wObs, matchedRule, cb) {
					dirtyPersist = true
					continue
				}
				cbCopy := cb
				cbCopy.LastKnownDigests = slices.Clone(cb.LastKnownDigests)
				mem.containers[cb.Key()] = &cbCopy
			}
			if fpChanged {
				for _, obsCtr := range wObs.Containers {
					if _, ok := mem.containers[obsCtr.Key()]; !ok {
						mem.containers[obsCtr.Key()] = &model.ContainerBaseline{
							Name:                obsCtr.Name,
							IsInit:              obsCtr.IsInit,
							SpecImage:           obsCtr.SpecImage,
							LastKnownDigests:    slices.Clone(obsCtr.TargetDigests),
							AwaitingFirstDigest: len(obsCtr.TargetDigests) == 0,
						}
						dirtyPersist = true
					}
				}
			}
			c.notified[wb.Key] = mem
			continue
		}

		// Workload is absent from observed: distinguish target rule exclusion vs genuine cluster removal.
		if c.source.HasRawWorkload(wb.Key) {
			dirtyPersist = true
			continue
		}
		if _, canMatch := c.matcher.CanMatchKey(wb.Key); !canMatch {
			dirtyPersist = true
			continue
		}
		if !c.trackerCfg.NotifyWorkloadLifecycle {
			dirtyPersist = true
			continue
		}

		mem := &workloadBaselineMem{
			key:         wb.Key,
			displayName: wb.DisplayName,
			uid:         wb.UID,
			containers:  make(map[model.ContainerKey]*model.ContainerBaseline, len(wb.Containers)),
		}
		for _, cb := range wb.Containers {
			cbCopy := cb
			cbCopy.LastKnownDigests = slices.Clone(cb.LastKnownDigests)
			mem.containers[cb.Key()] = &cbCopy
		}
		c.notified[wb.Key] = mem
	}

	if fpChanged {
		for _, wObs := range c.observed {
			if _, exists := c.notified[wObs.Key]; !exists {
				c.notified[wObs.Key] = buildSilentWorkloadBaseline(wObs)
				dirtyPersist = true
			}
		}
	}

	if dirtyPersist {
		c.persistBaseline(ctx)
	}
}

// Run executes the single-goroutine coordinator event loop until ctx is cancelled.
func (c *Coordinator) Run(ctx context.Context) error {
	defer c.stopAllTimers()

	for {
		var debounceCh <-chan time.Time
		if c.debounceTimer != nil {
			debounceCh = c.debounceTimer.C()
		}
		var retryCh <-chan time.Time
		if c.retryTimer != nil {
			retryCh = c.retryTimer.C()
		}
		var stateSaveCh <-chan time.Time
		if c.stateSaveTimer != nil {
			stateSaveCh = c.stateSaveTimer.C()
		}

		select {
		case <-ctx.Done():
			return nil

		case ev, ok := <-c.source.Updates():
			if !ok {
				return nil
			}
			c.handleObservedBurst(ctx, ev)
			c.publishSnapshotLocked()

		case res := <-c.pageResultCh:
			c.handlePageSendResult(ctx, res)
			c.publishSnapshotLocked()
			if !c.inFlight {
				c.broadcastIdleChange()
			}

		case sumRes := <-c.summaryResultCh:
			c.handleStartupSummaryResult(sumRes)
			c.publishSnapshotLocked()

		case <-debounceCh:
			c.debounceTimer = nil
			c.onFlushTimer(ctx)
			c.publishSnapshotLocked()

		case <-retryCh:
			c.retryTimer = nil
			c.onFlushTimer(ctx)
			c.publishSnapshotLocked()

		case <-stateSaveCh:
			c.stateSaveTimer = nil
			if c.stateDirty {
				c.persistBaseline(ctx)
				c.publishSnapshotLocked()
			}

		case ack := <-c.syncReqCh:
			for c.tryStepPending(ctx) {
			}
			c.publishSnapshotLocked()
			if !c.inFlight {
				c.broadcastIdleChange()
			}
			close(ack)
		}
	}
}

func (c *Coordinator) handleObservedBurst(ctx context.Context, first kube.WorkloadUpdateEvent) {
	c.applyObservedEvent(first)
	for {
		select {
		case ev, ok := <-c.source.Updates():
			if !ok {
				c.reconcile(ctx)
				return
			}
			c.applyObservedEvent(ev)
		default:
			c.reconcile(ctx)
			return
		}
	}
}

func (c *Coordinator) tryStepPending(ctx context.Context) bool {
	select {
	case ev, ok := <-c.source.Updates():
		if ok {
			c.handleObservedBurst(ctx, ev)
			return true
		}
	default:
	}

	select {
	case res := <-c.pageResultCh:
		c.handlePageSendResult(ctx, res)
		return true
	default:
	}

	select {
	case sumRes := <-c.summaryResultCh:
		c.handleStartupSummaryResult(sumRes)
		return true
	default:
	}

	if c.debounceTimer != nil {
		select {
		case <-c.debounceTimer.C():
			c.debounceTimer = nil
			c.onFlushTimer(ctx)
			return true
		default:
		}
	}

	if c.retryTimer != nil {
		select {
		case <-c.retryTimer.C():
			c.retryTimer = nil
			c.onFlushTimer(ctx)
			return true
		default:
		}
	}

	if c.stateSaveTimer != nil {
		select {
		case <-c.stateSaveTimer.C():
			c.stateSaveTimer = nil
			if c.stateDirty {
				c.persistBaseline(ctx)
			}
			return true
		default:
		}
	}

	return false
}

// Sync blocks until all currently queued updates, timer triggers, and page results are processed by Run.
func (c *Coordinator) Sync(ctx context.Context) error {
	ack := make(chan struct{})
	select {
	case <-ctx.Done():
		return ctx.Err()
	case c.syncReqCh <- ack:
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ack:
		return nil
	}
}

// WaitIdle blocks until all pending coordinator inputs are processed AND no background page send is in flight.
func (c *Coordinator) WaitIdle(ctx context.Context) error {
	for {
		c.idleNotifyMu.Lock()
		waitCh := c.idleNotifyCh
		c.idleNotifyMu.Unlock()

		if err := c.Sync(ctx); err != nil {
			return err
		}

		c.snapMu.RLock()
		busy := c.inFlightSnap
		c.snapMu.RUnlock()
		if !busy {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-waitCh:
		}
	}
}

func (c *Coordinator) broadcastIdleChange() {
	c.idleNotifyMu.Lock()
	close(c.idleNotifyCh)
	c.idleNotifyCh = make(chan struct{})
	c.idleNotifyMu.Unlock()
}

func (c *Coordinator) applyObservedEvent(ev kube.WorkloadUpdateEvent) {
	if ev.Exists && ev.Snapshot != nil {
		c.observed[ev.Key] = *ev.Snapshot
		delete(c.absentSince, ev.Key)
		return
	}
	delete(c.observed, ev.Key)
	if _, tracked := c.notified[ev.Key]; tracked {
		if _, hasAbsent := c.absentSince[ev.Key]; !hasAbsent {
			c.absentSince[ev.Key] = c.clock.Now()
		}
	}
}

func (c *Coordinator) stopAllTimers() {
	if c.debounceTimer != nil {
		c.debounceTimer.Stop()
		c.debounceTimer = nil
	}
	if c.retryTimer != nil {
		c.retryTimer.Stop()
		c.retryTimer = nil
	}
	if c.stateSaveTimer != nil {
		c.stateSaveTimer.Stop()
		c.stateSaveTimer = nil
	}
}

func (c *Coordinator) sendStartupSummary(ctx context.Context, snap model.ClusterSnapshot) {
	var lastErr error
	for attempt := range 4 {
		if attempt > 0 {
			timer := c.clock.NewTimer(retryBackoffSchedule[min(attempt-1, len(retryBackoffSchedule)-1)])
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C():
			}
		}
		err := c.notifier.SendSnapshot(ctx, snap)
		if err == nil {
			c.summaryResultCh <- startupSummaryResult{err: nil}
			return
		}
		lastErr = err
		if notify.ClassifyError(err) == notify.DeliveryPermanentConfig {
			break
		}
	}
	c.summaryResultCh <- startupSummaryResult{err: fmt.Errorf("startup summary delivery failed: %w", lastErr)}
}

func (c *Coordinator) handleStartupSummaryResult(res startupSummaryResult) {
	if res.err == nil {
		c.snapMu.Lock()
		c.notifierHealth.LastSuccessAt = c.clock.Now()
		c.snapMu.Unlock()
		return
	}
	c.logger.Error("failed to send startup snapshot summary", "error", res.err)
	if notify.ClassifyError(res.err) == notify.DeliveryPermanentConfig {
		c.permanentConfigErr = true
		c.snapMu.Lock()
		c.notifierHealth.State = model.NotifierStateConfigError
		c.notifierHealth.LastError = res.err.Error()
		c.snapMu.Unlock()
	}
}

func (c *Coordinator) publishSnapshotLocked() {
	workloads := make([]model.WorkloadSnapshot, 0, len(c.observed))
	for _, w := range c.observed {
		workloads = append(workloads, cloneWorkloadSnapshot(w))
	}
	model.SortWorkloads(workloads)

	pendingCount := c.computePendingChangeCount()

	c.snapMu.Lock()
	c.bootstrapped = true
	c.inFlightSnap = c.inFlight
	c.cachedWorkloads = workloads
	c.notifierHealth.PendingChanges = pendingCount
	c.snapMu.Unlock()
}
