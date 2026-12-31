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
	ListMatchedHelmReleases(observedAt time.Time) []model.HelmReleaseSnapshot
	HasRawWorkload(key model.WorkloadKey) bool
	MatchWorkloadRule(key model.WorkloadKey) (matcher.MatchedRule, bool)
	Updates() <-chan kube.WorkloadUpdateEvent
	HelmUpdates() <-chan kube.HelmReleaseUpdateEvent
	HealthSnapshot(now time.Time) kube.HealthSnapshot
}

type helmBaselineMem struct {
	firstDeployedAt      time.Time
	failureNotified      bool
	key                  model.HelmReleaseKey
	displayName          string
	latestRevision       int
	latestStatus         string
	latestChartName      string
	latestChartVersion   string
	latestAppVersion     string
	deployedRevision     int
	deployedChartName    string
	deployedChartVersion string
	deployedAppVersion   string
	lastFailedRevision   int
}

func (hb *helmBaselineMem) toPersisted() model.HelmReleaseBaseline {
	return model.HelmReleaseBaseline{
		FirstDeployedAt:      hb.firstDeployedAt,
		FailureNotified:      hb.failureNotified,
		Key:                  hb.key,
		DisplayName:          hb.displayName,
		LatestRevision:       hb.latestRevision,
		LatestStatus:         hb.latestStatus,
		LatestChartName:      hb.latestChartName,
		LatestChartVersion:   hb.latestChartVersion,
		LatestAppVersion:     hb.latestAppVersion,
		DeployedRevision:     hb.deployedRevision,
		DeployedChartName:    hb.deployedChartName,
		DeployedChartVersion: hb.deployedChartVersion,
		DeployedAppVersion:   hb.deployedAppVersion,
		LastFailedRevision:   hb.lastFailedRevision,
	}
}

type pendingScaleDown struct {
	model.ScaleToZero
	inferred bool
}

type workloadBaselineMem struct {
	lastScaleGeneration    int64
	lastPositiveGeneration int64
	desiredReplicas        int32
	key                    model.WorkloadKey
	displayName            string
	uid                    string
	containers             map[model.ContainerKey]*model.ContainerBaseline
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
		DesiredReplicas: wb.desiredReplicas,
		Key:             wb.key,
		DisplayName:     wb.displayName,
		UID:             wb.uid,
		Containers:      ctrs,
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
	HelmMatcher        *matcher.HelmMatcher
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
	helmMatcher        *matcher.HelmMatcher
	source             WorkloadSource
	notifier           notify.Notifier
	stateStore         state.Store
	clock              model.Clock
	logger             *slog.Logger

	observed             map[model.WorkloadKey]model.WorkloadSnapshot
	pendingScaleDowns    []pendingScaleDown
	scaleDirty           bool
	notified             map[model.WorkloadKey]*workloadBaselineMem
	absentSince          map[model.WorkloadKey]time.Time
	helmObserved         map[model.HelmReleaseKey]model.HelmReleaseSnapshot
	helmNotified         map[model.HelmReleaseKey]*helmBaselineMem
	helmAbsentSince      map[model.HelmReleaseKey]time.Time
	batchSeq             uint64
	activeBatchID        string
	firstDirtyAt         time.Time
	debounceTimer        model.Timer
	retryTimer           model.Timer
	stateSaveTimer       model.Timer
	stateDirty           bool
	inFlight             bool
	inFlightPlan         model.CommitPlan
	inFlightTargets      map[inFlightTarget]struct{}
	inFlightHelmTargets  map[model.HelmReleaseKey]struct{}
	flushQueue           []model.ChangePage
	pendingUncertainPage *model.ChangePage
	retryAttempt         int
	permanentConfigErr   bool

	pageResultCh    chan pageSendResult
	summaryResultCh chan startupSummaryResult
	syncReqCh       chan chan struct{}

	idleNotifyMu sync.Mutex
	idleNotifyCh chan struct{}

	snapMu             sync.RWMutex
	bootstrapped       bool
	inFlightSnap       bool
	cachedWorkloads    []model.WorkloadSnapshot
	cachedHelmReleases []model.HelmReleaseSnapshot
	notifierHealth     model.NotifierHealth
}

// NewCoordinator constructs a Coordinator.
func NewCoordinator(opts Options) (*Coordinator, error) {
	if opts.Source == nil {
		return nil, errors.New("workload source is required")
	}
	if opts.Matcher == nil && opts.HelmMatcher == nil {
		return nil, errors.New("matcher or helmMatcher is required")
	}
	targetMatcher := opts.Matcher
	if targetMatcher == nil {
		var err error
		targetMatcher, err = matcher.New(nil)
		if err != nil {
			return nil, err
		}
	}
	helmMatcher := opts.HelmMatcher
	if helmMatcher == nil {
		var err error
		helmMatcher, err = matcher.NewHelmMatcher(nil)
		if err != nil {
			return nil, err
		}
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
		clusterIdentity:     opts.ClusterIdentity,
		targetsFingerprint:  opts.TargetsFingerprint,
		trackerCfg:          opts.TrackerCfg,
		maxPagesPerFlush:    maxPages,
		matcher:             targetMatcher,
		helmMatcher:         helmMatcher,
		source:              opts.Source,
		notifier:            opts.Notifier,
		stateStore:          store,
		clock:               clock,
		logger:              logger,
		observed:            make(map[model.WorkloadKey]model.WorkloadSnapshot),
		notified:            make(map[model.WorkloadKey]*workloadBaselineMem),
		absentSince:         make(map[model.WorkloadKey]time.Time),
		helmObserved:        make(map[model.HelmReleaseKey]model.HelmReleaseSnapshot),
		helmNotified:        make(map[model.HelmReleaseKey]*helmBaselineMem),
		helmAbsentSince:     make(map[model.HelmReleaseKey]time.Time),
		inFlightTargets:     make(map[inFlightTarget]struct{}),
		inFlightHelmTargets: make(map[model.HelmReleaseKey]struct{}),
		pageResultCh:        make(chan pageSendResult, 4),
		summaryResultCh:     make(chan startupSummaryResult, 2),
		syncReqCh:           make(chan chan struct{}),
		idleNotifyCh:        make(chan struct{}),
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
	helmReleases := slices.Clone(c.cachedHelmReleases)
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
		HelmReleases:      helmReleases,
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
	now := c.clock.Now()
	initialList := c.source.ListMatchedWorkloads(now)
	for _, w := range initialList {
		c.observed[w.Key] = w
	}
	initialHelm := c.source.ListMatchedHelmReleases(now)
	for _, hr := range initialHelm {
		c.helmObserved[hr.Key] = hr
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
		for _, hr := range initialHelm {
			if helmSettled(hr) {
				c.helmNotified[hr.Key] = buildSilentHelmBaseline(hr)
			}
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
	for _, scale := range persisted.PendingScaleDowns {
		if _, matched := c.observed[scale.Key]; !matched && fpChanged {
			if _, possible := c.matcher.CanMatchKey(scale.Key); !possible || c.source.HasRawWorkload(scale.Key) {
				continue
			}
		}
		c.pendingScaleDowns = append(c.pendingScaleDowns, pendingScaleDown{ScaleToZero: scale})
	}

	for _, wb := range persisted.Workloads {
		wObs, inObserved := c.observed[wb.Key]
		if inObserved {
			c.restoreReplicaTransition(wb, wObs)
			mem := &workloadBaselineMem{
				desiredReplicas: wb.DesiredReplicas,
				key:             wb.Key,
				displayName:     wObs.DisplayName,
				uid:             wb.UID,
				containers:      make(map[model.ContainerKey]*model.ContainerBaseline, len(wb.Containers)),
			}
			if wb.UID == wObs.UID && wObs.DesiredReplicas > 0 {
				mem.lastPositiveGeneration = wObs.Generation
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
			desiredReplicas: wb.DesiredReplicas,
			key:             wb.Key,
			displayName:     wb.DisplayName,
			uid:             wb.UID,
			containers:      make(map[model.ContainerKey]*model.ContainerBaseline, len(wb.Containers)),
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

	for _, hb := range persisted.HelmReleases {
		if _, canMatch := c.helmMatcher.Match(hb.Key); !canMatch {
			dirtyPersist = true
			continue
		}
		mem := helmBaselineFromPersisted(hb)
		if hObs, inObserved := c.helmObserved[hb.Key]; inObserved {
			if mem.replacedBy(hObs, true) {
				if !c.trackerCfg.NotifyHelmLifecycleEnabled() {
					dirtyPersist = true
					continue
				}
				c.helmAbsentSince[hb.Key] = c.clock.Now()
			}
			mem.displayName = hObs.DisplayName
		} else if !c.trackerCfg.NotifyHelmLifecycleEnabled() {
			dirtyPersist = true
			continue
		}
		c.helmNotified[hb.Key] = mem
	}

	if fpChanged && persisted.HelmTargets != nil {
		rules := make([]config.HelmTargetRule, 0, len(persisted.HelmTargets))
		for _, sel := range persisted.HelmTargets {
			rules = append(rules, config.HelmTargetRule{
				Namespace: sel.Namespace, Releases: sel.Releases, ExcludeReleases: sel.ExcludeReleases,
			})
		}
		previous, err := matcher.NewHelmMatcher(rules)
		if err != nil {
			c.logger.Warn("invalid previous Helm selection", "error", err)
		} else {
			for _, hObs := range c.helmObserved {
				if !helmSettled(hObs) {
					continue
				}
				_, baselined := c.helmNotified[hObs.Key]
				_, previouslyMatched := previous.Match(hObs.Key)
				if !baselined && !previouslyMatched {
					c.helmNotified[hObs.Key] = buildSilentHelmBaseline(hObs)
				}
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

	// Reconcile buffered callbacks before a ready debounce timer can page inferred events.
	if !c.drainInitialUpdates(ctx) {
		return nil
	}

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
			c.applyObservedEvent(ev)
			c.drainObservedBurst(ctx)
			c.publishSnapshotLocked()

		case hev, ok := <-c.source.HelmUpdates():
			if !ok {
				return nil
			}
			c.applyHelmObservedEvent(hev)
			c.drainObservedBurst(ctx)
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

func (c *Coordinator) drainInitialUpdates(ctx context.Context) bool {
	updated := false
	for {
		select {
		case <-ctx.Done():
			return false
		case ev, ok := <-c.source.Updates():
			if !ok {
				return false
			}
			c.applyObservedEvent(ev)
		case hev, ok := <-c.source.HelmUpdates():
			if !ok {
				return false
			}
			c.applyHelmObservedEvent(hev)
		default:
			if updated {
				c.reconcile(ctx)
				c.publishSnapshotLocked()
			}
			return true
		}
		updated = true
	}
}

func (c *Coordinator) drainObservedBurst(ctx context.Context) {
	for {
		select {
		case ev, ok := <-c.source.Updates():
			if !ok {
				c.reconcile(ctx)
				return
			}
			c.applyObservedEvent(ev)
		case hev, ok := <-c.source.HelmUpdates():
			if !ok {
				c.reconcile(ctx)
				return
			}
			c.applyHelmObservedEvent(hev)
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
			c.applyObservedEvent(ev)
			c.drainObservedBurst(ctx)
			return true
		}
	default:
	}

	select {
	case hev, ok := <-c.source.HelmUpdates():
		if ok {
			c.applyHelmObservedEvent(hev)
			c.drainObservedBurst(ctx)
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
	if ev.ScaleToZero != nil {
		c.recordScaleToZero(*ev.ScaleToZero, false)
	}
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

func (c *Coordinator) restoreReplicaTransition(wb model.WorkloadBaseline, next model.WorkloadSnapshot) {
	if wb.DesiredReplicas <= 0 || next.DesiredReplicas != 0 || wb.UID != next.UID ||
		!isScaleToZeroKind(next.Key.Kind) {
		return
	}
	c.recordScaleToZero(model.ScaleToZero{
		Key: next.Key, UID: next.UID, Generation: next.Generation,
		DisplayName: next.DisplayName, PreviousReplicas: wb.DesiredReplicas,
	}, true)
}

func scaleGenerationCoveredByInferred(callbackGen, inferredGen int64) bool {
	if callbackGen > 0 && inferredGen > 0 {
		return callbackGen <= inferredGen
	}
	return callbackGen == 0 && inferredGen == 0
}

func (c *Coordinator) recordScaleToZero(scale model.ScaleToZero, inferred bool) {
	if c.notifier == nil {
		return
	}
	// The startup snapshot and buffered informer update can cover the same generation.
	if wb := c.notified[scale.Key]; wb != nil && wb.uid == scale.UID && scale.Generation > 0 && scale.Generation <= wb.lastScaleGeneration {
		return
	}
	latest, inferredIdx := -1, -1
	for i, pending := range c.pendingScaleDowns {
		if pending.Key != scale.Key {
			continue
		}
		if pending.UID == scale.UID && pending.Generation == scale.Generation {
			if pending.inferred && !inferred && !c.isScaleDownLocked(pending.ScaleToZero) {
				scale.EarlierCount = pending.EarlierCount
				c.pendingScaleDowns[i] = pendingScaleDown{ScaleToZero: scale}
				c.scaleDirty = true
			}
			return
		}
		// An exact duplicate later in the queue takes priority over this candidate.
		if !inferred && inferredIdx < 0 && pending.inferred && pending.UID == scale.UID &&
			scaleGenerationCoveredByInferred(scale.Generation, pending.Generation) {
			inferredIdx = i
		}
		latest = i
	}
	if inferredIdx >= 0 {
		pending := c.pendingScaleDowns[inferredIdx]
		if !c.isScaleDownLocked(pending.ScaleToZero) {
			scale.EarlierCount = pending.EarlierCount
			c.pendingScaleDowns[inferredIdx] = pendingScaleDown{ScaleToZero: scale}
			c.scaleDirty = true
		}
		return
	}
	// During an outage retain the latest transition and count earlier ones.
	// A page already handed to the notifier must remain independently committable.
	if latest >= 0 && c.canCombineScaleDown(c.pendingScaleDowns[latest].ScaleToZero) {
		scale.EarlierCount = c.pendingScaleDowns[latest].EarlierCount + 1
		c.pendingScaleDowns[latest] = pendingScaleDown{ScaleToZero: scale, inferred: inferred}
		c.scaleDirty = true
		return
	}
	c.pendingScaleDowns = append(c.pendingScaleDowns, pendingScaleDown{ScaleToZero: scale, inferred: inferred})
	c.scaleDirty = true
}

func (c *Coordinator) canCombineScaleDown(pending model.ScaleToZero) bool {
	if c.retryAttempt == 0 && !c.permanentConfigErr {
		return false
	}
	return !c.isScaleDownLocked(pending)
}

func (c *Coordinator) isScaleDownLocked(pending model.ScaleToZero) bool {
	if slices.ContainsFunc(c.inFlightPlan.Entries, pending.Matches) {
		return true
	}
	for _, page := range c.flushQueue {
		if slices.ContainsFunc(page.CommitPlan.Entries, pending.Matches) {
			return true
		}
	}
	return c.pendingUncertainPage != nil && slices.ContainsFunc(c.pendingUncertainPage.CommitPlan.Entries, pending.Matches)
}

func (c *Coordinator) applyHelmObservedEvent(ev kube.HelmReleaseUpdateEvent) {
	if ev.Rescan != nil {
		present := make(map[model.HelmReleaseKey]struct{}, len(ev.Rescan.Releases))
		for _, snap := range ev.Rescan.Releases {
			present[snap.Key] = struct{}{}
			c.observeHelmRelease(snap)
		}
		for key := range c.helmObserved {
			if _, exists := present[key]; key.Namespace == ev.Rescan.Namespace && !exists {
				c.markHelmReleaseAbsent(key)
			}
		}
		return
	}
	if ev.Exists && ev.Snapshot != nil {
		c.observeHelmRelease(*ev.Snapshot)
		return
	}
	c.markHelmReleaseAbsent(ev.Key)
}

func (c *Coordinator) observeHelmRelease(snap model.HelmReleaseSnapshot) {
	c.helmObserved[snap.Key] = snap
	if absentAt, absent := c.helmAbsentSince[snap.Key]; absent {
		baseline, tracked := c.helmNotified[snap.Key]
		expired := !c.trackerCfg.NotifyHelmLifecycleEnabled() && c.clock.Now().Sub(absentAt) >= c.trackerCfg.DebounceWindow
		if !tracked || (!expired && !baseline.replacedBy(snap, true) && snap.LatestRevision > 0) {
			delete(c.helmAbsentSince, snap.Key)
		}
	}
}

func (c *Coordinator) markHelmReleaseAbsent(key model.HelmReleaseKey) {
	delete(c.helmObserved, key)
	if _, tracked := c.helmNotified[key]; tracked {
		if _, hasAbsent := c.helmAbsentSince[key]; !hasAbsent {
			c.helmAbsentSince[key] = c.clock.Now()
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

	var helmReleases []model.HelmReleaseSnapshot
	if len(c.helmObserved) > 0 {
		helmReleases = make([]model.HelmReleaseSnapshot, 0, len(c.helmObserved))
		for _, hr := range c.helmObserved {
			helmReleases = append(helmReleases, hr)
		}
		model.SortHelmReleases(helmReleases)
	}

	pendingCount := c.computePendingChangeCount()

	c.snapMu.Lock()
	c.bootstrapped = true
	c.inFlightSnap = c.inFlight
	c.cachedWorkloads = workloads
	c.cachedHelmReleases = helmReleases
	c.notifierHealth.PendingChanges = pendingCount
	c.snapMu.Unlock()
}
