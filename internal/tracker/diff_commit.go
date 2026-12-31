package tracker

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/dynamia-ai/kube-image-watch/internal/config"
	"github.com/dynamia-ai/kube-image-watch/internal/matcher"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
	"github.com/dynamia-ai/kube-image-watch/internal/notify"
)

func (c *Coordinator) reconcile(ctx context.Context) {
	if c.applySilentTransitions() {
		c.persistBaseline(ctx)
	}

	if c.notifier == nil || c.permanentConfigErr {
		c.cancelFlushSchedule()
		return
	}
	if c.inFlight {
		return
	}
	if c.pendingUncertainPage != nil {
		// Sticky uncertain page MUST keep its retry timer regardless of observed rollback.
		if c.retryTimer == nil {
			c.armRetryTimer(backoffForAttempt(max(1, c.retryAttempt)))
		}
		return
	}

	diff := c.computeDiffBatch()
	if len(diff.Items) == 0 {
		c.cancelFlushSchedule()
		c.activeBatchID = ""
		c.retryAttempt = 0
		c.snapMu.Lock()
		if c.notifierHealth.State == model.NotifierStateRetrying {
			c.notifierHealth.State = model.NotifierStateOK
			c.notifierHealth.LastError = ""
		}
		c.snapMu.Unlock()
		return
	}

	// If already backing off from a definite error, wait for retryTimer rather than bypassing backoff.
	if c.retryTimer != nil {
		return
	}

	now := c.clock.Now()
	if c.firstDirtyAt.IsZero() {
		c.firstDirtyAt = now
	}
	targetAt := now.Add(c.trackerCfg.DebounceWindow)
	maxAt := c.firstDirtyAt.Add(c.trackerCfg.MaxWait)
	if targetAt.After(maxAt) {
		targetAt = maxAt
	}
	delay := max(0, targetAt.Sub(now))
	if c.debounceTimer == nil {
		c.debounceTimer = c.clock.NewTimer(delay)
	} else {
		c.debounceTimer.Reset(delay)
	}
}

func (c *Coordinator) cancelFlushSchedule() {
	if c.debounceTimer != nil {
		c.debounceTimer.Stop()
		c.debounceTimer = nil
	}
	if c.retryTimer != nil {
		c.retryTimer.Stop()
		c.retryTimer = nil
	}
	c.firstDirtyAt = time.Time{}
}

func (c *Coordinator) onFlushTimer(ctx context.Context) {
	if c.inFlight || c.notifier == nil || c.permanentConfigErr {
		return
	}

	// Case 1: Sticky uncertain page locked from a prior post-send timeout or HTTP 5xx.
	if c.pendingUncertainPage != nil {
		page := cloneChangePage(*c.pendingUncertainPage)
		page.RetryCount = c.retryAttempt
		c.dispatchPage(ctx, page)
		return
	}

	// Case 2: Recompute net diff against latest observed state.
	if c.applySilentTransitions() {
		c.persistBaseline(ctx)
	}
	batch := c.computeDiffBatch()
	if len(batch.Items) == 0 {
		c.firstDirtyAt = time.Time{}
		c.activeBatchID = ""
		c.retryAttempt = 0
		c.snapMu.Lock()
		if c.notifierHealth.State == model.NotifierStateRetrying {
			c.notifierHealth.State = model.NotifierStateOK
			c.notifierHealth.LastError = ""
		}
		c.snapMu.Unlock()
		return
	}

	if c.activeBatchID == "" {
		c.batchSeq++
		c.activeBatchID = fmt.Sprintf("chg-%d-%d", c.clock.Now().Unix(), c.batchSeq)
	}
	batch.BatchID = c.activeBatchID

	pages, _, err := c.notifier.BuildChangePages(batch, c.maxPagesPerFlush)
	if err != nil {
		c.logger.Error("failed to paginate change batch", "error", err)
		c.permanentConfigErr = true
		c.snapMu.Lock()
		c.notifierHealth.State = model.NotifierStateConfigError
		c.notifierHealth.LastError = err.Error()
		c.snapMu.Unlock()
		return
	}
	if len(pages) == 0 {
		return
	}
	if c.retryAttempt > 0 {
		pages[0].RetryCount = c.retryAttempt
	}

	c.flushQueue = pages[1:]
	c.dispatchPage(ctx, pages[0])
}

func (c *Coordinator) dispatchPage(ctx context.Context, page model.ChangePage) {
	c.inFlight = true
	c.inFlightPlan = page.CommitPlan
	clear(c.inFlightTargets)
	clear(c.inFlightHelmTargets)
	for _, entry := range page.CommitPlan.Entries {
		if entry.Kind == model.ChangeScaledToZero {
			continue
		}
		if entry.Helm != nil {
			c.inFlightHelmTargets[entry.Helm.Key] = struct{}{}
			continue
		}
		c.inFlightTargets[inFlightTarget{
			workload:     entry.Workload,
			hasContainer: entry.HasContainer,
			container:    entry.Container,
		}] = struct{}{}
	}

	notifierImpl := c.notifier
	go func() {
		err := notifierImpl.SendChangePage(ctx, page)
		select {
		case c.pageResultCh <- pageSendResult{page: page, err: err}:
		case <-ctx.Done():
		}
	}()
}

func (c *Coordinator) handlePageSendResult(ctx context.Context, res pageSendResult) {
	c.inFlight = false
	c.inFlightPlan = model.CommitPlan{}
	clear(c.inFlightTargets)
	clear(c.inFlightHelmTargets)

	outcome := notify.ClassifyError(res.err)
	switch outcome {
	case notify.DeliverySuccess:
		c.applyCommitPlan(res.page.CommitPlan)
		c.persistBaseline(ctx)
		c.pendingUncertainPage = nil
		c.retryAttempt = 0

		c.snapMu.Lock()
		c.notifierHealth.State = model.NotifierStateOK
		c.notifierHealth.LastSuccessAt = c.clock.Now()
		c.notifierHealth.LastError = ""
		c.snapMu.Unlock()

		// Continue remaining pages in this flush round (up to maxChangePagesPerFlush).
		if len(c.flushQueue) > 0 {
			nextPage := c.flushQueue[0]
			c.flushQueue = c.flushQueue[1:]
			c.dispatchPage(ctx, nextPage)
			return
		}

		// Current flush round completed.
		c.activeBatchID = ""
		c.firstDirtyAt = time.Time{}
		c.reconcile(ctx)

	case notify.DeliveryRetryableUncertain:
		c.flushQueue = nil
		if c.pendingUncertainPage == nil {
			locked := cloneChangePage(res.page)
			c.pendingUncertainPage = &locked
		}
		c.retryAttempt++
		c.recordRetryableFailure(res.err)
		c.armRetryTimer(backoffForAttempt(c.retryAttempt))

	case notify.DeliveryRetryableDefinite:
		c.flushQueue = nil
		// Sticky rule: if a page is ALREADY locked as pendingUncertainPage, keep it locked!
		c.retryAttempt++
		c.recordRetryableFailure(res.err)
		c.armRetryTimer(backoffForAttempt(c.retryAttempt))

	case notify.DeliveryPermanentConfig:
		c.flushQueue = nil
		c.pendingUncertainPage = nil
		c.permanentConfigErr = true
		c.cancelFlushSchedule()
		c.logger.Error("permanent notification configuration/format error; stopping automatic retries", "error", res.err)
		c.snapMu.Lock()
		c.notifierHealth.State = model.NotifierStateConfigError
		c.notifierHealth.LastError = res.err.Error()
		c.snapMu.Unlock()
	}
}

func (c *Coordinator) recordRetryableFailure(err error) {
	c.logger.Warn("notification page delivery failed; scheduling retry",
		"attempt", c.retryAttempt,
		"uncertainLocked", c.pendingUncertainPage != nil,
		"error", err,
	)
	c.snapMu.Lock()
	c.notifierHealth.State = model.NotifierStateRetrying
	c.notifierHealth.LastError = err.Error()
	c.snapMu.Unlock()
}

func (c *Coordinator) armRetryTimer(d time.Duration) {
	if c.debounceTimer != nil {
		c.debounceTimer.Stop()
		c.debounceTimer = nil
	}
	if c.retryTimer == nil {
		c.retryTimer = c.clock.NewTimer(d)
	} else {
		c.retryTimer.Reset(d)
	}
}

func backoffForAttempt(attempt int) time.Duration {
	if attempt <= 1 {
		return retryBackoffSchedule[0]
	}
	idx := min(attempt-1, len(retryBackoffSchedule)-1)
	return retryBackoffSchedule[idx]
}

func (c *Coordinator) isTargetLockedInFlight(wk model.WorkloadKey, ck model.ContainerKey) bool {
	if !c.inFlight && c.pendingUncertainPage == nil {
		return false
	}
	if c.inFlight {
		if _, wholeWorkload := c.inFlightTargets[inFlightTarget{workload: wk, hasContainer: false}]; wholeWorkload {
			return true
		}
		if _, specific := c.inFlightTargets[inFlightTarget{workload: wk, hasContainer: true, container: ck}]; specific {
			return true
		}
	}
	if c.pendingUncertainPage != nil {
		for _, entry := range c.pendingUncertainPage.CommitPlan.Entries {
			if entry.Kind != model.ChangeScaledToZero && entry.Helm == nil && entry.Workload == wk && (!entry.HasContainer || entry.Container == ck) {
				return true
			}
		}
	}
	return false
}

func (c *Coordinator) isHelmLockedInFlight(hk model.HelmReleaseKey) bool {
	if !c.inFlight && c.pendingUncertainPage == nil {
		return false
	}
	if c.inFlight {
		if _, locked := c.inFlightHelmTargets[hk]; locked {
			return true
		}
	}
	if c.pendingUncertainPage != nil {
		for _, entry := range c.pendingUncertainPage.CommitPlan.Entries {
			if entry.Helm != nil && entry.Helm.Key == hk {
				return true
			}
		}
	}
	return false
}

func isScaleToZeroKind(kind model.WorkloadKind) bool {
	return kind == model.KindDeployment || kind == model.KindStatefulSet
}

// Pod and ReplicaSet snapshots may see zero before the workload callback.
// Keep the positive baseline for recovery until the event is saved with it or committed.
func (c *Coordinator) canUpdateDesiredReplicas(wk model.WorkloadKey, wb *workloadBaselineMem, wObs model.WorkloadSnapshot) bool {
	if c.notifier == nil || wb.desiredReplicas <= 0 || wObs.DesiredReplicas > 0 || !isScaleToZeroKind(wk.Kind) {
		return true
	}
	return c.hasDurableScaleToZero(wk, wb, wObs)
}

func (c *Coordinator) hasDurableScaleToZero(wk model.WorkloadKey, wb *workloadBaselineMem, wObs model.WorkloadSnapshot) bool {
	if wb.lastScaleGeneration > wb.lastPositiveGeneration {
		return true
	}
	for _, pending := range c.pendingScaleDowns {
		if pending.Key == wk && pending.UID == wObs.UID &&
			(wb.lastPositiveGeneration == 0 || pending.Generation > wb.lastPositiveGeneration) {
			return true
		}
	}
	return false
}

// applySilentTransitions executes silent UID sync, silent first-digest latch, silent subset narrowing,
// and silent lifecycle updates when notifyWorkloadLifecycle is false.
func (c *Coordinator) applySilentTransitions() bool {
	changed := c.scaleDirty
	c.scaleDirty = false

	// Handle workloads when lifecycle notifications are disabled.
	if !c.trackerCfg.NotifyWorkloadLifecycle {
		for _, wObs := range c.observed {
			if _, exists := c.notified[wObs.Key]; !exists {
				c.notified[wObs.Key] = buildSilentWorkloadBaseline(wObs)
				delete(c.absentSince, wObs.Key)
				changed = true
			}
		}
		now := c.clock.Now()
		for wk := range c.notified {
			if _, inObs := c.observed[wk]; inObs {
				continue
			}
			absentAt, ok := c.absentSince[wk]
			if !ok || now.Sub(absentAt) >= c.trackerCfg.DebounceWindow {
				delete(c.notified, wk)
				delete(c.absentSince, wk)
				changed = true
			}
		}
	}

	for wk, wObs := range c.observed {
		wb, exists := c.notified[wk]
		if !exists {
			continue
		}

		// Generation numbers are local to a UID. Digest baselines survive recreation.
		if wb.uid != wObs.UID {
			wb.lastScaleGeneration = 0
			wb.lastPositiveGeneration = 0
			wb.uid = wObs.UID
			wb.desiredReplicas = wObs.DesiredReplicas
			changed = true
		}
		if wObs.DesiredReplicas > 0 {
			wb.lastPositiveGeneration = max(wb.lastPositiveGeneration, wObs.Generation)
		}
		if wb.desiredReplicas != wObs.DesiredReplicas && c.canUpdateDesiredReplicas(wk, wb, wObs) {
			wb.desiredReplicas = wObs.DesiredReplicas
			changed = true
		}
		if wb.displayName != wObs.DisplayName {
			wb.displayName = wObs.DisplayName
			changed = true
		}

		for _, obsCtr := range wObs.Containers {
			ck := obsCtr.Key()
			if c.isTargetLockedInFlight(wk, ck) {
				continue
			}
			cb, ok := wb.containers[ck]
			if !ok {
				continue
			}
			if cb.SpecImage != obsCtr.SpecImage {
				continue
			}
			if len(obsCtr.TargetDigests) == 0 {
				continue
			}

			// Silent first-digest latch.
			if cb.AwaitingFirstDigest {
				cb.LastKnownDigests = slices.Clone(obsCtr.TargetDigests)
				cb.AwaitingFirstDigest = false
				changed = true
				continue
			}

			// Safe subset narrowing: ONLY when target digest observation is complete.
			if isProperNonEmptySubset(obsCtr.TargetDigests, cb.LastKnownDigests) &&
				model.IsTargetDigestObservationComplete(wObs, obsCtr) {
				cb.LastKnownDigests = slices.Clone(obsCtr.TargetDigests)
				changed = true
			}
		}
	}

	if c.applySilentHelmTransitions() {
		changed = true
	}
	return changed
}

func helmSettled(snap model.HelmReleaseSnapshot) bool {
	return snap.LatestRevision > 0 && snap.PendingStatus != model.HelmStatusUninstalling
}

func (hb *helmBaselineMem) replacedBy(snap model.HelmReleaseSnapshot, checkRevisionReset bool) bool {
	if !hb.firstDeployedAt.IsZero() && !snap.FirstDeployedAt.IsZero() {
		return !hb.firstDeployedAt.Equal(snap.FirstDeployedAt)
	}
	// Older state files did not store the first deployment time. After an
	// absence or a restart, a lower settled revision can identify a new history.
	return checkRevisionReset && helmSettled(snap) &&
		snap.LatestRevision < max(hb.latestRevision, hb.deployedRevision, hb.lastFailedRevision)
}

func (c *Coordinator) applySilentHelmTransitions() bool {
	changed := false
	lifecycle := c.trackerCfg.NotifyHelmLifecycleEnabled()
	if !lifecycle {
		now := c.clock.Now()
		for key, hb := range c.helmNotified {
			if c.isHelmLockedInFlight(key) {
				continue
			}
			snap, observed := c.helmObserved[key]
			absentAt, absent := c.helmAbsentSince[key]
			expired := absent && now.Sub(absentAt) >= c.trackerCfg.DebounceWindow
			if expired || (!observed && !absent) || (observed && hb.replacedBy(snap, absent)) {
				delete(c.helmNotified, key)
				delete(c.helmAbsentSince, key)
				changed = true
			}
		}
	}

	for key, snap := range c.helmObserved {
		if !helmSettled(snap) || c.isHelmLockedInFlight(key) {
			continue
		}
		rule, matched := c.helmMatcher.Match(key)
		if !matched {
			continue
		}
		hb, exists := c.helmNotified[key]
		failed := snap.LatestStatus == model.HelmStatusFailed
		if !exists {
			if !lifecycle && (!failed || !rule.NotifyFailed) {
				c.helmNotified[key] = buildSilentHelmBaseline(snap)
				changed = true
			}
			continue
		}
		_, wasAbsent := c.helmAbsentSince[key]
		if hb.replacedBy(snap, wasAbsent) {
			continue
		}

		if hb.displayName != snap.DisplayName {
			hb.displayName = snap.DisplayName
			changed = true
		}
		if hb.firstDeployedAt.IsZero() && !snap.FirstDeployedAt.IsZero() {
			hb.firstDeployedAt = snap.FirstDeployedAt
			changed = true
		}
		if failed && !rule.NotifyFailed && snap.LatestRevision > hb.lastFailedRevision {
			hb.lastFailedRevision = snap.LatestRevision
			if !hb.failureNotified {
				hb.setLatest(snap)
			}
			changed = true
		}

		if rule.NotifyOn != config.HelmNotifyOnChart || helmUpdateKind(snap, hb, rule.NotifyOn) != "" {
			continue
		}
		if snap.DeployedRevision > 0 {
			changed = hb.setDeployed(snap) || changed
		}
		if !failed && !hb.failureNotified {
			changed = hb.setLatest(snap) || changed
		}
	}

	return changed
}

func (hb *helmBaselineMem) setLatest(snap model.HelmReleaseSnapshot) bool {
	next := helmVersion{snap.LatestRevision, snap.LatestStatus, snap.LatestChartName, snap.LatestChartVersion, snap.LatestAppVersion}
	if hb.latestVersion() == next {
		return false
	}
	hb.latestRevision = next.revision
	hb.latestStatus = next.status
	hb.latestChartName = next.chartName
	hb.latestChartVersion = next.chartVersion
	hb.latestAppVersion = next.appVersion
	return true
}

func (hb *helmBaselineMem) setDeployed(snap model.HelmReleaseSnapshot) bool {
	next := helmVersion{snap.DeployedRevision, model.HelmStatusDeployed, snap.DeployedChartName, snap.DeployedChartVersion, snap.DeployedAppVersion}
	if hb.deployedVersion() == next {
		return false
	}
	hb.deployedRevision = next.revision
	hb.deployedChartName = next.chartName
	hb.deployedChartVersion = next.chartVersion
	hb.deployedAppVersion = next.appVersion
	return true
}

type helmVersion struct {
	revision     int
	status       string
	chartName    string
	chartVersion string
	appVersion   string
}

func (hb *helmBaselineMem) latestVersion() helmVersion {
	return helmVersion{hb.latestRevision, hb.latestStatus, hb.latestChartName, hb.latestChartVersion, hb.latestAppVersion}
}

func (hb *helmBaselineMem) deployedVersion() helmVersion {
	return helmVersion{hb.deployedRevision, model.HelmStatusDeployed, hb.deployedChartName, hb.deployedChartVersion, hb.deployedAppVersion}
}

func (hb *helmBaselineMem) deploymentBaseline() helmVersion {
	if hb.deployedRevision > 0 {
		return hb.deployedVersion()
	}
	return hb.latestVersion()
}

func (hb *helmBaselineMem) recoversWith(snap model.HelmReleaseSnapshot) bool {
	return hb.failureNotified && snap.LatestStatus == model.HelmStatusDeployed &&
		snap.LatestRevision == snap.DeployedRevision && snap.DeployedRevision >= hb.latestRevision
}

func helmUpdateKind(snap model.HelmReleaseSnapshot, hb *helmBaselineMem, mode config.HelmNotifyOn) model.ChangeKind {
	previous := hb.latestVersion()
	revision, chart, version := snap.LatestRevision, snap.LatestChartName, snap.LatestChartVersion
	if snap.DeployedRevision > 0 {
		previous = hb.deploymentBaseline()
		revision, chart, version = snap.DeployedRevision, snap.DeployedChartName, snap.DeployedChartVersion
	} else if snap.LatestStatus == model.HelmStatusFailed {
		return ""
	}

	switch {
	case previous.chartName != chart || previous.chartVersion != version:
		return model.ChangeHelmChartUpdated
	case hb.recoversWith(snap) || (mode == config.HelmNotifyOnRevision && previous.revision != revision):
		return model.ChangeHelmRevisionUpdated
	default:
		return ""
	}
}

func (c *Coordinator) computeDiffBatch() model.ChangeBatch {
	keySet := make(map[model.WorkloadKey]struct{}, len(c.observed)+len(c.notified))
	for k := range c.observed {
		keySet[k] = struct{}{}
	}
	for k := range c.notified {
		keySet[k] = struct{}{}
	}
	allKeys := make([]model.WorkloadKey, 0, len(keySet))
	for k := range keySet {
		allKeys = append(allKeys, k)
	}
	slices.SortFunc(allKeys, func(a, b model.WorkloadKey) int { return a.Compare(b) })

	var items []model.ChangeItem
	for _, scale := range c.pendingScaleDowns {
		var current int32
		if w, ok := c.observed[scale.Key]; ok && w.UID == scale.UID {
			current = w.DesiredReplicas
		}
		items = append(items, model.ChangeItem{
			Kind:              model.ChangeScaledToZero,
			EarlierScaleDowns: scale.EarlierCount,
			Workload: model.WorkloadSummary{
				Key: scale.Key, DisplayName: scale.DisplayName,
				UID: scale.UID, Generation: scale.Generation,
				DesiredReplicas: current,
			},
			OldDesiredReplicas: scale.PreviousReplicas,
		})
	}
	for _, wk := range allKeys {
		wObs, inObs := c.observed[wk]
		wb, inBase := c.notified[wk]

		if inObs && !inBase {
			if !c.trackerCfg.NotifyWorkloadLifecycle {
				continue
			}
			items = append(items, buildWorkloadAddedItems(wObs)...)
			continue
		}

		if !inObs && inBase {
			if !c.trackerCfg.NotifyWorkloadLifecycle {
				continue
			}
			persistedWB := wb.toPersisted()
			items = append(items, model.ChangeItem{
				Workload: model.WorkloadSummary{
					Key:         wb.key,
					DisplayName: wb.displayName,
					UID:         wb.uid,
				},
				Kind:              model.ChangeWorkloadRemoved,
				RemovedContainers: persistedWB.Containers,
			})
			continue
		}

		// Workload exists in both observed and notified: compare containers in deterministic order.
		items = append(items, diffWorkloadContainers(wObs, wb)...)
	}

	items = append(items, c.computeHelmDiffItems()...)

	return model.ChangeBatch{
		ClusterName: c.clusterIdentity.Name,
		GeneratedAt: c.clock.Now(),
		Timezone:    c.trackerCfg.Timezone,
		Items:       items,
	}
}

func (c *Coordinator) computeHelmDiffItems() []model.ChangeItem {
	if len(c.helmObserved) == 0 && len(c.helmNotified) == 0 {
		return nil
	}
	keySet := make(map[model.HelmReleaseKey]struct{}, len(c.helmObserved)+len(c.helmNotified))
	for k := range c.helmObserved {
		keySet[k] = struct{}{}
	}
	for k := range c.helmNotified {
		keySet[k] = struct{}{}
	}
	allKeys := make([]model.HelmReleaseKey, 0, len(keySet))
	for k := range keySet {
		allKeys = append(allKeys, k)
	}
	slices.SortFunc(allKeys, func(a, b model.HelmReleaseKey) int { return a.Compare(b) })

	var items []model.ChangeItem
	for _, hk := range allKeys {
		hObs, inObs := c.helmObserved[hk]
		hb, inBase := c.helmNotified[hk]

		_, wasAbsent := c.helmAbsentSince[hk]
		if inBase && (!inObs || hb.replacedBy(hObs, wasAbsent)) {
			if c.trackerCfg.NotifyHelmLifecycleEnabled() {
				items = append(items, buildHelmRemovedItem(hb))
			}
			continue
		}

		if !inObs || !helmSettled(hObs) {
			continue
		}
		rule, matched := c.helmMatcher.Match(hk)
		if !matched {
			continue
		}
		if !inBase {
			if hObs.LatestStatus == model.HelmStatusFailed && rule.NotifyFailed {
				items = append(items, buildHelmFailedItem(hObs, nil))
			} else if c.trackerCfg.NotifyHelmLifecycleEnabled() {
				items = append(items, buildHelmAddedItem(hObs))
			}
			continue
		}

		if kind := helmUpdateKind(hObs, hb, rule.NotifyOn); kind != "" {
			if hObs.DeployedRevision > 0 {
				items = append(items, buildHelmDeployedUpdateItem(kind, hObs, hb))
			} else {
				items = append(items, buildHelmLatestUpdateItem(kind, hObs, hb))
			}
		}

		if rule.NotifyFailed && hObs.LatestStatus == model.HelmStatusFailed && hObs.LatestRevision > hb.lastFailedRevision {
			items = append(items, buildHelmFailedItem(hObs, hb))
		}
	}
	return items
}

func buildHelmAddedItem(hObs model.HelmReleaseSnapshot) model.ChangeItem {
	return model.ChangeItem{
		Kind: model.ChangeHelmReleaseAdded,
		Helm: &model.HelmChangeSummary{
			FirstDeployedAt:      hObs.FirstDeployedAt,
			Key:                  hObs.Key,
			DisplayName:          hObs.DisplayName,
			NewRevision:          hObs.LatestRevision,
			NewStatus:            hObs.LatestStatus,
			NewChartName:         hObs.LatestChartName,
			NewChartVersion:      hObs.LatestChartVersion,
			NewAppVersion:        hObs.LatestAppVersion,
			Description:          hObs.LatestDescription,
			DeployedRevision:     hObs.DeployedRevision,
			DeployedChartName:    hObs.DeployedChartName,
			DeployedChartVersion: hObs.DeployedChartVersion,
			DeployedAppVersion:   hObs.DeployedAppVersion,
		},
	}
}

func buildHelmRemovedItem(hb *helmBaselineMem) model.ChangeItem {
	old := hb.deploymentBaseline()
	return model.ChangeItem{
		Kind: model.ChangeHelmReleaseRemoved,
		Helm: &model.HelmChangeSummary{
			Key:             hb.key,
			DisplayName:     hb.displayName,
			OldRevision:     old.revision,
			OldStatus:       old.status,
			OldChartName:    old.chartName,
			OldChartVersion: old.chartVersion,
			OldAppVersion:   old.appVersion,
		},
	}
}

func buildHelmDeployedUpdateItem(kind model.ChangeKind, hObs model.HelmReleaseSnapshot, hb *helmBaselineMem) model.ChangeItem {
	old := hb.deploymentBaseline()
	recovered := hb.recoversWith(hObs)
	if recovered {
		old = hb.latestVersion()
	}
	desc := ""
	if hObs.LatestRevision == hObs.DeployedRevision {
		desc = hObs.LatestDescription
	}
	return model.ChangeItem{
		Kind: kind,
		Helm: &model.HelmChangeSummary{
			FirstDeployedAt:      hObs.FirstDeployedAt,
			Recovered:            recovered,
			Key:                  hObs.Key,
			DisplayName:          hObs.DisplayName,
			OldRevision:          old.revision,
			OldStatus:            old.status,
			OldChartName:         old.chartName,
			OldChartVersion:      old.chartVersion,
			OldAppVersion:        old.appVersion,
			NewRevision:          hObs.DeployedRevision,
			NewStatus:            "deployed",
			NewChartName:         hObs.DeployedChartName,
			NewChartVersion:      hObs.DeployedChartVersion,
			NewAppVersion:        hObs.DeployedAppVersion,
			Description:          desc,
			DeployedRevision:     hObs.DeployedRevision,
			DeployedChartName:    hObs.DeployedChartName,
			DeployedChartVersion: hObs.DeployedChartVersion,
			DeployedAppVersion:   hObs.DeployedAppVersion,
		},
	}
}

func buildHelmLatestUpdateItem(kind model.ChangeKind, hObs model.HelmReleaseSnapshot, hb *helmBaselineMem) model.ChangeItem {
	return model.ChangeItem{
		Kind: kind,
		Helm: &model.HelmChangeSummary{
			FirstDeployedAt: hObs.FirstDeployedAt,
			Key:             hObs.Key,
			DisplayName:     hObs.DisplayName,
			OldRevision:     hb.latestRevision,
			OldStatus:       hb.latestStatus,
			OldChartName:    hb.latestChartName,
			OldChartVersion: hb.latestChartVersion,
			OldAppVersion:   hb.latestAppVersion,
			NewRevision:     hObs.LatestRevision,
			NewStatus:       hObs.LatestStatus,
			NewChartName:    hObs.LatestChartName,
			NewChartVersion: hObs.LatestChartVersion,
			NewAppVersion:   hObs.LatestAppVersion,
			Description:     hObs.LatestDescription,
		},
	}
}

func buildHelmFailedItem(hObs model.HelmReleaseSnapshot, hb *helmBaselineMem) model.ChangeItem {
	var old helmVersion
	if hb != nil {
		old = hb.deploymentBaseline()
	}
	return model.ChangeItem{
		Kind: model.ChangeHelmReleaseFailed,
		Helm: &model.HelmChangeSummary{
			FirstDeployedAt:      hObs.FirstDeployedAt,
			Key:                  hObs.Key,
			DisplayName:          hObs.DisplayName,
			OldRevision:          old.revision,
			OldStatus:            old.status,
			OldChartName:         old.chartName,
			OldChartVersion:      old.chartVersion,
			OldAppVersion:        old.appVersion,
			NewRevision:          hObs.LatestRevision,
			NewStatus:            hObs.LatestStatus,
			NewChartName:         hObs.LatestChartName,
			NewChartVersion:      hObs.LatestChartVersion,
			NewAppVersion:        hObs.LatestAppVersion,
			Description:          hObs.LatestDescription,
			DeployedRevision:     hObs.DeployedRevision,
			DeployedChartName:    hObs.DeployedChartName,
			DeployedChartVersion: hObs.DeployedChartVersion,
			DeployedAppVersion:   hObs.DeployedAppVersion,
		},
	}
}

func buildWorkloadAddedItems(wObs model.WorkloadSnapshot) []model.ChangeItem {
	summary := toWorkloadSummary(wObs)
	if len(wObs.Containers) == 0 {
		return []model.ChangeItem{
			{
				Workload: summary,
				Kind:     model.ChangeWorkloadAdded,
			},
		}
	}
	out := make([]model.ChangeItem, 0, len(wObs.Containers))
	for _, ctr := range wObs.Containers {
		out = append(out, model.ChangeItem{
			Workload:                 summary,
			Kind:                     model.ChangeWorkloadAdded,
			ContainerName:            ctr.Name,
			IsInit:                   ctr.IsInit,
			IsSidecarInit:            ctr.IsSidecarInit,
			NewSpecImage:             ctr.SpecImage,
			NewDigests:               slices.Clone(ctr.TargetDigests),
			TargetRevState:           ctr.TargetRevState,
			TargetTotalPods:          ctr.TargetTotalPods,
			TargetDigestObservedPods: ctr.TargetDigestObservedPods,
			TargetReadyPods:          ctr.TargetReadyPods,
			TargetCompletedPods:      ctr.TargetCompletedPods,
			RuntimeGroups:            cloneRuntimeGroups(ctr.RuntimeGroups),
			IsCompleteObservation:    model.IsTargetDigestObservationComplete(wObs, ctr),
		})
	}
	return out
}

func diffWorkloadContainers(wObs model.WorkloadSnapshot, wb *workloadBaselineMem) []model.ChangeItem {
	summary := toWorkloadSummary(wObs)
	obsByKey := make(map[model.ContainerKey]model.ContainerImageState, len(wObs.Containers))
	var ctrKeys []model.ContainerKey
	seen := make(map[model.ContainerKey]struct{}, len(wObs.Containers)+len(wb.containers))

	for _, ctr := range wObs.Containers {
		ck := ctr.Key()
		obsByKey[ck] = ctr
		seen[ck] = struct{}{}
		ctrKeys = append(ctrKeys, ck)
	}
	for ck := range wb.containers {
		if _, ok := seen[ck]; !ok {
			seen[ck] = struct{}{}
			ctrKeys = append(ctrKeys, ck)
		}
	}
	slices.SortFunc(ctrKeys, func(a, b model.ContainerKey) int { return a.Compare(b) })

	var items []model.ChangeItem
	for _, ck := range ctrKeys {
		obsCtr, inObs := obsByKey[ck]
		baseCtr, inBase := wb.containers[ck]

		if inObs && !inBase {
			items = append(items, model.ChangeItem{
				Workload:                 summary,
				Kind:                     model.ChangeContainerAdded,
				ContainerName:            obsCtr.Name,
				IsInit:                   obsCtr.IsInit,
				IsSidecarInit:            obsCtr.IsSidecarInit,
				NewSpecImage:             obsCtr.SpecImage,
				NewDigests:               slices.Clone(obsCtr.TargetDigests),
				TargetRevState:           obsCtr.TargetRevState,
				TargetTotalPods:          obsCtr.TargetTotalPods,
				TargetDigestObservedPods: obsCtr.TargetDigestObservedPods,
				TargetReadyPods:          obsCtr.TargetReadyPods,
				TargetCompletedPods:      obsCtr.TargetCompletedPods,
				RuntimeGroups:            cloneRuntimeGroups(obsCtr.RuntimeGroups),
				IsCompleteObservation:    model.IsTargetDigestObservationComplete(wObs, obsCtr),
			})
			continue
		}

		if !inObs && inBase {
			items = append(items, model.ChangeItem{
				Workload:      summary,
				Kind:          model.ChangeContainerRemoved,
				ContainerName: baseCtr.Name,
				IsInit:        baseCtr.IsInit,
				OldSpecImage:  baseCtr.SpecImage,
				OldDigests:    slices.Clone(baseCtr.LastKnownDigests),
			})
			continue
		}

		// Container exists in both baseline and observed.
		if baseCtr.SpecImage != obsCtr.SpecImage {
			items = append(items, model.ChangeItem{
				Workload:                 summary,
				Kind:                     model.ChangeSpecUpdated,
				ContainerName:            obsCtr.Name,
				IsInit:                   obsCtr.IsInit,
				IsSidecarInit:            obsCtr.IsSidecarInit,
				OldSpecImage:             baseCtr.SpecImage,
				NewSpecImage:             obsCtr.SpecImage,
				OldDigests:               slices.Clone(baseCtr.LastKnownDigests),
				NewDigests:               slices.Clone(obsCtr.TargetDigests),
				TargetRevState:           obsCtr.TargetRevState,
				TargetTotalPods:          obsCtr.TargetTotalPods,
				TargetDigestObservedPods: obsCtr.TargetDigestObservedPods,
				TargetReadyPods:          obsCtr.TargetReadyPods,
				TargetCompletedPods:      obsCtr.TargetCompletedPods,
				RuntimeGroups:            cloneRuntimeGroups(obsCtr.RuntimeGroups),
				IsCompleteObservation:    model.IsTargetDigestObservationComplete(wObs, obsCtr),
			})
			continue
		}

		// Same SpecImage: check runtime target digests.
		if len(obsCtr.TargetDigests) == 0 || baseCtr.AwaitingFirstDigest {
			continue
		}
		if hasAnyNewDigest(obsCtr.TargetDigests, baseCtr.LastKnownDigests) {
			items = append(items, model.ChangeItem{
				Workload:                 summary,
				Kind:                     model.ChangeDigestUpdated,
				ContainerName:            obsCtr.Name,
				IsInit:                   obsCtr.IsInit,
				IsSidecarInit:            obsCtr.IsSidecarInit,
				OldSpecImage:             baseCtr.SpecImage,
				NewSpecImage:             obsCtr.SpecImage,
				OldDigests:               slices.Clone(baseCtr.LastKnownDigests),
				NewDigests:               slices.Clone(obsCtr.TargetDigests),
				TargetRevState:           obsCtr.TargetRevState,
				TargetTotalPods:          obsCtr.TargetTotalPods,
				TargetDigestObservedPods: obsCtr.TargetDigestObservedPods,
				TargetReadyPods:          obsCtr.TargetReadyPods,
				TargetCompletedPods:      obsCtr.TargetCompletedPods,
				RuntimeGroups:            cloneRuntimeGroups(obsCtr.RuntimeGroups),
				IsCompleteObservation:    model.IsTargetDigestObservationComplete(wObs, obsCtr),
			})
		}
	}
	return items
}

func (c *Coordinator) applyCommitPlan(plan model.CommitPlan) {
	for _, entry := range plan.Entries {
		switch entry.Kind {
		case model.ChangeScaledToZero:
			c.pendingScaleDowns = slices.DeleteFunc(c.pendingScaleDowns, func(scale pendingScaleDown) bool {
				return scale.Matches(entry)
			})
			if wb := c.notified[entry.Workload]; wb != nil && wb.uid == entry.WorkloadUID {
				wb.lastScaleGeneration = max(wb.lastScaleGeneration, entry.WorkloadGeneration)
			}

		case model.ChangeWorkloadRemoved:
			delete(c.notified, entry.Workload)
			delete(c.absentSince, entry.Workload)

		case model.ChangeContainerRemoved:
			if wb, ok := c.notified[entry.Workload]; ok {
				if entry.WorkloadUID != "" {
					wb.uid = entry.WorkloadUID
				}
				if entry.DisplayName != "" {
					wb.displayName = entry.DisplayName
				}
				delete(wb.containers, entry.Container)
			}

		case model.ChangeWorkloadAdded, model.ChangeContainerAdded, model.ChangeSpecUpdated:
			wb := c.ensureWorkloadBaseline(entry.Workload, entry.DisplayName, entry.WorkloadUID)
			if entry.HasContainer {
				digests := model.SortedUniqueStrings(entry.TargetDigests)
				wb.containers[entry.Container] = &model.ContainerBaseline{
					Name:                entry.Container.Name,
					IsInit:              entry.Container.IsInit,
					SpecImage:           entry.SpecImage,
					LastKnownDigests:    digests,
					AwaitingFirstDigest: len(digests) == 0,
				}
			}

		case model.ChangeDigestUpdated:
			wb := c.ensureWorkloadBaseline(entry.Workload, entry.DisplayName, entry.WorkloadUID)
			if !entry.HasContainer {
				continue
			}
			cb, ok := wb.containers[entry.Container]
			if !ok {
				cb = &model.ContainerBaseline{
					Name:      entry.Container.Name,
					IsInit:    entry.Container.IsInit,
					SpecImage: entry.SpecImage,
				}
				wb.containers[entry.Container] = cb
			}
			if entry.IsCompleteObservation {
				cb.LastKnownDigests = model.SortedUniqueStrings(entry.TargetDigests)
			} else {
				merged := append(slices.Clone(cb.LastKnownDigests), entry.TargetDigests...)
				cb.LastKnownDigests = model.SortedUniqueStrings(merged)
			}
			cb.AwaitingFirstDigest = false

		case model.ChangeHelmReleaseRemoved:
			if entry.Helm != nil {
				delete(c.helmNotified, entry.Helm.Key)
				delete(c.helmAbsentSince, entry.Helm.Key)
			}

		case model.ChangeHelmReleaseAdded:
			if entry.Helm != nil {
				hc := entry.Helm
				c.helmNotified[hc.Key] = &helmBaselineMem{
					firstDeployedAt:      hc.FirstDeployedAt,
					key:                  hc.Key,
					displayName:          hc.DisplayName,
					latestRevision:       hc.LatestRevision,
					latestStatus:         hc.LatestStatus,
					latestChartName:      hc.LatestChartName,
					latestChartVersion:   hc.LatestChartVersion,
					latestAppVersion:     hc.LatestAppVersion,
					deployedRevision:     hc.DeployedRevision,
					deployedChartName:    hc.DeployedChartName,
					deployedChartVersion: hc.DeployedChartVersion,
					deployedAppVersion:   hc.DeployedAppVersion,
					lastFailedRevision:   hc.LastFailedRevision,
				}
			}

		case model.ChangeHelmChartUpdated, model.ChangeHelmRevisionUpdated:
			if entry.Helm != nil {
				hc := entry.Helm
				hb := c.ensureHelmBaseline(hc.Key, hc.DisplayName)
				if !hc.FirstDeployedAt.IsZero() {
					hb.firstDeployedAt = hc.FirstDeployedAt
				}
				if hc.Recovered {
					hb.failureNotified = false
				}
				if hc.DeployedRevision > 0 {
					hb.deployedRevision = hc.DeployedRevision
					hb.deployedChartName = hc.DeployedChartName
					hb.deployedChartVersion = hc.DeployedChartVersion
					hb.deployedAppVersion = hc.DeployedAppVersion
				}
				if hc.LatestRevision >= hb.latestRevision {
					hb.latestRevision = hc.LatestRevision
					hb.latestStatus = hc.LatestStatus
					hb.latestChartName = hc.LatestChartName
					hb.latestChartVersion = hc.LatestChartVersion
					hb.latestAppVersion = hc.LatestAppVersion
				}
			}

		case model.ChangeHelmReleaseFailed:
			if entry.Helm != nil {
				hc := entry.Helm
				hb := c.ensureHelmBaseline(hc.Key, hc.DisplayName)
				if !hc.FirstDeployedAt.IsZero() {
					hb.firstDeployedAt = hc.FirstDeployedAt
				}
				hb.failureNotified = true
				hb.latestRevision = hc.LatestRevision
				hb.latestStatus = hc.LatestStatus
				hb.latestChartName = hc.LatestChartName
				hb.latestChartVersion = hc.LatestChartVersion
				hb.latestAppVersion = hc.LatestAppVersion
				hb.lastFailedRevision = max(hb.lastFailedRevision, hc.LastFailedRevision)
				if hc.DeployedRevision > 0 {
					hb.deployedRevision = hc.DeployedRevision
					hb.deployedChartName = hc.DeployedChartName
					hb.deployedChartVersion = hc.DeployedChartVersion
					hb.deployedAppVersion = hc.DeployedAppVersion
				}
			}
		}
	}
}

func (c *Coordinator) ensureHelmBaseline(key model.HelmReleaseKey, displayName string) *helmBaselineMem {
	hb, ok := c.helmNotified[key]
	if !ok {
		hb = &helmBaselineMem{
			key:         key,
			displayName: displayName,
		}
		c.helmNotified[key] = hb
		return hb
	}
	if displayName != "" {
		hb.displayName = displayName
	}
	return hb
}

func (c *Coordinator) ensureWorkloadBaseline(key model.WorkloadKey, displayName, uid string) *workloadBaselineMem {
	wb, ok := c.notified[key]
	if !ok {
		wb = &workloadBaselineMem{
			desiredReplicas: c.observed[key].DesiredReplicas,
			key:             key,
			displayName:     displayName,
			uid:             uid,
			containers:      make(map[model.ContainerKey]*model.ContainerBaseline),
		}
		if obs := c.observed[key]; obs.UID == uid && obs.DesiredReplicas > 0 {
			wb.lastPositiveGeneration = obs.Generation
		}
		c.notified[key] = wb
		return wb
	}
	if displayName != "" {
		wb.displayName = displayName
	}
	if uid != "" && wb.uid != uid {
		wb.lastScaleGeneration = 0
		wb.lastPositiveGeneration = 0
		wb.uid = uid
	}
	return wb
}

func (c *Coordinator) persistBaseline(ctx context.Context) {
	workloads := make([]model.WorkloadBaseline, 0, len(c.notified))
	for _, wb := range c.notified {
		workloads = append(workloads, wb.toPersisted())
	}
	model.SortWorkloadBaselines(workloads)

	var helmReleases []model.HelmReleaseBaseline
	if len(c.helmNotified) > 0 {
		helmReleases = make([]model.HelmReleaseBaseline, 0, len(c.helmNotified))
		for _, hb := range c.helmNotified {
			helmReleases = append(helmReleases, hb.toPersisted())
		}
		model.SortHelmReleaseBaselines(helmReleases)
	}

	var pending []model.ScaleToZero
	if len(c.pendingScaleDowns) > 0 {
		pending = make([]model.ScaleToZero, len(c.pendingScaleDowns))
		for i, scale := range c.pendingScaleDowns {
			pending[i] = scale.ScaleToZero
		}
	}
	st := model.PersistedState{
		PendingScaleDowns:  pending,
		SchemaVersion:      model.StateSchemaVersion,
		Cluster:            c.clusterIdentity,
		TargetsFingerprint: c.targetsFingerprint,
		UpdatedAt:          c.clock.Now(),
		Workloads:          workloads,
		HelmReleases:       helmReleases,
		HelmTargets:        c.helmMatcher.Selections(),
	}

	if err := c.stateStore.Save(ctx, st); err != nil {
		c.stateDirty = true
		c.logger.Error("failed to persist state file; keeping in-memory baseline and scheduling retry", "error", err)
		c.snapMu.Lock()
		c.notifierHealth.StateSaveError = err.Error()
		c.snapMu.Unlock()
		if c.stateSaveTimer == nil {
			c.stateSaveTimer = c.clock.NewTimer(stateRetrySaveInterval)
		}
		return
	}

	c.stateDirty = false
	if c.stateSaveTimer != nil {
		c.stateSaveTimer.Stop()
		c.stateSaveTimer = nil
	}
	c.snapMu.Lock()
	c.notifierHealth.StateSaveError = ""
	c.snapMu.Unlock()
}

func (c *Coordinator) computePendingChangeCount() int {
	diff := c.computeDiffBatch()
	count := len(diff.Items)
	if c.pendingUncertainPage != nil && count < len(c.pendingUncertainPage.Items) {
		count = len(c.pendingUncertainPage.Items)
	}
	return count
}

func buildSilentWorkloadBaseline(w model.WorkloadSnapshot) *workloadBaselineMem {
	ctrs := make(map[model.ContainerKey]*model.ContainerBaseline, len(w.Containers))
	for _, ctr := range w.Containers {
		ctrs[ctr.Key()] = &model.ContainerBaseline{
			Name:                ctr.Name,
			IsInit:              ctr.IsInit,
			SpecImage:           ctr.SpecImage,
			LastKnownDigests:    slices.Clone(ctr.TargetDigests),
			AwaitingFirstDigest: len(ctr.TargetDigests) == 0,
		}
	}
	wb := &workloadBaselineMem{
		desiredReplicas: w.DesiredReplicas,
		key:             w.Key,
		displayName:     w.DisplayName,
		uid:             w.UID,
		containers:      ctrs,
	}
	if w.DesiredReplicas > 0 {
		wb.lastPositiveGeneration = w.Generation
	}
	return wb
}

func buildSilentHelmBaseline(hr model.HelmReleaseSnapshot) *helmBaselineMem {
	lastFailed := 0
	if hr.LatestStatus == model.HelmStatusFailed {
		lastFailed = hr.LatestRevision
	}
	return &helmBaselineMem{
		firstDeployedAt:      hr.FirstDeployedAt,
		key:                  hr.Key,
		displayName:          hr.DisplayName,
		latestRevision:       hr.LatestRevision,
		latestStatus:         hr.LatestStatus,
		latestChartName:      hr.LatestChartName,
		latestChartVersion:   hr.LatestChartVersion,
		latestAppVersion:     hr.LatestAppVersion,
		deployedRevision:     hr.DeployedRevision,
		deployedChartName:    hr.DeployedChartName,
		deployedChartVersion: hr.DeployedChartVersion,
		deployedAppVersion:   hr.DeployedAppVersion,
		lastFailedRevision:   lastFailed,
	}
}

func helmBaselineFromPersisted(hb model.HelmReleaseBaseline) *helmBaselineMem {
	lastFailed := hb.LastFailedRevision
	if hb.LatestStatus == model.HelmStatusFailed && hb.LatestRevision > lastFailed {
		lastFailed = hb.LatestRevision
	}
	return &helmBaselineMem{
		firstDeployedAt:      hb.FirstDeployedAt,
		failureNotified:      hb.FailureNotified,
		key:                  hb.Key,
		displayName:          hb.DisplayName,
		latestRevision:       hb.LatestRevision,
		latestStatus:         hb.LatestStatus,
		latestChartName:      hb.LatestChartName,
		latestChartVersion:   hb.LatestChartVersion,
		latestAppVersion:     hb.LatestAppVersion,
		deployedRevision:     hb.DeployedRevision,
		deployedChartName:    hb.DeployedChartName,
		deployedChartVersion: hb.DeployedChartVersion,
		deployedAppVersion:   hb.DeployedAppVersion,
		lastFailedRevision:   lastFailed,
	}
}

func containerStillSelected(wObs model.WorkloadSnapshot, rule matcher.MatchedRule, cb model.ContainerBaseline) bool {
	for _, c := range wObs.Containers {
		if c.Key() == cb.Key() {
			return true
		}
	}
	return rule.MatchesContainer(cb.Name, cb.IsInit)
}

func toWorkloadSummary(w model.WorkloadSnapshot) model.WorkloadSummary {
	return model.WorkloadSummary{
		Key:                   w.Key,
		DisplayName:           w.DisplayName,
		UID:                   w.UID,
		Generation:            w.Generation,
		TargetRevision:        w.TargetRevision,
		TargetRevisionState:   w.TargetRevisionState,
		HelmRelease:           w.HelmRelease,
		UpdatedByHint:         w.UpdatedByHint,
		DesiredReplicas:       w.DesiredReplicas,
		TargetDesiredReplicas: w.TargetDesiredReplicas,
		ReadyReplicas:         w.ReadyReplicas,
		UpdatedReplicas:       w.UpdatedReplicas,
		UpdatedReadyReplicas:  w.UpdatedReadyReplicas,
	}
}

func hasAnyNewDigest(targetDigests, knownDigests []string) bool {
	for _, d := range targetDigests {
		if !slices.Contains(knownDigests, d) {
			return true
		}
	}
	return false
}

func isProperNonEmptySubset(candidate, superset []string) bool {
	if len(candidate) == 0 || len(candidate) >= len(superset) {
		return false
	}
	for _, d := range candidate {
		if !slices.Contains(superset, d) {
			return false
		}
	}
	return true
}

func cloneWorkloadSlice(in []model.WorkloadSnapshot) []model.WorkloadSnapshot {
	if len(in) == 0 {
		return []model.WorkloadSnapshot{}
	}
	out := make([]model.WorkloadSnapshot, len(in))
	for i := range in {
		out[i] = cloneWorkloadSnapshot(in[i])
	}
	return out
}

func cloneWorkloadSnapshot(w model.WorkloadSnapshot) model.WorkloadSnapshot {
	cp := w
	if len(w.Containers) > 0 {
		cp.Containers = make([]model.ContainerImageState, len(w.Containers))
		for i, c := range w.Containers {
			cCopy := c
			cCopy.TargetDigests = slices.Clone(c.TargetDigests)
			cCopy.RuntimeGroups = cloneRuntimeGroups(c.RuntimeGroups)
			cp.Containers[i] = cCopy
		}
	}
	return cp
}

func cloneRuntimeGroups(in []model.ContainerRuntimeGroup) []model.ContainerRuntimeGroup {
	if len(in) == 0 {
		return nil
	}
	out := make([]model.ContainerRuntimeGroup, len(in))
	for i, rg := range in {
		rgCopy := rg
		rgCopy.WaitingReasons = slices.Clone(rg.WaitingReasons)
		out[i] = rgCopy
	}
	return out
}

func cloneChangePage(p model.ChangePage) model.ChangePage {
	cp := p
	cp.Items = make([]model.ChangeItem, len(p.Items))
	for i, it := range p.Items {
		itCopy := it
		if it.Helm != nil {
			hCopy := *it.Helm
			itCopy.Helm = &hCopy
		}
		itCopy.OldDigests = slices.Clone(it.OldDigests)
		itCopy.NewDigests = slices.Clone(it.NewDigests)
		itCopy.RuntimeGroups = cloneRuntimeGroups(it.RuntimeGroups)
		itCopy.RemovedContainers = slices.Clone(it.RemovedContainers)
		cp.Items[i] = itCopy
	}
	cp.CommitPlan.Entries = make([]model.CommitEntry, len(p.CommitPlan.Entries))
	for i, e := range p.CommitPlan.Entries {
		eCopy := e
		if e.Helm != nil {
			hcCopy := *e.Helm
			eCopy.Helm = &hcCopy
		}
		eCopy.TargetDigests = slices.Clone(e.TargetDigests)
		cp.CommitPlan.Entries[i] = eCopy
	}
	return cp
}
