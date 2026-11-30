package kube

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/watchlist"

	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

// Required per-namespace Kubernetes resource stream names.
const (
	ResourceDeployments         = "deployments"
	ResourceDaemonSets          = "daemonsets"
	ResourceStatefulSets        = "statefulsets"
	ResourceReplicaSets         = "replicasets"
	ResourceControllerRevisions = "controllerrevisions"
	ResourcePods                = "pods"
	ResourceSecrets             = "secrets"
)

const streamWarnLogThrottle = 30 * time.Second

// AllStreamResources lists the 6 required resource streams per monitored namespace.
var AllStreamResources = []string{
	ResourceDeployments,
	ResourceDaemonSets,
	ResourceStatefulSets,
	ResourceReplicaSets,
	ResourceControllerRevisions,
	ResourcePods,
}

type streamKey struct {
	namespace string
	resource  string
}

type streamState struct {
	healthy         bool
	failingSince    time.Time
	lastError       string
	lastLoggedAt    time.Time
	lastLoggedErr   string
	activeGen       uint64
	stopStableTimer func()
}

// HealthSnapshot summarizes cluster-level API probe state and per-stream Watch health at a point in time.
type HealthSnapshot struct {
	SyncStatus        model.SyncStatus
	APIReachable      bool
	LastAPIProbeAt    time.Time
	LastAPIProbeError string
	UnhealthyStreams  []model.StreamHealth
}

// HealthMonitor decouples periodic API reachability probing from per-stream Informer Watch health.
type HealthMonitor struct {
	clock               model.Clock
	logger              *slog.Logger
	staleThreshold      time.Duration
	watchStableDuration time.Duration

	mu                sync.Mutex
	initialSynced     bool
	apiReachable      bool
	lastAPIProbeAt    time.Time
	lastAPIProbeError string
	apiFailingSince   time.Time
	streams           map[streamKey]*streamState
}

// NewHealthMonitor initializes stream health tracking for all required (namespace, resource) pairs.
func NewHealthMonitor(
	clock model.Clock,
	namespaces []string,
	staleThreshold, watchStableDuration time.Duration,
) *HealthMonitor {
	if clock == nil {
		clock = model.NewRealClock()
	}
	streams := make(map[streamKey]*streamState, len(namespaces)*len(AllStreamResources))
	for _, ns := range namespaces {
		for _, res := range AllStreamResources {
			streams[streamKey{namespace: ns, resource: res}] = &streamState{
				healthy: true,
			}
		}
	}
	return &HealthMonitor{
		clock:               clock,
		staleThreshold:      staleThreshold,
		watchStableDuration: watchStableDuration,
		streams:             streams,
	}
}

// WithLogger attaches a structured logger for rate-limited stream failure diagnostics.
func (hm *HealthMonitor) WithLogger(logger *slog.Logger) *HealthMonitor {
	hm.mu.Lock()
	defer hm.mu.Unlock()
	hm.logger = logger
	return hm
}

// RegisterStream registers an additional required (namespace, resource) watch stream prior to initial sync.
func (hm *HealthMonitor) RegisterStream(namespace, resource string) {
	hm.mu.Lock()
	defer hm.mu.Unlock()
	_ = hm.ensureStreamLocked(namespace, resource)
}

// MarkInitialSynced marks that initial WaitForCacheSync has succeeded for all required informers.
func (hm *HealthMonitor) MarkInitialSynced() {
	hm.mu.Lock()
	defer hm.mu.Unlock()
	hm.initialSynced = true
}

// RecordAPIProbe updates API server /version reachability without clearing any Watch stream failure.
func (hm *HealthMonitor) RecordAPIProbe(err error) {
	now := hm.clock.Now()
	hm.mu.Lock()
	defer hm.mu.Unlock()

	hm.lastAPIProbeAt = now
	if err == nil {
		hm.apiReachable = true
		hm.lastAPIProbeError = ""
		hm.apiFailingSince = time.Time{}
		return
	}
	hm.apiReachable = false
	hm.lastAPIProbeError = err.Error()
	if hm.apiFailingSince.IsZero() {
		hm.apiFailingSince = now
	}
}

// RecordStreamFailure marks (namespace, resource) unhealthy while preserving first FailingSince across reconnects.
func (hm *HealthMonitor) RecordStreamFailure(namespace, resource, errMsg string) {
	now := hm.clock.Now()
	hm.mu.Lock()
	st := hm.ensureStreamLocked(namespace, resource)
	if st.stopStableTimer != nil {
		st.stopStableTimer()
		st.stopStableTimer = nil
	}
	wasHealthy := st.healthy
	st.healthy = false
	if st.failingSince.IsZero() {
		st.failingSince = now
	}
	if errMsg != "" {
		st.lastError = errMsg
	}

	shouldLog := hm.logger != nil && (wasHealthy || errMsg != st.lastLoggedErr || now.Sub(st.lastLoggedAt) >= streamWarnLogThrottle)
	failingSince := st.failingSince
	logger := hm.logger
	if shouldLog {
		st.lastLoggedAt = now
		st.lastLoggedErr = errMsg
	}
	hm.mu.Unlock()

	if shouldLog {
		logger.Warn("kubernetes watch stream unhealthy",
			"namespace", namespace,
			"resource", resource,
			"failingSince", failingSince,
			"error", errMsg,
		)
	}
}

func (hm *HealthMonitor) onWatchOpened(ctx context.Context, namespace, resource string) (uint64, time.Time, bool, func()) {
	now := hm.clock.Now()
	hm.mu.Lock()
	st := hm.ensureStreamLocked(namespace, resource)
	if st.stopStableTimer != nil {
		st.stopStableTimer()
		st.stopStableTimer = nil
	}
	st.activeGen++
	gen := st.activeGen
	wasUnhealthy := !st.healthy

	// Fast path: when stream is already healthy, avoid allocating a stability timer or spawning a watcher goroutine.
	if !wasUnhealthy {
		hm.mu.Unlock()
		return gen, now, false, func() {}
	}

	cancelCh := make(chan struct{})
	var once sync.Once
	cancelFn := func() {
		once.Do(func() {
			close(cancelCh)
		})
	}
	st.stopStableTimer = cancelFn
	stableDur := hm.watchStableDuration
	hm.mu.Unlock()

	timer := hm.clock.NewTimer(stableDur)
	go func() {
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-cancelCh:
			timer.Stop()
		case <-timer.C():
			hm.markHealthyIfGen(namespace, resource, gen)
		}
	}()

	return gen, now, true, cancelFn
}

func (hm *HealthMonitor) markHealthyIfGen(namespace, resource string, gen uint64) {
	hm.mu.Lock()
	defer hm.mu.Unlock()
	st, ok := hm.streams[streamKey{namespace: namespace, resource: resource}]
	if !ok || st.activeGen != gen || st.healthy {
		return
	}
	if st.stopStableTimer != nil {
		st.stopStableTimer()
		st.stopStableTimer = nil
	}
	st.healthy = true
	st.failingSince = time.Time{}
	st.lastError = ""
	st.lastLoggedErr = ""
}

func (hm *HealthMonitor) ensureStreamLocked(namespace, resource string) *streamState {
	key := streamKey{namespace: namespace, resource: resource}
	st, ok := hm.streams[key]
	if !ok {
		st = &streamState{healthy: true}
		hm.streams[key] = st
	}
	return st
}

// Snapshot evaluates current freshness status and returns sorted unhealthy streams.
func (hm *HealthMonitor) Snapshot(now time.Time) HealthSnapshot {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	out := HealthSnapshot{
		APIReachable:      hm.apiReachable,
		LastAPIProbeAt:    hm.lastAPIProbeAt,
		LastAPIProbeError: hm.lastAPIProbeError,
	}

	streamStale := false
	for k, st := range hm.streams {
		if st.healthy {
			continue
		}
		out.UnhealthyStreams = append(out.UnhealthyStreams, model.StreamHealth{
			Namespace:    k.namespace,
			Resource:     k.resource,
			Healthy:      false,
			FailingSince: st.failingSince,
			LastError:    st.lastError,
		})
		if !st.failingSince.IsZero() && now.Sub(st.failingSince) >= hm.staleThreshold {
			streamStale = true
		}
	}
	model.SortStreamHealth(out.UnhealthyStreams)

	if !hm.initialSynced {
		out.SyncStatus = model.SyncStatusSyncing
		return out
	}

	apiStale := !hm.apiReachable && !hm.apiFailingSince.IsZero() && now.Sub(hm.apiFailingSince) >= hm.staleThreshold
	if apiStale || streamStale {
		out.SyncStatus = model.SyncStatusStale
		return out
	}
	out.SyncStatus = model.SyncStatusSynced
	return out
}

// WatchErrorHandler returns a client-go Informer WatchErrorHandler bound to (namespace, resource).
func (hm *HealthMonitor) WatchErrorHandler(namespace, resource string) cache.WatchErrorHandler {
	return func(_ *cache.Reflector, err error) {
		if err != nil {
			hm.RecordStreamFailure(namespace, resource, err.Error())
		}
	}
}

// WrapListerWatcher instruments a cache.ListerWatcher and its returned watch.Interface.
func (hm *HealthMonitor) WrapListerWatcher(
	ctx context.Context,
	namespace, resource string,
	delegate cache.ListerWatcher,
) cache.ListerWatcher {
	return &instrumentedListerWatcher{
		ctx:       ctx,
		namespace: namespace,
		resource:  resource,
		delegate:  delegate,
		monitor:   hm,
	}
}

// WatchDoneChan exposes the pump goroutine completion channel of an instrumented watch.Interface for leak verification.
func WatchDoneChan(w watch.Interface) <-chan struct{} {
	if iw, ok := w.(*instrumentedWatch); ok && iw != nil {
		return iw.doneCh
	}
	ch := make(chan struct{})
	close(ch)
	return ch
}

type instrumentedListerWatcher struct {
	ctx       context.Context
	namespace string
	resource  string
	delegate  cache.ListerWatcher
	monitor   *HealthMonitor
}

func (w *instrumentedListerWatcher) IsWatchListSemanticsUnSupported() bool {
	return watchlist.DoesClientNotSupportWatchListSemantics(w.delegate)
}

func (w *instrumentedListerWatcher) List(options metav1.ListOptions) (runtime.Object, error) {
	return w.ListWithContext(w.ctx, options)
}

func (w *instrumentedListerWatcher) ListWithContext(ctx context.Context, options metav1.ListOptions) (runtime.Object, error) {
	mergedCtx, cancel := mergeContexts(w.ctx, ctx)
	defer cancel()

	obj, err := cache.ToListerWatcherWithContext(w.delegate).ListWithContext(mergedCtx, options)
	if err != nil {
		w.monitor.RecordStreamFailure(w.namespace, w.resource, fmt.Sprintf("list failed: %v", err))
		return nil, err
	}
	return obj, nil
}

func (w *instrumentedListerWatcher) Watch(options metav1.ListOptions) (watch.Interface, error) {
	return w.WatchWithContext(w.ctx, options)
}

func (w *instrumentedListerWatcher) WatchWithContext(ctx context.Context, options metav1.ListOptions) (watch.Interface, error) {
	watchCtx, cancelWatch := mergeContexts(w.ctx, ctx)
	rawWatch, err := cache.ToListerWatcherWithContext(w.delegate).WatchWithContext(watchCtx, options)
	if err != nil {
		cancelWatch()
		w.monitor.RecordStreamFailure(w.namespace, w.resource, fmt.Sprintf("watch failed: %v", err))
		return nil, err
	}
	gen, openedAt, needsRecovery, cancelStable := w.monitor.onWatchOpened(watchCtx, w.namespace, w.resource)
	iw := &instrumentedWatch{
		raw:           rawWatch,
		outCh:         make(chan watch.Event),
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
		monitor:       w.monitor,
		namespace:     w.namespace,
		resource:      w.resource,
		gen:           gen,
		openedAt:      openedAt,
		needsRecovery: needsRecovery,
		cancelStable:  cancelStable,
		cancelWatch:   cancelWatch,
	}
	go iw.pump(watchCtx)
	return iw, nil
}

type instrumentedWatch struct {
	raw           watch.Interface
	outCh         chan watch.Event
	stopCh        chan struct{}
	doneCh        chan struct{}
	stopOnce      sync.Once
	monitor       *HealthMonitor
	namespace     string
	resource      string
	gen           uint64
	openedAt      time.Time
	needsRecovery bool
	cancelStable  func()
	cancelWatch   context.CancelFunc
	stopped       atomic.Bool
}

func (iw *instrumentedWatch) Stop() {
	iw.stopped.Store(true)
	iw.stopOnce.Do(func() {
		close(iw.stopCh)
	})
	iw.cancelStable()
	iw.raw.Stop()
}

func (iw *instrumentedWatch) ResultChan() <-chan watch.Event {
	return iw.outCh
}

func (iw *instrumentedWatch) pump(ctx context.Context) {
	defer close(iw.doneCh)
	defer close(iw.outCh)
	defer iw.cancelStable()
	defer iw.cancelWatch()

	sawError := false
	needsRecovery := iw.needsRecovery
	inCh := iw.raw.ResultChan()

	for {
		var ev watch.Event
		var ok bool
		select {
		case <-ctx.Done():
			return
		case <-iw.stopCh:
			return
		case ev, ok = <-inCh:
			if !ok {
				goto streamClosed
			}
		}

		if ev.Type == watch.Error {
			sawError = true
			needsRecovery = false
			iw.cancelStable()
			iw.monitor.RecordStreamFailure(iw.namespace, iw.resource, formatWatchErrorObject(ev.Object))
		} else if !sawError && needsRecovery {
			needsRecovery = false
			iw.monitor.markHealthyIfGen(iw.namespace, iw.resource, iw.gen)
		}

		select {
		case iw.outCh <- ev:
		case <-iw.stopCh:
			return
		case <-ctx.Done():
			return
		}
	}

streamClosed:
	if !iw.stopped.Load() && !sawError && ctx.Err() == nil {
		elapsed := iw.monitor.clock.Now().Sub(iw.openedAt)
		if elapsed < iw.monitor.watchStableDuration {
			iw.monitor.RecordStreamFailure(
				iw.namespace,
				iw.resource,
				fmt.Sprintf("watch closed prematurely after %s (threshold %s)", elapsed, iw.monitor.watchStableDuration),
			)
		}
	}
}

func mergeContexts(parent, reqCtx context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	if reqCtx == nil || reqCtx == parent {
		return context.WithCancel(parent)
	}
	merged, cancel := context.WithCancel(parent)
	stopAfter := context.AfterFunc(reqCtx, cancel)
	return merged, func() {
		stopAfter()
		cancel()
	}
}

func formatWatchErrorObject(obj runtime.Object) string {
	if st, ok := obj.(*metav1.Status); ok && st != nil {
		return fmt.Sprintf("watch error status (code=%d, reason=%s): %s", st.Code, st.Reason, st.Message)
	}
	return fmt.Sprintf("watch error event: %T", obj)
}
