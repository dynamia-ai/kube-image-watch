package kube

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/dynamia-ai/kube-image-watch/internal/config"
	"github.com/dynamia-ai/kube-image-watch/internal/matcher"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

// WorkloadUpdateEvent carries a recomputed WorkloadSnapshot (or its deletion) for a single WorkloadKey.
type WorkloadUpdateEvent struct {
	Key      model.WorkloadKey
	Snapshot *model.WorkloadSnapshot
	Exists   bool
	// The callback's old/new pair can capture a transition even when the
	// recomputed snapshot already shows a subsequent recovery.
	ScaleToZero *model.ScaleToZero
}

// HelmReleaseUpdateEvent carries a release update or a namespace rescan when a deletion cannot be attributed to one release.
type HelmReleaseUpdateEvent struct {
	Key      model.HelmReleaseKey
	Snapshot *model.HelmReleaseSnapshot
	Exists   bool
	Rescan   *HelmNamespaceRescan
}

// HelmNamespaceRescan lists all matching releases currently in the namespace cache.
type HelmNamespaceRescan struct {
	Namespace string
	Releases  []model.HelmReleaseSnapshot
}

type nsStores struct {
	deployments         cache.SharedIndexInformer
	daemonSets          cache.SharedIndexInformer
	statefulSets        cache.SharedIndexInformer
	replicaSets         cache.SharedIndexInformer
	controllerRevisions cache.SharedIndexInformer
	pods                cache.SharedIndexInformer
	secrets             cache.SharedIndexInformer
}

// ListerWatcherFactory allows overriding per-namespace ListerWatchers in deterministic Watch stream tests.
type ListerWatcherFactory func(client kubernetes.Interface, namespace, resource string) cache.ListerWatcher

// Watcher manages per-namespace Informers, reverse owner indexes, API probing, and snapshot recomputation.
type Watcher struct {
	client           kubernetes.Interface
	clock            model.Clock
	logger           *slog.Logger
	matcher          *matcher.Matcher
	helmMatcher      *matcher.HelmMatcher
	redactValues     []string
	builder          *SnapshotBuilder
	health           *HealthMonitor
	resyncPeriod     time.Duration
	apiProbeInterval time.Duration
	lwFactory        ListerWatcherFactory

	stores map[string]*nsStores

	mu       sync.RWMutex
	rsOwners map[types.UID]model.WorkloadKey
	stopCh   <-chan struct{}

	readyForEvents atomic.Bool
	updatesCh      chan WorkloadUpdateEvent
	helmUpdatesCh  chan HelmReleaseUpdateEvent
}

// WatcherOptions configures Watcher creation.
type WatcherOptions struct {
	Client               kubernetes.Interface
	Matcher              *matcher.Matcher
	HelmMatcher          *matcher.HelmMatcher
	RedactValues         []string
	TrackerCfg           config.TrackerConfig
	Clock                model.Clock
	Logger               *slog.Logger
	ListerWatcherFactory ListerWatcherFactory
}

// NewWatcher builds a multi-namespace instrumented Kubernetes Watcher.
func NewWatcher(opts WatcherOptions) (*Watcher, error) {
	if opts.Client == nil {
		return nil, errors.New("kubernetes client is required")
	}
	if opts.Matcher == nil && opts.HelmMatcher == nil {
		return nil, errors.New("at least one of target matcher or helm matcher is required")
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
	lwFactory := opts.ListerWatcherFactory
	if lwFactory == nil {
		lwFactory = defaultListerWatcher
	}

	workloadNamespaces := targetMatcher.Namespaces()
	helmNamespaces := helmMatcher.Namespaces()

	health := NewHealthMonitor(
		clock,
		workloadNamespaces,
		opts.TrackerCfg.StaleThreshold,
		opts.TrackerCfg.WatchStableDuration(),
	).WithLogger(logger)
	for _, ns := range helmNamespaces {
		health.RegisterStream(ns, ResourceSecrets)
	}

	builder := NewSnapshotBuilder(targetMatcher).WithHelmMatcher(helmMatcher, opts.RedactValues...)

	return &Watcher{
		client:           opts.Client,
		clock:            clock,
		logger:           logger,
		matcher:          targetMatcher,
		helmMatcher:      helmMatcher,
		redactValues:     slices.Clone(opts.RedactValues),
		builder:          builder,
		health:           health,
		resyncPeriod:     opts.TrackerCfg.ResyncPeriod,
		apiProbeInterval: opts.TrackerCfg.APIProbeInterval,
		lwFactory:        lwFactory,
		stores:           make(map[string]*nsStores, len(workloadNamespaces)+len(helmNamespaces)),
		rsOwners:         make(map[types.UID]model.WorkloadKey),
		updatesCh:        make(chan WorkloadUpdateEvent, 1024),
		helmUpdatesCh:    make(chan HelmReleaseUpdateEvent, 512),
	}, nil
}

// Updates returns the stream of live WorkloadSnapshot updates emitted after EnableLiveUpdates is called.
func (w *Watcher) Updates() <-chan WorkloadUpdateEvent {
	return w.updatesCh
}

// HelmUpdates returns the stream of live HelmReleaseSnapshot updates emitted after EnableLiveUpdates is called.
func (w *Watcher) HelmUpdates() <-chan HelmReleaseUpdateEvent {
	return w.helmUpdatesCh
}

// Health returns the underlying HealthMonitor for freshness inspection.
func (w *Watcher) Health() *HealthMonitor {
	return w.health
}

// HealthSnapshot returns current freshness status and unhealthy stream list at now.
func (w *Watcher) HealthSnapshot(now time.Time) HealthSnapshot {
	return w.health.Snapshot(now)
}

// StartAndSync starts all per-namespace Informers, runs the initial API probe, and blocks until all caches sync.
func (w *Watcher) StartAndSync(ctx context.Context) error {
	w.mu.Lock()
	w.stopCh = ctx.Done()
	w.mu.Unlock()

	w.probeAPIServer(ctx)

	workloadNsSet := make(map[string]bool)
	for _, ns := range w.matcher.Namespaces() {
		workloadNsSet[ns] = true
	}
	helmNsSet := make(map[string]bool)
	for _, ns := range w.helmMatcher.Namespaces() {
		helmNsSet[ns] = true
	}
	allNsSet := make(map[string]struct{}, len(workloadNsSet)+len(helmNsSet))
	for ns := range workloadNsSet {
		allNsSet[ns] = struct{}{}
	}
	for ns := range helmNsSet {
		allNsSet[ns] = struct{}{}
	}
	allNamespaces := make([]string, 0, len(allNsSet))
	for ns := range allNsSet {
		allNamespaces = append(allNamespaces, ns)
	}
	slices.Sort(allNamespaces)

	var syncFuncs []cache.InformerSynced
	for _, ns := range allNamespaces {
		st, err := w.initNamespaceInformers(ctx, ns, workloadNsSet[ns], helmNsSet[ns])
		if err != nil {
			return err
		}
		w.stores[ns] = st
		if st.deployments != nil {
			syncFuncs = append(syncFuncs,
				st.deployments.HasSynced,
				st.daemonSets.HasSynced,
				st.statefulSets.HasSynced,
				st.replicaSets.HasSynced,
				st.controllerRevisions.HasSynced,
				st.pods.HasSynced,
			)
		}
		if st.secrets != nil {
			syncFuncs = append(syncFuncs, st.secrets.HasSynced)
		}
	}

	for _, st := range w.stores {
		if st.deployments != nil {
			go st.deployments.Run(ctx.Done())
			go st.daemonSets.Run(ctx.Done())
			go st.statefulSets.Run(ctx.Done())
			go st.replicaSets.Run(ctx.Done())
			go st.controllerRevisions.Run(ctx.Done())
			go st.pods.Run(ctx.Done())
		}
		if st.secrets != nil {
			go st.secrets.Run(ctx.Done())
		}
	}

	if !cache.WaitForCacheSync(ctx.Done(), syncFuncs...) {
		unhealthyDetail := w.formatUnhealthyStreamsDetail()
		if ctx.Err() != nil {
			return fmt.Errorf("interrupted while waiting for informer cache sync%s: %w", unhealthyDetail, ctx.Err())
		}
		return fmt.Errorf("failed to sync required kubernetes informer caches%s", unhealthyDetail)
	}

	w.rebuildRSOwnerIndex()
	w.health.MarkInitialSynced()
	go w.runAPIProbeLoop(ctx)
	return nil
}

func (w *Watcher) formatUnhealthyStreamsDetail() string {
	hs := w.HealthSnapshot(w.clock.Now())
	if len(hs.UnhealthyStreams) == 0 {
		return ""
	}
	parts := make([]string, 0, len(hs.UnhealthyStreams))
	for _, s := range hs.UnhealthyStreams {
		parts = append(parts, fmt.Sprintf("%s/%s: %s", s.Namespace, s.Resource, s.LastError))
	}
	return fmt.Sprintf(" (unhealthyStreams: [%s])", strings.Join(parts, "; "))
}

// EnableLiveUpdates opens real-time event emission into Updates().
func (w *Watcher) EnableLiveUpdates() {
	w.readyForEvents.Store(true)
}

// ListMatchedWorkloads builds the full deterministic list of currently matched WorkloadSnapshots across all namespaces.
func (w *Watcher) ListMatchedWorkloads(observedAt time.Time) []model.WorkloadSnapshot {
	namespaces := w.matcher.Namespaces()
	all := make([]model.WorkloadSnapshot, 0, len(namespaces))
	for _, ns := range namespaces {
		view := w.namespaceView(ns)
		all = append(all, w.builder.BuildNamespaceWorkloads(view, observedAt)...)
	}
	model.SortWorkloads(all)
	return all
}

// ListMatchedHelmReleases builds the full deterministic list of currently matched HelmReleaseSnapshots across all namespaces.
func (w *Watcher) ListMatchedHelmReleases(observedAt time.Time) []model.HelmReleaseSnapshot {
	namespaces := w.helmMatcher.Namespaces()
	if len(namespaces) == 0 {
		return nil
	}
	var all []model.HelmReleaseSnapshot
	for _, ns := range namespaces {
		st, ok := w.stores[ns]
		if !ok || st.secrets == nil {
			continue
		}
		secs := castSlice[*corev1.Secret](st.secrets.GetStore().List())
		all = append(all, w.builder.BuildNamespaceHelmReleases(ns, secs, observedAt)...)
	}
	model.SortHelmReleases(all)
	return all
}

// HasRawWorkload reports whether the underlying workload controller exists in the cluster cache regardless of target filters.
func (w *Watcher) HasRawWorkload(key model.WorkloadKey) bool {
	obj, ok := w.getRawWorkloadObject(key)
	return ok && obj != nil
}

// MatchWorkloadRule evaluates target rules (including labelSelector) against the live workload's actual labels in cache.
func (w *Watcher) MatchWorkloadRule(key model.WorkloadKey) (matcher.MatchedRule, bool) {
	obj, ok := w.getRawWorkloadObject(key)
	if !ok || obj == nil {
		return w.matcher.CanMatchKey(key)
	}
	return w.matcher.Match(key, obj.GetLabels())
}

func (w *Watcher) getRawWorkloadObject(key model.WorkloadKey) (metav1.Object, bool) {
	st, ok := w.stores[key.Namespace]
	if !ok {
		return nil, false
	}
	storeKey := key.Namespace + "/" + key.Name
	switch key.Kind {
	case model.KindDeployment:
		if st.deployments == nil {
			return nil, false
		}
		obj, exists, err := st.deployments.GetStore().GetByKey(storeKey)
		if err != nil || !exists {
			return nil, false
		}
		d, ok := obj.(*appsv1.Deployment)
		if !ok || d == nil || d.DeletionTimestamp != nil {
			return nil, false
		}
		return d, true
	case model.KindDaemonSet:
		if st.daemonSets == nil {
			return nil, false
		}
		obj, exists, err := st.daemonSets.GetStore().GetByKey(storeKey)
		if err != nil || !exists {
			return nil, false
		}
		ds, ok := obj.(*appsv1.DaemonSet)
		if !ok || ds == nil || ds.DeletionTimestamp != nil {
			return nil, false
		}
		return ds, true
	case model.KindStatefulSet:
		if st.statefulSets == nil {
			return nil, false
		}
		obj, exists, err := st.statefulSets.GetStore().GetByKey(storeKey)
		if err != nil || !exists {
			return nil, false
		}
		sts, ok := obj.(*appsv1.StatefulSet)
		if !ok || sts == nil || sts.DeletionTimestamp != nil {
			return nil, false
		}
		return sts, true
	default:
		return nil, false
	}
}

func (w *Watcher) initNamespaceInformers(ctx context.Context, ns string, watchWorkloads, watchHelm bool) (*nsStores, error) {
	makeInformer := func(resource string, objType runtime.Object, labelSelector string) (cache.SharedIndexInformer, error) {
		rawLW := w.lwFactory(w.client, ns, resource)
		if labelSelector != "" {
			rawLW = withForcedLabelSelector(rawLW, labelSelector)
		}
		wrappedLW := w.health.WrapListerWatcher(ctx, ns, resource, rawLW)
		inf := cache.NewSharedIndexInformer(wrappedLW, objType, w.resyncPeriod, cache.Indexers{})
		if err := inf.SetWatchErrorHandler(w.health.WatchErrorHandler(ns, resource)); err != nil {
			return nil, fmt.Errorf("set watch error handler for %s/%s: %w", ns, resource, err)
		}
		return inf, nil
	}

	st := &nsStores{}
	if watchWorkloads {
		var err error
		if st.deployments, err = makeInformer(ResourceDeployments, &appsv1.Deployment{}, ""); err != nil {
			return nil, err
		}
		if st.daemonSets, err = makeInformer(ResourceDaemonSets, &appsv1.DaemonSet{}, ""); err != nil {
			return nil, err
		}
		if st.statefulSets, err = makeInformer(ResourceStatefulSets, &appsv1.StatefulSet{}, ""); err != nil {
			return nil, err
		}
		if st.replicaSets, err = makeInformer(ResourceReplicaSets, &appsv1.ReplicaSet{}, ""); err != nil {
			return nil, err
		}
		if st.controllerRevisions, err = makeInformer(ResourceControllerRevisions, &appsv1.ControllerRevision{}, ""); err != nil {
			return nil, err
		}
		if st.pods, err = makeInformer(ResourcePods, &corev1.Pod{}, ""); err != nil {
			return nil, err
		}
		if err := w.registerWorkloadHandlers(ns, st); err != nil {
			return nil, err
		}
	}

	if watchHelm {
		secInf, err := makeInformer(ResourceSecrets, &corev1.Secret{}, HelmOwnerLabelSelector)
		if err != nil {
			return nil, err
		}
		if err := secInf.SetTransform(sanitizeCachedHelmSecret); err != nil {
			return nil, fmt.Errorf("set secret transform for %s: %w", ns, err)
		}
		st.secrets = secInf
		if err := w.registerHelmHandlers(ns, st); err != nil {
			return nil, err
		}
	}
	return st, nil
}

func sanitizeCachedHelmSecret(obj any) (any, error) {
	sec, ok := obj.(*corev1.Secret)
	if !ok || sec == nil {
		return obj, nil
	}
	trimmed := &corev1.Secret{
		TypeMeta: sec.TypeMeta,
		ObjectMeta: metav1.ObjectMeta{
			Name:              sec.Name,
			Namespace:         sec.Namespace,
			UID:               sec.UID,
			ResourceVersion:   sec.ResourceVersion,
			CreationTimestamp: sec.CreationTimestamp,
			DeletionTimestamp: sec.DeletionTimestamp,
			Labels:            sec.Labels,
		},
		Type: sec.Type,
	}
	if sec.Type == HelmReleaseObjectType {
		if raw, hasRelease := sec.Data[helmReleaseDataField]; hasRelease {
			trimmed.Data = map[string][]byte{
				helmReleaseDataField: raw,
			}
		}
	}
	return trimmed, nil
}

func (w *Watcher) registerWorkloadHandlers(ns string, st *nsStores) error {
	if _, err := st.deployments.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { w.handleWorkloadObj(ns, model.KindDeployment, obj) },
		UpdateFunc: func(oldObj, newObj any) { w.handleWorkloadUpdate(ns, model.KindDeployment, oldObj, newObj) },
		DeleteFunc: func(obj any) { w.handleWorkloadObj(ns, model.KindDeployment, unwrapDeleted(obj)) },
	}); err != nil {
		return err
	}
	if _, err := st.daemonSets.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { w.handleWorkloadObj(ns, model.KindDaemonSet, obj) },
		UpdateFunc: func(oldObj, newObj any) { w.handleWorkloadUpdate(ns, model.KindDaemonSet, oldObj, newObj) },
		DeleteFunc: func(obj any) { w.handleWorkloadObj(ns, model.KindDaemonSet, unwrapDeleted(obj)) },
	}); err != nil {
		return err
	}
	if _, err := st.statefulSets.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { w.handleWorkloadObj(ns, model.KindStatefulSet, obj) },
		UpdateFunc: func(oldObj, newObj any) { w.handleWorkloadUpdate(ns, model.KindStatefulSet, oldObj, newObj) },
		DeleteFunc: func(obj any) { w.handleWorkloadObj(ns, model.KindStatefulSet, unwrapDeleted(obj)) },
	}); err != nil {
		return err
	}
	if _, err := st.replicaSets.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    w.handleRSAdd,
		UpdateFunc: w.handleRSUpdate,
		DeleteFunc: w.handleRSDelete,
	}); err != nil {
		return err
	}
	if _, err := st.controllerRevisions.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { w.handleCRObj(obj) },
		UpdateFunc: func(oldObj, newObj any) { w.handleCRUpdate(oldObj, newObj) },
		DeleteFunc: func(obj any) { w.handleCRObj(unwrapDeleted(obj)) },
	}); err != nil {
		return err
	}
	if _, err := st.pods.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { w.handlePodObj(obj, false) },
		UpdateFunc: w.handlePodUpdate,
		DeleteFunc: func(obj any) { w.handlePodObj(unwrapDeleted(obj), true) },
	}); err != nil {
		return err
	}
	return nil
}

func (w *Watcher) registerHelmHandlers(ns string, st *nsStores) error {
	_, err := st.secrets.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { w.handleSecretObj(ns, obj) },
		UpdateFunc: func(oldObj, newObj any) { w.handleSecretUpdate(ns, oldObj, newObj) },
		DeleteFunc: func(obj any) { w.handleSecretDelete(ns, obj) },
	})
	return err
}

func (w *Watcher) handleSecretObj(ns string, obj any) {
	sec, ok := obj.(*corev1.Secret)
	if !ok || sec == nil || sec.Type != HelmReleaseObjectType {
		return
	}
	if name := w.resolveSecretReleaseName(sec); name != "" {
		w.emitHelmRecomputed(model.HelmReleaseKey{Namespace: ns, Name: name})
	}
}

func (w *Watcher) handleSecretDelete(ns string, obj any) {
	if !w.readyForEvents.Load() {
		return
	}
	sec, ok := unwrapDeleted(obj).(*corev1.Secret)
	if ok && sec != nil {
		if sec.Type != "" && sec.Type != HelmReleaseObjectType {
			return
		}
		if name := w.resolveSecretReleaseName(sec); name != "" {
			w.emitHelmRecomputed(model.HelmReleaseKey{Namespace: ns, Name: name})
			return
		}
	}

	var key string
	switch tombstone := obj.(type) {
	case cache.DeletedFinalStateUnknown:
		key = tombstone.Key
	case *cache.DeletedFinalStateUnknown:
		if tombstone != nil {
			key = tombstone.Key
		}
	}
	namespace, secretName, err := cache.SplitMetaNamespaceKey(key)
	if err == nil && (namespace == "" || namespace == ns) {
		if name := releaseNameFromSecretName(secretName); name != "" {
			w.emitHelmRecomputed(model.HelmReleaseKey{Namespace: ns, Name: name})
			return
		}
	}

	// The informer store already reflects the deletion. Reconcile only its namespace
	// so a missing tombstone object cannot leave a stale observed release.
	st, ok := w.stores[ns]
	if !ok || st.secrets == nil {
		return
	}
	secrets := castSlice[*corev1.Secret](st.secrets.GetStore().List())
	releases := w.builder.BuildNamespaceHelmReleases(ns, secrets, w.clock.Now())
	w.emitHelmEvent(HelmReleaseUpdateEvent{
		Rescan: &HelmNamespaceRescan{Namespace: ns, Releases: releases},
	})
}

func (w *Watcher) handleSecretUpdate(ns string, oldObj, newObj any) {
	var names []string
	if oldSec, ok := oldObj.(*corev1.Secret); ok && oldSec != nil && oldSec.Type == HelmReleaseObjectType {
		if name := w.resolveSecretReleaseName(oldSec); name != "" {
			names = append(names, name)
		}
	}
	if newSec, ok := newObj.(*corev1.Secret); ok && newSec != nil && newSec.Type == HelmReleaseObjectType {
		if name := w.resolveSecretReleaseName(newSec); name != "" && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	for _, name := range names {
		w.emitHelmRecomputed(model.HelmReleaseKey{Namespace: ns, Name: name})
	}
}

func (w *Watcher) resolveSecretReleaseName(sec *corev1.Secret) string {
	if cand := extractCandidateReleaseName(sec); cand != "" {
		return cand
	}
	if decoded, ok := DecodeHelmRelease(sec, w.redactValues...); ok {
		return decoded.Name
	}
	return ""
}

func (w *Watcher) emitHelmRecomputed(key model.HelmReleaseKey) {
	if !w.readyForEvents.Load() {
		return
	}
	if _, matched := w.helmMatcher.Match(key); !matched {
		return
	}
	st, ok := w.stores[key.Namespace]
	if !ok || st.secrets == nil {
		return
	}
	secs := castSlice[*corev1.Secret](st.secrets.GetStore().List())
	snap, exists := w.builder.BuildSingleHelmRelease(key, secs, w.clock.Now())
	w.emitHelmEvent(HelmReleaseUpdateEvent{Key: key, Snapshot: snap, Exists: exists})
}

func (w *Watcher) emitHelmEvent(ev HelmReleaseUpdateEvent) {
	select {
	case w.helmUpdatesCh <- ev:
	case <-w.stopChan():
	}
}

func (w *Watcher) handleWorkloadObj(ns string, kind model.WorkloadKind, obj any) {
	meta, ok := obj.(metav1.Object)
	if !ok || meta == nil {
		return
	}
	w.emitRecomputed(model.WorkloadKey{Namespace: ns, Kind: kind, Name: meta.GetName()})
}

func (w *Watcher) handleWorkloadUpdate(ns string, kind model.WorkloadKind, oldObj, newObj any) {
	if meta, ok := newObj.(metav1.Object); ok && meta != nil {
		key := model.WorkloadKey{Namespace: ns, Kind: kind, Name: meta.GetName()}
		w.emitWorkloadUpdate(key, w.scaleToZero(key, oldObj, newObj))
		return
	}
	w.handleWorkloadObj(ns, kind, oldObj)
}

func (w *Watcher) scaleToZero(key model.WorkloadKey, oldObj, newObj any) *model.ScaleToZero {
	old, previous := replicaSpec(oldObj)
	next, desired := replicaSpec(newObj)
	if old == nil || next == nil || previous <= 0 || desired != 0 || old.UID != next.UID ||
		old.DeletionTimestamp != nil || next.DeletionTimestamp != nil {
		return nil
	}
	if _, matched := w.matcher.Match(key, old.Labels); !matched {
		return nil
	}
	rule, matched := w.matcher.Match(key, next.Labels)
	if !matched {
		return nil
	}
	return &model.ScaleToZero{
		Key: key, UID: string(next.UID), Generation: next.Generation,
		DisplayName: rule.DisplayName, PreviousReplicas: previous,
	}
}

func replicaSpec(obj any) (*metav1.ObjectMeta, int32) {
	switch workload := obj.(type) {
	case *appsv1.Deployment:
		return &workload.ObjectMeta, desiredReplicas(workload.Spec.Replicas)
	case *appsv1.StatefulSet:
		return &workload.ObjectMeta, desiredReplicas(workload.Spec.Replicas)
	default:
		return nil, 0
	}
}

func (w *Watcher) handleRSAdd(obj any) {
	rs, ok := obj.(*appsv1.ReplicaSet)
	if !ok || rs == nil {
		return
	}
	if key, owned := deploymentKeyFromOwnerRefs(rs.Namespace, rs.OwnerReferences); owned {
		w.mu.Lock()
		w.rsOwners[rs.UID] = key
		w.mu.Unlock()
		w.emitRecomputed(key)
	}
}

func (w *Watcher) handleRSUpdate(oldObj, newObj any) {
	var keys []model.WorkloadKey
	if oldRS, ok := oldObj.(*appsv1.ReplicaSet); ok && oldRS != nil {
		if k, owned := deploymentKeyFromOwnerRefs(oldRS.Namespace, oldRS.OwnerReferences); owned {
			keys = appendUniqueKey(keys, k)
		}
		if k, exists := w.lookupRSOwner(oldRS.UID); exists {
			keys = appendUniqueKey(keys, k)
		}
	}
	if newRS, ok := newObj.(*appsv1.ReplicaSet); ok && newRS != nil {
		if k, owned := deploymentKeyFromOwnerRefs(newRS.Namespace, newRS.OwnerReferences); owned {
			w.mu.Lock()
			w.rsOwners[newRS.UID] = k
			w.mu.Unlock()
			keys = appendUniqueKey(keys, k)
		} else {
			w.maybeCleanupRSOwner(newRS.Namespace, newRS.UID)
		}
	}
	for _, k := range keys {
		w.emitRecomputed(k)
	}
}

func (w *Watcher) handleRSDelete(obj any) {
	rs, ok := unwrapDeleted(obj).(*appsv1.ReplicaSet)
	if !ok || rs == nil {
		return
	}
	var keys []model.WorkloadKey
	if k, owned := deploymentKeyFromOwnerRefs(rs.Namespace, rs.OwnerReferences); owned {
		keys = appendUniqueKey(keys, k)
	}
	if k, exists := w.lookupRSOwner(rs.UID); exists {
		keys = appendUniqueKey(keys, k)
	}
	w.maybeCleanupRSOwner(rs.Namespace, rs.UID)
	for _, k := range keys {
		w.emitRecomputed(k)
	}
}

func (w *Watcher) handleCRObj(obj any) {
	cr, ok := obj.(*appsv1.ControllerRevision)
	if !ok || cr == nil {
		return
	}
	if k, owned := workloadKeyFromCROwnerRefs(cr.Namespace, cr.OwnerReferences); owned {
		w.emitRecomputed(k)
	}
}

func (w *Watcher) handleCRUpdate(oldObj, newObj any) {
	var keys []model.WorkloadKey
	if oldCR, ok := oldObj.(*appsv1.ControllerRevision); ok && oldCR != nil {
		if k, owned := workloadKeyFromCROwnerRefs(oldCR.Namespace, oldCR.OwnerReferences); owned {
			keys = appendUniqueKey(keys, k)
		}
	}
	if newCR, ok := newObj.(*appsv1.ControllerRevision); ok && newCR != nil {
		if k, owned := workloadKeyFromCROwnerRefs(newCR.Namespace, newCR.OwnerReferences); owned {
			keys = appendUniqueKey(keys, k)
		}
	}
	for _, k := range keys {
		w.emitRecomputed(k)
	}
}

func (w *Watcher) handlePodObj(obj any, isDelete bool) {
	pod, ok := obj.(*corev1.Pod)
	if !ok || pod == nil {
		return
	}
	k, ctrlUID, owned := w.resolvePodWorkloadKey(pod)
	if isDelete && ctrlUID != "" {
		w.maybeCleanupRSOwner(pod.Namespace, ctrlUID)
	}
	if owned {
		w.emitRecomputed(k)
	}
}

func (w *Watcher) handlePodUpdate(oldObj, newObj any) {
	var keys []model.WorkloadKey
	if oldPod, ok := oldObj.(*corev1.Pod); ok && oldPod != nil {
		if k, _, owned := w.resolvePodWorkloadKey(oldPod); owned {
			keys = appendUniqueKey(keys, k)
		}
	}
	if newPod, ok := newObj.(*corev1.Pod); ok && newPod != nil {
		if k, _, owned := w.resolvePodWorkloadKey(newPod); owned {
			keys = appendUniqueKey(keys, k)
		}
	}
	for _, k := range keys {
		w.emitRecomputed(k)
	}
}

func (w *Watcher) resolvePodWorkloadKey(pod *corev1.Pod) (model.WorkloadKey, types.UID, bool) {
	ctrl := metav1.GetControllerOfNoCopy(pod)
	if ctrl == nil {
		return model.WorkloadKey{}, "", false
	}
	switch ctrl.Kind {
	case "ReplicaSet":
		if k, ok := w.lookupRSOwner(ctrl.UID); ok {
			return k, ctrl.UID, true
		}
		if st, ok := w.stores[pod.Namespace]; ok {
			if obj, exists, err := st.replicaSets.GetStore().GetByKey(pod.Namespace + "/" + ctrl.Name); err == nil && exists {
				if rs, ok := obj.(*appsv1.ReplicaSet); ok && rs.UID == ctrl.UID {
					if k, owned := deploymentKeyFromOwnerRefs(rs.Namespace, rs.OwnerReferences); owned {
						w.mu.Lock()
						w.rsOwners[rs.UID] = k
						w.mu.Unlock()
						return k, ctrl.UID, true
					}
				}
			}
		}
		return model.WorkloadKey{}, ctrl.UID, false
	case "DaemonSet":
		return model.WorkloadKey{Namespace: pod.Namespace, Kind: model.KindDaemonSet, Name: ctrl.Name}, "", true
	case "StatefulSet":
		return model.WorkloadKey{Namespace: pod.Namespace, Kind: model.KindStatefulSet, Name: ctrl.Name}, "", true
	default:
		return model.WorkloadKey{}, "", false
	}
}

func (w *Watcher) rebuildRSOwnerIndex() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for ns, st := range w.stores {
		if st.replicaSets == nil {
			continue
		}
		for _, item := range st.replicaSets.GetStore().List() {
			rs, ok := item.(*appsv1.ReplicaSet)
			if !ok || rs == nil {
				continue
			}
			if k, owned := deploymentKeyFromOwnerRefs(ns, rs.OwnerReferences); owned {
				w.rsOwners[rs.UID] = k
			}
		}
	}
}

func (w *Watcher) lookupRSOwner(rsUID types.UID) (model.WorkloadKey, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	k, ok := w.rsOwners[rsUID]
	return k, ok
}

func (w *Watcher) stopChan() <-chan struct{} {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.stopCh
}

func (w *Watcher) maybeCleanupRSOwner(ns string, rsUID types.UID) {
	st, ok := w.stores[ns]
	if !ok || st.replicaSets == nil || st.pods == nil {
		return
	}
	for _, item := range st.replicaSets.GetStore().List() {
		if rs, ok := item.(*appsv1.ReplicaSet); ok && rs != nil && rs.UID == rsUID {
			if _, owned := deploymentKeyFromOwnerRefs(ns, rs.OwnerReferences); owned {
				return
			}
		}
	}
	for _, item := range st.pods.GetStore().List() {
		if pod, ok := item.(*corev1.Pod); ok && pod != nil {
			if ctrl := metav1.GetControllerOfNoCopy(pod); ctrl != nil && ctrl.UID == rsUID {
				return
			}
		}
	}
	w.mu.Lock()
	delete(w.rsOwners, rsUID)
	w.mu.Unlock()
}

func (w *Watcher) emitRecomputed(key model.WorkloadKey) {
	w.emitWorkloadUpdate(key, nil)
}

func (w *Watcher) emitWorkloadUpdate(key model.WorkloadKey, scale *model.ScaleToZero) {
	if !w.readyForEvents.Load() {
		return
	}
	// O(1) prune: skip non-target workloads immediately without touching Informer stores or updatesCh.
	if _, canMatch := w.matcher.CanMatchKey(key); !canMatch {
		return
	}

	snap, exists := w.buildSingleWorkloadFromStores(key, w.clock.Now())
	ev := WorkloadUpdateEvent{
		ScaleToZero: scale,
		Key:         key,
		Snapshot:    snap,
		Exists:      exists,
	}

	stopCh := w.stopChan()
	select {
	case w.updatesCh <- ev:
	case <-stopCh:
	}
}

func (w *Watcher) buildSingleWorkloadFromStores(key model.WorkloadKey, observedAt time.Time) (*model.WorkloadSnapshot, bool) {
	st, ok := w.stores[key.Namespace]
	if !ok || st.deployments == nil {
		return nil, false
	}
	storeKey := key.Namespace + "/" + key.Name

	switch key.Kind {
	case model.KindDeployment:
		obj, exists, err := st.deployments.GetStore().GetByKey(storeKey)
		if err != nil || !exists {
			return nil, false
		}
		deploy, ok := obj.(*appsv1.Deployment)
		if !ok || deploy == nil || deploy.DeletionTimestamp != nil {
			return nil, false
		}
		rule, matched := w.matcher.Match(key, deploy.Labels)
		if !matched {
			return nil, false
		}
		snap := buildDeploymentSnapshot(
			deploy,
			rule,
			castSlice[*appsv1.ReplicaSet](st.replicaSets.GetStore().List()),
			castSlice[*corev1.Pod](st.pods.GetStore().List()),
			observedAt,
		)
		return &snap, true

	case model.KindDaemonSet:
		obj, exists, err := st.daemonSets.GetStore().GetByKey(storeKey)
		if err != nil || !exists {
			return nil, false
		}
		ds, ok := obj.(*appsv1.DaemonSet)
		if !ok || ds == nil || ds.DeletionTimestamp != nil {
			return nil, false
		}
		rule, matched := w.matcher.Match(key, ds.Labels)
		if !matched {
			return nil, false
		}
		snap := buildDaemonSetSnapshot(
			ds,
			rule,
			castSlice[*appsv1.ControllerRevision](st.controllerRevisions.GetStore().List()),
			castSlice[*corev1.Pod](st.pods.GetStore().List()),
			observedAt,
		)
		return &snap, true

	case model.KindStatefulSet:
		obj, exists, err := st.statefulSets.GetStore().GetByKey(storeKey)
		if err != nil || !exists {
			return nil, false
		}
		sts, ok := obj.(*appsv1.StatefulSet)
		if !ok || sts == nil || sts.DeletionTimestamp != nil {
			return nil, false
		}
		rule, matched := w.matcher.Match(key, sts.Labels)
		if !matched {
			return nil, false
		}
		snap := buildStatefulSetSnapshot(
			sts,
			rule,
			castSlice[*corev1.Pod](st.pods.GetStore().List()),
			observedAt,
		)
		return &snap, true

	default:
		return nil, false
	}
}

func (w *Watcher) namespaceView(ns string) NamespaceDataView {
	st, ok := w.stores[ns]
	if !ok {
		return NamespaceDataView{}
	}
	var view NamespaceDataView
	if st.deployments != nil {
		view.Deployments = castSlice[*appsv1.Deployment](st.deployments.GetStore().List())
		view.DaemonSets = castSlice[*appsv1.DaemonSet](st.daemonSets.GetStore().List())
		view.StatefulSets = castSlice[*appsv1.StatefulSet](st.statefulSets.GetStore().List())
		view.ReplicaSets = castSlice[*appsv1.ReplicaSet](st.replicaSets.GetStore().List())
		view.ControllerRevisions = castSlice[*appsv1.ControllerRevision](st.controllerRevisions.GetStore().List())
		view.Pods = castSlice[*corev1.Pod](st.pods.GetStore().List())
	}
	if st.secrets != nil {
		view.Secrets = castSlice[*corev1.Secret](st.secrets.GetStore().List())
	}
	return view
}

func (w *Watcher) runAPIProbeLoop(ctx context.Context) {
	timer := w.clock.NewTimer(w.apiProbeInterval)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C():
			w.probeAPIServer(ctx)
			timer.Reset(w.apiProbeInterval)
		}
	}
}

func (w *Watcher) probeAPIServer(ctx context.Context) {
	timeout := min(10*time.Second, w.apiProbeInterval)
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var err error
	if rc := w.client.Discovery().RESTClient(); rc != nil {
		err = rc.Get().AbsPath("/version").Do(probeCtx).Error()
	} else {
		_, err = w.client.Discovery().ServerVersion()
		if err == nil && probeCtx.Err() != nil {
			err = probeCtx.Err()
		}
	}
	if ctx.Err() != nil {
		return
	}
	w.health.RecordAPIProbe(err)
	if err != nil {
		w.logger.Warn("kubernetes api reachability probe failed", "error", err)
	}
}

func defaultListerWatcher(client kubernetes.Interface, namespace, resource string) cache.ListerWatcher {
	var lw *cache.ListWatch
	switch resource {
	case ResourceDeployments:
		lw = &cache.ListWatch{
			ListWithContextFunc: func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
				return client.AppsV1().Deployments(namespace).List(ctx, opts)
			},
			WatchFuncWithContext: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
				return client.AppsV1().Deployments(namespace).Watch(ctx, opts)
			},
		}
	case ResourceDaemonSets:
		lw = &cache.ListWatch{
			ListWithContextFunc: func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
				return client.AppsV1().DaemonSets(namespace).List(ctx, opts)
			},
			WatchFuncWithContext: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
				return client.AppsV1().DaemonSets(namespace).Watch(ctx, opts)
			},
		}
	case ResourceStatefulSets:
		lw = &cache.ListWatch{
			ListWithContextFunc: func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
				return client.AppsV1().StatefulSets(namespace).List(ctx, opts)
			},
			WatchFuncWithContext: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
				return client.AppsV1().StatefulSets(namespace).Watch(ctx, opts)
			},
		}
	case ResourceReplicaSets:
		lw = &cache.ListWatch{
			ListWithContextFunc: func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
				return client.AppsV1().ReplicaSets(namespace).List(ctx, opts)
			},
			WatchFuncWithContext: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
				return client.AppsV1().ReplicaSets(namespace).Watch(ctx, opts)
			},
		}
	case ResourceControllerRevisions:
		lw = &cache.ListWatch{
			ListWithContextFunc: func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
				return client.AppsV1().ControllerRevisions(namespace).List(ctx, opts)
			},
			WatchFuncWithContext: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
				return client.AppsV1().ControllerRevisions(namespace).Watch(ctx, opts)
			},
		}
	case ResourcePods:
		lw = &cache.ListWatch{
			ListWithContextFunc: func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
				return client.CoreV1().Pods(namespace).List(ctx, opts)
			},
			WatchFuncWithContext: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
				return client.CoreV1().Pods(namespace).Watch(ctx, opts)
			},
		}
	case ResourceSecrets:
		lw = &cache.ListWatch{
			ListWithContextFunc: func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
				opts.LabelSelector = HelmOwnerLabelSelector
				return client.CoreV1().Secrets(namespace).List(ctx, opts)
			},
			WatchFuncWithContext: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
				opts.LabelSelector = HelmOwnerLabelSelector
				return client.CoreV1().Secrets(namespace).Watch(ctx, opts)
			},
		}
	default:
		panic("unsupported resource: " + resource)
	}
	return cache.ToListWatcherWithWatchListSemantics(lw, client)
}

type forcedLabelSelectorLW struct {
	delegate      cache.ListerWatcher
	labelSelector string
}

func withForcedLabelSelector(delegate cache.ListerWatcher, selector string) cache.ListerWatcher {
	return &forcedLabelSelectorLW{
		delegate:      delegate,
		labelSelector: selector,
	}
}

func (f *forcedLabelSelectorLW) IsWatchListSemanticsUnSupported() bool {
	if u, ok := f.delegate.(interface{ IsWatchListSemanticsUnSupported() bool }); ok {
		return u.IsWatchListSemanticsUnSupported()
	}
	return true
}

func (f *forcedLabelSelectorLW) List(options metav1.ListOptions) (runtime.Object, error) {
	options.LabelSelector = f.labelSelector
	return f.delegate.List(options)
}

func (f *forcedLabelSelectorLW) ListWithContext(ctx context.Context, options metav1.ListOptions) (runtime.Object, error) {
	options.LabelSelector = f.labelSelector
	return cache.ToListerWatcherWithContext(f.delegate).ListWithContext(ctx, options)
}

func (f *forcedLabelSelectorLW) Watch(options metav1.ListOptions) (watch.Interface, error) {
	options.LabelSelector = f.labelSelector
	return f.delegate.Watch(options)
}

func (f *forcedLabelSelectorLW) WatchWithContext(ctx context.Context, options metav1.ListOptions) (watch.Interface, error) {
	options.LabelSelector = f.labelSelector
	return cache.ToListerWatcherWithContext(f.delegate).WatchWithContext(ctx, options)
}

func deploymentKeyFromOwnerRefs(ns string, refs []metav1.OwnerReference) (model.WorkloadKey, bool) {
	for i := range refs {
		if refs[i].Controller != nil && *refs[i].Controller && refs[i].Kind == "Deployment" {
			return model.WorkloadKey{Namespace: ns, Kind: model.KindDeployment, Name: refs[i].Name}, true
		}
	}
	return model.WorkloadKey{}, false
}

func workloadKeyFromCROwnerRefs(ns string, refs []metav1.OwnerReference) (model.WorkloadKey, bool) {
	for i := range refs {
		if refs[i].Controller != nil && *refs[i].Controller {
			switch refs[i].Kind {
			case "DaemonSet":
				return model.WorkloadKey{Namespace: ns, Kind: model.KindDaemonSet, Name: refs[i].Name}, true
			case "StatefulSet":
				return model.WorkloadKey{Namespace: ns, Kind: model.KindStatefulSet, Name: refs[i].Name}, true
			}
		}
	}
	return model.WorkloadKey{}, false
}

func appendUniqueKey(list []model.WorkloadKey, k model.WorkloadKey) []model.WorkloadKey {
	for _, existing := range list {
		if existing == k {
			return list
		}
	}
	return append(list, k)
}

func unwrapDeleted(obj any) any {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		return tombstone.Obj
	}
	if tombstone, ok := obj.(*cache.DeletedFinalStateUnknown); ok && tombstone != nil {
		return tombstone.Obj
	}
	return obj
}

func castSlice[T any](items []any) []T {
	if len(items) == 0 {
		return nil
	}
	out := make([]T, 0, len(items))
	for _, item := range items {
		if typed, ok := item.(T); ok {
			out = append(out, typed)
		}
	}
	return out
}
