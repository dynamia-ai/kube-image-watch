package kube_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	"github.com/dynamia-ai/kube-image-watch/internal/clocktest"
	"github.com/dynamia-ai/kube-image-watch/internal/config"
	"github.com/dynamia-ai/kube-image-watch/internal/kube"
	"github.com/dynamia-ai/kube-image-watch/internal/matcher"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

func TestSnapshotBuilderFailedRolloutInitAndPreviewPodIsolation(t *testing.T) {
	now := time.Date(2026, 11, 28, 9, 10, 5, 0, time.FixedZone("CST", 8*3600))
	m, err := matcher.New([]config.TargetRule{
		{
			Namespace:             "app-system",
			Kinds:                 []model.WorkloadKind{model.KindDeployment, model.KindStatefulSet, model.KindDaemonSet},
			IncludeInitContainers: true,
		},
	})
	require.NoError(t, err)
	builder := kube.NewSnapshotBuilder(m)

	replicas := int32(1)
	always := corev1.ContainerRestartPolicyAlways
	deployUID := types.UID("deploy-uid-1")
	rsOldUID := types.UID("rs-old-9")
	rsNewUID := types.UID("rs-new-10")
	ctrlTrue := true

	oldImg := "registry.example.com/public/example-org/web-ui:v1"
	newImg := "registry.example.com/public/example-org/web-ui:v2-broken"
	dOld := "sha256:aaaa111122223333444455556666777788889999aaaabbbbccccddddeeeeffff"
	dPreview := "sha256:ffff9999888877776666555544443333222211110000aaaabbbbccccddddeeee"

	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:  "app-system",
			Name:       "web-ui",
			UID:        deployUID,
			Generation: 10,
			ManagedFields: []metav1.ManagedFieldsEntry{
				{
					Manager:    "kubectl-set",
					Time:       &metav1.Time{Time: now.Add(-time.Minute)},
					FieldsType: "FieldsV1",
					FieldsV1:   &metav1.FieldsV1{Raw: []byte(`{"f:spec":{"f:template":{}}}`)},
				},
			},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "ui"}},
				Spec: corev1.PodSpec{
					InitContainers: []corev1.Container{
						{Name: "db-migrate", Image: "busybox:1.36"},
						{Name: "log-sidecar", Image: "fluentbit:3.0", RestartPolicy: &always},
					},
					Containers: []corev1.Container{
						{Name: "web-ui", Image: newImg},
					},
				},
			},
		},
	}

	rsOld := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         "app-system",
			Name:              "web-ui-old",
			UID:               rsOldUID,
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
			Annotations:       map[string]string{"deployment.kubernetes.io/revision": "9"},
			OwnerReferences:   []metav1.OwnerReference{{UID: deployUID, Kind: "Deployment", Name: "web-ui", Controller: &ctrlTrue}},
		},
		Spec: appsv1.ReplicaSetSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "ui", "pod-template-hash": "old"}},
				Spec: corev1.PodSpec{
					InitContainers: deploy.Spec.Template.Spec.InitContainers,
					Containers:     []corev1.Container{{Name: "web-ui", Image: oldImg}},
				},
			},
		},
	}

	rsNewTmpl := deploy.Spec.Template.DeepCopy()
	rsNewTmpl.Labels["pod-template-hash"] = "new"
	rsNew := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         "app-system",
			Name:              "web-ui-new",
			UID:               rsNewUID,
			CreationTimestamp: metav1.NewTime(now.Add(-time.Minute)),
			Annotations:       map[string]string{"deployment.kubernetes.io/revision": "10"},
			OwnerReferences:   []metav1.OwnerReference{{UID: deployUID, Kind: "Deployment", Name: "web-ui", Controller: &ctrlTrue}},
		},
		Spec: appsv1.ReplicaSetSpec{Template: *rsNewTmpl},
	}

	podOld := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "app-system",
			Name:            "web-ui-old-1",
			OwnerReferences: []metav1.OwnerReference{{UID: rsOldUID, Kind: "ReplicaSet", Name: rsOld.Name, Controller: &ctrlTrue}},
		},
		Spec: rsOld.Spec.Template.Spec,
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			InitContainerStatuses: []corev1.ContainerStatus{
				{
					Name:    "db-migrate",
					ImageID: "busybox@" + dOld,
					Ready:   true,
					State:   corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}},
				},
				{
					Name:    "log-sidecar",
					ImageID: "fluentbit@" + dOld,
					Ready:   true,
					State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				},
			},
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name:    "web-ui",
					ImageID: oldImg + "@" + dOld,
					Ready:   true,
					State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				},
			},
		},
	}

	podNewBroken := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "app-system",
			Name:            "web-ui-new-1",
			OwnerReferences: []metav1.OwnerReference{{UID: rsNewUID, Kind: "ReplicaSet", Name: rsNew.Name, Controller: &ctrlTrue}},
		},
		Spec: rsNew.Spec.Template.Spec,
		Status: corev1.PodStatus{
			Phase:      corev1.PodPending,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}},
			InitContainerStatuses: []corev1.ContainerStatus{
				{
					Name:    "db-migrate",
					ImageID: "busybox@" + dOld,
					State:   corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}},
				},
				{
					Name:    "log-sidecar",
					ImageID: "fluentbit@" + dOld,
					Ready:   true,
					State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				},
			},
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name:  "web-ui",
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}},
				},
			},
		},
	}

	previewPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "app-system",
			Name:      "web-ui-preview",
			Labels:    map[string]string{"app": "ui"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "web-ui", Image: newImg}},
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "web-ui", ImageID: newImg + "@" + dPreview, Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			},
		},
	}

	stsReplicas := int32(3)
	partition := int32(2)
	stsUID := types.UID("sts-uid-1")
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: "app-system", Name: "postgresql", UID: stsUID, Generation: 4},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &stsReplicas,
			UpdateStrategy: appsv1.StatefulSetUpdateStrategy{
				Type:          appsv1.RollingUpdateStatefulSetStrategyType,
				RollingUpdate: &appsv1.RollingUpdateStatefulSetStrategy{Partition: &partition},
			},
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "postgresql", Image: "postgres:16.2"}}},
			},
		},
		Status: appsv1.StatefulSetStatus{
			ObservedGeneration: 4,
			UpdateRevision:     "postgresql-rev2",
		},
	}
	stsPods := []*corev1.Pod{
		makeSTSPod("postgresql-0", stsUID, "postgresql-rev1", "postgres:16.1", dOld, true),
		makeSTSPod("postgresql-1", stsUID, "postgresql-rev1", "postgres:16.1", dOld, true),
		makeSTSPod("postgresql-2", stsUID, "postgresql-rev2", "postgres:16.2", dPreview, true),
	}

	allPods := append([]*corev1.Pod{podOld, podNewBroken, previewPod}, stsPods...)
	snaps := builder.BuildNamespaceWorkloads(kube.NamespaceDataView{
		Deployments:  []*appsv1.Deployment{deploy},
		StatefulSets: []*appsv1.StatefulSet{sts},
		ReplicaSets:  []*appsv1.ReplicaSet{rsOld, rsNew},
		Pods:         allPods,
	}, now)
	require.Len(t, snaps, 2)

	depSnap := snaps[0]
	assert.Equal(t, "10", depSnap.TargetRevision)
	assert.Equal(t, "kubectl-set", depSnap.UpdatedByHint)
	assert.Equal(t, int32(1), depSnap.ReadyReplicas)
	assert.Equal(t, int32(0), depSnap.UpdatedReadyReplicas)
	require.Len(t, depSnap.Containers, 3)

	mainCtr := depSnap.Containers[0]
	assert.Empty(t, mainCtr.TargetDigests)
	require.Len(t, mainCtr.RuntimeGroups, 2)
	assert.Equal(t, []string{"ImagePullBackOff"}, mainCtr.RuntimeGroups[0].WaitingReasons)

	initMigrate := depSnap.Containers[1]
	assert.Equal(t, int32(0), initMigrate.TargetReadyPods)
	assert.Equal(t, int32(1), initMigrate.TargetCompletedPods)

	sidecarInit := depSnap.Containers[2]
	assert.True(t, sidecarInit.IsSidecarInit)
	assert.Equal(t, int32(1), sidecarInit.TargetReadyPods)

	stsSnap := snaps[1]
	assert.Equal(t, int32(3), stsSnap.DesiredReplicas)
	assert.Equal(t, int32(1), stsSnap.TargetDesiredReplicas)
	assert.Equal(t, int32(1), stsSnap.UpdatedReadyReplicas)
}

func TestSnapshotBuilderTieBreakersPendingSTSAndDaemonSetHashPriority(t *testing.T) {
	now := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	m, err := matcher.New([]config.TargetRule{
		{
			Namespace:     "ns1",
			LabelSelector: "watch=enabled",
		},
	})
	require.NoError(t, err)
	builder := kube.NewSnapshotBuilder(m)

	ctrlTrue := true
	replicas := int32(1)
	depUID := types.UID("dep-tie")

	// 1. Deployment with multiple matching ReplicaSets -> picks earliest CreationTimestamp (and Name tie-break).
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "ns1",
			Name:      "web",
			UID:       depUID,
			Labels:    map[string]string{"watch": "enabled"},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "web:v1"}}},
			},
		},
	}
	nonMatchingDeploy := deploy.DeepCopy()
	nonMatchingDeploy.Name = "unlabeled-web"
	nonMatchingDeploy.Labels = map[string]string{"watch": "disabled"}

	tmpl := deploy.Spec.Template.DeepCopy()
	tmpl.Labels["pod-template-hash"] = "h1"
	rsLater := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         "ns1",
			Name:              "web-aaa",
			UID:               "rs-later",
			CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Minute)),
			Annotations:       map[string]string{"deployment.kubernetes.io/revision": "5"},
			OwnerReferences:   []metav1.OwnerReference{{UID: depUID, Kind: "Deployment", Name: "web", Controller: &ctrlTrue}},
		},
		Spec: appsv1.ReplicaSetSpec{Template: *tmpl},
	}
	rsEarliestB := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         "ns1",
			Name:              "web-zzz",
			UID:               "rs-early-b",
			CreationTimestamp: metav1.NewTime(now.Add(-10 * time.Minute)),
			Annotations:       map[string]string{"deployment.kubernetes.io/revision": "3"},
			OwnerReferences:   []metav1.OwnerReference{{UID: depUID, Kind: "Deployment", Name: "web", Controller: &ctrlTrue}},
		},
		Spec: appsv1.ReplicaSetSpec{Template: *tmpl},
	}
	rsEarliestA := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         "ns1",
			Name:              "web-bbb",
			UID:               "rs-early-a",
			CreationTimestamp: metav1.NewTime(now.Add(-10 * time.Minute)),
			Annotations:       map[string]string{"deployment.kubernetes.io/revision": "2"},
			OwnerReferences:   []metav1.OwnerReference{{UID: depUID, Kind: "Deployment", Name: "web", Controller: &ctrlTrue}},
		},
		Spec: appsv1.ReplicaSetSpec{Template: *tmpl},
	}

	// 2. StatefulSet with ObservedGeneration < Generation -> pending!
	stsUID := types.UID("sts-pending")
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:  "ns1",
			Name:       "db",
			UID:        stsUID,
			Generation: 5,
			Labels:     map[string]string{"watch": "enabled"},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "db", Image: "db:v2"}}}},
		},
		Status: appsv1.StatefulSetStatus{
			ObservedGeneration: 4, // lagging!
			UpdateRevision:     "db-old-rev",
		},
	}
	stsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "ns1",
			Name:            "db-0",
			Labels:          map[string]string{appsv1.ControllerRevisionHashLabelKey: "db-old-rev"},
			OwnerReferences: []metav1.OwnerReference{{UID: stsUID, Kind: "StatefulSet", Name: "db", Controller: &ctrlTrue}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "db", Image: "db:v1"}}},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "db", ImageID: "db@sha256:1111111111111111111111111111111111111111111111111111111111111111", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
		},
	}

	// 3. DaemonSet: explicit controller-revision-hash label preferred over name suffix; fallback to suffix when label absent.
	ds1UID := types.UID("ds-label")
	ds1 := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns1", Name: "agent-labeled", UID: ds1UID, Labels: map[string]string{"watch": "enabled"}},
		Spec: appsv1.DaemonSetSpec{
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "agent", Image: "agent:v1"}}}},
		},
		Status: appsv1.DaemonSetStatus{DesiredNumberScheduled: 1},
	}
	crRaw, err := json.Marshal(map[string]any{"spec": map[string]any{"template": ds1.Spec.Template}})
	require.NoError(t, err)
	crLabeled := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "ns1",
			Name:            "agent-labeled-suffix999",
			Labels:          map[string]string{appsv1.ControllerRevisionHashLabelKey: "explicit-hash-123"},
			OwnerReferences: []metav1.OwnerReference{{UID: ds1UID, Kind: "DaemonSet", Name: "agent-labeled", Controller: &ctrlTrue}},
		},
		Revision: 1,
		Data:     k8sruntime.RawExtension{Raw: crRaw},
	}

	ds2UID := types.UID("ds-fallback")
	ds2 := ds1.DeepCopy()
	ds2.Name = "agent-fallback"
	ds2.UID = ds2UID
	crFallback := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "ns1",
			Name:            "agent-fallback-suffix777",
			OwnerReferences: []metav1.OwnerReference{{UID: ds2UID, Kind: "DaemonSet", Name: "agent-fallback", Controller: &ctrlTrue}},
		},
		Revision: 1,
		Data:     k8sruntime.RawExtension{Raw: crRaw},
	}

	snaps := builder.BuildNamespaceWorkloads(kube.NamespaceDataView{
		Deployments:         []*appsv1.Deployment{deploy, nonMatchingDeploy},
		DaemonSets:          []*appsv1.DaemonSet{ds1, ds2},
		StatefulSets:        []*appsv1.StatefulSet{sts},
		ReplicaSets:         []*appsv1.ReplicaSet{rsLater, rsEarliestB, rsEarliestA},
		ControllerRevisions: []*appsv1.ControllerRevision{crLabeled, crFallback},
		Pods:                []*corev1.Pod{stsPod},
	}, now)
	require.Len(t, snaps, 4) // nonMatchingDeploy filtered out by labelSelector!

	assert.Equal(t, "suffix777", snaps[0].TargetRevision)
	assert.Equal(t, "explicit-hash-123", snaps[1].TargetRevision)
	assert.Equal(t, "2", snaps[2].TargetRevision) // rsEarliestA (earliest timestamp + Name "web-bbb" < "web-zzz")!

	stsSnap := snaps[3]
	assert.Equal(t, model.TargetRevisionPending, stsSnap.TargetRevisionState)
	assert.Empty(t, stsSnap.TargetRevision)
	assert.Empty(t, stsSnap.Containers[0].TargetDigests)
	assert.Equal(t, int32(0), stsSnap.Containers[0].TargetTotalPods)
	require.Len(t, stsSnap.Containers[0].RuntimeGroups, 1) // Old pod still visible in RuntimeGroups!
}

func TestStreamHealthMonitorErrorLoopShortConnAndStopNoGoroutineLeak(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))

	t0 := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	fc := clocktest.NewFakeClock(t0)
	staleThreshold := 90 * time.Second
	stableDur := 15 * time.Second

	hm := kube.NewHealthMonitor(fc, []string{"ns1", "idle-ns"}, staleThreshold, stableDur).WithLogger(logger)
	hm.RecordAPIProbe(nil)
	hm.MarkInitialSynced()

	hs := hm.Snapshot(fc.Now())
	assert.Equal(t, model.SyncStatusSynced, hs.SyncStatus)
	assert.Empty(t, hs.UnhealthyStreams)

	fakeLW := newScriptedWatchLW()
	wrapped := hm.WrapListerWatcher(ctx, "ns1", kube.ResourcePods, fakeLW)

	// 1. Premature Watch close without watch.Error (3s < 15s watchStableDuration) marks stream unhealthy!
	fc.Advance(5 * time.Second)
	firstFailTime := fc.Now().Add(3 * time.Second)
	wShort, err := wrapped.Watch(metav1.ListOptions{})
	require.NoError(t, err)
	fc.Advance(3 * time.Second)
	fakeLW.current().Close()
	waitChanClosed(t, wShort.ResultChan())

	hs = hm.Snapshot(fc.Now())
	require.Len(t, hs.UnhealthyStreams, 1)
	assert.Equal(t, firstFailTime, hs.UnhealthyStreams[0].FailingSince)
	assert.Contains(t, logBuf.String(), "kubernetes watch stream unhealthy")

	// 2. Subsequent watch.Error(429) reconnect loop + /version probes preserve firstFailTime!
	fc.Advance(30 * time.Second)
	hm.RecordAPIProbe(nil)

	wErr, err := wrapped.Watch(metav1.ListOptions{})
	require.NoError(t, err)
	assert.Equal(t, firstFailTime, hm.Snapshot(fc.Now()).UnhealthyStreams[0].FailingSince)

	fakeLW.current().SendError(http.StatusTooManyRequests, "rate limited")
	ev := recvEvent(t, wErr.ResultChan())
	assert.Equal(t, watch.Error, ev.Type)
	fakeLW.current().Close()
	waitChanClosed(t, wErr.ResultChan())

	// Past staleThreshold -> SyncStatus becomes stale.
	fc.Advance(60 * time.Second)
	hm.RecordAPIProbe(nil)
	hs = hm.Snapshot(fc.Now())
	assert.Equal(t, model.SyncStatusStale, hs.SyncStatus)
	assert.Equal(t, firstFailTime, hs.UnhealthyStreams[0].FailingSince)

	// 3. Quiet open stream for watchStableDuration (15s) recovers to synced!
	wRecover, err := wrapped.Watch(metav1.ListOptions{})
	require.NoError(t, err)
	require.NoError(t, fc.WaitForActiveTimers(ctx, 1))
	fc.Advance(15 * time.Second)
	waitUntilHealthy(t, hm, fc)
	wRecover.Stop()
	waitStructClosed(t, kube.WatchDoneChan(wRecover))

	// 4. Stop() with unread event pending on unbuffered ResultChan MUST NOT leak pump goroutine!
	wBlocked, err := wrapped.Watch(metav1.ListOptions{})
	require.NoError(t, err)
	// Emit event without reading wBlocked.ResultChan() so pump blocks at iw.outCh <- ev, then call Stop()!
	fakeLW.current().Action(watch.Added, &corev1.Pod{})
	runtime.Gosched()
	wBlocked.Stop()
	waitStructClosed(t, kube.WatchDoneChan(wBlocked))

	// 5. Watch() error (403) recovers on valid Bookmark event.
	fakeLW.SetWatchErr(errors.New("forbidden (403)"))
	_, err = wrapped.Watch(metav1.ListOptions{})
	require.Error(t, err)
	fc.Advance(95 * time.Second)
	assert.Equal(t, model.SyncStatusStale, hm.Snapshot(fc.Now()).SyncStatus)

	fakeLW.SetWatchErr(nil)
	wBookmark, err := wrapped.Watch(metav1.ListOptions{})
	require.NoError(t, err)
	fakeLW.current().Action(watch.Bookmark, &corev1.Pod{})
	_ = recvEvent(t, wBookmark.ResultChan())
	assert.Equal(t, model.SyncStatusSynced, hm.Snapshot(fc.Now()).SyncStatus)
	wBookmark.Stop()
	waitStructClosed(t, kube.WatchDoneChan(wBookmark))
}

func TestScaleToZeroWatcher(t *testing.T) {
	ctx := t.Context()
	const ns = "apps"
	m, err := matcher.New([]config.TargetRule{{Namespace: ns, LabelSelector: "watch=yes"}})
	require.NoError(t, err)
	meta := metav1.ObjectMeta{Namespace: ns, Name: "api", UID: "u1", Generation: 1, Labels: map[string]string{"watch": "yes"}}
	deploy := &appsv1.Deployment{ObjectMeta: meta}
	sts := &appsv1.StatefulSet{ObjectMeta: meta, Spec: appsv1.StatefulSetSpec{Replicas: new(int32(2))}}
	ds := &appsv1.DaemonSet{ObjectMeta: meta, Status: appsv1.DaemonSetStatus{DesiredNumberScheduled: 1}}
	client := fake.NewClientset(deploy, sts, ds)
	w, err := kube.NewWatcher(kube.WatcherOptions{Client: client, Matcher: m, TrackerCfg: config.DefaultConfig().Tracker})
	require.NoError(t, err)
	require.NoError(t, w.StartAndSync(ctx))
	w.EnableLiveUpdates()
	apps := client.AppsV1()
	update := func() *model.ScaleToZero {
		t.Helper()
		deploy.Generation++
		_, updateErr := apps.Deployments(ns).Update(ctx, deploy, metav1.UpdateOptions{})
		require.NoError(t, updateErr)
		return recvWorkloadUpdate(t, w.Updates()).ScaleToZero
	}
	deploy.Spec.Replicas = new(int32)
	scale := update()
	require.NotNil(t, scale)
	assert.Equal(t, int32(1), scale.PreviousReplicas)
	assert.Nil(t, update())
	deploy.Spec.Replicas = new(int32(1))
	assert.Nil(t, update())
	deploy.UID = "u2"
	deploy.Spec.Replicas = new(int32)
	assert.Nil(t, update())
	deploy.Spec.Replicas = new(int32(1))
	deploy.Labels = nil
	assert.Nil(t, update())
	deploy.Spec.Replicas = new(int32)
	deploy.Labels = meta.Labels
	assert.Nil(t, update())

	sts.Spec.Replicas = new(int32)
	sts.Generation++
	_, err = apps.StatefulSets(ns).Update(ctx, sts, metav1.UpdateOptions{})
	require.NoError(t, err)
	scale = recvWorkloadUpdate(t, w.Updates()).ScaleToZero
	require.NotNil(t, scale)
	assert.Equal(t, int32(2), scale.PreviousReplicas)
	ds.Status.DesiredNumberScheduled = 0
	_, err = apps.DaemonSets(ns).UpdateStatus(ctx, ds, metav1.UpdateOptions{})
	require.NoError(t, err)
	assert.Nil(t, recvWorkloadUpdate(t, w.Updates()).ScaleToZero)
}

func TestWatcherRSOwnerReverseIndexOutOfOrderAndNonTargetPruning(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC))
	m, err := matcher.New([]config.TargetRule{
		{Namespace: "ns1", Kinds: []model.WorkloadKind{model.KindDeployment}, Names: []string{"api"}},
	})
	require.NoError(t, err)

	ctrlTrue := true
	deployUID := types.UID("dep-1")
	rsOldUID := types.UID("rs-old")
	rsNewUID := types.UID("rs-new")
	replicas := int32(1)

	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns1", Name: "api", UID: deployUID, Generation: 2},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "api:v2"}}},
			},
		},
	}
	rsOld := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "ns1",
			Name:            "api-old",
			UID:             rsOldUID,
			OwnerReferences: []metav1.OwnerReference{{UID: deployUID, Kind: "Deployment", Name: "api", Controller: &ctrlTrue}},
		},
		Spec: appsv1.ReplicaSetSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api", "pod-template-hash": "old"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "api:v1"}}},
			},
		},
	}
	rsNew := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "ns1",
			Name:            "api-new",
			UID:             rsNewUID,
			OwnerReferences: []metav1.OwnerReference{{UID: deployUID, Kind: "Deployment", Name: "api", Controller: &ctrlTrue}},
		},
		Spec: appsv1.ReplicaSetSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api", "pod-template-hash": "new"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "api:v2"}}},
			},
		},
	}
	podOld := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "ns1",
			Name:            "api-old-pod",
			OwnerReferences: []metav1.OwnerReference{{UID: rsOldUID, Kind: "ReplicaSet", Name: "api-old", Controller: &ctrlTrue}},
		},
		Spec:   rsOld.Spec.Template.Spec,
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}

	client := fake.NewClientset(deploy, rsOld, rsNew, podOld)
	watcher, err := kube.NewWatcher(kube.WatcherOptions{
		Client:     client,
		Matcher:    m,
		TrackerCfg: config.DefaultConfig().Tracker,
		Clock:      fc,
	})
	require.NoError(t, err)
	require.NoError(t, watcher.StartAndSync(ctx))
	watcher.EnableLiveUpdates()

	// Non-target Deployment in same namespace is pruned in O(1) without emitting to Updates().
	nonTarget := deploy.DeepCopy()
	nonTarget.Name = "unrelated-service"
	nonTarget.UID = "dep-unrelated"
	_, err = client.AppsV1().Deployments("ns1").Create(ctx, nonTarget, metav1.CreateOptions{})
	require.NoError(t, err)

	// Delete rsOld BEFORE podOld, then delete podOld -> reverse index still routes podOld deletion to "api"!
	require.NoError(t, client.AppsV1().ReplicaSets("ns1").Delete(ctx, "api-old", metav1.DeleteOptions{}))
	ev1 := recvWorkloadUpdate(t, watcher.Updates())
	assert.Equal(t, "api", ev1.Key.Name)

	require.NoError(t, client.CoreV1().Pods("ns1").Delete(ctx, "api-old-pod", metav1.DeleteOptions{}))
	deadline := time.After(3 * time.Second)
	for {
		select {
		case <-deadline:
			t.Fatal("timed out waiting for ReadyReplicas==0")
		case ev := <-watcher.Updates():
			assert.Equal(t, "api", ev.Key.Name) // Never "unrelated-service"!
			if ev.Snapshot != nil && ev.Snapshot.ReadyReplicas == 0 {
				return
			}
		}
	}
}

func TestOutOfOrderRolloutRestartConvergence(t *testing.T) {
	d1 := "sha256:1111000000000000000000000000000000000000000000000000000000000001"
	d2 := "sha256:2222000000000000000000000000000000000000000000000000000000000002"
	ctrlTrue := true
	replicas := int32(1)
	depUID := types.UID("dep-latest")
	rs1UID := types.UID("rs-rev1")
	rs2UID := types.UID("rs-rev2")

	for _, order := range []string{"deploy-rs-pod", "pod-rs-deploy"} {
		t.Run(order, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC))

			deployV1 := &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Namespace: "ns1", Name: "apiserver", UID: depUID, Generation: 1},
				Spec: appsv1.DeploymentSpec{
					Replicas: &replicas,
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}},
						Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "apiserver:latest"}}},
					},
				},
			}
			rs1 := &appsv1.ReplicaSet{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:       "ns1",
					Name:            "apiserver-r1",
					UID:             rs1UID,
					Annotations:     map[string]string{"deployment.kubernetes.io/revision": "1"},
					OwnerReferences: []metav1.OwnerReference{{UID: depUID, Kind: "Deployment", Name: "apiserver", Controller: &ctrlTrue}},
				},
				Spec: appsv1.ReplicaSetSpec{
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api", "pod-template-hash": "r1"}},
						Spec:       deployV1.Spec.Template.Spec,
					},
				},
			}
			pod1 := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:       "ns1",
					Name:            "apiserver-r1-pod",
					OwnerReferences: []metav1.OwnerReference{{UID: rs1UID, Kind: "ReplicaSet", Name: "apiserver-r1", Controller: &ctrlTrue}},
				},
				Spec: deployV1.Spec.Template.Spec,
				Status: corev1.PodStatus{
					Phase:             corev1.PodRunning,
					Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
					ContainerStatuses: []corev1.ContainerStatus{{Name: "api", ImageID: "apiserver@" + d1, Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
				},
			}

			client := fake.NewClientset(deployV1, rs1, pod1)
			m, err := matcher.New([]config.TargetRule{{Namespace: "ns1"}})
			require.NoError(t, err)
			watcher, err := kube.NewWatcher(kube.WatcherOptions{
				Client:     client,
				Matcher:    m,
				TrackerCfg: config.DefaultConfig().Tracker,
				Clock:      fc,
			})
			require.NoError(t, err)
			require.NoError(t, watcher.StartAndSync(ctx))
			watcher.EnableLiveUpdates()

			deployRestarted := deployV1.DeepCopy()
			deployRestarted.Generation = 2
			deployRestarted.Spec.Template.Annotations = map[string]string{"kubectl.kubernetes.io/restartedAt": "2026-11-28T12:05:00Z"}

			rs2Tmpl := deployRestarted.Spec.Template.DeepCopy()
			rs2Tmpl.Labels["pod-template-hash"] = "r2"
			rs2 := &appsv1.ReplicaSet{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:       "ns1",
					Name:            "apiserver-r2",
					UID:             rs2UID,
					Annotations:     map[string]string{"deployment.kubernetes.io/revision": "2"},
					OwnerReferences: []metav1.OwnerReference{{UID: depUID, Kind: "Deployment", Name: "apiserver", Controller: &ctrlTrue}},
				},
				Spec: appsv1.ReplicaSetSpec{Template: *rs2Tmpl},
			}
			pod2 := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:       "ns1",
					Name:            "apiserver-r2-pod",
					OwnerReferences: []metav1.OwnerReference{{UID: rs2UID, Kind: "ReplicaSet", Name: "apiserver-r2", Controller: &ctrlTrue}},
				},
				Spec: deployRestarted.Spec.Template.Spec,
				Status: corev1.PodStatus{
					Phase:             corev1.PodRunning,
					Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
					ContainerStatuses: []corev1.ContainerStatus{{Name: "api", ImageID: "apiserver@" + d2, Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
				},
			}

			if order == "deploy-rs-pod" {
				_, err = client.AppsV1().Deployments("ns1").Update(ctx, deployRestarted, metav1.UpdateOptions{})
				require.NoError(t, err)
				_, err = client.AppsV1().ReplicaSets("ns1").Create(ctx, rs2, metav1.CreateOptions{})
				require.NoError(t, err)
				_, err = client.CoreV1().Pods("ns1").Create(ctx, pod2, metav1.CreateOptions{})
				require.NoError(t, err)
			} else {
				_, err = client.CoreV1().Pods("ns1").Create(ctx, pod2, metav1.CreateOptions{})
				require.NoError(t, err)
				_, err = client.AppsV1().ReplicaSets("ns1").Create(ctx, rs2, metav1.CreateOptions{})
				require.NoError(t, err)
				_, err = client.AppsV1().Deployments("ns1").Update(ctx, deployRestarted, metav1.UpdateOptions{})
				require.NoError(t, err)
			}

			deadline := time.After(3 * time.Second)
			for {
				select {
				case <-deadline:
					t.Fatal("timed out waiting for converged snapshot")
				case ev := <-watcher.Updates():
					if ev.Snapshot != nil &&
						ev.Snapshot.TargetRevision == "2" &&
						len(ev.Snapshot.Containers[0].TargetDigests) == 1 &&
						ev.Snapshot.Containers[0].TargetDigests[0] == d2 {
						return
					}
				}
			}
		})
	}
}

func makeSTSPod(name string, stsUID types.UID, rev, img, digest string, ready bool) *corev1.Pod {
	ctrl := true
	cond := corev1.ConditionFalse
	if ready {
		cond = corev1.ConditionTrue
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "app-system",
			Name:            name,
			Labels:          map[string]string{appsv1.ControllerRevisionHashLabelKey: rev},
			OwnerReferences: []metav1.OwnerReference{{UID: stsUID, Kind: "StatefulSet", Name: "postgresql", Controller: &ctrl}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "postgresql", Image: img}}},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: cond}},
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "postgresql", ImageID: img + "@" + digest, Ready: ready, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			},
		},
	}
}

func waitUntilHealthy(t *testing.T, hm *kube.HealthMonitor, fc *clocktest.FakeClock) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		hs := hm.Snapshot(fc.Now())
		if hs.SyncStatus == model.SyncStatusSynced && len(hs.UnhealthyStreams) == 0 {
			return
		}
		runtime.Gosched()
	}
	hs := hm.Snapshot(fc.Now())
	require.Equal(t, model.SyncStatusSynced, hs.SyncStatus, "unhealthy=%+v", hs.UnhealthyStreams)
}

func recvEvent(t *testing.T, ch <-chan watch.Event) watch.Event {
	t.Helper()
	select {
	case ev, ok := <-ch:
		require.True(t, ok, "watch channel closed unexpectedly")
		return ev
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for watch event")
		return watch.Event{}
	}
}

func recvWorkloadUpdate(t *testing.T, ch <-chan kube.WorkloadUpdateEvent) kube.WorkloadUpdateEvent {
	t.Helper()
	select {
	case ev, ok := <-ch:
		require.True(t, ok, "updates channel closed unexpectedly")
		return ev
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for workload update")
		return kube.WorkloadUpdateEvent{}
	}
}

func waitChanClosed(t *testing.T, ch <-chan watch.Event) {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("timed out waiting for watch channel close")
		}
	}
}

func waitStructClosed(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for instrumentedWatch pump exit")
	}
}

type scriptedWatch struct {
	ch   chan watch.Event
	once sync.Once
}

func newScriptedWatch() *scriptedWatch {
	return &scriptedWatch{ch: make(chan watch.Event, 8)}
}

func (sw *scriptedWatch) Stop() {
	sw.Close()
}

func (sw *scriptedWatch) Close() {
	sw.once.Do(func() {
		close(sw.ch)
	})
}

func (sw *scriptedWatch) ResultChan() <-chan watch.Event {
	return sw.ch
}

func (sw *scriptedWatch) SendError(code int32, msg string) {
	sw.ch <- watch.Event{
		Type:   watch.Error,
		Object: &metav1.Status{Code: code, Reason: metav1.StatusReasonTooManyRequests, Message: msg},
	}
}

func (sw *scriptedWatch) Action(evType watch.EventType, obj k8sruntime.Object) {
	sw.ch <- watch.Event{Type: evType, Object: obj}
}

type scriptedWatchLW struct {
	mu       sync.Mutex
	watchErr error
	last     *scriptedWatch
}

func newScriptedWatchLW() *scriptedWatchLW {
	return &scriptedWatchLW{}
}

func (s *scriptedWatchLW) SetWatchErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.watchErr = err
}

func (s *scriptedWatchLW) current() *scriptedWatch {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last
}

func (s *scriptedWatchLW) List(_ metav1.ListOptions) (k8sruntime.Object, error) {
	return &corev1.PodList{}, nil
}

func (s *scriptedWatchLW) Watch(_ metav1.ListOptions) (watch.Interface, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.watchErr != nil {
		return nil, s.watchErr
	}
	w := newScriptedWatch()
	s.last = w
	return w, nil
}

var _ cache.ListerWatcher = (*scriptedWatchLW)(nil)

func TestDecodeHelmReleaseGzipPlainLimitCorruptionAndNoValuesLeak(t *testing.T) {
	sensitiveValue := "SUPER_SENSITIVE_DB_PASSWORD_VALUE_999"
	sensitiveManifest := "SUPER_SENSITIVE_MANIFEST_TLS_KEY_888"
	longHookDesc := "Upgrade failed calling https://open.feishu.cn/open-apis/bot/v2/hook/leak-tok-123 with secret=my-sec: " + strings.Repeat("诊断详情", 90)

	rawPayload := map[string]any{
		"name":      "gpu-stack",
		"namespace": "ml-system",
		"version":   55,
		"info": map[string]any{
			"status":        "failed",
			"description":   longHookDesc,
			"last_deployed": "2026-11-28T10:15:30+08:00",
		},
		"chart": map[string]any{
			"metadata": map[string]any{
				"name":       "gpu-stack",
				"version":    "0.22.3",
				"appVersion": "v1.4.0",
			},
		},
		"config": map[string]any{
			"databasePassword": sensitiveValue,
		},
		"manifest": sensitiveManifest,
	}
	jsonBytes, err := json.Marshal(rawPayload)
	require.NoError(t, err)

	// 1. Standard double-encoded (base64 of gzipped JSON) Helm v3/v4 Secret.
	gzSec := makeHelmSecret("ml-system", "gpu-stack", 55, "failed", encodeHelmPayload(t, jsonBytes, true))
	decoded, ok := kube.DecodeHelmRelease(gzSec, "my-sec")
	require.True(t, ok)
	assert.Equal(t, "gpu-stack", decoded.Name)
	assert.Equal(t, 55, decoded.Revision)
	assert.Equal(t, "failed", decoded.Status)
	assert.Equal(t, "gpu-stack", decoded.ChartName)
	assert.Equal(t, "0.22.3", decoded.ChartVersion)
	assert.Equal(t, "v1.4.0", decoded.AppVersion)
	assert.NotContains(t, decoded.Description, "leak-tok-123")
	assert.NotContains(t, decoded.Description, "my-sec")
	assert.LessOrEqual(t, utf8.RuneCountInString(decoded.Description), kube.MaxHelmDescriptionRunes+3)

	// Ensure values (config) and manifest are NEVER present in decoded struct or assembled HelmReleaseSnapshot JSON.
	hm, err := matcher.NewHelmMatcher([]config.HelmTargetRule{{Namespace: "ml-system"}})
	require.NoError(t, err)
	sb := kube.NewSnapshotBuilder(nil).WithHelmMatcher(hm, "my-sec")
	snaps := sb.BuildNamespaceHelmReleases("ml-system", []*corev1.Secret{gzSec}, time.Now())
	require.Len(t, snaps, 1)
	snapJSON, err := json.Marshal(snaps[0])
	require.NoError(t, err)
	assert.NotContains(t, string(snapJSON), sensitiveValue)
	assert.NotContains(t, string(snapJSON), sensitiveManifest)
	assert.NotContains(t, string(snapJSON), "leak-tok-123")

	// 2. Uncompressed (base64 of plain JSON without gzip) compatibility.
	plainSec := makeHelmSecret("ml-system", "gpu-stack", 54, "deployed", encodeHelmPayload(t, jsonBytes, false))
	decodedPlain, ok := kube.DecodeHelmRelease(plainSec)
	require.True(t, ok)
	assert.Equal(t, "gpu-stack", decodedPlain.Name)

	// 3. 16 MiB decompression bomb protection: 17 MiB of spaces inside valid JSON compresses to a few KB, MUST be rejected!
	var bombBuf bytes.Buffer
	gzWriter := gzip.NewWriter(&bombBuf)
	_, err = gzWriter.Write([]byte(`{"name":"bomb","version":1,"info":{"status":"deployed"},"pad":"`))
	require.NoError(t, err)
	chunk := bytes.Repeat([]byte("A"), 64*1024)
	for range (kube.MaxHelmReleaseBytes / len(chunk)) + 8 {
		_, err = gzWriter.Write(chunk)
		require.NoError(t, err)
	}
	_, err = gzWriter.Write([]byte(`"}`))
	require.NoError(t, err)
	require.NoError(t, gzWriter.Close())

	bombB64 := []byte(base64.StdEncoding.EncodeToString(bombBuf.Bytes()))
	bombSec := makeHelmSecret("ml-system", "bomb", 1, "deployed", bombB64)
	_, ok = kube.DecodeHelmRelease(bombSec)
	assert.False(t, ok, "payload exceeding 16 MiB limit must be rejected")

	// 4. Non-helm Secret (Opaque / TLS) and corrupted base64/gzip/JSON are safely skipped.
	tlsSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ml-system", Name: "tls-cert", Labels: map[string]string{"owner": "helm"}},
		Type:       corev1.SecretTypeTLS,
		Data:       map[string][]byte{"release": encodeHelmPayload(t, jsonBytes, true)},
	}
	_, ok = kube.DecodeHelmRelease(tlsSec)
	assert.False(t, ok)

	corruptB64 := makeHelmSecret("ml-system", "bad1", 1, "deployed", []byte("!!!not-base64!!!"))
	_, ok = kube.DecodeHelmRelease(corruptB64)
	assert.False(t, ok)

	corruptGzip := makeHelmSecret("ml-system", "bad2", 1, "deployed", []byte(base64.StdEncoding.EncodeToString([]byte{0x1f, 0x8b, 0x08, 0xff, 0x00})))
	_, ok = kube.DecodeHelmRelease(corruptGzip)
	assert.False(t, ok)
}

func TestHelmSnapshotDualLayerPendingAndWatcherLabelSelectorAndStreamHealth(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC))

	// 1. When helmTargets is empty, NO secrets stream is registered or watched!
	mWorkloads, err := matcher.New([]config.TargetRule{{Namespace: "ns-workload"}})
	require.NoError(t, err)
	var mu sync.Mutex
	var watchedResources []string

	clientEmptyHelm := fake.NewClientset()
	wNoHelm, err := kube.NewWatcher(kube.WatcherOptions{
		Client:     clientEmptyHelm,
		Matcher:    mWorkloads,
		TrackerCfg: config.DefaultConfig().Tracker,
		Clock:      fc,
		ListerWatcherFactory: func(_ kubernetes.Interface, ns, res string) cache.ListerWatcher {
			mu.Lock()
			watchedResources = append(watchedResources, ns+"/"+res)
			mu.Unlock()
			return &recordingSecretLW{res: res}
		},
	})
	require.NoError(t, err)
	require.NoError(t, wNoHelm.StartAndSync(ctx))
	mu.Lock()
	for _, r := range watchedResources {
		assert.NotContains(t, r, "secrets", "empty helmTargets must not start any Secret informer")
	}
	mu.Unlock()

	// 2. When helmTargets is configured:
	//    - Enforces LabelSelector: "owner=helm" on List & Watch;
	//    - Dual-layer snapshot tracks DeployedRevision (54) + LatestRevision (55 failed) + PendingRevision (56 pending-upgrade);
	//    - Independent secrets stream failure triggers stale even while /version API probes succeed!
	hm, err := matcher.NewHelmMatcher([]config.HelmTargetRule{
		{Namespace: "ns-helm", Releases: []string{"gpu-stack"}, DisplayName: "GPU Stack"},
	})
	require.NoError(t, err)

	sec53Superseded := buildHelmTestSecret(t, "gpu-stack", 53, "superseded", "0.21.0", "v1.3.0", "Superseded")
	sec54Deployed := buildHelmTestSecret(t, "gpu-stack", 54, "deployed", "0.22.0", "v1.4.0", "Upgrade complete")
	sec55Failed := buildHelmTestSecret(t, "gpu-stack", 55, "failed", "0.23.0", "v1.5.0", "Upgrade failed: timed out")
	sec56Pending := buildHelmTestSecret(t, "gpu-stack", 56, "pending-upgrade", "0.23.1", "v1.5.1", "Preparing upgrade")
	secUnmatched := buildHelmTestSecret(t, "unrelated-release", 1, "deployed", "0.1.0", "v0.1.0", "Install complete")

	secLW := &recordingSecretLW{
		res: kube.ResourceSecrets,
		initialSecrets: []corev1.Secret{
			*sec53Superseded,
			*sec54Deployed,
			*sec55Failed,
			*sec56Pending,
			*secUnmatched,
		},
	}

	wHelmOnly, err := kube.NewWatcher(kube.WatcherOptions{
		Client:      clientEmptyHelm,
		HelmMatcher: hm,
		TrackerCfg:  config.DefaultConfig().Tracker,
		Clock:       fc,
		ListerWatcherFactory: func(_ kubernetes.Interface, ns, res string) cache.ListerWatcher {
			assert.Equal(t, "ns-helm", ns)
			assert.Equal(t, kube.ResourceSecrets, res, "helm-only namespace must ONLY watch secrets")
			return secLW
		},
	})
	require.NoError(t, err)
	require.NoError(t, wHelmOnly.StartAndSync(ctx))

	assert.Equal(t, "owner=helm", secLW.LastListSelector())
	require.Eventually(t, func() bool {
		return secLW.LastWatchSelector() == "owner=helm"
	}, 2*time.Second, 10*time.Millisecond)

	snaps := wHelmOnly.ListMatchedHelmReleases(fc.Now())
	require.Len(t, snaps, 1)
	hr := snaps[0]
	assert.Equal(t, "GPU Stack", hr.DisplayName)
	assert.Equal(t, 55, hr.LatestRevision)
	assert.Equal(t, "failed", hr.LatestStatus)
	assert.Equal(t, "0.23.0", hr.LatestChartVersion)
	assert.Equal(t, 54, hr.DeployedRevision)
	assert.Equal(t, "0.22.0", hr.DeployedChartVersion)
	assert.Equal(t, 56, hr.PendingRevision)
	assert.Equal(t, "pending-upgrade", hr.PendingStatus)

	// Simulate persistent secrets RBAC 403 error while /version API probe keeps succeeding -> enters stale!
	secLW.SetPersistentErr(errors.New("secrets is forbidden"))
	secLW.SendWatchError(http.StatusForbidden, "secrets is forbidden")
	waitUntilStreamUnhealthy(t, wHelmOnly.Health(), fc)

	fc.Advance(95 * time.Second)
	wHelmOnly.Health().RecordAPIProbe(nil)

	hs := wHelmOnly.HealthSnapshot(fc.Now())
	assert.True(t, hs.APIReachable)
	assert.Equal(t, model.SyncStatusStale, hs.SyncStatus)
	require.Len(t, hs.UnhealthyStreams, 1)
	assert.Equal(t, "ns-helm", hs.UnhealthyStreams[0].Namespace)
	assert.Equal(t, kube.ResourceSecrets, hs.UnhealthyStreams[0].Resource)
}

func TestHelmRetainedUninstallDoesNotExposeAnActiveRelease(t *testing.T) {
	hm, err := matcher.NewHelmMatcher([]config.HelmTargetRule{{Namespace: "ns-helm"}})
	require.NoError(t, err)
	builder := kube.NewSnapshotBuilder(nil).WithHelmMatcher(hm)
	key := model.HelmReleaseKey{Namespace: "ns-helm", Name: "app"}
	deployed := buildHelmTestSecret(t, key.Name, 1, "deployed", "0.1.0", "v1", "")
	uninstalled := buildHelmTestSecret(t, key.Name, 2, "uninstalled", "0.2.0", "v2", "")
	now := time.Now()
	history := []*corev1.Secret{deployed, uninstalled}
	assert.Empty(t, builder.BuildNamespaceHelmReleases(key.Namespace, history, now))
	_, exists := builder.BuildSingleHelmRelease(key, history, now)
	assert.False(t, exists)

	failedReinstall := buildHelmTestSecret(t, key.Name, 3, "failed", "0.3.0", "v3", "")
	snap, exists := builder.BuildSingleHelmRelease(key, append(history, failedReinstall), now)
	require.True(t, exists)
	assert.Equal(t, 3, snap.LatestRevision)
	assert.Zero(t, snap.DeployedRevision)
}

func waitUntilStreamUnhealthy(t *testing.T, hm *kube.HealthMonitor, fc *clocktest.FakeClock) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(hm.Snapshot(fc.Now()).UnhealthyStreams) > 0 {
			return
		}
		runtime.Gosched()
	}
	require.NotEmpty(t, hm.Snapshot(fc.Now()).UnhealthyStreams, "expected unhealthy stream")
}

func encodeHelmPayload(t *testing.T, jsonBytes []byte, compress bool) []byte {
	t.Helper()
	raw := jsonBytes
	if compress {
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		_, err := gz.Write(jsonBytes)
		require.NoError(t, err)
		require.NoError(t, gz.Close())
		raw = buf.Bytes()
	}
	return []byte(base64.StdEncoding.EncodeToString(raw))
}

func makeHelmSecret(ns, relName string, rev int, status string, dataRelease []byte) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns,
			Name:      fmt.Sprintf("sh.helm.release.v1.%s.v%d", relName, rev),
			Labels: map[string]string{
				"owner":   "helm",
				"name":    relName,
				"status":  status,
				"version": fmt.Sprintf("%d", rev),
			},
		},
		Type: kube.HelmReleaseObjectType,
		Data: map[string][]byte{
			"release": dataRelease,
		},
	}
}

func buildHelmTestSecret(
	t *testing.T,
	relName string,
	rev int,
	status, chartVer, appVer, desc string,
) *corev1.Secret {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"name":      relName,
		"namespace": "ns-helm",
		"version":   rev,
		"info": map[string]any{
			"status":        status,
			"description":   desc,
			"last_deployed": "2026-11-28T12:00:00Z",
		},
		"chart": map[string]any{
			"metadata": map[string]any{
				"name":       relName,
				"version":    chartVer,
				"appVersion": appVer,
			},
		},
	})
	require.NoError(t, err)
	return makeHelmSecret("ns-helm", relName, rev, status, encodeHelmPayload(t, payload, true))
}

type recordingSecretLW struct {
	mu             sync.Mutex
	res            string
	initialSecrets []corev1.Secret
	persistentErr  error
	listSelector   string
	watchSelector  string
	lastWatch      *scriptedWatch
}

func (r *recordingSecretLW) IsWatchListSemanticsUnSupported() bool { return true }

func (r *recordingSecretLW) SetPersistentErr(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.persistentErr = err
}

func (r *recordingSecretLW) List(opts metav1.ListOptions) (k8sruntime.Object, error) {
	r.mu.Lock()
	r.listSelector = opts.LabelSelector
	err := r.persistentErr
	items := slices.Clone(r.initialSecrets)
	r.mu.Unlock()
	if err != nil {
		return nil, err
	}
	switch r.res {
	case kube.ResourceDeployments:
		return &appsv1.DeploymentList{}, nil
	case kube.ResourceDaemonSets:
		return &appsv1.DaemonSetList{}, nil
	case kube.ResourceStatefulSets:
		return &appsv1.StatefulSetList{}, nil
	case kube.ResourceReplicaSets:
		return &appsv1.ReplicaSetList{}, nil
	case kube.ResourceControllerRevisions:
		return &appsv1.ControllerRevisionList{}, nil
	case kube.ResourcePods:
		return &corev1.PodList{}, nil
	case kube.ResourceSecrets:
		return &corev1.SecretList{Items: items}, nil
	default:
		return &corev1.PodList{}, nil
	}
}

func (r *recordingSecretLW) Watch(opts metav1.ListOptions) (watch.Interface, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.watchSelector = opts.LabelSelector
	if r.persistentErr != nil {
		return nil, r.persistentErr
	}
	sw := newScriptedWatch()
	r.lastWatch = sw
	return sw, nil
}

func (r *recordingSecretLW) LastListSelector() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.listSelector
}

func (r *recordingSecretLW) LastWatchSelector() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.watchSelector
}

func (r *recordingSecretLW) SendWatchError(code int32, msg string) {
	r.mu.Lock()
	sw := r.lastWatch
	r.mu.Unlock()
	if sw != nil {
		sw.SendError(code, msg)
		sw.Close()
	}
}
