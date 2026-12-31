package tracker_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dynamia-ai/kube-image-watch/internal/app"
	"github.com/dynamia-ai/kube-image-watch/internal/clocktest"
	"github.com/dynamia-ai/kube-image-watch/internal/config"
	"github.com/dynamia-ai/kube-image-watch/internal/kube"
	"github.com/dynamia-ai/kube-image-watch/internal/matcher"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
	"github.com/dynamia-ai/kube-image-watch/internal/notify"
	"github.com/dynamia-ai/kube-image-watch/internal/notify/feishu"
	"github.com/dynamia-ai/kube-image-watch/internal/state"
	"github.com/dynamia-ai/kube-image-watch/internal/tracker"
)

const (
	digA = "sha256:aaaa000000000000000000000000000000000000000000000000000000000001"
	digB = "sha256:bbbb000000000000000000000000000000000000000000000000000000000002"
	digC = "sha256:cccc000000000000000000000000000000000000000000000000000000000003"
)

func TestScaleToZero(t *testing.T) {
	ctx := t.Context()
	fc := clocktest.NewFakeClock(time.Now())
	key := model.WorkloadKey{Namespace: "apps", Kind: model.KindDeployment, Name: "api"}
	up := singleCtrWorkload(key, "u1", "app:v1", []string{digA}, 1, 1, 1)
	zero := singleCtrWorkload(key, "u1", "app:v1", nil, 0, 0, 0)
	src := newFakeWorkloadSource([]model.WorkloadSnapshot{up}, nil)
	rec := newRecordingNotifier()
	store := &faultInjectableStore{}
	coord := startTestCoordinator(ctx, t, fc, src, rec, store, []config.TargetRule{{Namespace: key.Namespace}}, 5, false)

	zero.Generation = 2
	src.emitScaleToZero(zero, 2, 1)
	src.Emit(zero)
	require.NoError(t, coord.Sync(ctx))
	require.Equal(t, 1, coord.Snapshot().NotifierHealth.PendingChanges)
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	pages := rec.SentPages()
	require.Len(t, pages, 1)
	require.Len(t, pages[0].Items, 1)
	card := feishu.RenderChangeCard(pages[0], "")
	assert.Contains(t, card.Header.Title.Content, "缩容至 0")
	assert.Contains(t, card.Body.Elements[0].Content, key.String())
	assert.Contains(t, card.Body.Elements[0].Content, "1 → 0")
	src.emitScaleToZero(zero, 2, 1)
	require.NoError(t, coord.Sync(ctx))
	assert.Zero(t, coord.Snapshot().NotifierHealth.PendingChanges)
	saved, ok := store.Latest()
	require.True(t, ok)
	assert.Equal(t, []string{digA}, saved.Workloads[0].Containers[0].LastKnownDigests)
}

func TestScaleToZeroRetryAfterRecovery(t *testing.T) {
	ctx := t.Context()
	fc := clocktest.NewFakeClock(time.Now())
	key := model.WorkloadKey{Namespace: "apps", Kind: model.KindStatefulSet, Name: "db"}
	zero := singleCtrWorkload(key, "u1", "app:v1", nil, 0, 0, 0)
	up := singleCtrWorkload(key, "u1", "app:v1", []string{digA}, 3, 3, 3)
	src := newFakeWorkloadSource([]model.WorkloadSnapshot{zero}, nil)
	rec := newRecordingNotifier()
	coord := startTestCoordinator(ctx, t, fc, src, rec, state.NewNoopStore(), []config.TargetRule{{Namespace: key.Namespace}}, 5, true)
	assert.Zero(t, coord.Snapshot().NotifierHealth.PendingChanges)

	// Readiness and partitioned rollout targets may drop to zero without scaling down.
	src.Emit(up)
	partitioned := singleCtrWorkload(key, "u1", "app:v1", nil, 2, 0, 0)
	partitioned.TargetDesiredReplicas = 0
	src.Emit(partitioned)
	require.NoError(t, coord.Sync(ctx))
	assert.Zero(t, coord.Snapshot().NotifierHealth.PendingChanges)

	// The cached snapshot has already recovered by the time the callback runs.
	src.emitScaleToZero(up, 4, 2)
	rec.SetHook(func(model.ChangePage) error { return &notify.DeliveryError{Kind: notify.DeliveryRetryableUncertain} })
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.AttemptedPages(), 1)

	zero.Generation = 6
	src.emitScaleToZero(zero, 6, 3)
	src.Emit(up)
	require.NoError(t, coord.Sync(ctx))
	assert.Equal(t, 2, coord.Snapshot().NotifierHealth.PendingChanges)
	rec.SetHook(nil)
	fc.Advance(5 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 1)
	assert.Equal(t, rec.AttemptedPages()[0].Items, rec.SentPages()[0].Items)
	assert.Equal(t, int32(2), rec.SentPages()[0].Items[0].OldDesiredReplicas)
	assert.Equal(t, 1, coord.Snapshot().NotifierHealth.PendingChanges)
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	pages := rec.SentPages()
	require.Len(t, pages, 2)
	require.Len(t, pages[1].Items, 1)
	assert.Equal(t, int32(3), pages[1].Items[0].OldDesiredReplicas)
	assert.Contains(t, feishu.RenderChangeCard(pages[1], "").Body.Elements[0].Content, "恢复至 `3`")
	assert.Zero(t, coord.Snapshot().NotifierHealth.PendingChanges)
}

func TestScaleToZeroPersistedRecovery(t *testing.T) {
	var fc *clocktest.FakeClock
	key := model.WorkloadKey{Namespace: "apps", Kind: model.KindDeployment, Name: "api"}
	up := singleCtrWorkload(key, "u1", "app:v1", []string{digA}, 2, 2, 2)
	zero := singleCtrWorkload(key, "u1", "app:v1", nil, 0, 0, 0)
	zero.Generation = 2
	store := &faultInjectableStore{}
	rec := newRecordingNotifier()
	start := func(ctx context.Context, snap model.WorkloadSnapshot) *tracker.Coordinator {
		fc = clocktest.NewFakeClock(time.Now())
		src := newFakeWorkloadSource([]model.WorkloadSnapshot{snap}, nil)
		return startTestCoordinator(ctx, t, fc, src, rec, store, []config.TargetRule{{Namespace: key.Namespace}}, 5, true)
	}
	ctx, stop := context.WithCancel(t.Context())
	start(ctx, up)
	stop()

	ctx, stop = context.WithCancel(t.Context())
	rec.SetHook(func(model.ChangePage) error { return &notify.DeliveryError{Kind: notify.DeliveryRetryableDefinite} })
	coord := start(ctx, zero)
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.AttemptedPages(), 1)
	stop()

	// A restart after recovery still owes the failed notification exactly once.
	ctx, stop = context.WithCancel(t.Context())
	rec.SetHook(nil)
	coord = start(ctx, up)
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 1)
	assert.Equal(t, int32(2), rec.SentPages()[0].Items[0].OldDesiredReplicas)
	assert.Equal(t, up.DesiredReplicas, rec.SentPages()[0].Items[0].Workload.DesiredReplicas)
	stop()

	zero.UID = "replacement"
	coord = start(t.Context(), zero)
	assert.Zero(t, coord.Snapshot().NotifierHealth.PendingChanges)
}

func TestScaleToZeroBufferedCallbacks(t *testing.T) {
	key := model.WorkloadKey{Namespace: "apps", Kind: model.KindDeployment, Name: "api"}
	rules := []config.TargetRule{{Namespace: key.Namespace}}
	up := singleCtrWorkload(key, "u1", "app:v1", nil, 1, 0, 0)
	zero := singleCtrWorkload(key, "u1", "app:v1", nil, 0, 0, 0)
	zero.Generation = 2
	for _, tc := range []struct {
		name       string
		generation int64
		previous   map[int64]int32
	}{
		{"once", 3, map[int64]int32{2: 1}},
		{"twice", 5, map[int64]int32{2: 1, 4: 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc := clocktest.NewFakeClock(time.Now())
			store := &faultInjectableStore{}
			rec := newRecordingNotifier()
			ctx, stop := context.WithCancel(t.Context())
			startTestCoordinator(ctx, t, fc, newFakeWorkloadSource([]model.WorkloadSnapshot{up}, nil), rec, store, rules, 5, true)
			stop()

			current := singleCtrWorkload(key, "u1", "app:v2", nil, 0, 0, 0)
			current.Generation = tc.generation
			src := newFakeWorkloadSource([]model.WorkloadSnapshot{current}, nil)
			src.emitScaleToZero(zero, 2, 1)
			if tc.generation == 5 {
				recovered := singleCtrWorkload(key, "u1", "app:v1", nil, 3, 0, 0)
				recovered.Generation = 3
				src.Emit(recovered)
				again := zero
				again.Generation = 4
				src.emitScaleToZero(again, 4, 3)
			}
			src.Emit(current)

			cfg := config.DefaultConfig()
			cfg.Cluster.Name = "test-cluster"
			cfg.Targets = rules
			cfg.Tracker.NotifyWorkloadLifecycle = true
			cfg.Tracker.DebounceWindow = 0
			m, err := matcher.New(rules)
			require.NoError(t, err)
			src.SetMatcher(m)
			coord, err := tracker.NewCoordinator(tracker.Options{
				ClusterIdentity:    model.ClusterIdentity{Name: cfg.Cluster.Name, APIServer: "https://127.0.0.1:6443"},
				TargetsFingerprint: cfg.TargetsFingerprint(), TrackerCfg: cfg.Tracker, MaxPagesPerFlush: 5,
				Matcher: m, Source: src, Notifier: rec, StateStore: store, Clock: fc,
			})
			require.NoError(t, err)
			require.NoError(t, coord.Bootstrap(t.Context()))
			go func() { _ = coord.Run(t.Context()) }()
			require.NoError(t, coord.WaitIdle(t.Context()))
			pages := rec.SentPages()
			require.Len(t, pages, 1)
			require.Len(t, pages[0].Items, len(tc.previous)+1)
			previous := make(map[int64]int32)
			var images []string
			for _, item := range pages[0].Items {
				switch item.Kind {
				case model.ChangeScaledToZero:
					previous[item.Workload.Generation] = item.OldDesiredReplicas
				case model.ChangeSpecUpdated:
					images = append(images, item.NewSpecImage)
				default:
					t.Fatalf("unexpected change %v", item.Kind)
				}
			}
			assert.Equal(t, tc.previous, previous)
			assert.Equal(t, []string{"app:v2"}, images)
			assert.Zero(t, coord.Snapshot().NotifierHealth.PendingChanges)
		})
	}
}

func TestScaleToZeroSilentSnapshot(t *testing.T) {
	key := model.WorkloadKey{Namespace: "apps", Kind: model.KindStatefulSet, Name: "db"}
	rules := []config.TargetRule{{Namespace: key.Namespace}}
	up := singleCtrWorkload(key, "u1", "app:v1", nil, 2, 0, 0)
	for _, tc := range []struct {
		name                            string
		restart, uncertain, replacement bool
		want                            []int64
	}{
		{name: "restart before callback", restart: true, want: []int64{2}},
		{name: "callback arrives", want: []int64{2}},
		{name: "older uncertain delivery", restart: true, uncertain: true, want: []int64{2, 4}},
		{name: "replacement starts at zero", restart: true, replacement: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			fc := clocktest.NewFakeClock(time.Now())
			store := &faultInjectableStore{}
			rec := newRecordingNotifier()
			src := newFakeWorkloadSource([]model.WorkloadSnapshot{up}, nil)
			coord := startTestCoordinator(ctx, t, fc, src, rec, store, rules, 5, true)
			zero := singleCtrWorkload(key, "u1", "app:v1", nil, 0, 0, 0)
			zero.Generation = 2
			previous := up.DesiredReplicas
			if tc.uncertain {
				rec.SetHook(func(model.ChangePage) error { return &notify.DeliveryError{Kind: notify.DeliveryRetryableUncertain} })
				src.emitScaleToZero(zero, 2, previous)
				require.NoError(t, coord.Sync(ctx))
				fc.Advance(10 * time.Second)
				require.NoError(t, coord.WaitIdle(ctx))
				require.Len(t, rec.AttemptedPages(), 1)
				recovered := singleCtrWorkload(key, "u1", "app:v1", nil, 3, 0, 0)
				recovered.Generation = 3
				src.Emit(recovered)
				require.NoError(t, coord.Sync(ctx))
				previous = recovered.DesiredReplicas
				zero.Generation = 4
			}
			if tc.replacement {
				zero.UID = "u2"
				zero.Generation = 1
				previous = 0
			}
			// Force a save even when the replica marker must stay positive.
			zero.DisplayName = "updated"
			src.Emit(zero)
			require.NoError(t, coord.Sync(ctx))
			saved, ok := store.Latest()
			require.True(t, ok)
			require.Len(t, saved.Workloads, 1)
			assert.Equal(t, zero.DisplayName, saved.Workloads[0].DisplayName)
			assert.Equal(t, zero.UID, saved.Workloads[0].UID)
			assert.Equal(t, previous, saved.Workloads[0].DesiredReplicas)
			if tc.uncertain {
				require.Len(t, saved.PendingScaleDowns, 1)
				assert.Equal(t, int64(2), saved.PendingScaleDowns[0].Generation)
			} else {
				assert.Empty(t, saved.PendingScaleDowns)
			}

			if tc.restart {
				stop()
				rec.SetHook(nil)
				fc = clocktest.NewFakeClock(time.Now())
				src = newFakeWorkloadSource([]model.WorkloadSnapshot{zero}, nil)
				coord = startTestCoordinator(t.Context(), t, fc, src, rec, store, rules, 5, true)
			} else {
				src.emitScaleToZero(zero, 2, previous)
				require.NoError(t, coord.Sync(ctx))
				saved, ok = store.Latest()
				require.True(t, ok)
				assert.Zero(t, saved.Workloads[0].DesiredReplicas)
				require.Len(t, saved.PendingScaleDowns, 1)
				assert.Equal(t, int64(2), saved.PendingScaleDowns[0].Generation)
			}
			fc.Advance(10 * time.Second)
			require.NoError(t, coord.WaitIdle(t.Context()))
			var generations []int64
			for _, page := range rec.SentPages() {
				for _, item := range page.Items {
					require.Equal(t, model.ChangeScaledToZero, item.Kind)
					generations = append(generations, item.Workload.Generation)
				}
			}
			assert.ElementsMatch(t, tc.want, generations)
			assert.Zero(t, coord.Snapshot().NotifierHealth.PendingChanges)
		})
	}
}

type newestFirstNotifier struct{ *recordingNotifier }

func (n newestFirstNotifier) BuildChangePages(batch model.ChangeBatch, maxPages int) ([]model.ChangePage, bool, error) {
	batch.Items = batch.Items[len(batch.Items)-1:]
	return n.recordingNotifier.BuildChangePages(batch, maxPages)
}

func TestScaleToZeroCommitsOnlyRenderedGeneration(t *testing.T) {
	ctx := t.Context()
	fc := clocktest.NewFakeClock(time.Now())
	key := model.WorkloadKey{Namespace: "apps", Kind: model.KindDeployment, Name: "api"}
	up := singleCtrWorkload(key, "u1", "app:v1", nil, 1, 0, 0)
	src := newFakeWorkloadSource([]model.WorkloadSnapshot{up}, nil)
	rec := newestFirstNotifier{newRecordingNotifier()}
	coord := startTestCoordinator(ctx, t, fc, src, rec, state.NewNoopStore(), []config.TargetRule{{Namespace: key.Namespace}}, 1, true)
	src.emitScaleToZero(up, 2, 1)
	src.emitScaleToZero(up, 4, 2)
	require.NoError(t, coord.Sync(ctx))
	for range 2 {
		fc.Advance(10 * time.Second)
		require.NoError(t, coord.WaitIdle(ctx))
	}
	pages := rec.SentPages()
	require.Len(t, pages, 2)
	assert.Equal(t, int64(4), pages[0].Items[0].Workload.Generation)
	assert.Equal(t, int64(2), pages[1].Items[0].Workload.Generation)
	assert.Zero(t, coord.Snapshot().NotifierHealth.PendingChanges)
}

func TestScaleToZeroLegacyStateAndOutage(t *testing.T) {
	ctx := t.Context()
	fc := clocktest.NewFakeClock(time.Now())
	key := model.WorkloadKey{Namespace: "apps", Kind: model.KindDeployment, Name: "api"}
	up := singleCtrWorkload(key, "u1", "app:v1", nil, 1, 0, 0)
	src := newFakeWorkloadSource([]model.WorkloadSnapshot{up}, nil)
	store := &faultInjectableStore{}
	require.NoError(t, store.Save(ctx, model.PersistedState{
		SchemaVersion: 1, Cluster: model.ClusterIdentity{Name: "test-cluster", APIServer: "https://127.0.0.1:6443"},
		Workloads: []model.WorkloadBaseline{{Key: key, UID: up.UID}},
	}))
	rec := newRecordingNotifier()
	coord := startTestCoordinator(ctx, t, fc, src, rec, store, []config.TargetRule{{Namespace: key.Namespace}}, 5, true)
	assert.Zero(t, coord.Snapshot().NotifierHealth.PendingChanges)
	baseline, ok := store.Latest()
	require.True(t, ok)
	assert.Equal(t, int32(1), baseline.Workloads[0].DesiredReplicas)
	rec.SetHook(func(model.ChangePage) error { return &notify.DeliveryError{Kind: notify.DeliveryRetryableDefinite} })
	src.emitScaleToZero(up, 2, 1)
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	src.emitScaleToZero(up, 4, 1)
	src.emitScaleToZero(up, 6, 3)
	require.NoError(t, coord.Sync(ctx))
	rec.SetHook(nil)
	fc.Advance(5 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	pages := rec.SentPages()
	require.Len(t, pages, 1)
	require.Len(t, pages[0].Items, 1)
	assert.Equal(t, int32(3), pages[0].Items[0].OldDesiredReplicas)
	assert.Equal(t, 2, pages[0].Items[0].EarlierScaleDowns)
}

func TestInWindowRollbackCancelsNotification(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC))
	key := model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "api"}

	src := newFakeWorkloadSource([]model.WorkloadSnapshot{
		singleCtrWorkload(key, "u1", "app:v1", []string{digA}, 1, 1, 1),
	}, nil)
	rec := newRecordingNotifier()
	coord := startTestCoordinator(ctx, t, fc, src, rec, state.NewNoopStore(), []config.TargetRule{{Namespace: "ns1"}}, 5, true)

	src.Emit(singleCtrWorkload(key, "u1", "app:v2", []string{digB}, 1, 1, 1))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(5 * time.Second)
	src.Emit(singleCtrWorkload(key, "u1", "app:v1", []string{digA}, 1, 1, 1))
	require.NoError(t, coord.WaitIdle(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	assert.Empty(t, rec.SentPages())
}

func TestSlowPullFirstDigestSilentLatchAndMaxWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC))
	key := model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "api"}

	src := newFakeWorkloadSource([]model.WorkloadSnapshot{
		singleCtrWorkload(key, "u1", "app:v1", []string{digA}, 1, 1, 1),
	}, nil)
	rec := newRecordingNotifier()
	coord := startTestCoordinator(ctx, t, fc, src, rec, state.NewNoopStore(), []config.TargetRule{{Namespace: "ns1"}}, 5, true)

	// Slow pull: Spec changes v1 -> v2 with empty TargetDigests; notifies once, then first digest digB latches silently!
	src.Emit(singleCtrWorkload(key, "u1", "app:v2", nil, 1, 1, 0))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 1)
	assert.Equal(t, model.ChangeSpecUpdated, rec.SentPages()[0].Items[0].Kind)

	src.Emit(singleCtrWorkload(key, "u1", "app:v2", []string{digB}, 1, 1, 1))
	require.NoError(t, coord.WaitIdle(ctx))
	fc.Advance(15 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	assert.Len(t, rec.SentPages(), 1)

	// Continuous updates every 8s flush at maxWait (30s) ceiling.
	src.Emit(singleCtrWorkload(key, "u1", "app:v2", []string{digC}, 1, 1, 1))
	require.NoError(t, coord.Sync(ctx))
	for range 3 {
		fc.Advance(8 * time.Second)
		src.Emit(singleCtrWorkload(key, "u1", "app:v3", []string{digC}, 1, 1, 1))
		require.NoError(t, coord.Sync(ctx))
	}
	assert.Len(t, rec.SentPages(), 1)
	fc.Advance(6 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 2)
	assert.Equal(t, "app:v3", rec.SentPages()[1].Items[0].NewSpecImage)
}

func TestCrossServiceIsolationAndCompletenessInvariant(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 11, 0, 0, 0, time.UTC))
	keyA := model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "svc-a"}
	keyB := model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "svc-b"}
	keyDual := model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "svc-dual"}

	src := newFakeWorkloadSource([]model.WorkloadSnapshot{
		singleCtrWorkload(keyA, "uA", "a:latest", []string{digA}, 1, 1, 1),
		singleCtrWorkload(keyB, "uB", "b:v1", []string{digA}, 1, 1, 1),
		singleCtrWorkload(keyDual, "uD", "dual:latest", []string{digA, digB}, 2, 2, 2),
	}, nil)
	rec := newRecordingNotifier()
	coord := startTestCoordinator(ctx, t, fc, src, rec, state.NewNoopStore(), []config.TargetRule{{Namespace: "ns1"}}, 5, true)

	// ① B commits while A has empty digest -> A baseline [digA] untouched -> A reports [digB] and triggers DigestUpdated.
	src.Emit(singleCtrWorkload(keyA, "uA", "a:latest", nil, 1, 1, 0))
	src.Emit(singleCtrWorkload(keyB, "uB", "b:v2", []string{digB}, 1, 1, 1))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 1)
	assert.Equal(t, "svc-b", rec.SentPages()[0].Items[0].Workload.Key.Name)

	src.Emit(singleCtrWorkload(keyA, "uA", "a:latest", []string{digB}, 1, 1, 1))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 2)
	assert.Equal(t, []string{digA}, rec.SentPages()[1].Items[0].OldDigests)
	assert.Equal(t, []string{digB}, rec.SentPages()[1].Items[0].NewDigests)

	// ② Incomplete subset {digB} (1/2 pods) defers narrowing -> pulling back digA produces zero false notification.
	src.Emit(singleCtrWorkload(keyDual, "uD", "dual:latest", []string{digB}, 2, 2, 1))
	require.NoError(t, coord.WaitIdle(ctx))
	src.Emit(singleCtrWorkload(keyDual, "uD", "dual:latest", []string{digA, digB}, 2, 2, 2))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(15 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	assert.Len(t, rec.SentPages(), 2)

	// ③ Incomplete DigestUpdated {digC} (1/2 pods) unions baseline to {digA, digB, digC}, then complete {digA, digC} narrows silently.
	src.Emit(singleCtrWorkload(keyDual, "uD", "dual:latest", []string{digC}, 2, 2, 1))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 3)
	assert.False(t, rec.SentPages()[2].Items[0].IsCompleteObservation)

	src.Emit(singleCtrWorkload(keyDual, "uD", "dual:latest", []string{digA, digC}, 2, 2, 2))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(15 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	assert.Len(t, rec.SentPages(), 3)

	// ④ Complete scale-down to 1 replica {digC} narrows baseline to {digC}; re-introducing digA notifies DigestUpdated!
	src.Emit(singleCtrWorkload(keyDual, "uD", "dual:latest", []string{digC}, 1, 1, 1))
	require.NoError(t, coord.WaitIdle(ctx))
	src.Emit(singleCtrWorkload(keyDual, "uD", "dual:latest", []string{digA, digC}, 2, 2, 2))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 4)
	assert.Equal(t, []string{digC}, rec.SentPages()[3].Items[0].OldDigests)
}

func TestSameNameUIDRecreationTimingInvariance(t *testing.T) {
	key := model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "app"}

	t.Run("direct-new-digest-b", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC))
		src := newFakeWorkloadSource([]model.WorkloadSnapshot{singleCtrWorkload(key, "uid-1", "app:latest", []string{digA}, 1, 1, 1)}, nil)
		rec := newRecordingNotifier()
		coord := startTestCoordinator(ctx, t, fc, src, rec, state.NewNoopStore(), []config.TargetRule{{Namespace: "ns1"}}, 5, true)

		src.Emit(singleCtrWorkload(key, "uid-2", "app:latest", []string{digB}, 1, 1, 1))
		require.NoError(t, coord.Sync(ctx))
		fc.Advance(10 * time.Second)
		require.NoError(t, coord.WaitIdle(ctx))
		require.Len(t, rec.SentPages(), 1)
		assert.Equal(t, []string{digA}, rec.SentPages()[0].Items[0].OldDigests)
		assert.Equal(t, []string{digB}, rec.SentPages()[0].Items[0].NewDigests)
	})

	t.Run("empty-first-then-new-digest-b", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC))
		src := newFakeWorkloadSource([]model.WorkloadSnapshot{singleCtrWorkload(key, "uid-1", "app:latest", []string{digA}, 1, 1, 1)}, nil)
		rec := newRecordingNotifier()
		coord := startTestCoordinator(ctx, t, fc, src, rec, state.NewNoopStore(), []config.TargetRule{{Namespace: "ns1"}}, 5, true)

		src.Emit(singleCtrWorkload(key, "uid-2", "app:latest", nil, 1, 1, 0))
		require.NoError(t, coord.WaitIdle(ctx))
		fc.Advance(20 * time.Second)
		src.Emit(singleCtrWorkload(key, "uid-2", "app:latest", []string{digB}, 1, 1, 1))
		require.NoError(t, coord.Sync(ctx))
		fc.Advance(10 * time.Second)
		require.NoError(t, coord.WaitIdle(ctx))
		require.Len(t, rec.SentPages(), 1)
		assert.Equal(t, []string{digA}, rec.SentPages()[0].Items[0].OldDigests)
	})

	t.Run("empty-first-then-same-digest-a-silent", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC))
		src := newFakeWorkloadSource([]model.WorkloadSnapshot{singleCtrWorkload(key, "uid-1", "app:latest", []string{digA}, 1, 1, 1)}, nil)
		rec := newRecordingNotifier()
		coord := startTestCoordinator(ctx, t, fc, src, rec, state.NewNoopStore(), []config.TargetRule{{Namespace: "ns1"}}, 5, true)

		src.Emit(singleCtrWorkload(key, "uid-2", "app:latest", nil, 1, 1, 0))
		require.NoError(t, coord.WaitIdle(ctx))
		src.Emit(singleCtrWorkload(key, "uid-2", "app:latest", []string{digA}, 1, 1, 1))
		require.NoError(t, coord.Sync(ctx))
		fc.Advance(15 * time.Second)
		require.NoError(t, coord.WaitIdle(ctx))
		assert.Empty(t, rec.SentPages())
	})
}

func TestInFlightNonBlockingSnapshotAndStickyUncertainRollback(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 14, 0, 0, 0, time.UTC))
	key := model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "svc"}

	src := newFakeWorkloadSource([]model.WorkloadSnapshot{
		singleCtrWorkload(key, "u1", "svc:v1", []string{digA}, 1, 1, 1),
	}, nil)
	rec := newRecordingNotifier()
	coord := startTestCoordinator(ctx, t, fc, src, rec, state.NewNoopStore(), []config.TargetRule{{Namespace: "ns1"}}, 5, true)

	enteredCh := make(chan struct{})
	releaseCh := make(chan struct{})
	var onceGate sync.Once
	rec.SetHook(func(_ model.ChangePage) error {
		onceGate.Do(func() {
			close(enteredCh)
			<-releaseCh
		})
		return &notify.DeliveryError{Kind: notify.DeliveryRetryableUncertain, StatusCode: 504, Message: "gateway timeout"}
	})

	src.Emit(singleCtrWorkload(key, "u1", "svc:v2", []string{digB}, 1, 1, 1))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	<-enteredCh

	// Snapshot() updates immediately while SendChangePage is blocked on network I/O!
	src.Emit(singleCtrWorkload(key, "u1", "svc:v1", []string{digA}, 1, 1, 1))
	require.NoError(t, coord.Sync(ctx))
	assert.Equal(t, "svc:v1", coord.Snapshot().Workloads[0].Containers[0].SpecImage)

	close(releaseCh)
	require.NoError(t, coord.WaitIdle(ctx))

	// Retry #1 hits 11232 Definite -> MUST keep pendingUncertainPage (v1 -> v2) locked!
	rec.SetHook(func(_ model.ChangePage) error {
		return &notify.DeliveryError{Kind: notify.DeliveryRetryableDefinite, RemoteCode: 11232, Message: "rate limit"}
	})
	fc.Advance(5 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.AttemptedPages(), 2)
	assert.Equal(t, "svc:v2", rec.AttemptedPages()[1].Items[0].NewSpecImage)
	assert.Equal(t, 1, rec.AttemptedPages()[1].RetryCount)

	// Retry #2 succeeds -> commits v2, then next debounce automatically delivers v2 -> v1 rollback!
	rec.SetHook(nil)
	fc.Advance(15 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 1)
	assert.Equal(t, "svc:v2", rec.SentPages()[0].Items[0].NewSpecImage)
	assert.Equal(t, 2, rec.SentPages()[0].RetryCount)

	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 2)
	assert.Equal(t, "svc:v2", rec.SentPages()[1].Items[0].OldSpecImage)
	assert.Equal(t, "svc:v1", rec.SentPages()[1].Items[0].NewSpecImage)
}

func TestMultiPagePartialCommitAndMaxPagesContinuation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 14, 30, 0, 0, time.UTC))
	src := newFakeWorkloadSource(nil, nil)
	rec := newRecordingNotifier()
	// Set maxPagesPerFlush = 2 so a >= 4-page batch genuinely overflows and triggers hasMore == true!
	coord := startTestCoordinator(ctx, t, fc, src, rec, state.NewNoopStore(), []config.TargetRule{{Namespace: "ns1"}}, 2, true)

	const totalContainers = 240
	manyCtrs := make([]model.ContainerImageState, 0, totalContainers)
	for i := range totalContainers {
		specImg := fmt.Sprintf("registry.example.com/public/example-org/component-%03d:v2.0.0-release-candidate", i)
		manyCtrs = append(manyCtrs, model.ContainerImageState{
			Name:                     fmt.Sprintf("container-%03d", i),
			SpecImage:                specImg,
			TargetRevState:           model.TargetRevisionResolved,
			TargetDigests:            []string{digB},
			TargetTotalPods:          2,
			TargetDigestObservedPods: 2,
			TargetReadyPods:          2,
			RuntimeGroups: []model.ContainerRuntimeGroup{
				{
					Revision:     "12",
					IsTargetRev:  true,
					PodSpecImage: specImg,
					Digest:       digB,
					TotalPods:    2,
					RunningPods:  2,
					ReadyPods:    2,
				},
			},
		})
	}

	bigKey := model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "big-workload"}
	src.Emit(model.WorkloadSnapshot{
		Key:                   bigKey,
		UID:                   "u-big",
		TargetRevision:        "12",
		TargetRevisionState:   model.TargetRevisionResolved,
		DesiredReplicas:       2,
		TargetDesiredReplicas: 2,
		ReadyReplicas:         2,
		UpdatedReplicas:       2,
		UpdatedReadyReplicas:  2,
		Containers:            manyCtrs,
	})
	require.NoError(t, coord.Sync(ctx))

	var secondPageFailTriggered atomic.Bool
	rec.SetHook(func(p model.ChangePage) error {
		if p.PageIndex == 2 && secondPageFailTriggered.CompareAndSwap(false, true) {
			return &notify.DeliveryError{Kind: notify.DeliveryRetryableDefinite, StatusCode: 429, Message: "rate limit on page 2"}
		}
		return nil
	})

	// Flush #1: Page 1 succeeds (and its HasMorePages is true, FullTotalPages >= 4!), Page 2 fails with 429!
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.True(t, secondPageFailTriggered.Load(), "PageIndex==2 failure hook must genuinely trigger")
	require.Len(t, rec.SentPages(), 1)

	firstPage := rec.SentPages()[0]
	assert.True(t, firstPage.HasMorePages)
	assert.GreaterOrEqual(t, firstPage.FullTotalPages, 4)

	committedInPage1 := make(map[string]bool, len(firstPage.Items))
	for _, it := range firstPage.Items {
		committedInPage1[it.ContainerName] = true
	}
	assert.NotEmpty(t, committedInPage1)

	// Retry after 5s backoff: sends next 2 pages (maxPagesPerFlush=2) and leaves remaining overflow for next round!
	fc.Advance(5 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 3)
	assert.Positive(t, coord.Snapshot().NotifierHealth.PendingChanges)

	// Drain remaining continuation rounds until all 240 containers are delivered!
	for coord.Snapshot().NotifierHealth.PendingChanges > 0 {
		fc.Advance(10 * time.Second)
		require.NoError(t, coord.WaitIdle(ctx))
	}

	deliveredContainers := make(map[string]int, totalContainers)
	for pageIdx, p := range rec.SentPages() {
		for _, it := range p.Items {
			deliveredContainers[it.ContainerName]++
			if pageIdx > 0 {
				assert.False(t, committedInPage1[it.ContainerName], "Page 1 container %s must NEVER be resent", it.ContainerName)
			}
		}
	}
	assert.Len(t, deliveredContainers, totalContainers)
	for ctr, count := range deliveredContainers {
		assert.Equal(t, 1, count, "container %s should be delivered exactly once", ctr)
	}
}

func TestPermanentConfigErrorStopsRetriesCompletely(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 15, 0, 0, 0, time.UTC))
	key := model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "svc"}
	src := newFakeWorkloadSource([]model.WorkloadSnapshot{
		singleCtrWorkload(key, "u1", "svc:v1", []string{digA}, 1, 1, 1),
	}, nil)
	rec := newRecordingNotifier()
	coord := startTestCoordinator(ctx, t, fc, src, rec, state.NewNoopStore(), []config.TargetRule{{Namespace: "ns1"}}, 5, true)

	rec.SetHook(func(_ model.ChangePage) error {
		return &notify.DeliveryError{Kind: notify.DeliveryPermanentConfig, RemoteCode: 19024, Message: "keyword mismatch"}
	})
	src.Emit(singleCtrWorkload(key, "u1", "svc:v2", []string{digB}, 1, 1, 1))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.AttemptedPages(), 1)
	assert.Equal(t, model.NotifierStateConfigError, coord.Snapshot().NotifierHealth.State)

	// Advance across multiple retry windows (10 minutes) + new workload events -> ZERO extra attempts!
	for _, step := range []time.Duration{5 * time.Second, 30 * time.Second, 5 * time.Minute, 10 * time.Minute} {
		fc.Advance(step)
		src.Emit(singleCtrWorkload(key, "u1", "svc:v3", []string{digC}, 1, 1, 1))
		require.NoError(t, coord.WaitIdle(ctx))
	}
	assert.Len(t, rec.AttemptedPages(), 1)
}

func TestEndToEndWebhookRedactionAcrossClientLoggerAndSnapshot(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 15, 30, 0, 0, time.UTC))
	closedSrv := httptest.NewServer(http.NotFoundHandler())
	rawWebhook := closedSrv.URL + "/open-apis/bot/v2/hook/leak-sensitive-token-777"
	closedSrv.Close()

	var logBuf bytes.Buffer
	logger := app.NewLogger(config.LogConfig{Level: "debug", Format: "text"}, &logBuf, "leak-secret-key-888", rawWebhook)

	feishuClient := feishu.NewClient(feishu.Options{
		Config: config.FeishuConfig{
			WebhookURL:         rawWebhook,
			Secret:             "leak-secret-key-888",
			AllowInsecureHTTP:  true,
			Timeout:            time.Second,
			RateLimitPerSecond: 10,
			RateLimitPerMinute: 100,
		},
		Clock: fc,
	})

	key := model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "svc"}
	src := newFakeWorkloadSource([]model.WorkloadSnapshot{
		singleCtrWorkload(key, "u1", "svc:v1", []string{digA}, 1, 1, 1),
	}, nil)
	m, err := matcher.New([]config.TargetRule{{Namespace: "ns1"}})
	require.NoError(t, err)

	coord, err := tracker.NewCoordinator(tracker.Options{
		ClusterIdentity:    model.ClusterIdentity{Name: "c1", APIServer: "https://127.0.0.1:6443"},
		TargetsFingerprint: "fp1",
		TrackerCfg:         config.DefaultConfig().Tracker,
		MaxPagesPerFlush:   5,
		Matcher:            m,
		Source:             src,
		Notifier:           feishuClient,
		StateStore:         state.NewNoopStore(),
		Clock:              fc,
		Logger:             logger,
	})
	require.NoError(t, err)
	require.NoError(t, coord.Bootstrap(ctx))
	go func() { _ = coord.Run(ctx) }()

	src.Emit(singleCtrWorkload(key, "u1", "svc:v2", []string{digB}, 1, 1, 1))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))

	lastErr := coord.Snapshot().NotifierHealth.LastError
	logs := logBuf.String()
	assert.NotEmpty(t, lastErr)
	assert.NotContains(t, lastErr, "leak-sensitive-token-777")
	assert.NotContains(t, lastErr, "leak-secret-key-888")
	assert.Contains(t, lastErr, "/open-apis/bot/v2/hook/***")
	assert.NotContains(t, logs, "leak-sensitive-token-777")
	assert.NotContains(t, logs, "leak-secret-key-888")
	assert.Contains(t, logs, "/open-apis/bot/v2/hook/***")
}

func TestStateSaveFailureInMemoryAdvanceAndTimerRecovery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 16, 0, 0, 0, time.UTC))
	key := model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "svc"}
	src := newFakeWorkloadSource([]model.WorkloadSnapshot{
		singleCtrWorkload(key, "u1", "svc:v1", []string{digA}, 1, 1, 1),
	}, nil)
	rec := newRecordingNotifier()
	faultStore := &faultInjectableStore{}

	coord := startTestCoordinator(ctx, t, fc, src, rec, faultStore, []config.TargetRule{{Namespace: "ns1"}}, 5, true)

	// Inject disk write failure before v1 -> v2 commit.
	faultStore.SetFailSave(errors.New("ENOSPC: no space left on device"))
	src.Emit(singleCtrWorkload(key, "u1", "svc:v2", []string{digB}, 1, 1, 1))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))

	require.Len(t, rec.SentPages(), 1)
	assert.Contains(t, coord.Snapshot().NotifierHealth.StateSaveError, "ENOSPC")
	assert.Equal(t, 0, coord.Snapshot().NotifierHealth.PendingChanges) // In-memory baseline DID advance!

	// Heal disk and advance 30s stateSaveTimer -> background retry persists v2 and clears StateSaveError!
	faultStore.SetFailSave(nil)
	fc.Advance(30 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	assert.Empty(t, coord.Snapshot().NotifierHealth.StateSaveError)
	persisted, ok := faultStore.Latest()
	require.True(t, ok)
	assert.Equal(t, "svc:v2", persisted.Workloads[0].Containers[0].SpecImage)
}

func TestWorkloadLifecycleDisabledAndWorkloadRemoved(t *testing.T) {
	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 16, 30, 0, 0, time.UTC))
	key1 := model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "svc-1"}
	key2 := model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "svc-2"}

	// 1. notifyWorkloadLifecycle=false silently baselines added workloads and prunes removed workloads without notifying.
	{
		ctx, cancel := context.WithCancel(context.Background())
		src := newFakeWorkloadSource([]model.WorkloadSnapshot{
			singleCtrWorkload(key1, "u1", "svc:v1", []string{digA}, 1, 1, 1),
		}, nil)
		rec := newRecordingNotifier()
		coord := startTestCoordinator(ctx, t, fc, src, rec, state.NewNoopStore(), []config.TargetRule{{Namespace: "ns1"}}, 5, false)

		src.Emit(singleCtrWorkload(key2, "u2", "svc2:v1", []string{digB}, 1, 1, 1))
		src.EmitRemoved(key1)
		require.NoError(t, coord.Sync(ctx))
		fc.Advance(15 * time.Second)
		require.NoError(t, coord.WaitIdle(ctx))
		assert.Empty(t, rec.SentPages())

		// Subsequent image change on silently-baselined key2 IS notified!
		src.Emit(singleCtrWorkload(key2, "u2", "svc2:v2", []string{digC}, 1, 1, 1))
		require.NoError(t, coord.Sync(ctx))
		fc.Advance(10 * time.Second)
		require.NoError(t, coord.WaitIdle(ctx))
		require.Len(t, rec.SentPages(), 1)
		assert.Equal(t, model.ChangeSpecUpdated, rec.SentPages()[0].Items[0].Kind)
		cancel()
	}

	// 2. notifyWorkloadLifecycle=true emits WorkloadRemoved when tracked workload disappears.
	{
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		src := newFakeWorkloadSource([]model.WorkloadSnapshot{
			singleCtrWorkload(key1, "u1", "svc:v1", []string{digA}, 1, 1, 1),
		}, nil)
		rec := newRecordingNotifier()
		coord := startTestCoordinator(ctx, t, fc, src, rec, state.NewNoopStore(), []config.TargetRule{{Namespace: "ns1"}}, 5, true)

		src.EmitRemoved(key1)
		require.NoError(t, coord.Sync(ctx))
		fc.Advance(10 * time.Second)
		require.NoError(t, coord.WaitIdle(ctx))
		require.Len(t, rec.SentPages(), 1)
		assert.Equal(t, model.ChangeWorkloadRemoved, rec.SentPages()[0].Items[0].Kind)
	}
}

func TestColdStartWarmRecoveryLabelSelectorAndClusterMismatch(t *testing.T) {
	dir := t.TempDir()
	stateFile := filepath.Join(dir, "state.json")
	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 17, 0, 0, 0, time.UTC))

	keyPulling := model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "pulling-app"}
	keyLabeled := model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "labeled-app"}

	// 1. Cold start with labelSelector rule & pulling container -> latches first digest silently.
	initialRules := []config.TargetRule{
		{Namespace: "ns1", LabelSelector: "tier=backend", Containers: []string{"main", "sidecar"}},
	}
	labeledLabels := map[model.WorkloadKey]map[string]string{
		keyPulling: {"tier": "backend"},
		keyLabeled: {"tier": "backend"},
	}
	{
		ctx, cancel := context.WithCancel(context.Background())
		src := newFakeWorkloadSource([]model.WorkloadSnapshot{
			singleCtrWorkload(keyPulling, "u1", "pull:latest", nil, 1, 1, 0),
			twoCtrWorkload(keyLabeled, "u2", "app:v1", "sidecar:v1"),
		}, labeledLabels)
		rec := newRecordingNotifier()
		fs, err := state.NewFileStore(stateFile)
		require.NoError(t, err)

		coord := startTestCoordinator(ctx, t, fc, src, rec, fs, initialRules, 5, true)
		src.Emit(singleCtrWorkload(keyPulling, "u1", "pull:latest", []string{digA}, 1, 1, 1))
		require.NoError(t, coord.WaitIdle(ctx))
		fc.Advance(15 * time.Second)
		require.NoError(t, coord.WaitIdle(ctx))
		assert.Empty(t, rec.SentPages())

		cancel()
		require.NoError(t, fs.Close())
	}

	// 2. Wrong APIServer context fails fast!
	{
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		fs, err := state.NewFileStore(stateFile)
		require.NoError(t, err)
		m, err := matcher.New(initialRules)
		require.NoError(t, err)
		coord, err := tracker.NewCoordinator(tracker.Options{
			ClusterIdentity:    model.ClusterIdentity{Name: "test-cluster", APIServer: "https://wrong-cluster:6443"},
			TargetsFingerprint: "fp1",
			TrackerCfg:         config.DefaultConfig().Tracker,
			Matcher:            m,
			Source:             newFakeWorkloadSource(nil, nil),
			Notifier:           newRecordingNotifier(),
			StateStore:         fs,
			Clock:              fc,
		})
		require.NoError(t, err)
		require.ErrorContains(t, coord.Bootstrap(ctx), "apiServer mismatch")
		require.NoError(t, fs.Close())
	}

	// 3. Warm restart where labelSelector rule narrows Containers to ["main"] AND main updated app:v1 -> app:v2:
	// sidecar is silently dropped (NOT falsely reported as ContainerRemoved!), while main v1 -> v2 IS notified!
	{
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		updatedRules := []config.TargetRule{
			{Namespace: "ns1", LabelSelector: "tier=other", Containers: []string{"sidecar"}}, // does NOT match tier=backend!
			{Namespace: "ns1", LabelSelector: "tier=backend", Containers: []string{"main"}},  // actual matching rule!
		}
		src := newFakeWorkloadSource([]model.WorkloadSnapshot{
			singleCtrWorkload(keyPulling, "u1", "pull:latest", []string{digA}, 1, 1, 1),
			singleCtrWorkload(keyLabeled, "u2", "app:v2", []string{digB}, 1, 1, 1),
		}, labeledLabels)
		rec := newRecordingNotifier()
		fs, err := state.NewFileStore(stateFile)
		require.NoError(t, err)
		defer func() { _ = fs.Close() }()

		coord := startTestCoordinator(ctx, t, fc, src, rec, fs, updatedRules, 5, true)
		fc.Advance(10 * time.Second)
		require.NoError(t, coord.WaitIdle(ctx))

		require.Len(t, rec.SentPages(), 1)
		require.Len(t, rec.SentPages()[0].Items, 1)
		assert.Equal(t, "labeled-app", rec.SentPages()[0].Items[0].Workload.Key.Name)
		assert.Equal(t, "main", rec.SentPages()[0].Items[0].ContainerName)
		assert.Equal(t, model.ChangeSpecUpdated, rec.SentPages()[0].Items[0].Kind)
	}
}

func TestHelmTransientSuppressionNotifyModesFailedFallbackAndMixedBatchCoalescing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 18, 0, 0, 0, time.UTC))
	wKey := model.WorkloadKey{Namespace: "ml-system", Kind: model.KindDeployment, Name: "gpu-scheduler"}
	relChartOnly := model.HelmReleaseKey{Namespace: "ml-system", Name: "chart-only-rel"}
	relRevMode := model.HelmReleaseKey{Namespace: "ml-system", Name: "rev-mode-rel"}
	relNoFail := model.HelmReleaseKey{Namespace: "ml-system", Name: "silent-fail-rel"}

	src := newFakeWorkloadSource([]model.WorkloadSnapshot{
		singleCtrWorkload(wKey, "u-sched", "scheduler:v1.0.0", []string{digA}, 1, 1, 1),
	}, nil)
	src.SetInitialHelm([]model.HelmReleaseSnapshot{
		makeHelmSnap(relChartOnly, 1, "deployed", "chart-a", "0.1.0", "v1.0", 1, "chart-a", "0.1.0", 0, ""),
		makeHelmSnap(relNoFail, 1, "deployed", "chart-nf", "0.1.0", "v1.0", 1, "chart-nf", "0.1.0", 0, ""),
	})

	failFalse := false
	helmRules := []config.HelmTargetRule{
		{Namespace: "ml-system", Releases: []string{"chart-only-rel"}, NotifyOn: config.HelmNotifyOnChart},
		{Namespace: "ml-system", Releases: []string{"rev-mode-rel"}, NotifyOn: config.HelmNotifyOnRevision},
		{Namespace: "ml-system", Releases: []string{"silent-fail-rel"}, NotifyOn: config.HelmNotifyOnChart, NotifyFailed: &failFalse},
	}

	dir := t.TempDir()
	statePath := filepath.Join(dir, "helm-state.json")
	fs, err := state.NewFileStore(statePath)
	require.NoError(t, err)
	defer func() { _ = fs.Close() }()

	rec := newRecordingNotifier()
	coord := startTestCoordinatorWithHelm(
		ctx,
		t,
		fc,
		src,
		rec,
		fs,
		[]config.TargetRule{{Namespace: "ml-system"}},
		helmRules,
		true,
	)

	// 1. Brand-new release in pending-install (LatestRevision == 0) MUST NOT notify until settled!
	src.EmitHelm(model.HelmReleaseSnapshot{
		Key:             relRevMode,
		PendingRevision: 1,
		PendingStatus:   "pending-install",
	})
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(15 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	assert.Empty(t, rec.SentPages())

	// Settles to deployed rev 1 -> emits HelmReleaseAdded.
	src.EmitHelm(makeHelmSnap(relRevMode, 1, "deployed", "gpu-stack", "0.1.0", "v0.1.0", 1, "gpu-stack", "0.1.0", 0, ""))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 1)
	assert.Equal(t, model.ChangeHelmReleaseAdded, rec.SentPages()[0].Items[0].Kind)

	// 2. Same-chart values-only upgrade (rev 1 -> rev 2):
	//    - pending-upgrade suppressed;
	//    - chart-only-rel (notifyOn: chart) stays SILENT;
	//    - rev-mode-rel (notifyOn: revision) emits HelmRevisionUpdated!
	src.EmitHelm(makeHelmSnap(relRevMode, 1, "deployed", "gpu-stack", "0.1.0", "v0.1.0", 1, "gpu-stack", "0.1.0", 2, "pending-upgrade"))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(15 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	assert.Len(t, rec.SentPages(), 1) // still 1: pending-upgrade suppressed!

	src.EmitHelm(makeHelmSnap(relChartOnly, 2, "deployed", "chart-a", "0.1.0", "v1.1", 2, "chart-a", "0.1.0", 0, ""))
	src.EmitHelm(makeHelmSnap(relRevMode, 2, "deployed", "gpu-stack", "0.1.0", "v0.1.0", 2, "gpu-stack", "0.1.0", 0, ""))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 2)
	require.Len(t, rec.SentPages()[1].Items, 1) // ONLY rev-mode-rel!
	assert.Equal(t, model.ChangeHelmRevisionUpdated, rec.SentPages()[1].Items[0].Kind)
	assert.Equal(t, "rev-mode-rel", rec.SentPages()[1].Items[0].Helm.Key.Name)

	// 3. notifyFailed: true vs false (rev 3 failed while rev 2 remains deployed):
	failed := makeHelmSnap(relChartOnly, 3, "failed", "chart-a", "0.2.0", "v2.0", 2, "chart-a", "0.1.0", 0, "")
	failed.DeployedAppVersion = "v1.1"
	src.EmitHelm(failed)
	src.EmitHelm(makeHelmSnap(relNoFail, 2, "failed", "chart-nf", "0.2.0", "v2.0", 1, "chart-nf", "0.1.0", 0, ""))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 3)
	require.Len(t, rec.SentPages()[2].Items, 1) // silent-fail-rel suppressed!
	failItem := rec.SentPages()[2].Items[0]
	assert.Equal(t, model.ChangeHelmReleaseFailed, failItem.Kind)
	assert.Equal(t, "chart-only-rel", failItem.Helm.Key.Name)
	assert.Equal(t, 3, failItem.Helm.NewRevision)
	assert.Equal(t, 2, failItem.Helm.DeployedRevision)
	assert.Equal(t, "0.1.0", failItem.Helm.DeployedChartVersion)
	assert.Equal(t, "v2.0", failItem.Helm.NewAppVersion)
	assert.Equal(t, "v1.1", failItem.Helm.DeployedAppVersion)

	// Verify rendered Feishu card for HelmReleaseFailed uses orange header and shows active deployed rev 2!
	failedCard := feishu.RenderChangeCard(rec.SentPages()[2], "")
	assert.Equal(t, "orange", failedCard.Header.Template)
	assert.Contains(t, failedCard.Body.Elements[0].Content, "chart-a-0.1.0 (rev 2, status=deployed)")

	// 4. Same debounce window: helm upgrade updates BOTH Workload image AND Helm Chart version -> merged into ONE batch!
	src.Emit(singleCtrWorkload(wKey, "u-sched", "scheduler:v1.1.0", []string{digB}, 1, 1, 1))
	src.EmitHelm(makeHelmSnap(relRevMode, 3, "deployed", "gpu-stack", "0.2.0", "v0.2.0", 3, "gpu-stack", "0.2.0", 0, ""))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 4)
	mixedPage := rec.SentPages()[3]
	require.Len(t, mixedPage.Items, 2)
	assert.Equal(t, model.ChangeSpecUpdated, mixedPage.Items[0].Kind)
	assert.Equal(t, model.ChangeHelmChartUpdated, mixedPage.Items[1].Kind)

	// 4b. Helm --history-max pruning of old superseded revision (LatestRevision & DeployedRevision stay 3) -> ZERO false alert!
	src.EmitHelm(makeHelmSnap(relRevMode, 3, "deployed", "gpu-stack", "0.2.0", "v0.2.0", 3, "gpu-stack", "0.2.0", 0, ""))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(15 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	assert.Len(t, rec.SentPages(), 4)

	// 5. Transient uninstalling suppressed, then complete secret removal emits HelmReleaseRemoved!
	src.EmitHelm(makeHelmSnap(relRevMode, 2, "superseded", "gpu-stack", "0.1.0", "v0.1.0", 0, "", "", 3, "uninstalling"))
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 4)
	src.EmitHelmRemoved(relRevMode)
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
	require.Len(t, rec.SentPages(), 5)
	require.Len(t, rec.SentPages()[4].Items, 1)
	assert.Equal(t, model.ChangeHelmReleaseRemoved, rec.SentPages()[4].Items[0].Kind)
}

func TestHelmReportsRecoveryAfterSameChartDeployment(t *testing.T) {
	for _, mode := range []config.HelmNotifyOn{config.HelmNotifyOnChart, config.HelmNotifyOnRevision} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			fc := clocktest.NewFakeClock(time.Now())
			key := model.HelmReleaseKey{Namespace: "apps", Name: "app"}
			src := newFakeWorkloadSource(nil, nil)
			src.SetInitialHelm([]model.HelmReleaseSnapshot{
				makeHelmSnap(key, 1, "deployed", "app", "0.1.0", "v1", 1, "app", "0.1.0", 0, ""),
			})
			store, err := state.NewFileStore(filepath.Join(t.TempDir(), "state.json"))
			require.NoError(t, err)
			defer func() { _ = store.Close() }()
			rec := newRecordingNotifier()
			coord := startTestCoordinatorWithHelm(ctx, t, fc, src, rec, store, nil,
				[]config.HelmTargetRule{{Namespace: key.Namespace, NotifyOn: mode}}, true)

			src.EmitHelm(makeHelmSnap(key, 2, "failed", "app", "0.2.0", "v2", 1, "app", "0.1.0", 0, ""))
			flushHelmChanges(ctx, t, fc, coord)
			require.Len(t, rec.SentPages(), 1)
			require.Equal(t, model.ChangeHelmReleaseFailed, rec.SentPages()[0].Items[0].Kind)
			persisted, exists, err := store.Load(ctx)
			require.NoError(t, err)
			require.True(t, exists)
			require.Len(t, persisted.HelmReleases, 1)
			assert.True(t, persisted.HelmReleases[0].FailureNotified)

			src.EmitHelm(makeHelmSnap(key, 3, "deployed", "app", "0.1.0", "v1", 3, "app", "0.1.0", 0, ""))
			flushHelmChanges(ctx, t, fc, coord)
			require.Len(t, rec.SentPages(), 2)
			item := rec.SentPages()[1].Items[0]
			assert.Equal(t, model.ChangeHelmRevisionUpdated, item.Kind)
			assert.Equal(t, "failed", item.Helm.OldStatus)
			assert.Equal(t, 2, item.Helm.OldRevision)
			assert.Equal(t, 3, item.Helm.NewRevision)
			assert.Contains(t, feishu.RenderChangeCard(rec.SentPages()[1], "").Body.Elements[0].Content, "发布已恢复")
			persisted, _, err = store.Load(ctx)
			require.NoError(t, err)
			require.Len(t, persisted.HelmReleases, 1)
			assert.False(t, persisted.HelmReleases[0].FailureNotified)
		})
	}
}

func TestHelmFirstFailureWithoutLifecycleNotifications(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fc := clocktest.NewFakeClock(time.Now())
	key := model.HelmReleaseKey{Namespace: "apps", Name: "app"}
	src := newFakeWorkloadSource(nil, nil)
	rec := newRecordingNotifier()
	coord := startTestCoordinatorWithHelm(ctx, t, fc, src, rec, nil, nil,
		[]config.HelmTargetRule{{Namespace: key.Namespace}}, false)

	src.EmitHelm(model.HelmReleaseSnapshot{Key: key, PendingStatus: "pending-install", PendingRevision: 1})
	flushHelmChanges(ctx, t, fc, coord)
	assert.Empty(t, rec.SentPages())

	src.EmitHelm(makeHelmSnap(key, 1, "failed", "app", "0.1.0", "v1", 0, "", "", 0, ""))
	flushHelmChanges(ctx, t, fc, coord)
	require.Len(t, rec.SentPages(), 1)
	assert.Equal(t, model.ChangeHelmReleaseFailed, rec.SentPages()[0].Items[0].Kind)
}

func TestHelmAbsentBaselineExpiresOnReappearance(t *testing.T) {
	for _, tc := range []struct {
		name   string
		absent time.Duration
		alert  bool
	}{
		{name: "within debounce", absent: 5 * time.Second, alert: true},
		{name: "after debounce", absent: 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			fc := clocktest.NewFakeClock(time.Now())
			key := model.HelmReleaseKey{Namespace: "apps", Name: "app"}
			src := newFakeWorkloadSource(nil, nil)
			src.SetInitialHelm([]model.HelmReleaseSnapshot{
				makeHelmSnap(key, 1, "deployed", "app", "0.1.0", "v1", 1, "app", "0.1.0", 0, ""),
			})
			rec := newRecordingNotifier()
			coord := startTestCoordinatorWithHelm(ctx, t, fc, src, rec, nil, nil,
				[]config.HelmTargetRule{{Namespace: key.Namespace}}, false)

			src.EmitHelmRemoved(key)
			require.NoError(t, coord.Sync(ctx))
			fc.Advance(tc.absent)
			src.EmitHelm(makeHelmSnap(key, 2, "deployed", "app", "0.2.0", "v2", 2, "app", "0.2.0", 0, ""))
			flushHelmChanges(ctx, t, fc, coord)
			if tc.alert {
				require.Len(t, rec.SentPages(), 1)
				assert.Equal(t, model.ChangeHelmChartUpdated, rec.SentPages()[0].Items[0].Kind)
			} else {
				assert.Empty(t, rec.SentPages())
			}
		})
	}
}

func TestHelmSuppressesUninstallingUnbaselinedRelease(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fc := clocktest.NewFakeClock(time.Now())
	key := model.HelmReleaseKey{Namespace: "apps", Name: "app"}
	src := newFakeWorkloadSource(nil, nil)
	rec := newRecordingNotifier()
	coord := startTestCoordinatorWithHelm(ctx, t, fc, src, rec, nil, nil,
		[]config.HelmTargetRule{{Namespace: key.Namespace}}, true)

	src.EmitHelm(makeHelmSnap(key, 1, "deployed", "app", "0.1.0", "v1", 1, "app", "0.1.0", 0, ""))
	require.NoError(t, coord.Sync(ctx))
	src.EmitHelm(makeHelmSnap(key, 1, "deployed", "app", "0.1.0", "v1", 1, "app", "0.1.0", 1, "uninstalling"))
	flushHelmChanges(ctx, t, fc, coord)
	assert.Empty(t, rec.SentPages())
}

func TestHelmSilentFailedInstallAndFirstDeploymentUseSameChart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fc := clocktest.NewFakeClock(time.Now())
	key := model.HelmReleaseKey{Namespace: "apps", Name: "app"}
	src := newFakeWorkloadSource(nil, nil)
	src.SetInitialHelm([]model.HelmReleaseSnapshot{
		makeHelmSnap(key, 1, "failed", "app", "0.1.0", "v1", 0, "", "", 0, ""),
	})
	rec := newRecordingNotifier()
	coord := startTestCoordinatorWithHelm(ctx, t, fc, src, rec, nil, nil,
		[]config.HelmTargetRule{{Namespace: key.Namespace}}, true)

	src.EmitHelm(makeHelmSnap(key, 2, "deployed", "app", "0.1.0", "v2", 2, "app", "0.1.0", 0, ""))
	flushHelmChanges(ctx, t, fc, coord)
	assert.Empty(t, rec.SentPages())
}

func TestHelmPreviouslyFailedRevisionDoesNotSuppressReinstalledRelease(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fc := clocktest.NewFakeClock(time.Now())
	key := model.HelmReleaseKey{Namespace: "apps", Name: "app"}
	rules := []config.HelmTargetRule{{Namespace: key.Namespace}}
	cfg := config.DefaultConfig()
	cfg.HelmTargets = rules
	fs, err := state.NewFileStore(filepath.Join(t.TempDir(), "state.json"))
	require.NoError(t, err)
	defer func() { _ = fs.Close() }()
	require.NoError(t, fs.Save(ctx, model.PersistedState{
		Cluster:            model.ClusterIdentity{Name: "test-cluster", APIServer: "https://127.0.0.1:6443"},
		TargetsFingerprint: cfg.TargetsFingerprint(),
		HelmReleases: []model.HelmReleaseBaseline{{
			Key: key, LatestRevision: 10, LatestStatus: "failed",
			LatestChartName: "app", LatestChartVersion: "0.2.0",
			DeployedRevision: 9, DeployedChartName: "app", DeployedChartVersion: "0.1.0", LastFailedRevision: 10,
		}},
	}))
	src := newFakeWorkloadSource(nil, nil)
	src.SetInitialHelm([]model.HelmReleaseSnapshot{
		makeHelmSnap(key, 1, "deployed", "app", "0.1.0", "v1", 1, "app", "0.1.0", 0, ""),
	})
	rec := newRecordingNotifier()
	coord := startTestCoordinatorWithHelm(ctx, t, fc, src, rec, fs, nil, rules, false)
	src.EmitHelm(makeHelmSnap(key, 2, "failed", "app", "0.2.0", "v2", 1, "app", "0.1.0", 0, ""))
	flushHelmChanges(ctx, t, fc, coord)
	require.Len(t, rec.SentPages(), 1)
	assert.Equal(t, model.ChangeHelmReleaseFailed, rec.SentPages()[0].Items[0].Kind)
}

func TestHelmReinstallBetweenFlushesRemovesOldBaselineAndReportsNewRelease(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fc := clocktest.NewFakeClock(time.Now())
	key := model.HelmReleaseKey{Namespace: "apps", Name: "app"}
	old := makeHelmSnap(key, 5, "failed", "app", "0.2.0", "v2", 4, "app", "0.1.0", 0, "")
	old.FirstDeployedAt = fc.Now()
	src := newFakeWorkloadSource(nil, nil)
	src.SetInitialHelm([]model.HelmReleaseSnapshot{old})
	rec := newRecordingNotifier()
	coord := startTestCoordinatorWithHelm(ctx, t, fc, src, rec, nil, nil,
		[]config.HelmTargetRule{{Namespace: key.Namespace}}, true)
	// A fallback rescan after an unattributed deletion must remove a missing release.
	src.helmCh <- kube.HelmReleaseUpdateEvent{Rescan: &kube.HelmNamespaceRescan{Namespace: key.Namespace}}
	require.NoError(t, coord.Sync(ctx))
	assert.Empty(t, coord.Snapshot().HelmReleases)

	newInstall := makeHelmSnap(key, 6, "deployed", "app", "0.1.0", "v1", 6, "app", "0.1.0", 0, "")
	newInstall.FirstDeployedAt = old.FirstDeployedAt.Add(time.Second)
	src.EmitHelm(newInstall)
	flushHelmChanges(ctx, t, fc, coord)
	require.Len(t, rec.SentPages(), 1)
	assert.Equal(t, model.ChangeHelmReleaseRemoved, rec.SentPages()[0].Items[0].Kind)

	flushHelmChanges(ctx, t, fc, coord)
	require.Len(t, rec.SentPages(), 2)
	assert.Equal(t, model.ChangeHelmReleaseAdded, rec.SentPages()[1].Items[0].Kind)
	assert.Equal(t, 6, rec.SentPages()[1].Items[0].Helm.NewRevision)

	flushHelmChanges(ctx, t, fc, coord)
	assert.Len(t, rec.SentPages(), 2)
}

func flushHelmChanges(ctx context.Context, t *testing.T, fc *clocktest.FakeClock, coord *tracker.Coordinator) {
	t.Helper()
	require.NoError(t, coord.Sync(ctx))
	fc.Advance(10 * time.Second)
	require.NoError(t, coord.WaitIdle(ctx))
}

func TestHelmPersistedRecoveryAndTargetsFingerprintUpdate(t *testing.T) {
	dir := t.TempDir()
	stateFile := filepath.Join(dir, "state.json")
	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 19, 0, 0, 0, time.UTC))

	rel1 := model.HelmReleaseKey{Namespace: "ml-system", Name: "rel-1"}
	rel2 := model.HelmReleaseKey{Namespace: "ml-system", Name: "rel-2"}
	offline := model.HelmReleaseKey{Namespace: "apps", Name: "installed-offline"}

	// 1. Cold start persists Helm baseline (including an already-failed revision 55 so restart won't re-alert rev 55!).
	{
		ctx, cancel := context.WithCancel(context.Background())
		src := newFakeWorkloadSource(nil, nil)
		src.SetInitialHelm([]model.HelmReleaseSnapshot{
			makeHelmSnap(rel1, 55, "failed", "rel-1", "1.1.0", "v1.1", 54, "rel-1", "1.0.0", 0, ""),
		})
		fs, err := state.NewFileStore(stateFile)
		require.NoError(t, err)
		rec := newRecordingNotifier()
		_ = startTestCoordinatorWithHelm(
			ctx,
			t,
			fc,
			src,
			rec,
			fs,
			nil,
			[]config.HelmTargetRule{{Namespace: "ml-system", Releases: []string{"rel-1"}}, {Namespace: "apps"}},
			true,
		)
		fc.Advance(15 * time.Second)
		assert.Empty(t, rec.SentPages())
		cancel()
		require.NoError(t, fs.Close())
	}

	// 2. Warm restart expanding helmTargets to entire ml-system (targetsFingerprint changed!):
	//    - newly matched rel-2 is silently baselined (zero HelmReleaseAdded spam);
	//    - rel-1 upgraded from deployed 1.0.0 -> 1.2.0 while offline -> accurately notifies HelmChartUpdated!
	{
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		src := newFakeWorkloadSource(nil, nil)
		src.SetInitialHelm([]model.HelmReleaseSnapshot{
			makeHelmSnap(rel1, 56, "deployed", "rel-1", "1.2.0", "v1.2", 56, "rel-1", "1.2.0", 0, ""),
			makeHelmSnap(rel2, 3, "deployed", "rel-2", "0.5.0", "v0.5", 3, "rel-2", "0.5.0", 0, ""),
			makeHelmSnap(offline, 1, "deployed", "app", "0.1.0", "v1", 1, "app", "0.1.0", 0, ""),
		})
		fs, err := state.NewFileStore(stateFile)
		require.NoError(t, err)
		defer func() { _ = fs.Close() }()
		rec := newRecordingNotifier()

		coord := startTestCoordinatorWithHelm(
			ctx,
			t,
			fc,
			src,
			rec,
			fs,
			nil,
			[]config.HelmTargetRule{{Namespace: "ml-system"}, {Namespace: "apps"}},
			true,
		)
		fc.Advance(10 * time.Second)
		require.NoError(t, coord.WaitIdle(ctx))

		require.Len(t, rec.SentPages(), 1)
		items := rec.SentPages()[0].Items
		require.Len(t, items, 2)
		assert.Equal(t, model.ChangeHelmReleaseAdded, items[0].Kind)
		assert.Equal(t, offline, items[0].Helm.Key)
		assert.Equal(t, model.ChangeHelmChartUpdated, items[1].Kind)
		assert.Equal(t, rel1, items[1].Helm.Key)
		assert.Equal(t, "1.0.0", items[1].Helm.OldChartVersion)
		assert.Equal(t, "1.2.0", items[1].Helm.NewChartVersion)
	}
}

func startTestCoordinator(
	ctx context.Context,
	t *testing.T,
	fc *clocktest.FakeClock,
	src *fakeWorkloadSource,
	notif notify.Notifier,
	store state.Store,
	rules []config.TargetRule,
	maxPages int,
	notifyLifecycle bool,
) *tracker.Coordinator {
	t.Helper()
	cfg := config.DefaultConfig()
	cfg.Cluster.Name = "test-cluster"
	cfg.Tracker.NotifyWorkloadLifecycle = notifyLifecycle
	cfg.Targets = rules
	m, err := matcher.New(rules)
	require.NoError(t, err)
	src.SetMatcher(m)

	coord, err := tracker.NewCoordinator(tracker.Options{
		ClusterIdentity:    model.ClusterIdentity{Name: "test-cluster", APIServer: "https://127.0.0.1:6443"},
		TargetsFingerprint: cfg.TargetsFingerprint(),
		TrackerCfg:         cfg.Tracker,
		MaxPagesPerFlush:   maxPages,
		Matcher:            m,
		Source:             src,
		Notifier:           notif,
		StateStore:         store,
		Clock:              fc,
	})
	require.NoError(t, err)
	require.NoError(t, coord.Bootstrap(ctx))
	go func() {
		_ = coord.Run(ctx)
	}()
	return coord
}

func startTestCoordinatorWithHelm(
	ctx context.Context,
	t *testing.T,
	fc *clocktest.FakeClock,
	src *fakeWorkloadSource,
	notif notify.Notifier,
	store state.Store,
	rules []config.TargetRule,
	helmRules []config.HelmTargetRule,
	notifyHelmLifecycle bool,
) *tracker.Coordinator {
	t.Helper()
	cfg := config.DefaultConfig()
	cfg.Cluster.Name = "test-cluster"
	cfg.Tracker.NotifyHelmLifecycle = &notifyHelmLifecycle
	cfg.Targets = rules
	cfg.HelmTargets = helmRules

	m, err := matcher.New(rules)
	require.NoError(t, err)
	hm, err := matcher.NewHelmMatcher(helmRules)
	require.NoError(t, err)
	src.SetMatcher(m)

	coord, err := tracker.NewCoordinator(tracker.Options{
		ClusterIdentity:    model.ClusterIdentity{Name: "test-cluster", APIServer: "https://127.0.0.1:6443"},
		TargetsFingerprint: cfg.TargetsFingerprint(),
		TrackerCfg:         cfg.Tracker,
		MaxPagesPerFlush:   5,
		Matcher:            m,
		HelmMatcher:        hm,
		Source:             src,
		Notifier:           notif,
		StateStore:         store,
		Clock:              fc,
	})
	require.NoError(t, err)
	require.NoError(t, coord.Bootstrap(ctx))
	go func() {
		_ = coord.Run(ctx)
	}()
	return coord
}

func makeHelmSnap(
	key model.HelmReleaseKey,
	latestRev int,
	latestStatus, latestChart, latestVer, appVer string,
	deployedRev int,
	deployedChart, deployedVer string,
	pendingRev int,
	pendingStatus string,
) model.HelmReleaseSnapshot {
	return model.HelmReleaseSnapshot{
		Key:                  key,
		LatestRevision:       latestRev,
		LatestStatus:         latestStatus,
		LatestChartName:      latestChart,
		LatestChartVersion:   latestVer,
		LatestAppVersion:     appVer,
		LatestDescription:    "status=" + latestStatus,
		DeployedRevision:     deployedRev,
		DeployedChartName:    deployedChart,
		DeployedChartVersion: deployedVer,
		DeployedAppVersion:   appVer,
		PendingRevision:      pendingRev,
		PendingStatus:        pendingStatus,
	}
}

func singleCtrWorkload(
	key model.WorkloadKey,
	uid, specImg string,
	targetDigests []string,
	desired, totalPods, digestObservedPods int32,
) model.WorkloadSnapshot {
	return model.WorkloadSnapshot{
		Key:                   key,
		UID:                   uid,
		Generation:            1,
		TargetRevision:        "1",
		TargetRevisionState:   model.TargetRevisionResolved,
		DesiredReplicas:       desired,
		TargetDesiredReplicas: desired,
		ReadyReplicas:         digestObservedPods,
		UpdatedReplicas:       totalPods,
		UpdatedReadyReplicas:  digestObservedPods,
		Containers: []model.ContainerImageState{
			{
				Name:                     "main",
				SpecImage:                specImg,
				TargetRevState:           model.TargetRevisionResolved,
				TargetDigests:            slices.Clone(targetDigests),
				TargetTotalPods:          totalPods,
				TargetDigestObservedPods: digestObservedPods,
				TargetReadyPods:          digestObservedPods,
			},
		},
	}
}

func twoCtrWorkload(key model.WorkloadKey, uid, mainImg, sidecarImg string) model.WorkloadSnapshot {
	w := singleCtrWorkload(key, uid, mainImg, []string{digA}, 1, 1, 1)
	w.Containers = append(w.Containers, model.ContainerImageState{
		Name:                     "sidecar",
		SpecImage:                sidecarImg,
		TargetRevState:           model.TargetRevisionResolved,
		TargetDigests:            []string{digA},
		TargetTotalPods:          1,
		TargetDigestObservedPods: 1,
		TargetReadyPods:          1,
	})
	model.SortContainers(w.Containers)
	return w
}

type fakeWorkloadSource struct {
	mu          sync.Mutex
	matcher     *matcher.Matcher
	initial     []model.WorkloadSnapshot
	initialHelm []model.HelmReleaseSnapshot
	rawKeys     map[model.WorkloadKey]bool
	rawHelmKeys map[model.HelmReleaseKey]bool
	labels      map[model.WorkloadKey]map[string]string
	ch          chan kube.WorkloadUpdateEvent
	helmCh      chan kube.HelmReleaseUpdateEvent
}

func newFakeWorkloadSource(initial []model.WorkloadSnapshot, labelsByKey map[model.WorkloadKey]map[string]string) *fakeWorkloadSource {
	rk := make(map[model.WorkloadKey]bool, len(initial))
	for _, w := range initial {
		rk[w.Key] = true
	}
	lbls := make(map[model.WorkloadKey]map[string]string)
	for k, v := range labelsByKey {
		lbls[k] = v
	}
	return &fakeWorkloadSource{
		initial:     initial,
		rawKeys:     rk,
		rawHelmKeys: make(map[model.HelmReleaseKey]bool),
		labels:      lbls,
		ch:          make(chan kube.WorkloadUpdateEvent, 256),
		helmCh:      make(chan kube.HelmReleaseUpdateEvent, 256),
	}
}

func (f *fakeWorkloadSource) SetMatcher(m *matcher.Matcher) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.matcher = m
}

func (f *fakeWorkloadSource) StartAndSync(context.Context) error { return nil }
func (f *fakeWorkloadSource) EnableLiveUpdates()                 {}

func (f *fakeWorkloadSource) ListMatchedWorkloads(observedAt time.Time) []model.WorkloadSnapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]model.WorkloadSnapshot, len(f.initial))
	for i, w := range f.initial {
		w.ObservedAt = observedAt
		out[i] = w
	}
	return out
}

func (f *fakeWorkloadSource) ListMatchedHelmReleases(observedAt time.Time) []model.HelmReleaseSnapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]model.HelmReleaseSnapshot, len(f.initialHelm))
	for i, hr := range f.initialHelm {
		hr.ObservedAt = observedAt
		out[i] = hr
	}
	return out
}

func (f *fakeWorkloadSource) HasRawWorkload(key model.WorkloadKey) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rawKeys[key]
}

func (f *fakeWorkloadSource) MatchWorkloadRule(key model.WorkloadKey) (matcher.MatchedRule, bool) {
	f.mu.Lock()
	m := f.matcher
	lbl := f.labels[key]
	exists := f.rawKeys[key]
	f.mu.Unlock()
	if m == nil {
		return matcher.MatchedRule{}, false
	}
	if !exists {
		return m.CanMatchKey(key)
	}
	return m.Match(key, lbl)
}

func (f *fakeWorkloadSource) Updates() <-chan kube.WorkloadUpdateEvent {
	return f.ch
}

func (f *fakeWorkloadSource) HelmUpdates() <-chan kube.HelmReleaseUpdateEvent {
	return f.helmCh
}

func (f *fakeWorkloadSource) SetInitialHelm(releases []model.HelmReleaseSnapshot) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.initialHelm = slices.Clone(releases)
	for _, hr := range releases {
		f.rawHelmKeys[hr.Key] = true
	}
}

func (f *fakeWorkloadSource) EmitHelm(snap model.HelmReleaseSnapshot) {
	f.mu.Lock()
	f.rawHelmKeys[snap.Key] = true
	f.mu.Unlock()
	cp := snap
	f.helmCh <- kube.HelmReleaseUpdateEvent{Key: snap.Key, Snapshot: &cp, Exists: true}
}

func (f *fakeWorkloadSource) EmitHelmRemoved(key model.HelmReleaseKey) {
	f.mu.Lock()
	delete(f.rawHelmKeys, key)
	f.mu.Unlock()
	f.helmCh <- kube.HelmReleaseUpdateEvent{Key: key, Snapshot: nil, Exists: false}
}

func (f *fakeWorkloadSource) HealthSnapshot(now time.Time) kube.HealthSnapshot {
	return kube.HealthSnapshot{
		SyncStatus:     model.SyncStatusSynced,
		APIReachable:   true,
		LastAPIProbeAt: now,
	}
}

func (f *fakeWorkloadSource) emitScaleToZero(current model.WorkloadSnapshot, generation int64, previous int32) {
	f.ch <- kube.WorkloadUpdateEvent{
		Key: current.Key, Exists: true, Snapshot: &current,
		ScaleToZero: &model.ScaleToZero{Key: current.Key, UID: current.UID, Generation: generation, PreviousReplicas: previous},
	}
}

func (f *fakeWorkloadSource) Emit(snap model.WorkloadSnapshot) {
	f.mu.Lock()
	f.rawKeys[snap.Key] = true
	f.mu.Unlock()
	cp := snap
	f.ch <- kube.WorkloadUpdateEvent{Key: snap.Key, Snapshot: &cp, Exists: true}
}

func (f *fakeWorkloadSource) EmitRemoved(key model.WorkloadKey) {
	f.mu.Lock()
	delete(f.rawKeys, key)
	f.mu.Unlock()
	f.ch <- kube.WorkloadUpdateEvent{Key: key, Snapshot: nil, Exists: false}
}

type faultInjectableStore struct {
	mu       sync.Mutex
	failErr  error
	hasSaved bool
	saved    model.PersistedState
}

func (s *faultInjectableStore) SetFailSave(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failErr = err
}

func (s *faultInjectableStore) Load(context.Context) (model.PersistedState, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saved, s.hasSaved, nil
}

func (s *faultInjectableStore) Save(_ context.Context, st model.PersistedState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failErr != nil {
		return s.failErr
	}
	s.saved = st
	s.hasSaved = true
	return nil
}

func (s *faultInjectableStore) Close() error { return nil }

func (s *faultInjectableStore) Latest() (model.PersistedState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saved, s.hasSaved
}

type recordingNotifier struct {
	mu        sync.Mutex
	hook      func(model.ChangePage) error
	attempted []model.ChangePage
	sent      []model.ChangePage
}

func newRecordingNotifier() *recordingNotifier {
	return &recordingNotifier{}
}

func (r *recordingNotifier) Name() string { return "recording" }

func (r *recordingNotifier) BuildChangePages(batch model.ChangeBatch, maxPages int) ([]model.ChangePage, bool, error) {
	return feishu.BuildChangePages(batch, "", maxPages)
}

func (r *recordingNotifier) SetHook(fn func(model.ChangePage) error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hook = fn
}

func (r *recordingNotifier) SendChangePage(_ context.Context, page model.ChangePage) error {
	r.mu.Lock()
	r.attempted = append(r.attempted, page)
	fn := r.hook
	r.mu.Unlock()

	if fn != nil {
		if err := fn(page); err != nil {
			return err
		}
	}

	r.mu.Lock()
	r.sent = append(r.sent, page)
	r.mu.Unlock()
	return nil
}

func (r *recordingNotifier) SendSnapshot(context.Context, model.ClusterSnapshot) error {
	return nil
}

func (r *recordingNotifier) SentPages() []model.ChangePage {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.sent)
}

func (r *recordingNotifier) AttemptedPages() []model.ChangePage {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.attempted)
}
