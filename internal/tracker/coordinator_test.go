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
	mu      sync.Mutex
	matcher *matcher.Matcher
	initial []model.WorkloadSnapshot
	rawKeys map[model.WorkloadKey]bool
	labels  map[model.WorkloadKey]map[string]string
	ch      chan kube.WorkloadUpdateEvent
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
		initial: initial,
		rawKeys: rk,
		labels:  lbls,
		ch:      make(chan kube.WorkloadUpdateEvent, 256),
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

func (f *fakeWorkloadSource) HealthSnapshot(now time.Time) kube.HealthSnapshot {
	return kube.HealthSnapshot{
		SyncStatus:     model.SyncStatusSynced,
		APIReachable:   true,
		LastAPIProbeAt: now,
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
