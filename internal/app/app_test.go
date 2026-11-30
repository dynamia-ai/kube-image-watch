package app_test

import (
	"bytes"
	"context"
	"errors"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dynamia-ai/kube-image-watch/internal/app"
	"github.com/dynamia-ai/kube-image-watch/internal/clocktest"
	"github.com/dynamia-ai/kube-image-watch/internal/config"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
	"github.com/dynamia-ai/kube-image-watch/internal/notify"
)

type stubSummaryNotifier struct {
	calls  atomic.Int32
	failN  int32
	sentCh chan time.Time
}

func (*stubSummaryNotifier) Name() string { return "stub" }
func (*stubSummaryNotifier) BuildChangePages(model.ChangeBatch, int) ([]model.ChangePage, bool, error) {
	return nil, false, nil
}
func (*stubSummaryNotifier) SendChangePage(context.Context, model.ChangePage) error { return nil }
func (s *stubSummaryNotifier) SendSnapshot(_ context.Context, snap model.ClusterSnapshot) error {
	n := s.calls.Add(1)
	if n <= s.failN {
		return &notify.DeliveryError{Kind: notify.DeliveryRetryableDefinite, StatusCode: 429, Message: "429"}
	}
	if s.sentCh != nil {
		s.sentCh <- snap.GeneratedAt
	}
	return nil
}

func TestRunDailySummaryLoopFiresAcrossDays(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	loc, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	t0 := time.Date(2026, 11, 28, 9, 25, 0, 0, loc)
	fc := clocktest.NewFakeClock(t0)

	notif := &stubSummaryNotifier{sentCh: make(chan time.Time, 4)}
	logger := app.NewLogger(config.LogConfig{Level: "info", Format: "text"}, &bytes.Buffer{})

	go app.RunDailySummaryLoop(
		ctx,
		fc,
		"Asia/Shanghai",
		"09:30",
		func() model.ClusterSnapshot {
			return model.ClusterSnapshot{ClusterName: "c1", GeneratedAt: fc.Now()}
		},
		notif,
		logger,
	)

	// Day 1 at 09:30 (+5m)
	require.NoError(t, fc.WaitForActiveTimers(ctx, 1))
	fc.Advance(5 * time.Minute)
	select {
	case firedAt := <-notif.sentCh:
		assert.Equal(t, time.Date(2026, 11, 28, 9, 30, 0, 0, loc), firedAt.In(loc))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for day 1 summary")
	}

	// Day 2 at 09:30 (+24h)
	require.NoError(t, fc.WaitForActiveTimers(ctx, 1))
	fc.Advance(24 * time.Hour)
	select {
	case firedAt := <-notif.sentCh:
		assert.Equal(t, time.Date(2026, 11, 29, 9, 30, 0, 0, loc), firedAt.In(loc))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for day 2 summary")
	}
}

func TestSendSnapshotWithRetry(t *testing.T) {
	ctx := context.Background()
	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC))
	notif := &stubSummaryNotifier{failN: 2}

	errCh := make(chan error, 1)
	go func() {
		errCh <- app.SendSnapshotWithRetry(ctx, fc, notif, model.ClusterSnapshot{ClusterName: "c1"}, 3)
	}()
	require.NoError(t, fc.WaitForActiveTimers(ctx, 1))
	fc.Advance(2 * time.Second)
	require.NoError(t, fc.WaitForActiveTimers(ctx, 1))
	fc.Advance(5 * time.Second)
	require.NoError(t, <-errCh)
	assert.Equal(t, int32(3), notif.calls.Load())
}

func TestFormatSnapshotTable(t *testing.T) {
	loc, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	t0 := time.Date(2026, 11, 28, 9, 25, 0, 0, loc)

	var tableBuf bytes.Buffer
	snap := model.ClusterSnapshot{
		ClusterName:  "gpu-staging",
		SyncStatus:   model.SyncStatusSynced,
		APIReachable: true,
		GeneratedAt:  t0,
		Workloads: []model.WorkloadSnapshot{
			{
				Key:                   model.WorkloadKey{Namespace: "app-system", Kind: model.KindDeployment, Name: "web-ui"},
				TargetRevision:        "10",
				TargetRevisionState:   model.TargetRevisionResolved,
				DesiredReplicas:       1,
				TargetDesiredReplicas: 1,
				ReadyReplicas:         1,
				UpdatedReplicas:       1,
				UpdatedReadyReplicas:  0,
				Containers: []model.ContainerImageState{
					{
						Name:      "web-ui",
						SpecImage: "example-org/web-ui:v2-broken",
						RuntimeGroups: []model.ContainerRuntimeGroup{
							{Revision: "10", IsTargetRev: true, PodSpecImage: "example-org/web-ui:v2-broken", TotalPods: 1, WaitingReasons: []string{"ImagePullBackOff"}},
							{Revision: "9", IsTargetRev: false, PodSpecImage: "example-org/web-ui:v1", Digest: "sha256:aaaa111122223333444455556666777788889999aaaabbbbccccddddeeeeffff", TotalPods: 1, RunningPods: 1, ReadyPods: 1},
						},
					},
					{
						Name:      "db-init",
						IsInit:    true,
						SpecImage: "busybox:1.36",
						RuntimeGroups: []model.ContainerRuntimeGroup{
							{Revision: "10", IsTargetRev: true, PodSpecImage: "busybox:1.36", Digest: "sha256:bbbb111122223333444455556666777788889999aaaabbbbccccddddeeeeffff", TotalPods: 1, CompletedPods: 1},
						},
					},
				},
			},
		},
		HelmReleases: []model.HelmReleaseSnapshot{
			{
				Key:                  model.HelmReleaseKey{Namespace: "ml-system", Name: "gpu-stack"},
				DisplayName:          "GPU Stack",
				LatestRevision:       55,
				LatestStatus:         "failed",
				LatestChartName:      "gpu-stack",
				LatestChartVersion:   "0.3.0",
				LatestAppVersion:     "v1.2.0",
				LatestDescription:    "Upgrade failed",
				LatestUpdatedAt:      t0,
				DeployedRevision:     54,
				DeployedChartName:    "gpu-stack",
				DeployedChartVersion: "0.2.0",
			},
		},
	}
	require.NoError(t, app.FormatSnapshotTable(&tableBuf, snap, "Asia/Shanghai"))
	rendered := tableBuf.String()
	assert.Contains(t, rendered, "ImagePullBackOff")
	assert.Contains(t, rendered, "0/1 | 1/1")
	assert.Contains(t, rendered, "已执行 1/1")
	assert.Contains(t, rendered, "HELM RELEASE")
	assert.Contains(t, rendered, "ml-system/gpu-stack (GPU Stack)")
	assert.Contains(t, rendered, "active=rev 54 (gpu-stack-0.2.0)")
}

func TestLoggerSanitizesErrorAnyAndStringPreservingDiagnostics(t *testing.T) {
	var logBuf bytes.Buffer
	webhookURL := "https://open.feishu.cn/open-apis/bot/v2/hook/private-token-xyz"
	logger := app.NewLogger(config.LogConfig{Level: "info", Format: "text"}, &logBuf, "super-secret-value", webhookURL)

	rawURLErr := &url.Error{
		Op:  "Post",
		URL: webhookURL,
		Err: errors.New("dial tcp 10.0.0.8:443: connection refused"),
	}
	logger.Error("feishu post failed",
		"error", rawURLErr,
		"detail", "failed calling https://open.feishu.cn/open-apis/bot/v2/hook/private-token-xyz with key=super-secret-value",
	)

	out := logBuf.String()
	assert.NotContains(t, out, "private-token-xyz")
	assert.NotContains(t, out, "super-secret-value")
	assert.Contains(t, out, "connection refused")
	assert.Contains(t, out, "https://open.feishu.cn/open-apis/bot/v2/hook/***")
}
