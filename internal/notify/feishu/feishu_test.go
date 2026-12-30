package feishu_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dynamia-ai/kube-image-watch/internal/clocktest"
	"github.com/dynamia-ai/kube-image-watch/internal/config"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
	"github.com/dynamia-ai/kube-image-watch/internal/notify"
	"github.com/dynamia-ai/kube-image-watch/internal/notify/feishu"
)

func TestSignErrorCodesAndDynamicTimestampRegeneration(t *testing.T) {
	ctx := t.Context()
	t0 := time.Date(2026, 11, 28, 13, 0, 0, 0, time.UTC)
	fc := clocktest.NewFakeClock(t0)
	botKey := "my-bot-key"

	var mu sync.Mutex
	var receivedBodies [][]byte
	step := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		receivedBodies = append(receivedBodies, body)
		cur := step
		step++
		mu.Unlock()

		switch cur {
		case 0:
			w.WriteHeader(http.StatusGatewayTimeout)
		case 1:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"code":11232,"msg":"rate limited"}`))
		case 2:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"code":19024,"msg":"keyword mismatch"}`))
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok"}`))
		}
	}))
	defer srv.Close()

	client := feishu.NewClient(feishu.Options{
		Config: config.FeishuConfig{
			WebhookURL:         srv.URL + "/open-apis/bot/v2/hook/tok-abc",
			Secret:             botKey,
			AllowInsecureHTTP:  true,
			Timeout:            2 * time.Second,
			RateLimitPerSecond: 20,
			RateLimitPerMinute: 100,
		},
		Timezone: "Asia/Shanghai",
		Clock:    fc,
	})

	pages, _, err := client.BuildChangePages(model.ChangeBatch{
		BatchID:     "chg-1",
		ClusterName: "gpu-staging",
		GeneratedAt: fc.Now(),
		Timezone:    "Asia/Shanghai",
		Items:       makeLargeChangeItems(2),
	}, 5)
	require.NoError(t, err)
	require.Len(t, pages, 1)

	// Attempt 1 -> 504 Uncertain
	assert.Equal(t, notify.DeliveryRetryableUncertain, notify.ClassifyError(client.SendChangePage(ctx, pages[0])))

	// Advance clock by 60s -> Attempt 2 gets fresh timestamp & HMAC signature, returns 11232 Definite
	fc.Advance(60 * time.Second)
	retryPage := pages[0]
	retryPage.RetryCount = 1
	assert.Equal(t, notify.DeliveryRetryableDefinite, notify.ClassifyError(client.SendChangePage(ctx, retryPage)))

	// Attempt 3 -> 19024 Permanent
	fc.Advance(30 * time.Second)
	assert.Equal(t, notify.DeliveryPermanentConfig, notify.ClassifyError(client.SendChangePage(ctx, retryPage)))

	// Attempt 4 -> 0 Success
	fc.Advance(30 * time.Second)
	require.NoError(t, client.SendChangePage(ctx, retryPage))

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, receivedBodies, 4)

	var env0, env1 feishu.WebhookEnvelope
	require.NoError(t, json.Unmarshal(receivedBodies[0], &env0))
	require.NoError(t, json.Unmarshal(receivedBodies[1], &env1))
	assert.Equal(t, "2.0", env0.Card.Schema)
	assert.NotEmpty(t, env0.Card.Body.Elements)
	assert.NotEqual(t, env0.Timestamp, env1.Timestamp)

	expectedTS, expectedSign := feishu.Sign(t0.Add(60*time.Second).Unix(), botKey)
	assert.Equal(t, expectedTS, env1.Timestamp)
	assert.Equal(t, expectedSign, env1.Sign)
}

func TestHTTPTraceDialFailureVsPostWriteHijackEOFAndRedaction(t *testing.T) {
	ctx := t.Context()
	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 13, 30, 0, 0, time.UTC))

	pages, _, err := feishu.BuildChangePages(model.ChangeBatch{
		BatchID:     "chg-trace",
		ClusterName: "c1",
		GeneratedAt: fc.Now(),
		Items:       makeLargeChangeItems(1),
	}, "", 5)
	require.NoError(t, err)

	// 1. Pre-write TCP dial failure against a closed httptest.Server -> DeliveryRetryableDefinite,
	// AND returned *url.Error must have its webhook token redacted while keeping diagnostic cause!
	closedSrv := httptest.NewServer(http.NotFoundHandler())
	closedURL := closedSrv.URL + "/open-apis/bot/v2/hook/private-webhook-token-9999"
	closedSrv.Close()

	dialFailClient := feishu.NewClient(feishu.Options{
		Config: config.FeishuConfig{
			WebhookURL:         closedURL,
			Secret:             "private-hmac-key-8888",
			AllowInsecureHTTP:  true,
			Timeout:            time.Second,
			RateLimitPerSecond: 10,
			RateLimitPerMinute: 100,
		},
		Clock: fc,
	})
	errDial := dialFailClient.SendChangePage(ctx, pages[0])
	assert.Equal(t, notify.DeliveryRetryableDefinite, notify.ClassifyError(errDial))
	assert.NotContains(t, errDial.Error(), "private-webhook-token-9999")
	assert.NotContains(t, errDial.Error(), "private-hmac-key-8888")
	assert.Contains(t, errDial.Error(), "/open-apis/bot/v2/hook/***")

	var urlErr *url.Error
	require.ErrorAs(t, errDial, &urlErr)
	assert.NotContains(t, urlErr.URL, "private-webhook-token-9999")

	// 2. Post-write connection drop (server reads request body then hijacks and closes raw socket -> EOF):
	// httptrace detects bytes were written -> MUST classify as DeliveryRetryableUncertain!
	hijackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		hj, ok := w.(http.Hijacker)
		if !ok {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		conn, _, hjErr := hj.Hijack()
		if hjErr == nil {
			_ = conn.Close()
		}
	}))
	defer hijackSrv.Close()

	hijackClient := feishu.NewClient(feishu.Options{
		Config: config.FeishuConfig{
			WebhookURL:         hijackSrv.URL + "/open-apis/bot/v2/hook/tok-hijack",
			AllowInsecureHTTP:  true,
			Timeout:            2 * time.Second,
			RateLimitPerSecond: 10,
			RateLimitPerMinute: 100,
		},
		Clock: fc,
	})
	errHijack := hijackClient.SendChangePage(ctx, pages[0])
	assert.Equal(t, notify.DeliveryRetryableUncertain, notify.ClassifyError(errHijack))
	assert.NotContains(t, errHijack.Error(), "tok-hijack")
}

func TestPaginationHasMoreSingleItemCompactionAndHugeWorkloadRemoved(t *testing.T) {
	now := time.Date(2026, 11, 28, 14, 0, 0, 0, time.UTC)

	// 1. Multi-page batch exceeding maxPages=2 sets hasMore=true and adds continuation footer within 18 KiB.
	items := makeLargeChangeItems(180)
	pages, hasMore, err := feishu.BuildChangePages(model.ChangeBatch{
		BatchID:     "chg-many",
		ClusterName: "gpu-staging",
		GeneratedAt: now,
		Timezone:    "Asia/Shanghai",
		Items:       items,
	}, "[K8s]", 2)
	require.NoError(t, err)
	assert.True(t, hasMore)
	require.Len(t, pages, 2)
	assert.Greater(t, pages[0].FullTotalPages, 2)

	for _, p := range pages {
		pRetry := p
		pRetry.RetryCount = 99
		raw, marshalErr := feishu.MarshalEnvelopeBytes(feishu.RenderChangeCard(pRetry, "[K8s]"), now, "sec", false)
		require.NoError(t, marshalErr)
		assert.LessOrEqual(t, len(raw), feishu.MaxPayloadBytes)
		assert.Contains(t, string(raw), "其余变更将在下一轮继续发送")
	}

	// 2. Single item with 120 RuntimeGroups (> 18 KiB uncompacted) is compacted consistently so actual send <= 18 KiB!
	manyGroups := make([]model.ContainerRuntimeGroup, 0, 120)
	for i := range 120 {
		manyGroups = append(manyGroups, model.ContainerRuntimeGroup{
			Revision:       fmt.Sprintf("rev-%03d", i),
			IsTargetRev:    i == 0,
			PodSpecImage:   fmt.Sprintf("registry.example.com/public/example-org/app:tag-%03d", i),
			Digest:         "sha256:1111111111111111111111111111111111111111111111111111111111111111",
			TotalPods:      1,
			WaitingReasons: []string{"ImagePullBackOff", "ErrImagePull"},
		})
	}
	extremeItem := makeLargeChangeItems(1)[0]
	extremeItem.RuntimeGroups = manyGroups

	extremePages, _, err := feishu.BuildChangePages(model.ChangeBatch{
		BatchID:     "chg-extreme-groups",
		ClusterName: "gpu-staging",
		GeneratedAt: now,
		Items:       []model.ChangeItem{extremeItem},
	}, "", 5)
	require.NoError(t, err)
	require.Len(t, extremePages, 1)
	rawExtreme, err := feishu.MarshalEnvelopeBytes(feishu.RenderChangeCard(extremePages[0], ""), now, "sec", false)
	require.NoError(t, err)
	assert.LessOrEqual(t, len(rawExtreme), feishu.MaxPayloadBytes)

	// 3. WorkloadRemoved with 250 containers trims RemovedContainers cleanly and stays <= 18 KiB!
	removedCtrs := make([]model.ContainerBaseline, 0, 250)
	for i := range 250 {
		removedCtrs = append(removedCtrs, model.ContainerBaseline{
			Name:             fmt.Sprintf("removed-container-%03d", i),
			SpecImage:        fmt.Sprintf("registry.example.com/public/example-org/removed-svc-%03d:v1.2.3", i),
			LastKnownDigests: []string{"sha256:2222222222222222222222222222222222222222222222222222222222222222"},
		})
	}
	removedPages, _, err := feishu.BuildChangePages(model.ChangeBatch{
		BatchID:     "chg-removed",
		ClusterName: "gpu-staging",
		GeneratedAt: now,
		Items: []model.ChangeItem{
			{
				Workload: model.WorkloadSummary{
					Key: model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "huge-removed"},
				},
				Kind:              model.ChangeWorkloadRemoved,
				RemovedContainers: removedCtrs,
			},
		},
	}, "", 5)
	require.NoError(t, err)
	require.Len(t, removedPages, 1)
	assert.Positive(t, removedPages[0].Items[0].OmittedRemovedContainers)
	rawRemoved, err := feishu.MarshalEnvelopeBytes(feishu.RenderChangeCard(removedPages[0], ""), now, "sec", false)
	require.NoError(t, err)
	assert.LessOrEqual(t, len(rawRemoved), feishu.MaxPayloadBytes)
	assert.Contains(t, string(rawRemoved), "已移除容器已省略")
}

func TestDualWindowLimiter(t *testing.T) {
	ctx := context.Background()
	fc := clocktest.NewFakeClock(time.Date(2026, 11, 28, 14, 0, 0, 0, time.UTC))
	limiter := feishu.NewDualWindowLimiter(fc, 2, 3)

	require.NoError(t, limiter.Wait(ctx))
	require.NoError(t, limiter.Wait(ctx))

	done3 := make(chan error, 1)
	go func() { done3 <- limiter.Wait(ctx) }()
	require.NoError(t, fc.WaitForActiveTimers(ctx, 1))
	fc.Advance(time.Second)
	require.NoError(t, <-done3)

	fc.Advance(time.Second)
	done4 := make(chan error, 1)
	go func() { done4 <- limiter.Wait(ctx) }()
	require.NoError(t, fc.WaitForActiveTimers(ctx, 1))
	fc.Advance(59 * time.Second)
	require.NoError(t, <-done4)
}

func TestSummaryCardsOmissionNoticeStaysWithinBudget(t *testing.T) {
	now := time.Date(2026, 11, 28, 14, 30, 0, 0, time.UTC)
	workloads := make([]model.WorkloadSnapshot, 0, 80)
	for i := range 80 {
		workloads = append(workloads, model.WorkloadSnapshot{
			Key:                   model.WorkloadKey{Namespace: "ml-system", Kind: model.KindDeployment, Name: fmt.Sprintf("workload-%02d", i)},
			TargetRevision:        "1",
			TargetRevisionState:   model.TargetRevisionResolved,
			DesiredReplicas:       1,
			TargetDesiredReplicas: 1,
			ReadyReplicas:         1,
			UpdatedReplicas:       1,
			UpdatedReadyReplicas:  1,
			Containers: []model.ContainerImageState{
				{
					Name:      "server",
					SpecImage: fmt.Sprintf("registry.example.com/public/example-org/service-%02d:v1.2.3-long-tag", i),
					RuntimeGroups: []model.ContainerRuntimeGroup{
						{Revision: "1", IsTargetRev: true, PodSpecImage: "example-org/service:v1.2.3", Digest: "sha256:aaaa111122223333444455556666777788889999aaaabbbbccccddddeeeeffff", TotalPods: 1, RunningPods: 1, ReadyPods: 1},
					},
				},
			},
		})
	}
	cards, err := feishu.BuildSummaryCards(model.ClusterSnapshot{
		ClusterName:  "gpu-staging",
		SyncStatus:   model.SyncStatusSynced,
		APIReachable: true,
		GeneratedAt:  now,
		Workloads:    workloads,
	}, "Asia/Shanghai", "[K8s]", 1)
	require.NoError(t, err)
	require.Len(t, cards, 1)
	rawBytes, err := feishu.MarshalEnvelopeBytes(cards[0], now, "sec", false)
	require.NoError(t, err)
	assert.LessOrEqual(t, len(rawBytes), feishu.MaxPayloadBytes)
	assert.Contains(t, string(rawBytes), "/api/v1/snapshot")
}

func TestHelmChangeCardsUseReadableLabels(t *testing.T) {
	for _, tc := range []struct {
		kind  model.ChangeKind
		label string
	}{
		{model.ChangeHelmReleaseAdded, "新增 Release"},
		{model.ChangeHelmReleaseRemoved, "已卸载"},
		{model.ChangeHelmReleaseFailed, "发布失败"},
		{model.ChangeHelmChartUpdated, "Chart 版本更新"},
		{model.ChangeHelmRevisionUpdated, "Revision 更新"},
	} {
		t.Run(string(tc.kind), func(t *testing.T) {
			card := feishu.RenderChangeCard(model.ChangePage{
				Items: []model.ChangeItem{{Kind: tc.kind, Helm: &model.HelmChangeSummary{
					Key: model.HelmReleaseKey{Namespace: "apps", Name: "app"},
				}}},
			}, "")
			content := card.Body.Elements[0].Content
			assert.Contains(t, content, tc.label)
			assert.NotContains(t, content, string(tc.kind))
		})
	}
}

func TestMixedChangeCardAndHelmSummaryRenderingWithinBudget(t *testing.T) {
	now := time.Date(2026, 11, 28, 15, 0, 0, 0, time.UTC)

	batch := model.ChangeBatch{
		BatchID:     "chg-mixed-1",
		ClusterName: "gpu-staging",
		GeneratedAt: now,
		Timezone:    "Asia/Shanghai",
		Items: append(makeLargeChangeItems(1), model.ChangeItem{
			Kind: model.ChangeHelmChartUpdated,
			Helm: &model.HelmChangeSummary{
				Key:                  model.HelmReleaseKey{Namespace: "ml-system", Name: "gpu-stack"},
				DisplayName:          "GPU Stack",
				OldRevision:          1,
				OldStatus:            "deployed",
				OldChartName:         "gpu-stack",
				OldChartVersion:      "0.1.0",
				OldAppVersion:        "v1.0.0",
				NewRevision:          2,
				NewStatus:            "deployed",
				NewChartName:         "gpu-stack",
				NewChartVersion:      "0.2.0",
				NewAppVersion:        "v1.1.0",
				Description:          "Upgrade complete",
				DeployedRevision:     2,
				DeployedChartName:    "gpu-stack",
				DeployedChartVersion: "0.2.0",
				DeployedAppVersion:   "v1.1.0",
			},
		}),
	}
	pages, hasMore, err := feishu.BuildChangePages(batch, "", 5)
	require.NoError(t, err)
	assert.False(t, hasMore)
	require.Len(t, pages, 1)

	card := feishu.RenderChangeCard(pages[0], "")
	assert.Contains(t, card.Header.Title.Content, "K8s 镜像与 Helm 变更通知")
	rawCard, err := feishu.MarshalEnvelopeBytes(card, now, "sec", false)
	require.NoError(t, err)
	assert.LessOrEqual(t, len(rawCard), feishu.MaxPayloadBytes)
	assert.Contains(t, string(rawCard), "工作负载镜像变更")
	assert.Contains(t, string(rawCard), "Helm Release 变更")
	assert.Contains(t, string(rawCard), "gpu-stack-0.1.0 (rev 1)")
	assert.Contains(t, string(rawCard), "gpu-stack-0.2.0 (rev 2)")

	// A historical scale event must not hide the current workload header after recovery.
	scale := model.ChangeItem{
		Kind: model.ChangeScaledToZero, Workload: model.WorkloadSummary{Key: batch.Items[0].Workload.Key},
		OldDesiredReplicas: 3,
	}
	batch.Items = append([]model.ChangeItem{scale}, batch.Items...)
	pages, _, err = feishu.BuildChangePages(batch, "", 5)
	require.NoError(t, err)
	require.Len(t, pages, 1)
	card = feishu.RenderChangeCard(pages[0], "")
	assert.Contains(t, card.Header.Title.Content, "缩容至 0")
	assert.Contains(t, card.Header.Title.Content, "Helm")
	assert.Equal(t, "orange", card.Header.Template)
	rawCard, err = feishu.MarshalEnvelopeBytes(card, now, "", false)
	require.NoError(t, err)
	assert.LessOrEqual(t, len(rawCard), feishu.MaxPayloadBytes)
	assert.Contains(t, string(rawCard), "3 → 0")
	assert.Contains(t, string(rawCard), "整体 Ready")
	assert.Contains(t, string(rawCard), "gpu-stack-0.2.0 (rev 2)")

	summaryCards, err := feishu.BuildSummaryCards(model.ClusterSnapshot{
		ClusterName:  "gpu-staging",
		SyncStatus:   model.SyncStatusSynced,
		APIReachable: true,
		GeneratedAt:  now,
		HelmReleases: []model.HelmReleaseSnapshot{
			{
				Key:                  model.HelmReleaseKey{Namespace: "ml-system", Name: "gpu-stack"},
				LatestRevision:       55,
				LatestStatus:         "failed",
				LatestChartName:      "gpu-stack",
				LatestChartVersion:   "0.3.0",
				LatestAppVersion:     "v1.2.0",
				LatestDescription:    "Upgrade failed: webhook timeout",
				DeployedRevision:     54,
				DeployedChartName:    "gpu-stack",
				DeployedChartVersion: "0.2.0",
				DeployedAppVersion:   "v1.1.0",
			},
		},
	}, "Asia/Shanghai", "", 5)
	require.NoError(t, err)
	require.Len(t, summaryCards, 1)
	assert.Equal(t, "orange", summaryCards[0].Header.Template)
	assert.Contains(t, summaryCards[0].Header.Title.Content, "Helm Release 版本总览")
	assert.Contains(t, summaryCards[0].Body.Elements[0].Content, "gpu-stack-0.2.0 (rev 54, deployed)")
}

func makeLargeChangeItems(n int) []model.ChangeItem {
	items := make([]model.ChangeItem, 0, n)
	for i := range n {
		items = append(items, model.ChangeItem{
			Workload: model.WorkloadSummary{
				Key:                   model.WorkloadKey{Namespace: "ml-system", Kind: model.KindDeployment, Name: "mega-deploy"},
				DisplayName:           "Mega Deployment",
				UID:                   "uid-mega",
				TargetRevision:        "42",
				TargetRevisionState:   model.TargetRevisionResolved,
				DesiredReplicas:       2,
				TargetDesiredReplicas: 2,
				ReadyReplicas:         2,
				UpdatedReplicas:       2,
				UpdatedReadyReplicas:  2,
			},
			Kind:          model.ChangeSpecUpdated,
			ContainerName: fmt.Sprintf("container-%03d", i),
			OldSpecImage:  fmt.Sprintf("registry.example.com/team/service-component-%03d:v1.0.0-long-branch-name", i),
			NewSpecImage:  fmt.Sprintf("registry.example.com/team/service-component-%03d:v2.0.0-long-branch-name", i),
			OldDigests:    []string{"sha256:1111111111111111111111111111111111111111111111111111111111111111"},
			NewDigests:    []string{"sha256:2222222222222222222222222222222222222222222222222222222222222222"},
			RuntimeGroups: []model.ContainerRuntimeGroup{
				{
					Revision:     "42",
					IsTargetRev:  true,
					PodSpecImage: fmt.Sprintf("registry.example.com/team/service-component-%03d:v2.0.0-long-branch-name", i),
					Digest:       "sha256:2222222222222222222222222222222222222222222222222222222222222222",
					TotalPods:    2,
					RunningPods:  2,
					ReadyPods:    2,
				},
			},
			IsCompleteObservation: true,
		})
	}
	return items
}
