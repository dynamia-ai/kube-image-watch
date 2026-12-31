package stdout_test

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dynamia-ai/kube-image-watch/internal/model"
	"github.com/dynamia-ai/kube-image-watch/internal/notify/stdout"
)

func TestScaleToZeroDryRun(t *testing.T) {
	var out bytes.Buffer
	n := stdout.New(&out, "UTC")
	key := model.WorkloadKey{Namespace: "apps", Kind: model.KindDeployment, Name: "api"}
	item := model.ChangeItem{
		Kind:               model.ChangeScaledToZero,
		Workload:           model.WorkloadSummary{Key: key},
		OldDesiredReplicas: 1,
	}
	page := model.ChangePage{Items: []model.ChangeItem{item}}
	require.NoError(t, n.SendChangePage(t.Context(), page))
	assert.Contains(t, out.String(), "apps/Deployment/api | ScaledToZero | desired replicas: 1 -> 0\n")

	out.Reset()
	page.Items[0].Workload.DesiredReplicas = 3
	require.NoError(t, n.SendChangePage(t.Context(), page))
	assert.Contains(t, out.String(), "- apps/Deployment/api | ScaledToZero | desired replicas: 1 -> 0 | recovered desired replicas: 3\n")

	out.Reset()
	page.Items[0].EarlierScaleDowns = 2
	require.NoError(t, n.SendChangePage(t.Context(), page))
	assert.Contains(t, out.String(), "desired replicas: 1 -> 0")
	assert.Contains(t, out.String(), "recovered desired replicas: 3")
	assert.Contains(t, out.String(), "earlier transitions: 2")
}
