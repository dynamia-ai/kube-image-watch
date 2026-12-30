package kube

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	"github.com/dynamia-ai/kube-image-watch/internal/config"
	"github.com/dynamia-ai/kube-image-watch/internal/matcher"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

func TestScaleToZeroBeforeCacheRecompute(t *testing.T) {
	key := model.WorkloadKey{Namespace: "apps", Kind: model.KindDeployment, Name: "api"}
	m, err := matcher.New([]config.TargetRule{{Namespace: key.Namespace, LabelSelector: "watch=yes"}})
	require.NoError(t, err)
	w, err := NewWatcher(WatcherOptions{Client: fake.NewClientset(), Matcher: m})
	require.NoError(t, err)
	stores := &nsStores{
		deployments: cache.NewSharedIndexInformer(nil, &appsv1.Deployment{}, 0, nil),
		replicaSets: cache.NewSharedIndexInformer(nil, &appsv1.ReplicaSet{}, 0, nil),
		pods:        cache.NewSharedIndexInformer(nil, &corev1.Pod{}, 0, nil),
	}
	w.stores[key.Namespace] = stores
	w.EnableLiveUpdates()
	up := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
		Name: key.Name, Namespace: key.Namespace, UID: "u1", Generation: 1, Labels: map[string]string{"watch": "yes"},
	}}
	zero := up.DeepCopy()
	zero.Generation = 2
	zero.Spec.Replicas = new(int32)
	recovered := up.DeepCopy()
	recovered.Generation = 3
	require.NoError(t, stores.deployments.GetStore().Add(recovered))
	w.handleWorkloadUpdate(key.Namespace, key.Kind, up, zero)
	select {
	case ev := <-w.Updates():
		require.NotNil(t, ev.Snapshot)
		assert.Equal(t, int32(1), ev.Snapshot.DesiredReplicas)
		require.NotNil(t, ev.ScaleToZero)
		assert.Equal(t, int32(1), ev.ScaleToZero.PreviousReplicas)
		assert.Equal(t, int64(2), ev.ScaleToZero.Generation)
	default:
		t.Fatal("missing workload event")
	}
}
