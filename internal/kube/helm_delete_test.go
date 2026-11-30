package kube

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	"github.com/dynamia-ai/kube-image-watch/internal/config"
	"github.com/dynamia-ai/kube-image-watch/internal/matcher"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

func TestHelmDeleteRecomputesWithIncompleteTombstone(t *testing.T) {
	const ns = "apps"
	const name = "app.v2"
	const secretName = "sh.helm.release.v1.app.v2.v1"
	hm, err := matcher.NewHelmMatcher([]config.HelmTargetRule{{Namespace: ns}})
	require.NoError(t, err)
	w, err := NewWatcher(WatcherOptions{Client: fake.NewClientset(), HelmMatcher: hm})
	require.NoError(t, err)
	w.stores[ns] = &nsStores{secrets: cache.NewSharedIndexInformer(nil, &corev1.Secret{}, 0, nil)}
	w.EnableLiveUpdates()

	secretWithoutLabels := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: secretName},
		Type:       HelmReleaseObjectType,
	}
	for _, obj := range []any{
		secretWithoutLabels,
		cache.DeletedFinalStateUnknown{Obj: secretWithoutLabels},
		cache.DeletedFinalStateUnknown{Key: ns + "/" + secretName},
		&cache.DeletedFinalStateUnknown{Key: ns + "/" + secretName},
	} {
		w.handleSecretDelete(ns, obj)
		select {
		case event := <-w.HelmUpdates():
			assert.Equal(t, model.HelmReleaseKey{Namespace: ns, Name: name}, event.Key)
			assert.False(t, event.Exists)
			assert.Nil(t, event.Rescan)
		default:
			t.Fatalf("expected a removal event for %T", obj)
		}
	}

	w.handleSecretDelete(ns, cache.DeletedFinalStateUnknown{Key: ns + "/unknown"})
	select {
	case event := <-w.HelmUpdates():
		require.NotNil(t, event.Rescan)
		assert.Equal(t, ns, event.Rescan.Namespace)
		assert.Empty(t, event.Rescan.Releases)
	default:
		t.Fatal("expected a namespace rescan for unattributed deletion")
	}
}

func TestHelmSnapshotIgnoresSupersededPreviousInstallation(t *testing.T) {
	start := time.Now()
	key := model.HelmReleaseKey{Namespace: "apps", Name: "app"}
	snap, ok := assembleHelmReleaseSnapshot(key, matcher.MatchedHelmRule{}, []DecodedHelmRelease{
		{Revision: 1, Status: model.HelmStatusDeployed, FirstDeployedAt: start},
		{Revision: 2, Status: model.HelmStatusSuperseded, FirstDeployedAt: start},
		{Revision: 3, Status: model.HelmStatusPendingInstall, FirstDeployedAt: start.Add(time.Hour)},
	}, start)
	require.True(t, ok)
	assert.Equal(t, 3, snap.PendingRevision)
	assert.Zero(t, snap.LatestRevision)
	assert.Zero(t, snap.DeployedRevision)
	assert.True(t, start.Add(time.Hour).Equal(snap.FirstDeployedAt))
}
