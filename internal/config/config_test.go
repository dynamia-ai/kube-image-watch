package config_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dynamia-ai/kube-image-watch/internal/config"
	"github.com/dynamia-ai/kube-image-watch/internal/matcher"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

func TestConfigReadOnlyModeIgnoresInvalidAmbientFeishuEnv(t *testing.T) {
	yamlRaw := []byte(`
cluster:
  name: gpu-staging
  context: gpu-staging
notifier:
  feishu:
    webhookURLEnv: FEISHU_WEBHOOK_URL
    secretEnv: FEISHU_WEBHOOK_SECRET
targets:
  - namespace: ml-system
    kinds: [Deployment]
    names: [gpu-scheduler]
    containers: [scheduler-extender]
    displayName: GPU Scheduler
`)

	// Even when ambient shell env has an invalid/non-HTTPS webhook URL or empty secret,
	// read-only modes (RequireNotifier=false) must succeed without blocking CLI snapshot/validate/dry-run.
	dirtyEnv := func(k string) (string, bool) {
		switch k {
		case "FEISHU_WEBHOOK_URL":
			return "http://invalid-insecure-residual-env/hook/token", true
		case "FEISHU_WEBHOOK_SECRET":
			return "", true
		default:
			return "", false
		}
	}

	cfg, err := config.ParseAndValidate(yamlRaw, config.ValidateOptions{
		RequireNotifier: false,
		LookupEnv:       dirtyEnv,
	})
	require.NoError(t, err)
	assert.True(t, cfg.Tracker.NotifyWorkloadLifecycle)
	assert.True(t, cfg.Server.Enabled)
	assert.Equal(t, "127.0.0.1:8080", cfg.Server.ListenAddr)
	assert.Empty(t, cfg.Notifier.Feishu.ResolvedWebhookURL)
}

func TestConfigNotifierRequiredValidation(t *testing.T) {
	yamlRaw := []byte(`
cluster:
  name: gpu-staging
notifier:
  feishu:
    webhookURLEnv: FEISHU_WEBHOOK_URL
    secretEnv: FEISHU_WEBHOOK_SECRET
targets:
  - namespace: ml-system
`)

	emptyEnv := func(string) (string, bool) { return "", false }

	_, err := config.ParseAndValidate(yamlRaw, config.ValidateOptions{
		RequireNotifier: true,
		LookupEnv:       emptyEnv,
	})
	require.ErrorContains(t, err, "webhookURLEnv")

	_, err = config.ParseAndValidate(yamlRaw, config.ValidateOptions{
		RequireNotifier: true,
		LookupEnv: func(k string) (string, bool) {
			if k == "FEISHU_WEBHOOK_URL" {
				return "https://open.feishu.cn/open-apis/bot/v2/hook/tok", true
			}
			return "", false
		},
	})
	require.ErrorContains(t, err, "secretEnv")

	_, err = config.ParseAndValidate(yamlRaw, config.ValidateOptions{
		RequireNotifier: true,
		LookupEnv: func(k string) (string, bool) {
			switch k {
			case "FEISHU_WEBHOOK_URL":
				return "http://127.0.0.1:9090/hook/tok", true
			case "FEISHU_WEBHOOK_SECRET":
				return "sec", true
			default:
				return "", false
			}
		},
	})
	require.ErrorContains(t, err, "https://")
}

func TestDisplayNameConstraintAndFirstMatchWins(t *testing.T) {
	badDisplayName := []byte(`
cluster:
  name: test
targets:
  - namespace: ns1
    names: [a, b]
    displayName: Invalid Multi
`)
	_, err := config.ParseAndValidate(badDisplayName, config.ValidateOptions{RequireNotifier: false})
	require.ErrorContains(t, err, "displayName")

	goodRules := []byte(`
cluster:
  name: test
targets:
  - namespace: ml-system
    kinds: [Deployment]
    names: [gpu-scheduler]
    containers: [scheduler-extender]
    displayName: Specific Rule
  - namespace: ml-system
    kinds: [Deployment, DaemonSet]
    excludeNames: [ignored-ds]
`)
	cfg, err := config.ParseAndValidate(goodRules, config.ValidateOptions{RequireNotifier: false})
	require.NoError(t, err)

	m, err := matcher.New(cfg.Targets)
	require.NoError(t, err)
	assert.Equal(t, []string{"ml-system"}, m.Namespaces())

	r, ok := m.Match(model.WorkloadKey{Namespace: "ml-system", Kind: model.KindDeployment, Name: "gpu-scheduler"}, nil)
	require.True(t, ok)
	assert.Equal(t, "Specific Rule", r.DisplayName)
	assert.True(t, r.MatchesContainer("scheduler-extender", false))
	assert.False(t, r.MatchesContainer("kube-scheduler", false))
	assert.False(t, r.MatchesContainer("scheduler-extender", true))

	_, ok = m.Match(model.WorkloadKey{Namespace: "ml-system", Kind: model.KindDaemonSet, Name: "ignored-ds"}, nil)
	assert.False(t, ok)
}
