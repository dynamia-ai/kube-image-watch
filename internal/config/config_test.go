package config_test

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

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

func TestHelmTargetsValidationMatcherAndFingerprint(t *testing.T) {
	// Neither targets nor helmTargets -> rejected.
	_, err := config.ParseAndValidate([]byte("cluster:\n  name: c1\n"), config.ValidateOptions{RequireNotifier: false})
	require.ErrorContains(t, err, "targets or helmTargets")

	// Invalid notifyOn -> rejected.
	_, err = config.ParseAndValidate([]byte(`
cluster:
  name: c1
helmTargets:
  - namespace: ml-system
    notifyOn: values
`), config.ValidateOptions{RequireNotifier: false})
	require.ErrorContains(t, err, "notifyOn")

	// displayName with multiple releases -> rejected.
	_, err = config.ParseAndValidate([]byte(`
cluster:
  name: c1
helmTargets:
  - namespace: ml-system
    releases: [rel-a, rel-b]
    displayName: Multi
`), config.ValidateOptions{RequireNotifier: false})
	require.ErrorContains(t, err, "displayName")

	// Helm-only configuration is valid and defaults notifyOn=chart, notifyFailed=true, notifyHelmLifecycle=true.
	helmOnlyCfg, err := config.ParseAndValidate([]byte(`
cluster:
  name: c1
helmTargets:
  - namespace: ml-system
    releases: [gpu-stack]
    displayName: GPU Stack
  - namespace: ml-system
    excludeReleases: [sandbox]
    notifyOn: revision
    notifyFailed: false
`), config.ValidateOptions{RequireNotifier: false})
	require.NoError(t, err)
	assert.Empty(t, helmOnlyCfg.Targets)
	assert.True(t, helmOnlyCfg.Tracker.NotifyHelmLifecycleEnabled())
	assert.Equal(t, config.HelmNotifyOnChart, helmOnlyCfg.HelmTargets[0].NotifyOn)
	assert.True(t, helmOnlyCfg.HelmTargets[0].NotifyFailedEnabled())
	assert.Equal(t, config.HelmNotifyOnRevision, helmOnlyCfg.HelmTargets[1].NotifyOn)
	assert.False(t, helmOnlyCfg.HelmTargets[1].NotifyFailedEnabled())

	hm, err := matcher.NewHelmMatcher(helmOnlyCfg.HelmTargets)
	require.NoError(t, err)
	assert.Equal(t, []string{"ml-system"}, hm.Namespaces())

	r1, ok := hm.Match(model.HelmReleaseKey{Namespace: "ml-system", Name: "gpu-stack"})
	require.True(t, ok)
	assert.Equal(t, "GPU Stack", r1.DisplayName)
	assert.Equal(t, config.HelmNotifyOnChart, r1.NotifyOn)
	assert.True(t, r1.NotifyFailed)

	r2, ok := hm.Match(model.HelmReleaseKey{Namespace: "ml-system", Name: "other-rel"})
	require.True(t, ok)
	assert.Equal(t, config.HelmNotifyOnRevision, r2.NotifyOn)
	assert.False(t, r2.NotifyFailed)

	_, ok = hm.Match(model.HelmReleaseKey{Namespace: "ml-system", Name: "sandbox"})
	assert.False(t, ok)

	// TargetsFingerprint incorporates helmTargets changes.
	baseCfg, err := config.ParseAndValidate([]byte(`
cluster:
  name: c1
targets:
  - namespace: ml-system
`), config.ValidateOptions{RequireNotifier: false})
	require.NoError(t, err)
	fpWithoutHelm := baseCfg.TargetsFingerprint()

	withHelmCfg, err := config.ParseAndValidate([]byte(`
cluster:
  name: c1
targets:
  - namespace: ml-system
helmTargets:
  - namespace: ml-system
    releases: [gpu-stack]
`), config.ValidateOptions{RequireNotifier: false})
	require.NoError(t, err)
	assert.NotEqual(t, fpWithoutHelm, withHelmCfg.TargetsFingerprint())
}

func TestHelmChartRBACScopedSecretsIsolation(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm binary not found in PATH")
	}

	chartDir := filepath.Join("..", "..", "charts", "kube-image-watch")

	type k8sRoleRule struct {
		APIGroups []string `yaml:"apiGroups"`
		Resources []string `yaml:"resources"`
		Verbs     []string `yaml:"verbs"`
	}
	type k8sDoc struct {
		Kind     string `yaml:"kind"`
		Metadata struct {
			Name      string `yaml:"name"`
			Namespace string `yaml:"namespace"`
		} `yaml:"metadata"`
		Rules []k8sRoleRule `yaml:"rules"`
	}

	renderDocs := func(valuesYAML string) []k8sDoc {
		cmd := exec.CommandContext(t.Context(), "helm", "template", "kiw", chartDir, "--namespace", "kube-image-watch", "-f", "-")
		cmd.Stdin = strings.NewReader(valuesYAML)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "helm template failed: %s", string(out))

		var docs []k8sDoc
		dec := yaml.NewDecoder(strings.NewReader(string(out)))
		for {
			var d k8sDoc
			if err := dec.Decode(&d); err != nil {
				break
			}
			if d.Kind != "" {
				docs = append(docs, d)
			}
		}
		return docs
	}

	// 1. Default / empty helmTargets -> ZERO secrets rules anywhere and ZERO ClusterRoles.
	docsNoHelm := renderDocs(`
feishu:
  webhookURL: "https://open.feishu.cn/open-apis/bot/v2/hook/tok"
config:
  targets:
    - namespace: workload-only
`)
	roleCount := 0
	for _, d := range docsNoHelm {
		assert.NotEqual(t, "ClusterRole", d.Kind)
		assert.NotEqual(t, "ClusterRoleBinding", d.Kind)
		if d.Kind == "Role" {
			roleCount++
			for _, rule := range d.Rules {
				assert.NotContains(t, rule.Resources, "secrets")
			}
		}
	}
	assert.Equal(t, 1, roleCount)

	// 2. Mixed namespaces: workload-only (no secrets), shared-ns (workloads + secrets), helm-only (secrets only).
	docsMixed := renderDocs(`
feishu:
  webhookURL: "https://open.feishu.cn/open-apis/bot/v2/hook/tok"
config:
  tracker:
    notifyHelmLifecycle: false
  targets:
    - namespace: workload-only
    - namespace: shared-ns
  helmTargets:
    - namespace: shared-ns
      releases: [gpu-stack]
    - namespace: helm-only
      notifyOn: revision
`)
	rolesByNS := make(map[string][]k8sRoleRule)
	for _, d := range docsMixed {
		assert.NotEqual(t, "ClusterRole", d.Kind)
		assert.NotEqual(t, "ClusterRoleBinding", d.Kind)
		if d.Kind == "Role" {
			rolesByNS[d.Metadata.Namespace] = d.Rules
		}
	}
	require.Len(t, rolesByNS, 3)

	// workload-only: pods + apps, NO secrets.
	assert.Len(t, rolesByNS["workload-only"], 2)
	for _, r := range rolesByNS["workload-only"] {
		assert.NotContains(t, r.Resources, "secrets")
	}

	// shared-ns: apps + pods + read-only secrets.
	require.Len(t, rolesByNS["shared-ns"], 3)
	assert.Equal(t, []string{"secrets"}, rolesByNS["shared-ns"][2].Resources)
	assert.Equal(t, []string{"get", "list", "watch"}, rolesByNS["shared-ns"][2].Verbs)

	// helm-only: ONLY read-only secrets!
	require.Len(t, rolesByNS["helm-only"], 1)
	assert.Equal(t, []string{"secrets"}, rolesByNS["helm-only"][0].Resources)
	assert.Equal(t, []string{"get", "list", "watch"}, rolesByNS["helm-only"][0].Verbs)
}
