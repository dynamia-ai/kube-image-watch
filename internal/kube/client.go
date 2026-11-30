package kube

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/dynamia-ai/kube-image-watch/internal/model"
	"github.com/dynamia-ai/kube-image-watch/internal/version"
)

// BuildRestConfig loads Kubernetes REST config following:
// explicit kubeconfig -> KUBECONFIG env -> ~/.kube/config -> InClusterConfig.
func BuildRestConfig(kubeconfigPath, contextName string) (*rest.Config, string, error) {
	explicitPath, err := expandHome(strings.TrimSpace(kubeconfigPath))
	if err != nil {
		return nil, "", err
	}
	ctxOverride := strings.TrimSpace(contextName)

	if explicitPath != "" {
		if _, statErr := os.Stat(explicitPath); statErr != nil {
			return nil, "", fmt.Errorf("kubeconfig %q not accessible: %w", explicitPath, statErr)
		}
		rules := &clientcmd.ClientConfigLoadingRules{ExplicitPath: explicitPath}
		return loadFromRules(rules, ctxOverride)
	}

	if envPaths := strings.TrimSpace(os.Getenv(clientcmd.RecommendedConfigPathEnvVar)); envPaths != "" {
		rules := clientcmd.NewDefaultClientConfigLoadingRules()
		return loadFromRules(rules, ctxOverride)
	}

	if home, homeErr := os.UserHomeDir(); homeErr == nil && home != "" {
		defaultFile := filepath.Join(home, clientcmd.RecommendedHomeDir, clientcmd.RecommendedFileName)
		if _, statErr := os.Stat(defaultFile); statErr == nil {
			rules := &clientcmd.ClientConfigLoadingRules{ExplicitPath: defaultFile}
			return loadFromRules(rules, ctxOverride)
		}
	}

	if ctxOverride != "" {
		return nil, "", fmt.Errorf("kubeconfig context %q specified, but no kubeconfig file was found", ctxOverride)
	}

	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, "", fmt.Errorf("load kubernetes config (no kubeconfig found and in-cluster failed): %w", err)
	}
	tuneRestConfig(cfg)
	return cfg, "", nil
}

func loadFromRules(rules *clientcmd.ClientConfigLoadingRules, contextOverride string) (*rest.Config, string, error) {
	overrides := &clientcmd.ConfigOverrides{}
	if contextOverride != "" {
		overrides.CurrentContext = contextOverride
	}
	clientCfg := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides)
	rawCfg, err := clientCfg.RawConfig()
	if err != nil {
		return nil, "", fmt.Errorf("load raw kubeconfig: %w", err)
	}
	resolvedContext := contextOverride
	if resolvedContext == "" {
		resolvedContext = rawCfg.CurrentContext
	}
	restCfg, err := clientCfg.ClientConfig()
	if err != nil {
		return nil, "", fmt.Errorf("build kubernetes client config (context=%q): %w", resolvedContext, err)
	}
	tuneRestConfig(restCfg)
	return restCfg, resolvedContext, nil
}

func tuneRestConfig(cfg *rest.Config) {
	if cfg.QPS == 0 {
		cfg.QPS = 20
	}
	if cfg.Burst == 0 {
		cfg.Burst = 40
	}
	cfg.UserAgent = fmt.Sprintf("kube-image-watch/%s", version.Version)
}

// NewClientset constructs a standard Kubernetes Clientset from rest.Config.
func NewClientset(cfg *rest.Config) (*kubernetes.Clientset, error) {
	if cfg == nil {
		return nil, errors.New("nil kubernetes rest.Config")
	}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("create kubernetes clientset: %w", err)
	}
	return client, nil
}

// NormalizeAPIServer canonicalizes rest.Config.Host for deterministic identity comparison.
func NormalizeAPIServer(rawHost string) string {
	return model.NormalizeAPIServer(rawHost)
}

// ResolveClusterIdentity builds ClusterIdentity and best-effort fetches kube-system Namespace UID.
func ResolveClusterIdentity(
	ctx context.Context,
	client kubernetes.Interface,
	clusterName, contextName, apiServerHost string,
) model.ClusterIdentity {
	id := model.ClusterIdentity{
		Name:      clusterName,
		Context:   contextName,
		APIServer: NormalizeAPIServer(apiServerHost),
	}
	if client != nil {
		if ns, err := client.CoreV1().Namespaces().Get(ctx, "kube-system", metav1.GetOptions{}); err == nil && ns != nil {
			id.KubeSystemUID = string(ns.UID)
		}
	}
	return id
}

func expandHome(path string) (string, error) {
	if path == "" || path[0] != '~' {
		return path, nil
	}
	if path != "~" && !strings.HasPrefix(path, "~/") {
		return path, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory for %q: %w", path, err)
	}
	if path == "~" {
		return home, nil
	}
	return filepath.Join(home, path[2:]), nil
}
