package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

// Config represents the top-level YAML configuration of kube-image-watch.
type Config struct {
	Cluster     ClusterConfig    `yaml:"cluster"`
	Tracker     TrackerConfig    `yaml:"tracker"`
	State       StateConfig      `yaml:"state"`
	Summary     SummaryConfig    `yaml:"summary"`
	Server      ServerConfig     `yaml:"server"`
	Log         LogConfig        `yaml:"log"`
	Notifier    NotifierConfig   `yaml:"notifier"`
	Targets     []TargetRule     `yaml:"targets"`
	HelmTargets []HelmTargetRule `yaml:"helmTargets"`
}

// ClusterConfig configures target Kubernetes cluster connection and identity.
type ClusterConfig struct {
	Name       string `yaml:"name"`
	Kubeconfig string `yaml:"kubeconfig"`
	Context    string `yaml:"context"`
}

// TrackerConfig configures state coordination, debouncing, and health probe thresholds.
type TrackerConfig struct {
	DebounceWindow          time.Duration `yaml:"debounceWindow"`
	MaxWait                 time.Duration `yaml:"maxWait"`
	ResyncPeriod            time.Duration `yaml:"resyncPeriod"`
	APIProbeInterval        time.Duration `yaml:"apiProbeInterval"`
	StaleThreshold          time.Duration `yaml:"staleThreshold"`
	NotifyOnStartup         bool          `yaml:"notifyOnStartup"`
	NotifyWorkloadLifecycle bool          `yaml:"notifyWorkloadLifecycle"`
	NotifyHelmLifecycle     *bool         `yaml:"notifyHelmLifecycle"`
	Timezone                string        `yaml:"timezone"`
}

// NotifyHelmLifecycleEnabled returns whether Helm release add/uninstall notifications are enabled (true by default).
func (t TrackerConfig) NotifyHelmLifecycleEnabled() bool {
	return t.NotifyHelmLifecycle == nil || *t.NotifyHelmLifecycle
}

// StateConfig configures optional baseline state persistence.
type StateConfig struct {
	File string `yaml:"file"`
}

// SummaryConfig configures optional daily snapshot push.
type SummaryConfig struct {
	DailyAt string `yaml:"dailyAt"`
}

// ServerConfig configures the read-only HTTP server.
type ServerConfig struct {
	Enabled    bool   `yaml:"enabled"`
	ListenAddr string `yaml:"listenAddr"`
}

// LogConfig configures structured logging level and output format.
type LogConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

// NotifierConfig holds notification provider configurations.
type NotifierConfig struct {
	Feishu FeishuConfig `yaml:"feishu"`
}

// FeishuConfig configures Feishu Custom Bot Webhook v2 delivery.
type FeishuConfig struct {
	WebhookURL             string        `yaml:"webhookURL"`
	WebhookURLEnv          string        `yaml:"webhookURLEnv"`
	Secret                 string        `yaml:"secret"`
	SecretEnv              string        `yaml:"secretEnv"`
	TitlePrefix            string        `yaml:"titlePrefix"`
	Timeout                time.Duration `yaml:"timeout"`
	RateLimitPerSecond     int           `yaml:"rateLimitPerSecond"`
	RateLimitPerMinute     int           `yaml:"rateLimitPerMinute"`
	MaxChangePagesPerFlush int           `yaml:"maxChangePagesPerFlush"`
	MaxSummaryPages        int           `yaml:"maxSummaryPages"`
	AllowInsecureHTTP      bool          `yaml:"allowInsecureHTTP"`

	// ResolvedWebhookURL and ResolvedSecret are populated during Validate.
	ResolvedWebhookURL string `yaml:"-"`
	ResolvedSecret     string `yaml:"-"`
}

// TargetRule defines a namespace-scoped workload and container selection rule (First-Match-Wins).
type TargetRule struct {
	Namespace             string               `yaml:"namespace"`
	Kinds                 []model.WorkloadKind `yaml:"kinds"`
	Names                 []string             `yaml:"names"`
	ExcludeNames          []string             `yaml:"excludeNames"`
	LabelSelector         string               `yaml:"labelSelector"`
	Containers            []string             `yaml:"containers"`
	ExcludeContainers     []string             `yaml:"excludeContainers"`
	IncludeInitContainers bool                 `yaml:"includeInitContainers"`
	DisplayName           string               `yaml:"displayName"`
}

// HelmNotifyOn controls whether upgrades notify on chart name or version changes, or on every deployed revision.
type HelmNotifyOn string

const (
	HelmNotifyOnChart    HelmNotifyOn = "chart"
	HelmNotifyOnRevision HelmNotifyOn = "revision"
)

// HelmTargetRule defines a namespace-scoped Helm release selection rule (First-Match-Wins).
type HelmTargetRule struct {
	Namespace       string       `yaml:"namespace"`
	Releases        []string     `yaml:"releases"`
	ExcludeReleases []string     `yaml:"excludeReleases"`
	DisplayName     string       `yaml:"displayName"`
	NotifyOn        HelmNotifyOn `yaml:"notifyOn"`
	NotifyFailed    *bool        `yaml:"notifyFailed"`
}

// NotifyFailedEnabled returns whether failed latest Helm revisions trigger orange warning notifications (true by default).
func (r HelmTargetRule) NotifyFailedEnabled() bool {
	return r.NotifyFailed == nil || *r.NotifyFailed
}

// ValidateOptions controls mode-dependent validation rules.
type ValidateOptions struct {
	RequireNotifier bool
	LookupEnv       func(key string) (string, bool)
}

func boolPtr(v bool) *bool {
	return &v
}

// DefaultConfig returns a Config initialized with documented defaults.
func DefaultConfig() Config {
	return Config{
		Tracker: TrackerConfig{
			DebounceWindow:          10 * time.Second,
			MaxWait:                 30 * time.Second,
			ResyncPeriod:            10 * time.Minute,
			APIProbeInterval:        30 * time.Second,
			StaleThreshold:          90 * time.Second,
			NotifyOnStartup:         false,
			NotifyWorkloadLifecycle: true,
			NotifyHelmLifecycle:     boolPtr(true),
			Timezone:                "Asia/Shanghai",
		},
		Server: ServerConfig{
			Enabled:    true,
			ListenAddr: "127.0.0.1:8080",
		},
		Log: LogConfig{
			Level:  "info",
			Format: "text",
		},
		Notifier: NotifierConfig{
			Feishu: FeishuConfig{
				Timeout:                10 * time.Second,
				RateLimitPerSecond:     2,
				RateLimitPerMinute:     60,
				MaxChangePagesPerFlush: 5,
				MaxSummaryPages:        5,
				AllowInsecureHTTP:      false,
			},
		},
	}
}

// LoadFile reads, strictly parses, and validates a YAML configuration file.
func LoadFile(path string, opts ValidateOptions) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config file %q: %w", path, err)
	}
	return ParseAndValidate(raw, opts)
}

// ParseAndValidate strictly decodes YAML bytes into Config and runs fail-fast validation.
func ParseAndValidate(raw []byte, opts ValidateOptions) (*Config, error) {
	cfg := DefaultConfig()
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("config file is empty")
		}
		return nil, fmt.Errorf("decode yaml config: %w", err)
	}
	// Ensure there are no unexpected trailing YAML documents.
	var extra any
	if err := dec.Decode(&extra); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("unexpected trailing yaml document: %w", err)
	}
	if extra != nil {
		return nil, errors.New("multiple yaml documents are not supported")
	}

	if err := cfg.Validate(opts); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// Validate performs general and mode-specific validation, normalizing defaults and resolving secrets.
func (c *Config) Validate(opts ValidateOptions) error {
	lookupEnv := opts.LookupEnv
	if lookupEnv == nil {
		lookupEnv = os.LookupEnv
	}

	c.Cluster.Name = strings.TrimSpace(c.Cluster.Name)
	if c.Cluster.Name == "" {
		return errors.New("cluster.name is required")
	}

	if len(c.Targets) == 0 && len(c.HelmTargets) == 0 {
		return errors.New("at least one target rule in targets or helmTargets is required")
	}
	for i := range c.Targets {
		if err := validateAndNormalizeRule(&c.Targets[i], i); err != nil {
			return err
		}
	}
	for i := range c.HelmTargets {
		if err := validateAndNormalizeHelmRule(&c.HelmTargets[i], i); err != nil {
			return err
		}
	}
	if c.Tracker.NotifyHelmLifecycle == nil {
		c.Tracker.NotifyHelmLifecycle = boolPtr(true)
	}

	if c.Tracker.DebounceWindow < 0 {
		return errors.New("tracker.debounceWindow must be >= 0")
	}
	if c.Tracker.MaxWait < 0 {
		return errors.New("tracker.maxWait must be >= 0")
	}
	if c.Tracker.DebounceWindow > 0 && c.Tracker.MaxWait < c.Tracker.DebounceWindow {
		return fmt.Errorf("tracker.maxWait (%s) must be >= tracker.debounceWindow (%s)", c.Tracker.MaxWait, c.Tracker.DebounceWindow)
	}
	if c.Tracker.ResyncPeriod < 0 {
		return errors.New("tracker.resyncPeriod must be >= 0")
	}
	if c.Tracker.APIProbeInterval <= 0 {
		return errors.New("tracker.apiProbeInterval must be > 0")
	}
	if c.Tracker.StaleThreshold < c.Tracker.APIProbeInterval {
		return fmt.Errorf("tracker.staleThreshold (%s) must be >= tracker.apiProbeInterval (%s)", c.Tracker.StaleThreshold, c.Tracker.APIProbeInterval)
	}

	c.Tracker.Timezone = strings.TrimSpace(c.Tracker.Timezone)
	if c.Tracker.Timezone == "" {
		c.Tracker.Timezone = "Asia/Shanghai"
	}
	if _, err := time.LoadLocation(c.Tracker.Timezone); err != nil {
		return fmt.Errorf("invalid tracker.timezone %q: %w", c.Tracker.Timezone, err)
	}

	c.Summary.DailyAt = strings.TrimSpace(c.Summary.DailyAt)
	if c.Summary.DailyAt != "" {
		if _, _, err := ParseDailyAt(c.Summary.DailyAt); err != nil {
			return fmt.Errorf("invalid summary.dailyAt %q: %w", c.Summary.DailyAt, err)
		}
	}

	c.Server.ListenAddr = strings.TrimSpace(c.Server.ListenAddr)
	if c.Server.Enabled && c.Server.ListenAddr == "" {
		return errors.New("server.listenAddr is required when server.enabled is true")
	}

	switch strings.ToLower(strings.TrimSpace(c.Log.Level)) {
	case "debug", "info", "warn", "error":
		c.Log.Level = strings.ToLower(strings.TrimSpace(c.Log.Level))
	default:
		return fmt.Errorf("invalid log.level %q: must be debug, info, warn, or error", c.Log.Level)
	}
	switch strings.ToLower(strings.TrimSpace(c.Log.Format)) {
	case "text", "json":
		c.Log.Format = strings.ToLower(strings.TrimSpace(c.Log.Format))
	default:
		return fmt.Errorf("invalid log.format %q: must be text or json", c.Log.Format)
	}

	if c.Notifier.Feishu.Timeout <= 0 {
		return errors.New("notifier.feishu.timeout must be > 0")
	}
	if c.Notifier.Feishu.RateLimitPerSecond <= 0 {
		return errors.New("notifier.feishu.rateLimitPerSecond must be > 0")
	}
	if c.Notifier.Feishu.RateLimitPerMinute <= 0 {
		return errors.New("notifier.feishu.rateLimitPerMinute must be > 0")
	}
	if c.Notifier.Feishu.MaxChangePagesPerFlush <= 0 {
		return errors.New("notifier.feishu.maxChangePagesPerFlush must be > 0")
	}
	if c.Notifier.Feishu.MaxSummaryPages <= 0 {
		return errors.New("notifier.feishu.maxSummaryPages must be > 0")
	}

	return c.validateAndResolveFeishu(opts.RequireNotifier, lookupEnv)
}

func (c *Config) validateAndResolveFeishu(requireNotifier bool, lookupEnv func(string) (string, bool)) error {
	f := &c.Notifier.Feishu
	if !requireNotifier {
		f.ResolvedWebhookURL = ""
		f.ResolvedSecret = ""
		return nil
	}

	webhookURL := strings.TrimSpace(f.WebhookURL)
	webhookEnvName := strings.TrimSpace(f.WebhookURLEnv)
	secret := strings.TrimSpace(f.Secret)
	secretEnvName := strings.TrimSpace(f.SecretEnv)

	if webhookURL == "" && webhookEnvName != "" {
		val, ok := lookupEnv(webhookEnvName)
		val = strings.TrimSpace(val)
		if !ok || val == "" {
			return fmt.Errorf("notifier.feishu.webhookURLEnv %q is configured but environment variable is empty", webhookEnvName)
		}
		webhookURL = val
	}

	if secretEnvName != "" {
		val, ok := lookupEnv(secretEnvName)
		val = strings.TrimSpace(val)
		if !ok || val == "" {
			return fmt.Errorf("notifier.feishu.secretEnv %q is configured but environment variable is empty", secretEnvName)
		}
		secret = val
	}

	if webhookURL == "" {
		return errors.New("feishu webhookURL is required (set notifier.feishu.webhookURL or notifier.feishu.webhookURLEnv)")
	}

	parsed, err := url.Parse(webhookURL)
	if err != nil || parsed.Host == "" {
		return fmt.Errorf("invalid feishu webhookURL: %w", err)
	}
	switch strings.ToLower(parsed.Scheme) {
	case "https":
	case "http":
		if !f.AllowInsecureHTTP {
			return errors.New("feishu webhookURL must use https:// unless notifier.feishu.allowInsecureHTTP is true")
		}
	default:
		return fmt.Errorf("unsupported feishu webhookURL scheme %q", parsed.Scheme)
	}

	f.ResolvedWebhookURL = webhookURL
	f.ResolvedSecret = secret
	return nil
}

func validateAndNormalizeRule(rule *TargetRule, idx int) error {
	rule.Namespace = strings.TrimSpace(rule.Namespace)
	if rule.Namespace == "" {
		return fmt.Errorf("targets[%d].namespace is required", idx)
	}
	if len(rule.Kinds) == 0 {
		rule.Kinds = []model.WorkloadKind{
			model.KindDeployment,
			model.KindDaemonSet,
			model.KindStatefulSet,
		}
	} else {
		for _, k := range rule.Kinds {
			switch k {
			case model.KindDeployment, model.KindDaemonSet, model.KindStatefulSet:
			default:
				return fmt.Errorf("targets[%d].kinds contains unsupported kind %q", idx, k)
			}
		}
	}

	rule.LabelSelector = strings.TrimSpace(rule.LabelSelector)
	if rule.LabelSelector != "" {
		ls, err := metav1.ParseToLabelSelector(rule.LabelSelector)
		if err != nil {
			return fmt.Errorf("targets[%d].labelSelector %q is invalid: %w", idx, rule.LabelSelector, err)
		}
		if _, err := metav1.LabelSelectorAsSelector(ls); err != nil {
			return fmt.Errorf("targets[%d].labelSelector %q is invalid: %w", idx, rule.LabelSelector, err)
		}
	}

	rule.DisplayName = strings.TrimSpace(rule.DisplayName)
	if rule.DisplayName != "" && len(rule.Names) != 1 {
		return fmt.Errorf("targets[%d].displayName is only allowed when len(names) == 1", idx)
	}
	return nil
}

func validateAndNormalizeHelmRule(rule *HelmTargetRule, idx int) error {
	rule.Namespace = strings.TrimSpace(rule.Namespace)
	if rule.Namespace == "" {
		return fmt.Errorf("helmTargets[%d].namespace is required", idx)
	}
	for rIdx := range rule.Releases {
		rule.Releases[rIdx] = strings.TrimSpace(rule.Releases[rIdx])
		if rule.Releases[rIdx] == "" {
			return fmt.Errorf("helmTargets[%d].releases[%d] must not be empty", idx, rIdx)
		}
	}
	for eIdx := range rule.ExcludeReleases {
		rule.ExcludeReleases[eIdx] = strings.TrimSpace(rule.ExcludeReleases[eIdx])
		if rule.ExcludeReleases[eIdx] == "" {
			return fmt.Errorf("helmTargets[%d].excludeReleases[%d] must not be empty", idx, eIdx)
		}
	}

	notifyOn := HelmNotifyOn(strings.TrimSpace(string(rule.NotifyOn)))
	switch notifyOn {
	case "":
		rule.NotifyOn = HelmNotifyOnChart
	case HelmNotifyOnChart, HelmNotifyOnRevision:
		rule.NotifyOn = notifyOn
	default:
		return fmt.Errorf("helmTargets[%d].notifyOn %q is invalid: must be chart or revision", idx, rule.NotifyOn)
	}

	if rule.NotifyFailed == nil {
		rule.NotifyFailed = boolPtr(true)
	}

	rule.DisplayName = strings.TrimSpace(rule.DisplayName)
	if rule.DisplayName != "" && len(rule.Releases) != 1 {
		return fmt.Errorf("helmTargets[%d].displayName is only allowed when len(releases) == 1", idx)
	}
	return nil
}

// ParseDailyAt parses an HH:MM 24-hour clock string.
func ParseDailyAt(val string) (int, int, error) {
	t, err := time.Parse("15:04", val)
	if err != nil || len(val) != 5 {
		return 0, 0, errors.New("must match HH:MM (00:00-23:59)")
	}
	return t.Hour(), t.Minute(), nil
}

// WatchStableDuration computes min(15s, staleThreshold/3) used by stream watch recovery.
func (t TrackerConfig) WatchStableDuration() time.Duration {
	third := t.StaleThreshold / 3
	if third <= 0 {
		return time.Second
	}
	return min(15*time.Second, third)
}

type canonicalRule struct {
	Namespace             string   `json:"namespace"`
	Kinds                 []string `json:"kinds"`
	Names                 []string `json:"names,omitempty"`
	ExcludeNames          []string `json:"excludeNames,omitempty"`
	LabelSelector         string   `json:"labelSelector,omitempty"`
	Containers            []string `json:"containers,omitempty"`
	ExcludeContainers     []string `json:"excludeContainers,omitempty"`
	IncludeInitContainers bool     `json:"includeInitContainers,omitempty"`
}

type canonicalHelmRule struct {
	Namespace       string   `json:"namespace"`
	Releases        []string `json:"releases,omitempty"`
	ExcludeReleases []string `json:"excludeReleases,omitempty"`
	NotifyOn        string   `json:"notifyOn"`
	NotifyFailed    bool     `json:"notifyFailed"`
}

type canonicalFingerprintPayload struct {
	Targets     []canonicalRule     `json:"targets,omitempty"`
	HelmTargets []canonicalHelmRule `json:"helmTargets,omitempty"`
}

// TargetsFingerprint returns a deterministic SHA-256 fingerprint of normalized target and helmTarget selection rules.
func (c *Config) TargetsFingerprint() string {
	normalized := make([]canonicalRule, 0, len(c.Targets))
	for _, r := range c.Targets {
		kinds := make([]string, 0, len(r.Kinds))
		if len(r.Kinds) == 0 {
			kinds = []string{
				string(model.KindDaemonSet),
				string(model.KindDeployment),
				string(model.KindStatefulSet),
			}
		} else {
			for _, k := range r.Kinds {
				kinds = append(kinds, string(k))
			}
			slices.Sort(kinds)
			kinds = slices.Compact(kinds)
		}

		canonicalSelector := strings.TrimSpace(r.LabelSelector)
		if canonicalSelector != "" {
			if ls, err := metav1.ParseToLabelSelector(canonicalSelector); err == nil {
				if sel, err := metav1.LabelSelectorAsSelector(ls); err == nil {
					canonicalSelector = sel.String()
				}
			}
		}

		normalized = append(normalized, canonicalRule{
			Namespace:             strings.TrimSpace(r.Namespace),
			Kinds:                 kinds,
			Names:                 model.SortedUniqueStrings(r.Names),
			ExcludeNames:          model.SortedUniqueStrings(r.ExcludeNames),
			LabelSelector:         canonicalSelector,
			Containers:            model.SortedUniqueStrings(r.Containers),
			ExcludeContainers:     model.SortedUniqueStrings(r.ExcludeContainers),
			IncludeInitContainers: r.IncludeInitContainers,
		})
	}

	normalizedHelm := make([]canonicalHelmRule, 0, len(c.HelmTargets))
	for _, r := range c.HelmTargets {
		notifyOn := strings.TrimSpace(string(r.NotifyOn))
		if notifyOn == "" {
			notifyOn = string(HelmNotifyOnChart)
		}
		normalizedHelm = append(normalizedHelm, canonicalHelmRule{
			Namespace:       strings.TrimSpace(r.Namespace),
			Releases:        model.SortedUniqueStrings(r.Releases),
			ExcludeReleases: model.SortedUniqueStrings(r.ExcludeReleases),
			NotifyOn:        notifyOn,
			NotifyFailed:    r.NotifyFailedEnabled(),
		})
	}

	var payload []byte
	var err error
	if len(normalizedHelm) == 0 {
		payload, err = json.Marshal(normalized)
	} else {
		payload, err = json.Marshal(canonicalFingerprintPayload{
			Targets:     normalized,
			HelmTargets: normalizedHelm,
		})
	}
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(payload)
	return "sha256:" + hex.EncodeToString(sum[:])
}
