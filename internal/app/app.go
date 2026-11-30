package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/dynamia-ai/kube-image-watch/internal/config"
	"github.com/dynamia-ai/kube-image-watch/internal/format"
	"github.com/dynamia-ai/kube-image-watch/internal/kube"
	"github.com/dynamia-ai/kube-image-watch/internal/matcher"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
	"github.com/dynamia-ai/kube-image-watch/internal/notify"
	"github.com/dynamia-ai/kube-image-watch/internal/notify/feishu"
	"github.com/dynamia-ai/kube-image-watch/internal/notify/stdout"
	"github.com/dynamia-ai/kube-image-watch/internal/server"
	"github.com/dynamia-ai/kube-image-watch/internal/state"
	"github.com/dynamia-ai/kube-image-watch/internal/tracker"
)

var snapshotRetryBackoffs = []time.Duration{
	2 * time.Second,
	5 * time.Second,
	10 * time.Second,
}

// NewLogger constructs a structured slog.Logger that automatically redacts configured secrets and webhook tokens.
func NewLogger(logCfg config.LogConfig, out io.Writer, redactSecrets ...string) *slog.Logger {
	if out == nil {
		out = os.Stderr
	}
	var level slog.Level
	switch strings.ToLower(logCfg.Level) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	var filteredSecrets []string
	for _, s := range redactSecrets {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			filteredSecrets = append(filteredSecrets, trimmed)
		}
	}

	opts := &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			switch a.Value.Kind() {
			case slog.KindString:
				a.Value = slog.StringValue(format.SanitizeText(a.Value.String(), filteredSecrets...))
			case slog.KindAny:
				switch v := a.Value.Any().(type) {
				case error:
					if v != nil {
						a.Value = slog.AnyValue(format.SanitizeError(v, filteredSecrets...))
					}
				case fmt.Stringer:
					if v != nil {
						a.Value = slog.StringValue(format.SanitizeText(v.String(), filteredSecrets...))
					}
				}
			}
			return a
		},
	}

	if strings.EqualFold(logCfg.Format, "json") {
		return slog.New(slog.NewJSONHandler(out, opts))
	}
	return slog.New(slog.NewTextHandler(out, opts))
}

// WatchOptions controls RunWatch execution.
type WatchOptions struct {
	DryRun    bool
	StdoutOut io.Writer
	LogOut    io.Writer
	Clock     model.Clock
}

// RunWatch wires Informers, StateStore, Notifier, HTTP server, daily summary scheduler, and Coordinator.
func RunWatch(ctx context.Context, cfg *config.Config, opts WatchOptions) error {
	clock := opts.Clock
	if clock == nil {
		clock = model.NewRealClock()
	}
	logger := NewLogger(
		cfg.Log,
		opts.LogOut,
		cfg.Notifier.Feishu.ResolvedSecret,
		cfg.Notifier.Feishu.Secret,
		cfg.Notifier.Feishu.ResolvedWebhookURL,
		cfg.Notifier.Feishu.WebhookURL,
	)

	restCfg, resolvedCtx, err := kube.BuildRestConfig(cfg.Cluster.Kubeconfig, cfg.Cluster.Context)
	if err != nil {
		return err
	}
	client, err := kube.NewClientset(restCfg)
	if err != nil {
		return err
	}
	clusterID := kube.ResolveClusterIdentity(ctx, client, cfg.Cluster.Name, resolvedCtx, restCfg.Host)

	targetMatcher, err := matcher.New(cfg.Targets)
	if err != nil {
		return err
	}
	helmMatcher, err := matcher.NewHelmMatcher(cfg.HelmTargets)
	if err != nil {
		return err
	}
	redactVals := []string{
		cfg.Notifier.Feishu.ResolvedSecret,
		cfg.Notifier.Feishu.Secret,
		cfg.Notifier.Feishu.ResolvedWebhookURL,
		cfg.Notifier.Feishu.WebhookURL,
	}

	var store state.Store
	switch {
	case strings.TrimSpace(cfg.State.File) == "":
		store = state.NewNoopStore()
	case opts.DryRun:
		store = state.NewReadOnlyFileStore(cfg.State.File)
	default:
		store, err = state.NewFileStore(cfg.State.File)
		if err != nil {
			return err
		}
	}
	defer func() {
		if closeErr := store.Close(); closeErr != nil {
			logger.Warn("failed closing state store", "error", closeErr)
		}
	}()

	var notif notify.Notifier
	if opts.DryRun {
		notif = stdout.New(opts.StdoutOut, cfg.Tracker.Timezone)
	} else {
		notif = feishu.NewClient(feishu.Options{
			Config:   cfg.Notifier.Feishu,
			Timezone: cfg.Tracker.Timezone,
			Clock:    clock,
		})
	}

	watcher, err := kube.NewWatcher(kube.WatcherOptions{
		Client:       client,
		Matcher:      targetMatcher,
		HelmMatcher:  helmMatcher,
		RedactValues: redactVals,
		TrackerCfg:   cfg.Tracker,
		Clock:        clock,
		Logger:       logger,
	})
	if err != nil {
		return err
	}

	coord, err := tracker.NewCoordinator(tracker.Options{
		ClusterIdentity:    clusterID,
		TargetsFingerprint: cfg.TargetsFingerprint(),
		TrackerCfg:         cfg.Tracker,
		MaxPagesPerFlush:   cfg.Notifier.Feishu.MaxChangePagesPerFlush,
		Matcher:            targetMatcher,
		HelmMatcher:        helmMatcher,
		Source:             watcher,
		Notifier:           notif,
		StateStore:         store,
		Clock:              clock,
		Logger:             logger,
	})
	if err != nil {
		return err
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	var httpSrv *server.Server
	if cfg.Server.Enabled {
		httpSrv = server.New(cfg.Server.ListenAddr, coord, logger)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if srvErr := httpSrv.Start(runCtx); srvErr != nil {
				errCh <- fmt.Errorf("http server error: %w", srvErr)
				cancelRun()
			}
		}()
	}

	logger.Info("starting kube-image-watch",
		"cluster", clusterID.Name,
		"context", clusterID.Context,
		"apiServer", clusterID.APIServer,
		"namespaces", targetMatcher.Namespaces(),
		"helmNamespaces", helmMatcher.Namespaces(),
		"dryRun", opts.DryRun,
		"notifier", notif.Name(),
	)

	if err := coord.Bootstrap(runCtx); err != nil {
		if httpSrv != nil {
			httpSrv.MarkShuttingDown()
		}
		cancelRun()
		wg.Wait()
		return err
	}

	if cfg.Summary.DailyAt != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			RunDailySummaryLoop(runCtx, clock, cfg.Tracker.Timezone, cfg.Summary.DailyAt, coord.Snapshot, notif, logger)
		}()
	}

	coordErr := coord.Run(runCtx)
	if httpSrv != nil {
		httpSrv.MarkShuttingDown()
	}
	cancelRun()
	wg.Wait()

	select {
	case bgErr := <-errCh:
		return bgErr
	default:
	}
	return coordErr
}

// RunSnapshot fetches a one-shot read-only ClusterSnapshot and optionally sends a summary card with up to 3 retries.
func RunSnapshot(ctx context.Context, cfg *config.Config, sendNotify bool, clock model.Clock, logOut io.Writer) (model.ClusterSnapshot, error) {
	if clock == nil {
		clock = model.NewRealClock()
	}
	logger := NewLogger(
		cfg.Log,
		logOut,
		cfg.Notifier.Feishu.ResolvedSecret,
		cfg.Notifier.Feishu.Secret,
		cfg.Notifier.Feishu.ResolvedWebhookURL,
		cfg.Notifier.Feishu.WebhookURL,
	)

	restCfg, _, err := kube.BuildRestConfig(cfg.Cluster.Kubeconfig, cfg.Cluster.Context)
	if err != nil {
		return model.ClusterSnapshot{}, err
	}
	client, err := kube.NewClientset(restCfg)
	if err != nil {
		return model.ClusterSnapshot{}, err
	}

	targetMatcher, err := matcher.New(cfg.Targets)
	if err != nil {
		return model.ClusterSnapshot{}, err
	}
	helmMatcher, err := matcher.NewHelmMatcher(cfg.HelmTargets)
	if err != nil {
		return model.ClusterSnapshot{}, err
	}
	redactVals := []string{
		cfg.Notifier.Feishu.ResolvedSecret,
		cfg.Notifier.Feishu.Secret,
		cfg.Notifier.Feishu.ResolvedWebhookURL,
		cfg.Notifier.Feishu.WebhookURL,
	}

	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()

	watcher, err := kube.NewWatcher(kube.WatcherOptions{
		Client:       client,
		Matcher:      targetMatcher,
		HelmMatcher:  helmMatcher,
		RedactValues: redactVals,
		TrackerCfg:   cfg.Tracker,
		Clock:        clock,
		Logger:       logger,
	})
	if err != nil {
		return model.ClusterSnapshot{}, err
	}

	if err := watcher.StartAndSync(watchCtx); err != nil {
		return model.ClusterSnapshot{}, err
	}

	now := clock.Now()
	workloads := watcher.ListMatchedWorkloads(now)
	helmReleases := watcher.ListMatchedHelmReleases(now)
	hs := watcher.HealthSnapshot(now)
	cancelWatch()

	nh := model.NotifierHealth{State: model.NotifierStateDisabled}
	snap := model.ClusterSnapshot{
		ClusterName:       cfg.Cluster.Name,
		SyncStatus:        hs.SyncStatus,
		APIReachable:      hs.APIReachable,
		LastAPIProbeAt:    hs.LastAPIProbeAt,
		LastAPIProbeError: hs.LastAPIProbeError,
		UnhealthyStreams:  hs.UnhealthyStreams,
		GeneratedAt:       now,
		NotifierHealth:    nh,
		Workloads:         workloads,
		HelmReleases:      helmReleases,
	}

	if !sendNotify {
		return snap, nil
	}

	feishuClient := feishu.NewClient(feishu.Options{
		Config:   cfg.Notifier.Feishu,
		Timezone: cfg.Tracker.Timezone,
		Clock:    clock,
	})
	if err := SendSnapshotWithRetry(ctx, clock, feishuClient, snap, 3); err != nil {
		return snap, err
	}
	snap.NotifierHealth.State = model.NotifierStateOK
	snap.NotifierHealth.LastSuccessAt = clock.Now()
	return snap, nil
}

// SendSnapshotWithRetry sends a ClusterSnapshot via notifier with up to maxRetries retries on retryable errors.
func SendSnapshotWithRetry(
	ctx context.Context,
	clock model.Clock,
	notif notify.Notifier,
	snap model.ClusterSnapshot,
	maxRetries int,
) error {
	if notif == nil {
		return errors.New("notifier is nil")
	}
	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			delay := snapshotRetryBackoffs[min(attempt-1, len(snapshotRetryBackoffs)-1)]
			timer := clock.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C():
			}
		}
		err := notif.SendSnapshot(ctx, snap)
		if err == nil {
			return nil
		}
		lastErr = err
		if notify.ClassifyError(err) == notify.DeliveryPermanentConfig {
			return err
		}
	}
	return lastErr
}

// NextDailyTrigger calculates the next wall-clock occurrence of HH:MM strictly after now in timezone.
func NextDailyTrigger(now time.Time, timezone, dailyAt string) (time.Time, error) {
	loc, err := time.LoadLocation(timezone)
	if err != nil {
		return time.Time{}, err
	}
	hour, minute, err := config.ParseDailyAt(dailyAt)
	if err != nil {
		return time.Time{}, err
	}
	localNow := now.In(loc)
	candidate := time.Date(localNow.Year(), localNow.Month(), localNow.Day(), hour, minute, 0, 0, loc)
	if !candidate.After(localNow) {
		candidate = time.Date(localNow.Year(), localNow.Month(), localNow.Day()+1, hour, minute, 0, 0, loc)
	}
	return candidate, nil
}

// RunDailySummaryLoop triggers periodic daily summary pushes at HH:MM in timezone using clock.
func RunDailySummaryLoop(
	ctx context.Context,
	clock model.Clock,
	timezone, dailyAt string,
	snapshotFn func() model.ClusterSnapshot,
	notif notify.Notifier,
	logger *slog.Logger,
) {
	if notif == nil {
		return
	}
	for {
		now := clock.Now()
		nextAt, err := NextDailyTrigger(now, timezone, dailyAt)
		if err != nil {
			logger.Error("invalid daily summary schedule; stopping daily summary loop", "error", err)
			return
		}
		timer := clock.NewTimer(nextAt.Sub(now))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C():
			snap := snapshotFn()
			if sendErr := SendSnapshotWithRetry(ctx, clock, notif, snap, 3); sendErr != nil {
				logger.Error("daily snapshot summary delivery failed", "error", sendErr)
			} else {
				logger.Info("daily snapshot summary sent", "cluster", snap.ClusterName)
			}
		}
	}
}
