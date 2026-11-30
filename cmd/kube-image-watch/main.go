package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/spf13/cobra"

	"github.com/dynamia-ai/kube-image-watch/internal/app"
	"github.com/dynamia-ai/kube-image-watch/internal/config"
	"github.com/dynamia-ai/kube-image-watch/internal/matcher"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
	"github.com/dynamia-ai/kube-image-watch/internal/version"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rootCmd := newRootCommand()
	if err := rootCmd.ExecuteContext(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func newRootCommand() *cobra.Command {
	rootCmd := &cobra.Command{
		Use:           "kube-image-watch",
		Short:         "Read-only Kubernetes workload image watcher and Feishu Card 2.0 notifier",
		SilenceUsage:  true,
		SilenceErrors: true,
	}

	rootCmd.AddCommand(
		newWatchCommand(),
		newSnapshotCommand(),
		newValidateCommand(),
		newVersionCommand(),
	)
	return rootCmd
}

func newWatchCommand() *cobra.Command {
	var configPath string
	var contextOverride string
	var dryRun bool

	cmd := &cobra.Command{
		Use:   "watch",
		Short: "Continuously watch configured Kubernetes workloads and notify image changes",
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.LoadFile(configPath, config.ValidateOptions{
				RequireNotifier: !dryRun,
			})
			if err != nil {
				return err
			}
			if strings.TrimSpace(contextOverride) != "" {
				cfg.Cluster.Context = strings.TrimSpace(contextOverride)
			}
			return app.RunWatch(cmd.Context(), cfg, app.WatchOptions{
				DryRun:    dryRun,
				StdoutOut: cmd.OutOrStdout(),
				LogOut:    cmd.ErrOrStderr(),
			})
		},
	}

	cmd.Flags().StringVarP(&configPath, "config", "c", "", "Path to YAML configuration file (required)")
	cmd.Flags().StringVar(&contextOverride, "context", "", "Override cluster.context from configuration")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Output notifications to stdout without writing state file or requiring Feishu credentials")
	_ = cmd.MarkFlagRequired("config")
	return cmd
}

func newSnapshotCommand() *cobra.Command {
	var configPath string
	var contextOverride string
	var format string
	var sendNotify bool
	var timeout time.Duration

	cmd := &cobra.Command{
		Use:   "snapshot",
		Short: "Fetch a read-only snapshot of desired images and owned active Pod runtime distributions",
		RunE: func(cmd *cobra.Command, _ []string) error {
			formatLower := strings.ToLower(strings.TrimSpace(format))
			if formatLower != "table" && formatLower != "json" {
				return fmt.Errorf("unsupported --format %q: must be table or json", format)
			}
			if timeout <= 0 {
				return errors.New("--timeout must be > 0")
			}

			cfg, err := config.LoadFile(configPath, config.ValidateOptions{
				RequireNotifier: sendNotify,
			})
			if err != nil {
				return err
			}
			if strings.TrimSpace(contextOverride) != "" {
				cfg.Cluster.Context = strings.TrimSpace(contextOverride)
			}

			snapCtx, cancel := context.WithTimeout(cmd.Context(), timeout)
			defer cancel()

			snap, err := app.RunSnapshot(snapCtx, cfg, sendNotify, model.NewRealClock(), cmd.ErrOrStderr())
			if err != nil {
				return err
			}

			switch formatLower {
			case "json":
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(snap)
			default:
				return app.FormatSnapshotTable(cmd.OutOrStdout(), snap, cfg.Tracker.Timezone)
			}
		},
	}

	cmd.Flags().StringVarP(&configPath, "config", "c", "", "Path to YAML configuration file (required)")
	cmd.Flags().StringVar(&contextOverride, "context", "", "Override cluster.context from configuration")
	cmd.Flags().StringVarP(&format, "format", "f", "table", "Output format: table | json")
	cmd.Flags().BoolVar(&sendNotify, "notify", false, "Also send snapshot summary card to Feishu")
	cmd.Flags().DurationVar(&timeout, "timeout", 30*time.Second, "Timeout for syncing cluster snapshot")
	_ = cmd.MarkFlagRequired("config")
	return cmd
}

func newValidateCommand() *cobra.Command {
	var configPath string
	var skipNotifier bool

	cmd := &cobra.Command{
		Use:   "validate",
		Short: "Validate YAML configuration and target matching rules",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if strings.TrimSpace(configPath) == "" {
				return errors.New("--config is required")
			}
			cfg, err := config.LoadFile(configPath, config.ValidateOptions{
				RequireNotifier: !skipNotifier,
			})
			if err != nil {
				return err
			}
			m, err := matcher.New(cfg.Targets)
			if err != nil {
				return err
			}
			hm, err := matcher.NewHelmMatcher(cfg.HelmTargets)
			if err != nil {
				return err
			}
			notifierMode := "validated"
			if skipNotifier {
				notifierMode = "skipped (--skip-notifier)"
			}
			_, err = fmt.Fprintf(
				cmd.OutOrStdout(),
				"Configuration valid: cluster=%s, context=%s, namespaces=%v, rules=%d, helmNamespaces=%v, helmRules=%d, fingerprint=%s, notifier=%s\n",
				cfg.Cluster.Name,
				cfg.Cluster.Context,
				m.Namespaces(),
				len(cfg.Targets),
				hm.Namespaces(),
				len(cfg.HelmTargets),
				cfg.TargetsFingerprint(),
				notifierMode,
			)
			return err
		},
	}

	cmd.Flags().StringVarP(&configPath, "config", "c", "", "Path to YAML configuration file (required)")
	cmd.Flags().BoolVar(&skipNotifier, "skip-notifier", false, "Validate cluster and target rules without requiring Feishu credentials")
	_ = cmd.MarkFlagRequired("config")
	return cmd
}

func newVersionCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print version and build metadata",
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, err := fmt.Fprintln(cmd.OutOrStdout(), version.Get().String())
			return err
		},
	}
}
