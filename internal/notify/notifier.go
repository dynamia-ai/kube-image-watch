package notify

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

// Notifier defines the single-attempt notification channel boundary.
type Notifier interface {
	Name() string
	BuildChangePages(batch model.ChangeBatch, maxPages int) ([]model.ChangePage, bool, error)
	SendChangePage(ctx context.Context, page model.ChangePage) error
	SendSnapshot(ctx context.Context, snapshot model.ClusterSnapshot) error
}

// DeliveryResultKind categorizes single-request delivery outcomes for coordinator state transitions.
type DeliveryResultKind int

const (
	DeliverySuccess DeliveryResultKind = iota
	DeliveryRetryableUncertain
	DeliveryRetryableDefinite
	DeliveryPermanentConfig
)

// String returns the human-readable delivery result category.
func (k DeliveryResultKind) String() string {
	switch k {
	case DeliverySuccess:
		return "success"
	case DeliveryRetryableUncertain:
		return "retryable_uncertain"
	case DeliveryRetryableDefinite:
		return "retryable_definite"
	case DeliveryPermanentConfig:
		return "permanent_config"
	default:
		return "unknown"
	}
}

// DeliveryError wraps a failed SendChangePage or SendSnapshot attempt with explicit delivery certainty.
type DeliveryError struct {
	Kind       DeliveryResultKind
	StatusCode int
	RemoteCode int
	Message    string
	Err        error
}

func (e *DeliveryError) Error() string {
	if e == nil {
		return ""
	}
	if e.StatusCode > 0 || e.RemoteCode != 0 {
		return fmt.Sprintf("%s (http=%d, code=%d): %s", e.Kind.String(), e.StatusCode, e.RemoteCode, e.Message)
	}
	if e.Err != nil {
		return fmt.Sprintf("%s: %s (%v)", e.Kind.String(), e.Message, e.Err)
	}
	return fmt.Sprintf("%s: %s", e.Kind.String(), e.Message)
}

func (e *DeliveryError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// ClassifyError extracts the DeliveryResultKind from err (nil -> DeliverySuccess).
func ClassifyError(err error) DeliveryResultKind {
	if err == nil {
		return DeliverySuccess
	}
	var de *DeliveryError
	if errors.As(err, &de) && de != nil {
		return de.Kind
	}
	return DeliveryRetryableUncertain
}

// BuildCommitPlan constructs the CommitPlan scoped strictly to the ChangeItems rendered on a single page.
func BuildCommitPlan(items []model.ChangeItem) model.CommitPlan {
	entries := make([]model.CommitEntry, 0, len(items))
	for _, item := range items {
		if item.Kind.IsHelm() && item.Helm != nil {
			h := item.Helm
			hc := &model.HelmCommitTarget{
				Key:                  h.Key,
				DisplayName:          h.DisplayName,
				FirstDeployedAt:      h.FirstDeployedAt,
				Recovered:            h.Recovered,
				LatestRevision:       h.NewRevision,
				LatestStatus:         h.NewStatus,
				LatestChartName:      h.NewChartName,
				LatestChartVersion:   h.NewChartVersion,
				LatestAppVersion:     h.NewAppVersion,
				DeployedRevision:     h.DeployedRevision,
				DeployedChartName:    h.DeployedChartName,
				DeployedChartVersion: h.DeployedChartVersion,
				DeployedAppVersion:   h.DeployedAppVersion,
			}
			if item.Kind == model.ChangeHelmReleaseFailed || h.NewStatus == "failed" {
				hc.LastFailedRevision = h.NewRevision
			}
			entries = append(entries, model.CommitEntry{
				Kind:        item.Kind,
				DisplayName: h.DisplayName,
				Helm:        hc,
			})
			continue
		}

		entry := model.CommitEntry{
			Workload:              item.Workload.Key,
			DisplayName:           item.Workload.DisplayName,
			WorkloadUID:           item.Workload.UID,
			WorkloadGeneration:    item.Workload.Generation,
			Kind:                  item.Kind,
			SpecImage:             item.NewSpecImage,
			TargetDigests:         slices.Clone(item.NewDigests),
			IsCompleteObservation: item.IsCompleteObservation,
		}
		if item.ContainerName != "" {
			entry.HasContainer = true
			entry.Container = model.ContainerKey{
				IsInit: item.IsInit,
				Name:   item.ContainerName,
			}
		}
		entries = append(entries, entry)
	}
	return model.CommitPlan{Entries: entries}
}
