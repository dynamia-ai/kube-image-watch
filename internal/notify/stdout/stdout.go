package stdout

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/dynamia-ai/kube-image-watch/internal/format"
	"github.com/dynamia-ai/kube-image-watch/internal/image"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
	"github.com/dynamia-ai/kube-image-watch/internal/notify"
)

const defaultItemsPerDryRunPage = 20

// Notifier writes readable dry-run change pages and snapshots to an io.Writer without coupling to Feishu internals.
type Notifier struct {
	mu       sync.Mutex
	out      io.Writer
	timezone string
}

// New creates a stdout Notifier for watch --dry-run and local debugging.
func New(out io.Writer, timezone string) *Notifier {
	if out == nil {
		out = os.Stdout
	}
	return &Notifier{
		out:      out,
		timezone: timezone,
	}
}

// Name returns the notifier identifier.
func (*Notifier) Name() string {
	return "stdout"
}

// BuildChangePages splits ChangeItems into deterministic dry-run pages with scoped CommitPlans.
func (*Notifier) BuildChangePages(batch model.ChangeBatch, maxPages int) ([]model.ChangePage, bool, error) {
	if len(batch.Items) == 0 {
		return nil, false, nil
	}
	var chunks [][]model.ChangeItem
	for start := 0; start < len(batch.Items); start += defaultItemsPerDryRunPage {
		end := min(start+defaultItemsPerDryRunPage, len(batch.Items))
		chunks = append(chunks, batch.Items[start:end])
	}

	fullTotal := len(chunks)
	hasMore := maxPages > 0 && fullTotal > maxPages
	limit := fullTotal
	if hasMore {
		limit = maxPages
	}

	pages := make([]model.ChangePage, 0, limit)
	for i := range limit {
		chunk := chunks[i]
		pages = append(pages, model.ChangePage{
			BatchID:        batch.BatchID,
			ClusterName:    batch.ClusterName,
			GeneratedAt:    batch.GeneratedAt,
			Timezone:       batch.Timezone,
			PageIndex:      i + 1,
			TotalPages:     limit,
			FullTotalPages: fullTotal,
			HasMorePages:   hasMore,
			Items:          chunk,
			CommitPlan:     notify.BuildCommitPlan(chunk),
		})
	}
	return pages, hasMore, nil
}

// SendChangePage formats and prints one ChangePage to the configured writer.
func (n *Notifier) SendChangePage(_ context.Context, page model.ChangePage) error {
	loc := format.LoadLocationOrUTC(page.Timezone)
	n.mu.Lock()
	defer n.mu.Unlock()

	if _, err := fmt.Fprintf(
		n.out,
		"=== [DRY-RUN CHANGE PAGE %d/%d batch=%s retry=%d time=%s] ===\n",
		page.PageIndex,
		page.TotalPages,
		page.BatchID,
		page.RetryCount,
		page.GeneratedAt.In(loc).Format("2006-01-02 15:04:05 MST"),
	); err != nil {
		return err
	}
	for _, it := range page.Items {
		if it.Kind == model.ChangeScaledToZero {
			line := fmt.Sprintf("- %s | %s | desired replicas: %d -> 0", it.Workload.Key, it.Kind, it.OldDesiredReplicas)
			if it.EarlierScaleDowns > 0 {
				line += fmt.Sprintf(" | earlier transitions: %d", it.EarlierScaleDowns)
			}
			if it.Workload.DesiredReplicas > 0 {
				line += fmt.Sprintf(" | recovered desired replicas: %d", it.Workload.DesiredReplicas)
			}
			if _, err := fmt.Fprintln(n.out, line); err != nil {
				return err
			}
			continue
		}
		if it.Kind.IsHelm() && it.Helm != nil {
			if err := writeHelmDryRunItem(n.out, it); err != nil {
				return err
			}
			continue
		}
		oldDisp, newDisp := image.FormatDiff(it.OldSpecImage, it.OldDigests, it.NewSpecImage, it.NewDigests)
		prefix := format.ContainerPrefix(it.IsInit, it.IsSidecarInit)
		if _, err := fmt.Fprintf(
			n.out,
			"- %s | %s | %s%s: %s -> %s\n",
			it.Workload.Key.String(),
			it.Kind,
			prefix,
			it.ContainerName,
			oldDisp,
			newDisp,
		); err != nil {
			return err
		}
		for _, rg := range it.RuntimeGroups {
			if _, err := fmt.Fprintf(
				n.out,
				"    %s\n",
				format.RuntimeGroup(rg, it.IsInit && !it.IsSidecarInit, format.RuntimeGroupStyle{Markdown: false}),
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func writeHelmDryRunItem(out io.Writer, it model.ChangeItem) error {
	h := it.Helm
	switch it.Kind {
	case model.ChangeHelmReleaseAdded:
		_, err := fmt.Fprintf(
			out,
			"- helm:%s | %s | %s-%s (rev %d, status=%s, appVersion=%s)\n",
			h.Key.String(),
			it.Kind,
			h.NewChartName,
			h.NewChartVersion,
			h.NewRevision,
			h.NewStatus,
			h.NewAppVersion,
		)
		return err
	case model.ChangeHelmReleaseRemoved:
		_, err := fmt.Fprintf(
			out,
			"- helm:%s | %s | removed %s-%s (rev %d, appVersion=%s)\n",
			h.Key.String(),
			it.Kind,
			h.OldChartName,
			h.OldChartVersion,
			h.OldRevision,
			h.OldAppVersion,
		)
		return err
	case model.ChangeHelmReleaseFailed:
		activeText := "none"
		if h.DeployedRevision > 0 {
			activeText = fmt.Sprintf("%s-%s (rev %d)", h.DeployedChartName, h.DeployedChartVersion, h.DeployedRevision)
		}
		_, err := fmt.Fprintf(
			out,
			"- helm:%s | %s | failed %s-%s (rev %d) [active deployed: %s] desc=%q\n",
			h.Key.String(),
			it.Kind,
			h.NewChartName,
			h.NewChartVersion,
			h.NewRevision,
			activeText,
			h.Description,
		)
		return err
	default:
		_, err := fmt.Fprintf(
			out,
			"- helm:%s | %s | %s-%s (rev %d) -> %s-%s (rev %d, appVersion=%s)\n",
			h.Key.String(),
			it.Kind,
			h.OldChartName,
			h.OldChartVersion,
			h.OldRevision,
			h.NewChartName,
			h.NewChartVersion,
			h.NewRevision,
			h.NewAppVersion,
		)
		return err
	}
}

// SendSnapshot prints the ClusterSnapshot JSON summary to the configured writer.
func (n *Notifier) SendSnapshot(_ context.Context, snapshot model.ClusterSnapshot) error {
	raw, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	_, err = fmt.Fprintf(n.out, "=== [DRY-RUN SNAPSHOT SUMMARY cluster=%s] ===\n%s\n", snapshot.ClusterName, string(raw))
	return err
}
