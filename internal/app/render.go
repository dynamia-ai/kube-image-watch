package app

import (
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"github.com/dynamia-ai/kube-image-watch/internal/format"
	"github.com/dynamia-ai/kube-image-watch/internal/image"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

// FormatSnapshotTable writes a clear human-readable table + runtime distribution breakdown to out.
func FormatSnapshotTable(out io.Writer, snap model.ClusterSnapshot, timezone string) error {
	loc := format.LoadLocationOrUTC(timezone)

	if _, err := fmt.Fprintf(
		out,
		"Cluster: %s | Sync: %s | API Reachable: %t | Generated: %s\n",
		snap.ClusterName,
		snap.SyncStatus,
		snap.APIReachable,
		snap.GeneratedAt.In(loc).Format("2006-01-02 15:04:05 MST"),
	); err != nil {
		return err
	}

	if len(snap.UnhealthyStreams) > 0 {
		for _, us := range snap.UnhealthyStreams {
			if _, err := fmt.Fprintf(
				out,
				"  [UNHEALTHY STREAM] %s/%s failingSince=%s err=%s\n",
				us.Namespace,
				us.Resource,
				us.FailingSince.In(loc).Format(time.RFC3339),
				us.LastError,
			); err != nil {
				return err
			}
		}
	}
	if _, err := fmt.Fprintln(out); err != nil {
		return err
	}

	if len(snap.Workloads) == 0 {
		_, err := fmt.Fprintln(out, "No matching workloads found.")
		return err
	}

	tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "WORKLOAD\tREPLICAS (TGT/ALL)\tTARGET REV\tCONTAINER\tSPEC IMAGE\tRUNTIME DISTRIBUTION")

	for _, w := range snap.Workloads {
		workloadLabel := w.Key.String()
		if w.DisplayName != "" {
			workloadLabel = fmt.Sprintf("%s (%s)", w.Key.String(), w.DisplayName)
		}
		replicaSummary := fmt.Sprintf(
			"%d/%d | %d/%d",
			w.UpdatedReadyReplicas,
			w.TargetDesiredReplicas,
			w.ReadyReplicas,
			w.DesiredReplicas,
		)
		revSummary := "pending (待确认)"
		if w.TargetRevisionState == model.TargetRevisionResolved {
			if w.TargetRevision != "" {
				revSummary = w.TargetRevision
			} else {
				revSummary = "resolved"
			}
		}

		if len(w.Containers) == 0 {
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t-\t-\t-\n", workloadLabel, replicaSummary, revSummary)
			continue
		}

		for idx, c := range w.Containers {
			wCol, rCol, revCol := "", "", ""
			if idx == 0 {
				wCol = workloadLabel
				rCol = replicaSummary
				revCol = revSummary
			}

			ctrLabel := format.ContainerPrefix(c.IsInit, c.IsSidecarInit) + c.Name

			specDisplay := image.FormatDisplay(c.SpecImage, c.TargetDigests, false)
			if len(c.RuntimeGroups) == 0 {
				_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t(无活跃 Pod)\n", wCol, rCol, revCol, ctrLabel, specDisplay)
				continue
			}

			for rgIdx, rg := range c.RuntimeGroups {
				rgText := format.RuntimeGroup(rg, c.IsInit && !c.IsSidecarInit, format.RuntimeGroupStyle{Markdown: false})
				if rgIdx == 0 {
					_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", wCol, rCol, revCol, ctrLabel, specDisplay, rgText)
				} else {
					_, _ = fmt.Fprintf(tw, "\t\t\t\t\t%s\n", rgText)
				}
			}
		}
	}

	return tw.Flush()
}
