package app

import (
	"fmt"
	"io"
	"strings"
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

	if len(snap.Workloads) == 0 && len(snap.HelmReleases) == 0 {
		_, err := fmt.Fprintln(out, "No matching workloads or Helm releases found.")
		return err
	}

	if len(snap.Workloads) > 0 {
		if err := formatWorkloadsTable(out, snap.Workloads); err != nil {
			return err
		}
	}

	if len(snap.HelmReleases) > 0 {
		if len(snap.Workloads) > 0 {
			if _, err := fmt.Fprintln(out); err != nil {
				return err
			}
		}
		if err := formatHelmReleasesTable(out, snap.HelmReleases, loc); err != nil {
			return err
		}
	}
	return nil
}

func formatWorkloadsTable(out io.Writer, workloads []model.WorkloadSnapshot) error {
	tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "WORKLOAD\tREPLICAS (TGT/ALL)\tTARGET REV\tCONTAINER\tSPEC IMAGE\tRUNTIME DISTRIBUTION")

	for _, w := range workloads {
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

func formatHelmReleasesTable(out io.Writer, releases []model.HelmReleaseSnapshot, loc *time.Location) error {
	tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "HELM RELEASE\tSTATUS\tREVISION\tCHART\tAPP VERSION\tUPDATED\tACTIVE DEPLOYED / DESCRIPTION")

	for _, hr := range releases {
		relLabel := hr.Key.String()
		if hr.DisplayName != "" {
			relLabel = fmt.Sprintf("%s (%s)", hr.Key.String(), hr.DisplayName)
		}

		statusCol := hr.LatestStatus
		revCol := fmt.Sprintf("%d", hr.LatestRevision)
		if hr.LatestRevision == 0 && hr.PendingRevision > 0 {
			statusCol = hr.PendingStatus
			revCol = fmt.Sprintf("%d (pending)", hr.PendingRevision)
		}

		chartCol := "-"
		if hr.LatestChartName != "" && hr.LatestChartVersion != "" {
			chartCol = hr.LatestChartName + "-" + hr.LatestChartVersion
		} else if hr.LatestChartName != "" {
			chartCol = hr.LatestChartName
		}

		appVerCol := hr.LatestAppVersion
		if appVerCol == "" {
			appVerCol = "-"
		}

		updatedCol := "-"
		if !hr.LatestUpdatedAt.IsZero() {
			updatedCol = hr.LatestUpdatedAt.In(loc).Format("2006-01-02 15:04:05 MST")
		}

		var notes []string
		if hr.LatestStatus == "failed" {
			if hr.DeployedRevision > 0 {
				depChart := hr.DeployedChartName
				if hr.DeployedChartVersion != "" {
					depChart += "-" + hr.DeployedChartVersion
				}
				notes = append(notes, fmt.Sprintf("active=rev %d (%s)", hr.DeployedRevision, depChart))
			} else {
				notes = append(notes, "active=none")
			}
		}
		if hr.PendingRevision > 0 && hr.LatestRevision > 0 {
			notes = append(notes, fmt.Sprintf("pending=rev %d (%s)", hr.PendingRevision, hr.PendingStatus))
		}
		if hr.LatestDescription != "" {
			notes = append(notes, hr.LatestDescription)
		}
		noteCol := "-"
		if len(notes) > 0 {
			noteCol = strings.Join(notes, " | ")
		}

		_, _ = fmt.Fprintf(
			tw,
			"%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			relLabel,
			statusCol,
			revCol,
			chartCol,
			appVerCol,
			updatedCol,
			noteCol,
		)
	}
	return tw.Flush()
}
