package kube

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/dynamia-ai/kube-image-watch/internal/format"
	"github.com/dynamia-ai/kube-image-watch/internal/matcher"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

const (
	// HelmReleaseObjectType is the Kubernetes Secret type used by Helm v3/v4 release storage.
	HelmReleaseObjectType corev1.SecretType = "helm.sh/release.v1"
	// HelmOwnerLabelSelector restricts Secret Informers strictly to Helm-managed release objects.
	HelmOwnerLabelSelector = "owner=helm"
	// MaxHelmReleaseBytes caps decompressed Helm release JSON payloads at 16 MiB to prevent gzip bombs.
	MaxHelmReleaseBytes = 16 * 1024 * 1024
	// MaxHelmDescriptionRunes caps sanitized Helm release status descriptions stored in snapshots and cards.
	MaxHelmDescriptionRunes = 240

	helmReleaseDataField = "release"
)

// DecodedHelmRelease holds strictly the minimal metadata decoded from one Helm release Secret revision.
// Values (config), rendered manifests, hooks, and chart templates are intentionally excluded from unmarshaling.
type DecodedHelmRelease struct {
	Namespace         string
	Name              string
	Revision          int
	Status            string
	ChartName         string
	ChartVersion      string
	AppVersion        string
	Description       string
	UpdatedAt         time.Time
	FirstDeployedAt   time.Time
	ObjectCreatedAt   time.Time
	BackingObjectName string
}

type helmReleaseMinimal struct {
	Name      string           `json:"name"`
	Namespace string           `json:"namespace"`
	Version   int              `json:"version"`
	Info      helmInfoMinimal  `json:"info"`
	Chart     helmChartMinimal `json:"chart"`
}

type helmInfoMinimal struct {
	Status        string `json:"status"`
	Description   string `json:"description"`
	LastDeployed  string `json:"last_deployed"`
	FirstDeployed string `json:"first_deployed"`
}

type helmChartMinimal struct {
	Metadata helmChartMetaMinimal `json:"metadata"`
}

type helmChartMetaMinimal struct {
	Name       string `json:"name"`
	Version    string `json:"version"`
	AppVersion string `json:"appVersion"`
}

// DecodeHelmRelease decodes minimal metadata from a helm.sh/release.v1 Secret without exposing values or manifests.
func DecodeHelmRelease(obj *corev1.Secret, redactValues ...string) (DecodedHelmRelease, bool) {
	if obj == nil || obj.DeletionTimestamp != nil || obj.Type != HelmReleaseObjectType {
		return DecodedHelmRelease{}, false
	}
	rawEncoded, ok := obj.Data[helmReleaseDataField]
	if !ok {
		return DecodedHelmRelease{}, false
	}
	trimmedEncoded := bytes.TrimSpace(rawEncoded)
	if len(trimmedEncoded) == 0 {
		return DecodedHelmRelease{}, false
	}

	innerBytes := make([]byte, base64.StdEncoding.DecodedLen(len(trimmedEncoded)))
	n, err := base64.StdEncoding.Decode(innerBytes, trimmedEncoded)
	if err != nil {
		return DecodedHelmRelease{}, false
	}
	innerBytes = innerBytes[:n]

	var jsonPayload []byte
	if len(innerBytes) >= 2 && innerBytes[0] == 0x1f && innerBytes[1] == 0x8b {
		gzReader, gzErr := gzip.NewReader(bytes.NewReader(innerBytes))
		if gzErr != nil {
			return DecodedHelmRelease{}, false
		}
		decompressed, readErr := io.ReadAll(io.LimitReader(gzReader, MaxHelmReleaseBytes+1))
		_ = gzReader.Close()
		if readErr != nil || len(decompressed) > MaxHelmReleaseBytes {
			return DecodedHelmRelease{}, false
		}
		jsonPayload = decompressed
	} else {
		if len(innerBytes) > MaxHelmReleaseBytes {
			return DecodedHelmRelease{}, false
		}
		jsonPayload = innerBytes
	}

	var parsed helmReleaseMinimal
	if err := json.Unmarshal(jsonPayload, &parsed); err != nil {
		return DecodedHelmRelease{}, false
	}

	name := strings.TrimSpace(parsed.Name)
	if name == "" {
		name = strings.TrimSpace(obj.Labels["name"])
	}
	if name == "" {
		return DecodedHelmRelease{}, false
	}

	rev := parsed.Version
	if rev <= 0 {
		if labelRev, convErr := strconv.Atoi(strings.TrimSpace(obj.Labels["version"])); convErr == nil {
			rev = labelRev
		}
	}
	if rev <= 0 {
		return DecodedHelmRelease{}, false
	}

	status := strings.ToLower(strings.TrimSpace(parsed.Info.Status))
	if status == "" {
		status = strings.ToLower(strings.TrimSpace(obj.Labels["status"]))
	}
	if status == "" {
		status = "unknown"
	}

	ns := strings.TrimSpace(obj.Namespace)
	if ns == "" {
		ns = strings.TrimSpace(parsed.Namespace)
	}

	return DecodedHelmRelease{
		Namespace:         ns,
		Name:              name,
		Revision:          rev,
		Status:            status,
		ChartName:         strings.TrimSpace(parsed.Chart.Metadata.Name),
		ChartVersion:      strings.TrimSpace(parsed.Chart.Metadata.Version),
		AppVersion:        strings.TrimSpace(parsed.Chart.Metadata.AppVersion),
		Description:       format.SanitizeAndTruncate(parsed.Info.Description, MaxHelmDescriptionRunes, redactValues...),
		UpdatedAt:         parseHelmTimestamp(parsed.Info.LastDeployed),
		FirstDeployedAt:   parseHelmTimestamp(parsed.Info.FirstDeployed),
		ObjectCreatedAt:   obj.CreationTimestamp.Time,
		BackingObjectName: obj.Name,
	}, true
}

func parseHelmTimestamp(raw string) time.Time {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t
	}
	return time.Time{}
}

func isHelmTransientStatus(status string) bool {
	switch status {
	case "pending-install", "pending-upgrade", "pending-rollback", "uninstalling":
		return true
	default:
		return false
	}
}

func extractCandidateReleaseName(obj *corev1.Secret) string {
	if obj == nil {
		return ""
	}
	if lbl := strings.TrimSpace(obj.Labels["name"]); lbl != "" {
		return lbl
	}
	return releaseNameFromSecretName(obj.Name)
}

func releaseNameFromSecretName(name string) string {
	rest, ok := strings.CutPrefix(name, "sh.helm.release.v1.")
	if !ok {
		return ""
	}
	dot := strings.LastIndex(rest, ".v")
	if dot <= 0 {
		return ""
	}
	if rev, err := strconv.Atoi(rest[dot+2:]); err == nil && rev > 0 {
		return rest[:dot]
	}
	return ""
}

func assembleHelmReleaseSnapshot(
	key model.HelmReleaseKey,
	rule matcher.MatchedHelmRule,
	revisions []DecodedHelmRelease,
	observedAt time.Time,
) (model.HelmReleaseSnapshot, bool) {
	if len(revisions) == 0 {
		return model.HelmReleaseSnapshot{}, false
	}

	sorted := slices.Clone(revisions)
	slices.SortFunc(sorted, func(a, b DecodedHelmRelease) int {
		if c := cmp.Compare(b.Revision, a.Revision); c != 0 {
			return c
		}
		if !a.ObjectCreatedAt.Equal(b.ObjectCreatedAt) {
			if a.ObjectCreatedAt.After(b.ObjectCreatedAt) {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.BackingObjectName, b.BackingObjectName)
	})

	var bestPrimaryTerminal *DecodedHelmRelease
	var bestSuperseded *DecodedHelmRelease
	var bestDeployed *DecodedHelmRelease
	var bestTransient *DecodedHelmRelease

	firstDeployed := sorted[0].FirstDeployedAt
	for i := range sorted {
		rev := &sorted[i]
		// A retained uninstall ends the older history. Helm can also turn
		// that record into superseded when a new installation uses --replace.
		previousInstall := !firstDeployed.IsZero() && !rev.FirstDeployedAt.IsZero() && !firstDeployed.Equal(rev.FirstDeployedAt)
		if rev.Status == model.HelmStatusUninstalled || previousInstall {
			break
		}
		if isHelmTransientStatus(rev.Status) {
			if bestTransient == nil {
				bestTransient = rev
			}
			continue
		}
		if rev.Status == "deployed" && bestDeployed == nil {
			bestDeployed = rev
		}
		if rev.Status == "superseded" {
			if bestSuperseded == nil {
				bestSuperseded = rev
			}
			continue
		}
		if bestPrimaryTerminal == nil {
			bestPrimaryTerminal = rev
		}
	}

	latest := bestPrimaryTerminal
	if latest == nil {
		latest = bestSuperseded
	}
	if latest == nil && bestTransient == nil {
		return model.HelmReleaseSnapshot{}, false
	}

	snap := model.HelmReleaseSnapshot{
		Key:         key,
		DisplayName: rule.DisplayName,
		ObservedAt:  observedAt,
	}

	if latest != nil {
		snap.FirstDeployedAt = latest.FirstDeployedAt
		snap.LatestRevision = latest.Revision
		snap.LatestStatus = latest.Status
		snap.LatestChartName = latest.ChartName
		snap.LatestChartVersion = latest.ChartVersion
		snap.LatestAppVersion = latest.AppVersion
		snap.LatestDescription = latest.Description
		snap.LatestUpdatedAt = latest.UpdatedAt
	}

	if bestDeployed != nil {
		snap.DeployedRevision = bestDeployed.Revision
		snap.DeployedChartName = bestDeployed.ChartName
		snap.DeployedChartVersion = bestDeployed.ChartVersion
		snap.DeployedAppVersion = bestDeployed.AppVersion
		snap.DeployedUpdatedAt = bestDeployed.UpdatedAt
	}

	if bestTransient != nil && (latest == nil || bestTransient.Revision >= latest.Revision) {
		snap.PendingRevision = bestTransient.Revision
		snap.PendingStatus = bestTransient.Status
		if latest == nil {
			snap.FirstDeployedAt = bestTransient.FirstDeployedAt
		}
	}

	return snap, true
}
