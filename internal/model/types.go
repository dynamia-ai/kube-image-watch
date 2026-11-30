package model

import (
	"cmp"
	"fmt"
	"slices"
	"time"
)

// WorkloadKind enumerates supported Kubernetes workload controllers.
type WorkloadKind string

const (
	KindDeployment  WorkloadKind = "Deployment"
	KindDaemonSet   WorkloadKind = "DaemonSet"
	KindStatefulSet WorkloadKind = "StatefulSet"
)

// TargetRevisionState indicates whether the controller revision matching current spec.template is resolved.
type TargetRevisionState string

const (
	TargetRevisionResolved TargetRevisionState = "resolved"
	TargetRevisionPending  TargetRevisionState = "pending"
)

// SyncStatus expresses cluster-wide snapshot freshness.
type SyncStatus string

const (
	SyncStatusSyncing SyncStatus = "syncing"
	SyncStatusSynced  SyncStatus = "synced"
	SyncStatusStale   SyncStatus = "stale"
)

// Notifier health states.
const (
	NotifierStateOK          = "ok"
	NotifierStateRetrying    = "retrying"
	NotifierStateConfigError = "config_error"
	NotifierStateDisabled    = "disabled"
)

// StateSchemaVersion is the persisted state file schema version.
const StateSchemaVersion = 1

// WorkloadKey uniquely identifies a tracked Kubernetes workload within a cluster.
type WorkloadKey struct {
	Namespace string       `json:"namespace"`
	Kind      WorkloadKind `json:"kind"`
	Name      string       `json:"name"`
}

// String returns namespace/Kind/name.
func (k WorkloadKey) String() string {
	return fmt.Sprintf("%s/%s/%s", k.Namespace, k.Kind, k.Name)
}

// Compare defines deterministic ordering by Namespace, Kind, Name.
func (k WorkloadKey) Compare(other WorkloadKey) int {
	if c := cmp.Compare(k.Namespace, other.Namespace); c != 0 {
		return c
	}
	if c := cmp.Compare(string(k.Kind), string(other.Kind)); c != 0 {
		return c
	}
	return cmp.Compare(k.Name, other.Name)
}

// ContainerKey uniquely identifies a container within a Pod template.
type ContainerKey struct {
	IsInit bool   `json:"isInit,omitempty"`
	Name   string `json:"name"`
}

// Compare orders regular containers before init containers, then by Name ascending.
func (k ContainerKey) Compare(other ContainerKey) int {
	if k.IsInit != other.IsInit {
		if !k.IsInit {
			return -1
		}
		return 1
	}
	return cmp.Compare(k.Name, other.Name)
}

// ContainerRuntimeGroup aggregates owned active Pods sharing (IsTargetRev, Revision, PodSpecImage, Digest).
type ContainerRuntimeGroup struct {
	Revision       string   `json:"revision,omitempty"`
	IsTargetRev    bool     `json:"isTargetRevision"`
	PodSpecImage   string   `json:"podSpecImage"`
	Digest         string   `json:"digest,omitempty"`
	TotalPods      int32    `json:"totalPods"`
	RunningPods    int32    `json:"runningPods"`
	ReadyPods      int32    `json:"readyPods"`
	CompletedPods  int32    `json:"completedPods,omitempty"`
	WaitingReasons []string `json:"waitingReasons,omitempty"`
}

// ContainerImageState captures desired spec image and owned active Pod runtime distribution for one container.
type ContainerImageState struct {
	Name                     string                  `json:"name"`
	IsInit                   bool                    `json:"isInit,omitempty"`
	IsSidecarInit            bool                    `json:"isSidecarInit,omitempty"`
	SpecImage                string                  `json:"specImage"`
	SpecDigest               string                  `json:"specDigest,omitempty"`
	TargetRevState           TargetRevisionState     `json:"targetRevisionState"`
	TargetDigests            []string                `json:"targetDigests,omitempty"`
	TargetTotalPods          int32                   `json:"targetTotalPods"`
	TargetDigestObservedPods int32                   `json:"targetDigestObservedPods"`
	TargetReadyPods          int32                   `json:"targetReadyPods"`
	TargetCompletedPods      int32                   `json:"targetCompletedPods,omitempty"`
	RuntimeGroups            []ContainerRuntimeGroup `json:"runtimeGroups,omitempty"`
}

// Key returns the ContainerKey for this container state.
func (c ContainerImageState) Key() ContainerKey {
	return ContainerKey{IsInit: c.IsInit, Name: c.Name}
}

// WorkloadSnapshot captures both desired spec and live owned Pod distribution for a workload.
type WorkloadSnapshot struct {
	Key                   WorkloadKey           `json:"key"`
	DisplayName           string                `json:"displayName,omitempty"`
	UID                   string                `json:"uid"`
	Generation            int64                 `json:"generation"`
	TargetRevision        string                `json:"targetRevision,omitempty"`
	TargetRevisionState   TargetRevisionState   `json:"targetRevisionState"`
	HelmRelease           string                `json:"helmRelease,omitempty"`
	UpdatedByHint         string                `json:"updatedByHint,omitempty"`
	DesiredReplicas       int32                 `json:"desiredReplicas"`
	TargetDesiredReplicas int32                 `json:"targetDesiredReplicas"`
	ReadyReplicas         int32                 `json:"readyReplicas"`
	UpdatedReplicas       int32                 `json:"updatedReplicas"`
	UpdatedReadyReplicas  int32                 `json:"updatedReadyReplicas"`
	ObservedAt            time.Time             `json:"observedAt"`
	Containers            []ContainerImageState `json:"containers"`
}

// Label returns DisplayName if configured, otherwise Namespace/Kind/Name.
func (w WorkloadSnapshot) Label() string {
	if w.DisplayName != "" {
		return fmt.Sprintf("%s (%s)", w.DisplayName, w.Key.String())
	}
	return w.Key.String()
}

// StreamHealth reports the watch health of a required (namespace, resource) informer stream.
type StreamHealth struct {
	Namespace    string    `json:"namespace"`
	Resource     string    `json:"resource"`
	Healthy      bool      `json:"healthy"`
	FailingSince time.Time `json:"failingSince,omitempty,omitzero"`
	LastError    string    `json:"lastError,omitempty"`
}

// NotifierHealth exposes delivery pipeline status and state persistence health.
type NotifierHealth struct {
	State          string    `json:"state"`
	LastSuccessAt  time.Time `json:"lastSuccessAt,omitempty,omitzero"`
	LastError      string    `json:"lastError,omitempty"`
	PendingChanges int       `json:"pendingChanges"`
	StateSaveError string    `json:"stateSaveError,omitempty"`
}

// ClusterSnapshot is the top-level read-only snapshot served by CLI and HTTP endpoints.
type ClusterSnapshot struct {
	ClusterName       string             `json:"clusterName"`
	SyncStatus        SyncStatus         `json:"syncStatus"`
	APIReachable      bool               `json:"apiReachable"`
	LastAPIProbeAt    time.Time          `json:"lastAPIProbeAt,omitzero"`
	LastAPIProbeError string             `json:"lastAPIProbeError,omitempty"`
	UnhealthyStreams  []StreamHealth     `json:"unhealthyStreams,omitempty"`
	GeneratedAt       time.Time          `json:"generatedAt"`
	NotifierHealth    NotifierHealth     `json:"notifierHealth"`
	Workloads         []WorkloadSnapshot `json:"workloads"`
}

// ClusterIdentity prevents accidentally loading a state file across different clusters.
type ClusterIdentity struct {
	Name          string `json:"name"`
	Context       string `json:"context,omitempty"`
	APIServer     string `json:"apiServer"`
	KubeSystemUID string `json:"kubeSystemUID,omitempty"`
}

// ContainerBaseline stores the last notified/latched baseline of a single container.
type ContainerBaseline struct {
	Name                string   `json:"name"`
	IsInit              bool     `json:"isInit,omitempty"`
	SpecImage           string   `json:"specImage"`
	LastKnownDigests    []string `json:"lastKnownDigests,omitempty"`
	AwaitingFirstDigest bool     `json:"awaitingFirstDigest,omitempty"`
}

// Key returns the ContainerKey for this baseline.
func (cb ContainerBaseline) Key() ContainerKey {
	return ContainerKey{IsInit: cb.IsInit, Name: cb.Name}
}

// WorkloadBaseline stores the persisted baseline of a tracked workload.
type WorkloadBaseline struct {
	Key         WorkloadKey         `json:"key"`
	DisplayName string              `json:"displayName,omitempty"`
	UID         string              `json:"uid"`
	Containers  []ContainerBaseline `json:"containers"`
}

// PersistedState is the v1 JSON state file payload.
type PersistedState struct {
	SchemaVersion      int                `json:"schemaVersion"`
	Cluster            ClusterIdentity    `json:"cluster"`
	TargetsFingerprint string             `json:"targetsFingerprint"`
	UpdatedAt          time.Time          `json:"updatedAt"`
	Workloads          []WorkloadBaseline `json:"workloads"`
}

// ChangeKind classifies container or workload lifecycle transitions.
type ChangeKind string

const (
	ChangeWorkloadAdded    ChangeKind = "WorkloadAdded"
	ChangeWorkloadRemoved  ChangeKind = "WorkloadRemoved"
	ChangeSpecUpdated      ChangeKind = "SpecUpdated"
	ChangeDigestUpdated    ChangeKind = "DigestUpdated"
	ChangeContainerAdded   ChangeKind = "ContainerAdded"
	ChangeContainerRemoved ChangeKind = "ContainerRemoved"
)

// WorkloadSummary carries workload-level context needed to render a change item.
type WorkloadSummary struct {
	Key                   WorkloadKey         `json:"key"`
	DisplayName           string              `json:"displayName,omitempty"`
	UID                   string              `json:"uid,omitempty"`
	Generation            int64               `json:"generation,omitempty"`
	TargetRevision        string              `json:"targetRevision,omitempty"`
	TargetRevisionState   TargetRevisionState `json:"targetRevisionState,omitempty"`
	HelmRelease           string              `json:"helmRelease,omitempty"`
	UpdatedByHint         string              `json:"updatedByHint,omitempty"`
	DesiredReplicas       int32               `json:"desiredReplicas"`
	TargetDesiredReplicas int32               `json:"targetDesiredReplicas"`
	ReadyReplicas         int32               `json:"readyReplicas"`
	UpdatedReplicas       int32               `json:"updatedReplicas"`
	UpdatedReadyReplicas  int32               `json:"updatedReadyReplicas"`
}

// ChangeItem is the atomic pagination unit (one container change or one workload lifecycle entry).
type ChangeItem struct {
	Workload                 WorkloadSummary         `json:"workload"`
	Kind                     ChangeKind              `json:"kind"`
	ContainerName            string                  `json:"containerName,omitempty"`
	IsInit                   bool                    `json:"isInit,omitempty"`
	IsSidecarInit            bool                    `json:"isSidecarInit,omitempty"`
	OldSpecImage             string                  `json:"oldSpecImage,omitempty"`
	NewSpecImage             string                  `json:"newSpecImage,omitempty"`
	OldDigests               []string                `json:"oldDigests,omitempty"`
	NewDigests               []string                `json:"newDigests,omitempty"`
	TargetRevState           TargetRevisionState     `json:"targetRevisionState,omitempty"`
	TargetTotalPods          int32                   `json:"targetTotalPods,omitempty"`
	TargetDigestObservedPods int32                   `json:"targetDigestObservedPods,omitempty"`
	TargetReadyPods          int32                   `json:"targetReadyPods,omitempty"`
	TargetCompletedPods      int32                   `json:"targetCompletedPods,omitempty"`
	RuntimeGroups            []ContainerRuntimeGroup `json:"runtimeGroups,omitempty"`
	RemovedContainers        []ContainerBaseline     `json:"removedContainers,omitempty"`
	OmittedRemovedContainers int                     `json:"omittedRemovedContainers,omitempty"`
	IsCompleteObservation    bool                    `json:"isCompleteObservation,omitempty"`
}

// CommitEntry describes the exact baseline advancement for one ChangeItem upon successful page delivery.
type CommitEntry struct {
	Workload              WorkloadKey  `json:"workload"`
	DisplayName           string       `json:"displayName,omitempty"`
	WorkloadUID           string       `json:"workloadUID,omitempty"`
	Kind                  ChangeKind   `json:"kind"`
	HasContainer          bool         `json:"hasContainer,omitempty"`
	Container             ContainerKey `json:"container,omitempty"`
	SpecImage             string       `json:"specImage,omitempty"`
	TargetDigests         []string     `json:"targetDigests,omitempty"`
	IsCompleteObservation bool         `json:"isCompleteObservation,omitempty"`
}

// CommitPlan scopes baseline advancement strictly to the items rendered on one ChangePage.
type CommitPlan struct {
	Entries []CommitEntry `json:"entries"`
}

// ChangeBatch represents a debounced set of net changes ready to be paginated.
type ChangeBatch struct {
	BatchID     string       `json:"batchId"`
	ClusterName string       `json:"clusterName"`
	GeneratedAt time.Time    `json:"generatedAt"`
	Timezone    string       `json:"timezone"`
	Items       []ChangeItem `json:"items"`
}

// ChangePage is an immutable single-request notification page with its own CommitPlan.
type ChangePage struct {
	BatchID        string       `json:"batchId"`
	ClusterName    string       `json:"clusterName"`
	GeneratedAt    time.Time    `json:"generatedAt"`
	Timezone       string       `json:"timezone"`
	PageIndex      int          `json:"pageIndex"`
	TotalPages     int          `json:"totalPages"`
	FullTotalPages int          `json:"fullTotalPages,omitempty"`
	HasMorePages   bool         `json:"hasMorePages,omitempty"`
	RetryCount     int          `json:"retryCount,omitempty"`
	Items          []ChangeItem `json:"items"`
	CommitPlan     CommitPlan   `json:"commitPlan"`
}

// IsTargetDigestObservationComplete implements the unified completeness invariant:
// resolved && TargetTotalPods > 0 && TargetDigestObservedPods == TargetTotalPods && TargetTotalPods >= TargetDesiredReplicas.
func IsTargetDigestObservationComplete(w WorkloadSnapshot, c ContainerImageState) bool {
	return w.TargetRevisionState == TargetRevisionResolved &&
		c.TargetRevState == TargetRevisionResolved &&
		c.TargetTotalPods > 0 &&
		c.TargetDigestObservedPods == c.TargetTotalPods &&
		c.TargetTotalPods >= w.TargetDesiredReplicas
}

// SortWorkloads sorts WorkloadSnapshot slice deterministically by (Namespace, Kind, Name).
func SortWorkloads(items []WorkloadSnapshot) {
	slices.SortFunc(items, func(a, b WorkloadSnapshot) int {
		return a.Key.Compare(b.Key)
	})
}

// SortContainers sorts ContainerImageState slice deterministically by (IsInit, Name).
func SortContainers(items []ContainerImageState) {
	slices.SortFunc(items, func(a, b ContainerImageState) int {
		return a.Key().Compare(b.Key())
	})
}

// SortRuntimeGroups sorts ContainerRuntimeGroup slice by (IsTargetRev desc, Revision, PodSpecImage, Digest).
func SortRuntimeGroups(items []ContainerRuntimeGroup) {
	slices.SortFunc(items, func(a, b ContainerRuntimeGroup) int {
		if a.IsTargetRev != b.IsTargetRev {
			if a.IsTargetRev {
				return -1
			}
			return 1
		}
		if c := cmp.Compare(a.Revision, b.Revision); c != 0 {
			return c
		}
		if c := cmp.Compare(a.PodSpecImage, b.PodSpecImage); c != 0 {
			return c
		}
		return cmp.Compare(a.Digest, b.Digest)
	})
}

// SortStreamHealth sorts StreamHealth slice by (Namespace, Resource).
func SortStreamHealth(items []StreamHealth) {
	slices.SortFunc(items, func(a, b StreamHealth) int {
		if c := cmp.Compare(a.Namespace, b.Namespace); c != 0 {
			return c
		}
		return cmp.Compare(a.Resource, b.Resource)
	})
}

// SortWorkloadBaselines sorts WorkloadBaseline slice by (Namespace, Kind, Name).
func SortWorkloadBaselines(items []WorkloadBaseline) {
	slices.SortFunc(items, func(a, b WorkloadBaseline) int {
		return a.Key.Compare(b.Key)
	})
}

// SortContainerBaselines sorts ContainerBaseline slice by (IsInit, Name).
func SortContainerBaselines(items []ContainerBaseline) {
	slices.SortFunc(items, func(a, b ContainerBaseline) int {
		return a.Key().Compare(b.Key())
	})
}

// SortedUniqueStrings returns a sorted deduplicated copy of in.
func SortedUniqueStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := slices.Clone(in)
	slices.Sort(out)
	out = slices.Compact(out)
	return out
}
