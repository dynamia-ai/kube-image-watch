package kube

import (
	"cmp"
	"encoding/json"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/dynamia-ai/kube-image-watch/internal/image"
	"github.com/dynamia-ai/kube-image-watch/internal/matcher"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

const (
	deploymentRevisionAnnotation = "deployment.kubernetes.io/revision"
	podTemplateGenerationLabel   = "pod-template-generation"
	helmReleaseAnnotation        = "meta.helm.sh/release-name"
	appInstanceLabel             = "app.kubernetes.io/instance"
)

// NamespaceDataView supplies cached Kubernetes resources for a single namespace.
type NamespaceDataView struct {
	Deployments         []*appsv1.Deployment
	DaemonSets          []*appsv1.DaemonSet
	StatefulSets        []*appsv1.StatefulSet
	ReplicaSets         []*appsv1.ReplicaSet
	ControllerRevisions []*appsv1.ControllerRevision
	Pods                []*corev1.Pod
	Secrets             []*corev1.Secret
}

// SnapshotBuilder builds WorkloadSnapshots and HelmReleaseSnapshots from cached Kubernetes resources.
type SnapshotBuilder struct {
	matcher      *matcher.Matcher
	helmMatcher  *matcher.HelmMatcher
	redactValues []string
}

// NewSnapshotBuilder creates a SnapshotBuilder bound to the compiled TargetRule matcher.
func NewSnapshotBuilder(m *matcher.Matcher) *SnapshotBuilder {
	return &SnapshotBuilder{matcher: m}
}

// WithHelmMatcher attaches an optional HelmMatcher and secret redaction list to SnapshotBuilder.
func (sb *SnapshotBuilder) WithHelmMatcher(hm *matcher.HelmMatcher, redactValues ...string) *SnapshotBuilder {
	sb.helmMatcher = hm
	sb.redactValues = slices.Clone(redactValues)
	return sb
}

// BuildNamespaceHelmReleases constructs sorted HelmReleaseSnapshots for all matching Helm releases in one namespace.
func (sb *SnapshotBuilder) BuildNamespaceHelmReleases(
	namespace string,
	secrets []*corev1.Secret,
	observedAt time.Time,
) []model.HelmReleaseSnapshot {
	if sb.helmMatcher == nil || len(secrets) == 0 {
		return nil
	}

	grouped := make(map[string][]DecodedHelmRelease)
	rulesByRelease := make(map[string]matcher.MatchedHelmRule)

	for _, sec := range secrets {
		if sec == nil || sec.DeletionTimestamp != nil || sec.Type != HelmReleaseObjectType {
			continue
		}
		if sec.Namespace != "" && sec.Namespace != namespace {
			continue
		}
		if labelName := strings.TrimSpace(sec.Labels["name"]); labelName != "" {
			if _, ok := sb.helmMatcher.Match(model.HelmReleaseKey{Namespace: namespace, Name: labelName}); !ok {
				continue
			}
		}
		decoded, ok := DecodeHelmRelease(sec, sb.redactValues...)
		if !ok {
			continue
		}
		key := model.HelmReleaseKey{Namespace: namespace, Name: decoded.Name}
		rule, matched := sb.helmMatcher.Match(key)
		if !matched {
			continue
		}
		rulesByRelease[decoded.Name] = rule
		grouped[decoded.Name] = append(grouped[decoded.Name], decoded)
	}

	if len(grouped) == 0 {
		return nil
	}
	out := make([]model.HelmReleaseSnapshot, 0, len(grouped))
	for relName, revs := range grouped {
		key := model.HelmReleaseKey{Namespace: namespace, Name: relName}
		if snap, ok := assembleHelmReleaseSnapshot(key, rulesByRelease[relName], revs, observedAt); ok {
			out = append(out, snap)
		}
	}
	model.SortHelmReleases(out)
	return out
}

// BuildSingleHelmRelease constructs the HelmReleaseSnapshot for a specific HelmReleaseKey if it exists and matches rules.
func (sb *SnapshotBuilder) BuildSingleHelmRelease(
	key model.HelmReleaseKey,
	secrets []*corev1.Secret,
	observedAt time.Time,
) (*model.HelmReleaseSnapshot, bool) {
	if sb.helmMatcher == nil {
		return nil, false
	}
	rule, matched := sb.helmMatcher.Match(key)
	if !matched {
		return nil, false
	}

	var revs []DecodedHelmRelease
	for _, sec := range secrets {
		if sec == nil || sec.DeletionTimestamp != nil || sec.Type != HelmReleaseObjectType {
			continue
		}
		if sec.Namespace != "" && sec.Namespace != key.Namespace {
			continue
		}
		if labelName := strings.TrimSpace(sec.Labels["name"]); labelName != "" && labelName != key.Name {
			continue
		}
		decoded, ok := DecodeHelmRelease(sec, sb.redactValues...)
		if !ok || decoded.Name != key.Name {
			continue
		}
		revs = append(revs, decoded)
	}

	snap, ok := assembleHelmReleaseSnapshot(key, rule, revs, observedAt)
	if !ok {
		return nil, false
	}
	return &snap, true
}

// BuildNamespaceWorkloads constructs sorted WorkloadSnapshots for all matching workloads in one namespace.
func (sb *SnapshotBuilder) BuildNamespaceWorkloads(view NamespaceDataView, observedAt time.Time) []model.WorkloadSnapshot {
	var out []model.WorkloadSnapshot

	for _, deploy := range view.Deployments {
		if deploy == nil || deploy.DeletionTimestamp != nil {
			continue
		}
		key := model.WorkloadKey{Namespace: deploy.Namespace, Kind: model.KindDeployment, Name: deploy.Name}
		rule, ok := sb.matcher.Match(key, deploy.Labels)
		if !ok {
			continue
		}
		out = append(out, buildDeploymentSnapshot(deploy, rule, view.ReplicaSets, view.Pods, observedAt))
	}

	for _, ds := range view.DaemonSets {
		if ds == nil || ds.DeletionTimestamp != nil {
			continue
		}
		key := model.WorkloadKey{Namespace: ds.Namespace, Kind: model.KindDaemonSet, Name: ds.Name}
		rule, ok := sb.matcher.Match(key, ds.Labels)
		if !ok {
			continue
		}
		out = append(out, buildDaemonSetSnapshot(ds, rule, view.ControllerRevisions, view.Pods, observedAt))
	}

	for _, sts := range view.StatefulSets {
		if sts == nil || sts.DeletionTimestamp != nil {
			continue
		}
		key := model.WorkloadKey{Namespace: sts.Namespace, Kind: model.KindStatefulSet, Name: sts.Name}
		rule, ok := sb.matcher.Match(key, sts.Labels)
		if !ok {
			continue
		}
		out = append(out, buildStatefulSetSnapshot(sts, rule, view.Pods, observedAt))
	}

	model.SortWorkloads(out)
	return out
}

// BuildSingleWorkload constructs the WorkloadSnapshot for a specific WorkloadKey if it exists and matches rules.
func (sb *SnapshotBuilder) BuildSingleWorkload(
	key model.WorkloadKey,
	view NamespaceDataView,
	observedAt time.Time,
) (*model.WorkloadSnapshot, bool) {
	switch key.Kind {
	case model.KindDeployment:
		for _, deploy := range view.Deployments {
			if deploy != nil && deploy.DeletionTimestamp == nil && deploy.Name == key.Name && deploy.Namespace == key.Namespace {
				rule, ok := sb.matcher.Match(key, deploy.Labels)
				if !ok {
					return nil, false
				}
				snap := buildDeploymentSnapshot(deploy, rule, view.ReplicaSets, view.Pods, observedAt)
				return &snap, true
			}
		}
	case model.KindDaemonSet:
		for _, ds := range view.DaemonSets {
			if ds != nil && ds.DeletionTimestamp == nil && ds.Name == key.Name && ds.Namespace == key.Namespace {
				rule, ok := sb.matcher.Match(key, ds.Labels)
				if !ok {
					return nil, false
				}
				snap := buildDaemonSetSnapshot(ds, rule, view.ControllerRevisions, view.Pods, observedAt)
				return &snap, true
			}
		}
	case model.KindStatefulSet:
		for _, sts := range view.StatefulSets {
			if sts != nil && sts.DeletionTimestamp == nil && sts.Name == key.Name && sts.Namespace == key.Namespace {
				rule, ok := sb.matcher.Match(key, sts.Labels)
				if !ok {
					return nil, false
				}
				snap := buildStatefulSetSnapshot(sts, rule, view.Pods, observedAt)
				return &snap, true
			}
		}
	}
	return nil, false
}

type ownedPod struct {
	pod         *corev1.Pod
	revision    string
	isTargetRev bool
	podReady    bool
}

func desiredReplicas(replicas *int32) int32 {
	if replicas == nil {
		return 1
	}
	return *replicas
}

func buildDeploymentSnapshot(
	deploy *appsv1.Deployment,
	rule matcher.MatchedRule,
	replicaSets []*appsv1.ReplicaSet,
	pods []*corev1.Pod,
	observedAt time.Time,
) model.WorkloadSnapshot {
	desired := desiredReplicas(deploy.Spec.Replicas)

	ownedRSByUID := make(map[types.UID]*appsv1.ReplicaSet)
	var matchingRS []*appsv1.ReplicaSet
	for _, rs := range replicaSets {
		if rs == nil || rs.Namespace != deploy.Namespace {
			continue
		}
		if !isControlledBy(rs.OwnerReferences, deploy.UID) {
			continue
		}
		ownedRSByUID[rs.UID] = rs
		if rs.DeletionTimestamp == nil && equalIgnoreHash(&rs.Spec.Template, &deploy.Spec.Template) {
			matchingRS = append(matchingRS, rs)
		}
	}

	// Upstream FindNewReplicaSet tie-breaking: earliest CreationTimestamp, then Name ascending.
	slices.SortFunc(matchingRS, func(a, b *appsv1.ReplicaSet) int {
		if !a.CreationTimestamp.Time.Equal(b.CreationTimestamp.Time) {
			if a.CreationTimestamp.Time.Before(b.CreationTimestamp.Time) {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.Name, b.Name)
	})

	revState := model.TargetRevisionPending
	targetRev := ""
	var targetRSUID types.UID
	if len(matchingRS) > 0 {
		revState = model.TargetRevisionResolved
		targetRSUID = matchingRS[0].UID
		targetRev = replicaSetRevision(matchingRS[0])
	}

	var ownedPods []ownedPod
	for _, pod := range pods {
		if !isPodActive(pod) || pod.Namespace != deploy.Namespace {
			continue
		}
		ctrlRef := metav1.GetControllerOfNoCopy(pod)
		if ctrlRef == nil || ctrlRef.Kind != "ReplicaSet" {
			continue
		}
		rs, ok := ownedRSByUID[ctrlRef.UID]
		if !ok {
			continue
		}
		ownedPods = append(ownedPods, ownedPod{
			pod:         pod,
			revision:    replicaSetRevision(rs),
			isTargetRev: revState == model.TargetRevisionResolved && rs.UID == targetRSUID,
			podReady:    isPodReady(pod),
		})
	}

	return assembleWorkloadSnapshot(
		model.WorkloadKey{Namespace: deploy.Namespace, Kind: model.KindDeployment, Name: deploy.Name},
		deploy.ObjectMeta,
		rule,
		desired,
		desired,
		revState,
		targetRev,
		deploy.Spec.Template.Spec,
		ownedPods,
		observedAt,
	)
}

func buildDaemonSetSnapshot(
	ds *appsv1.DaemonSet,
	rule matcher.MatchedRule,
	revisions []*appsv1.ControllerRevision,
	pods []*corev1.Pod,
	observedAt time.Time,
) model.WorkloadSnapshot {
	desired := ds.Status.DesiredNumberScheduled

	var matchingCR []*appsv1.ControllerRevision
	for _, cr := range revisions {
		if cr == nil || cr.DeletionTimestamp != nil || cr.Namespace != ds.Namespace {
			continue
		}
		if !isControlledBy(cr.OwnerReferences, ds.UID) {
			continue
		}
		if daemonSetRevisionMatches(cr, &ds.Spec.Template) {
			matchingCR = append(matchingCR, cr)
		}
	}

	slices.SortFunc(matchingCR, func(a, b *appsv1.ControllerRevision) int {
		if c := cmp.Compare(b.Revision, a.Revision); c != 0 {
			return c
		}
		if !a.CreationTimestamp.Time.Equal(b.CreationTimestamp.Time) {
			if a.CreationTimestamp.Time.After(b.CreationTimestamp.Time) {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.Name, b.Name)
	})

	revState := model.TargetRevisionPending
	targetHash := ""
	if len(matchingCR) > 0 {
		revState = model.TargetRevisionResolved
		targetHash = controllerRevisionHash(matchingCR[0], ds.Name)
	}

	var ownedPods []ownedPod
	for _, pod := range pods {
		if !isPodActive(pod) || pod.Namespace != ds.Namespace {
			continue
		}
		if !isControlledBy(pod.OwnerReferences, ds.UID) {
			continue
		}
		podRev := pod.Labels[appsv1.ControllerRevisionHashLabelKey]
		ownedPods = append(ownedPods, ownedPod{
			pod:         pod,
			revision:    podRev,
			isTargetRev: revState == model.TargetRevisionResolved && podRev != "" && podRev == targetHash,
			podReady:    isPodReady(pod),
		})
	}

	return assembleWorkloadSnapshot(
		model.WorkloadKey{Namespace: ds.Namespace, Kind: model.KindDaemonSet, Name: ds.Name},
		ds.ObjectMeta,
		rule,
		desired,
		desired,
		revState,
		targetHash,
		ds.Spec.Template.Spec,
		ownedPods,
		observedAt,
	)
}

func buildStatefulSetSnapshot(
	sts *appsv1.StatefulSet,
	rule matcher.MatchedRule,
	pods []*corev1.Pod,
	observedAt time.Time,
) model.WorkloadSnapshot {
	desired := desiredReplicas(sts.Spec.Replicas)
	targetDesired := desired
	if (sts.Spec.UpdateStrategy.Type == "" || sts.Spec.UpdateStrategy.Type == appsv1.RollingUpdateStatefulSetStrategyType) &&
		sts.Spec.UpdateStrategy.RollingUpdate != nil &&
		sts.Spec.UpdateStrategy.RollingUpdate.Partition != nil {
		targetDesired = max(0, desired-*sts.Spec.UpdateStrategy.RollingUpdate.Partition)
	}

	revState := model.TargetRevisionPending
	targetRev := ""
	if sts.Status.ObservedGeneration >= sts.Generation && sts.Status.UpdateRevision != "" {
		revState = model.TargetRevisionResolved
		targetRev = sts.Status.UpdateRevision
	}

	var ownedPods []ownedPod
	for _, pod := range pods {
		if !isPodActive(pod) || pod.Namespace != sts.Namespace {
			continue
		}
		if !isControlledBy(pod.OwnerReferences, sts.UID) {
			continue
		}
		podRev := pod.Labels[appsv1.ControllerRevisionHashLabelKey]
		ownedPods = append(ownedPods, ownedPod{
			pod:         pod,
			revision:    podRev,
			isTargetRev: revState == model.TargetRevisionResolved && podRev != "" && podRev == targetRev,
			podReady:    isPodReady(pod),
		})
	}

	return assembleWorkloadSnapshot(
		model.WorkloadKey{Namespace: sts.Namespace, Kind: model.KindStatefulSet, Name: sts.Name},
		sts.ObjectMeta,
		rule,
		desired,
		targetDesired,
		revState,
		targetRev,
		sts.Spec.Template.Spec,
		ownedPods,
		observedAt,
	)
}

func assembleWorkloadSnapshot(
	key model.WorkloadKey,
	meta metav1.ObjectMeta,
	rule matcher.MatchedRule,
	desiredReplicas, targetDesiredReplicas int32,
	revState model.TargetRevisionState,
	targetRev string,
	podSpec corev1.PodSpec,
	ownedPods []ownedPod,
	observedAt time.Time,
) model.WorkloadSnapshot {
	var readyReplicas, updatedReplicas, updatedReadyReplicas int32
	for _, op := range ownedPods {
		if op.podReady {
			readyReplicas++
		}
		if op.isTargetRev {
			updatedReplicas++
			if op.podReady {
				updatedReadyReplicas++
			}
		}
	}

	var containers []model.ContainerImageState
	for _, c := range podSpec.Containers {
		if !rule.MatchesContainer(c.Name, false) {
			continue
		}
		containers = append(containers, buildContainerState(c, false, false, revState, ownedPods))
	}
	if rule.IncludeInitContainers {
		for _, c := range podSpec.InitContainers {
			if !rule.MatchesContainer(c.Name, true) {
				continue
			}
			isSidecar := c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways
			containers = append(containers, buildContainerState(c, true, isSidecar, revState, ownedPods))
		}
	}
	model.SortContainers(containers)

	return model.WorkloadSnapshot{
		Key:                   key,
		DisplayName:           rule.DisplayName,
		UID:                   string(meta.UID),
		Generation:            meta.Generation,
		TargetRevision:        targetRev,
		TargetRevisionState:   revState,
		HelmRelease:           extractHelmRelease(meta),
		UpdatedByHint:         extractUpdatedByHint(meta.ManagedFields),
		DesiredReplicas:       desiredReplicas,
		TargetDesiredReplicas: targetDesiredReplicas,
		ReadyReplicas:         readyReplicas,
		UpdatedReplicas:       updatedReplicas,
		UpdatedReadyReplicas:  updatedReadyReplicas,
		ObservedAt:            observedAt,
		Containers:            containers,
	}
}

type runtimeGroupKey struct {
	isTargetRev  bool
	revision     string
	podSpecImage string
	digest       string
}

type runtimeGroupAccum struct {
	group   model.ContainerRuntimeGroup
	reasons map[string]struct{}
}

func buildContainerState(
	specContainer corev1.Container,
	isInit, isSidecarInit bool,
	revState model.TargetRevisionState,
	ownedPods []ownedPod,
) model.ContainerImageState {
	parsedSpec := image.ParseRef(specContainer.Image)
	state := model.ContainerImageState{
		Name:           specContainer.Name,
		IsInit:         isInit,
		IsSidecarInit:  isSidecarInit,
		SpecImage:      specContainer.Image,
		SpecDigest:     parsedSpec.Digest,
		TargetRevState: revState,
	}

	groups := make(map[runtimeGroupKey]*runtimeGroupAccum)
	var targetDigests []string

	for _, op := range ownedPods {
		podSpecImage, foundInSpec := findPodSpecContainerImage(op.pod, specContainer.Name, isInit)
		if !foundInSpec {
			continue
		}
		cs, hasStatus := findContainerStatus(op.pod, specContainer.Name, isInit)

		digest := ""
		var isRunning, isReady, isCompleted bool
		waitingReason := ""
		if hasStatus {
			digest = image.ExtractDigestFromImageID(cs.ImageID)
			if !isInit || isSidecarInit {
				isRunning = cs.State.Running != nil
				isReady = cs.Ready
			} else {
				isCompleted = cs.State.Terminated != nil && cs.State.Terminated.ExitCode == 0
			}
			if cs.State.Waiting != nil && cs.State.Waiting.Reason != "" {
				waitingReason = cs.State.Waiting.Reason
			}
		}

		gk := runtimeGroupKey{
			isTargetRev:  op.isTargetRev,
			revision:     op.revision,
			podSpecImage: podSpecImage,
			digest:       digest,
		}
		acc, exists := groups[gk]
		if !exists {
			acc = &runtimeGroupAccum{
				group: model.ContainerRuntimeGroup{
					Revision:     op.revision,
					IsTargetRev:  op.isTargetRev,
					PodSpecImage: podSpecImage,
					Digest:       digest,
				},
				reasons: make(map[string]struct{}),
			}
			groups[gk] = acc
		}
		acc.group.TotalPods++
		if isRunning {
			acc.group.RunningPods++
		}
		if isReady {
			acc.group.ReadyPods++
		}
		if isCompleted {
			acc.group.CompletedPods++
		}
		if waitingReason != "" {
			acc.reasons[waitingReason] = struct{}{}
		}

		if revState == model.TargetRevisionResolved && op.isTargetRev {
			state.TargetTotalPods++
			if digest != "" {
				state.TargetDigestObservedPods++
				targetDigests = append(targetDigests, digest)
			}
			if isReady {
				state.TargetReadyPods++
			}
			if isCompleted {
				state.TargetCompletedPods++
			}
		}
	}

	if revState == model.TargetRevisionResolved && len(targetDigests) > 0 {
		state.TargetDigests = model.SortedUniqueStrings(targetDigests)
	}

	if len(groups) > 0 {
		outGroups := make([]model.ContainerRuntimeGroup, 0, len(groups))
		for _, acc := range groups {
			if len(acc.reasons) > 0 {
				reasons := make([]string, 0, len(acc.reasons))
				for r := range acc.reasons {
					reasons = append(reasons, r)
				}
				slices.Sort(reasons)
				acc.group.WaitingReasons = reasons
			}
			outGroups = append(outGroups, acc.group)
		}
		model.SortRuntimeGroups(outGroups)
		state.RuntimeGroups = outGroups
	}

	return state
}

func findPodSpecContainerImage(pod *corev1.Pod, name string, isInit bool) (string, bool) {
	list := pod.Spec.Containers
	if isInit {
		list = pod.Spec.InitContainers
	}
	for _, c := range list {
		if c.Name == name {
			return c.Image, true
		}
	}
	return "", false
}

func findContainerStatus(pod *corev1.Pod, name string, isInit bool) (corev1.ContainerStatus, bool) {
	list := pod.Status.ContainerStatuses
	if isInit {
		list = pod.Status.InitContainerStatuses
	}
	for _, cs := range list {
		if cs.Name == name {
			return cs, true
		}
	}
	return corev1.ContainerStatus{}, false
}

// equalIgnoreHash mirrors upstream deployment_util.EqualIgnoreHash for Kubernetes v1.36.
func equalIgnoreHash(t1, t2 *corev1.PodTemplateSpec) bool {
	c1 := t1.DeepCopy()
	c2 := t2.DeepCopy()
	delete(c1.Labels, appsv1.DefaultDeploymentUniqueLabelKey)
	delete(c2.Labels, appsv1.DefaultDeploymentUniqueLabelKey)
	return apiequality.Semantic.DeepEqual(c1, c2)
}

func daemonSetRevisionMatches(cr *appsv1.ControllerRevision, dsTemplate *corev1.PodTemplateSpec) bool {
	if cr == nil || len(cr.Data.Raw) == 0 || dsTemplate == nil {
		return false
	}
	crTemplate, ok := extractTemplateFromControllerRevision(cr.Data.Raw)
	if !ok {
		return false
	}
	cleanCR := crTemplate.DeepCopy()
	cleanDS := cleanDaemonSetTemplate(dsTemplate)
	stripDaemonSetLabels(cleanCR)
	stripDaemonSetLabels(cleanDS)
	return apiequality.Semantic.DeepEqual(cleanCR, cleanDS)
}

func cleanDaemonSetTemplate(tmpl *corev1.PodTemplateSpec) *corev1.PodTemplateSpec {
	// Round-trip via JSON so in-memory structs without JSON normalization compare identically with cr.Data.Raw.
	raw, err := json.Marshal(tmpl)
	if err != nil {
		return tmpl.DeepCopy()
	}
	var out corev1.PodTemplateSpec
	if err := json.Unmarshal(raw, &out); err != nil {
		return tmpl.DeepCopy()
	}
	return &out
}

func stripDaemonSetLabels(tmpl *corev1.PodTemplateSpec) {
	if tmpl.Labels == nil {
		return
	}
	delete(tmpl.Labels, appsv1.ControllerRevisionHashLabelKey)
	delete(tmpl.Labels, podTemplateGenerationLabel)
	if len(tmpl.Labels) == 0 {
		tmpl.Labels = nil
	}
}

func extractTemplateFromControllerRevision(raw []byte) (*corev1.PodTemplateSpec, bool) {
	var root map[string]any
	if err := json.Unmarshal(raw, &root); err != nil {
		return nil, false
	}

	var tmplMap map[string]any
	if specAny, ok := root["spec"]; ok {
		if specMap, ok := specAny.(map[string]any); ok {
			if tAny, ok := specMap["template"]; ok {
				if m, ok := tAny.(map[string]any); ok {
					tmplMap = m
				}
			}
		}
	}
	if tmplMap == nil {
		// Fallback if raw directly encodes PodTemplateSpec.
		if _, hasSpec := root["spec"]; hasSpec {
			tmplMap = root
		} else {
			return nil, false
		}
	}

	stripPatchDirectives(tmplMap)
	tmplBytes, err := json.Marshal(tmplMap)
	if err != nil {
		return nil, false
	}
	var tmpl corev1.PodTemplateSpec
	if err := json.Unmarshal(tmplBytes, &tmpl); err != nil {
		return nil, false
	}
	return &tmpl, true
}

func stripPatchDirectives(v any) {
	switch node := v.(type) {
	case map[string]any:
		delete(node, "$patch")
		for _, child := range node {
			stripPatchDirectives(child)
		}
	case []any:
		for _, elem := range node {
			stripPatchDirectives(elem)
		}
	}
}

func controllerRevisionHash(cr *appsv1.ControllerRevision, dsName string) string {
	if h := strings.TrimSpace(cr.Labels[appsv1.ControllerRevisionHashLabelKey]); h != "" {
		return h
	}
	prefix := dsName + "-"
	if strings.HasPrefix(cr.Name, prefix) {
		return strings.TrimPrefix(cr.Name, prefix)
	}
	return cr.Name
}

func replicaSetRevision(rs *appsv1.ReplicaSet) string {
	if rev := strings.TrimSpace(rs.Annotations[deploymentRevisionAnnotation]); rev != "" {
		return rev
	}
	if hash := strings.TrimSpace(rs.Labels[appsv1.DefaultDeploymentUniqueLabelKey]); hash != "" {
		return hash
	}
	return rs.Name
}

func isControlledBy(refs []metav1.OwnerReference, uid types.UID) bool {
	for i := range refs {
		if refs[i].Controller != nil && *refs[i].Controller && refs[i].UID == uid {
			return true
		}
	}
	return false
}

func isPodActive(pod *corev1.Pod) bool {
	return pod != nil &&
		pod.DeletionTimestamp == nil &&
		pod.Status.Phase != corev1.PodSucceeded &&
		pod.Status.Phase != corev1.PodFailed
}

func isPodReady(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

func extractHelmRelease(meta metav1.ObjectMeta) string {
	if rel := strings.TrimSpace(meta.Annotations[helmReleaseAnnotation]); rel != "" {
		return rel
	}
	if inst := strings.TrimSpace(meta.Labels[appInstanceLabel]); inst != "" {
		return inst
	}
	if rel := strings.TrimSpace(meta.Labels["release"]); rel != "" {
		return rel
	}
	return ""
}

func extractUpdatedByHint(entries []metav1.ManagedFieldsEntry) string {
	var bestManager string
	var bestTime time.Time

	for _, mf := range entries {
		if mf.Subresource != "" {
			continue
		}
		manager := strings.TrimSpace(mf.Manager)
		if manager == "" || manager == "kube-controller-manager" {
			continue
		}
		if !fieldsTouchSpec(mf.FieldsV1) {
			continue
		}
		var entryTime time.Time
		if mf.Time != nil {
			entryTime = mf.Time.Time
		}
		if bestManager == "" || entryTime.After(bestTime) {
			bestManager = manager
			bestTime = entryTime
		}
	}
	return bestManager
}

func fieldsTouchSpec(fields *metav1.FieldsV1) bool {
	if fields == nil || len(fields.Raw) == 0 {
		return false
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(fields.Raw, &top); err != nil {
		return strings.Contains(string(fields.Raw), `"f:spec"`)
	}
	_, ok := top["f:spec"]
	return ok
}
