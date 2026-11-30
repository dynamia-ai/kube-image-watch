package matcher

import (
	"fmt"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/dynamia-ai/kube-image-watch/internal/config"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

// MatchedRule describes the winning TargetRule for a workload and provides container filtering.
type MatchedRule struct {
	DisplayName           string
	IncludeInitContainers bool
	containers            map[string]struct{}
	excludeContainers     map[string]struct{}
}

// MatchesContainer checks whether a container name passes whitelist and blacklist filters.
func (m MatchedRule) MatchesContainer(name string, isInit bool) bool {
	if isInit && !m.IncludeInitContainers {
		return false
	}
	if len(m.containers) > 0 {
		if _, ok := m.containers[name]; !ok {
			return false
		}
	}
	if _, excluded := m.excludeContainers[name]; excluded {
		return false
	}
	return true
}

type compiledRule struct {
	namespace             string
	kinds                 map[model.WorkloadKind]struct{}
	names                 map[string]struct{}
	excludeNames          map[string]struct{}
	selector              labels.Selector
	containers            map[string]struct{}
	excludeContainers     map[string]struct{}
	includeInitContainers bool
	displayName           string
}

// Matcher evaluates TargetRule slices using First-Match-Wins semantics.
type Matcher struct {
	rules      []compiledRule
	namespaces []string
}

// New compiles target rules into a Matcher.
func New(rules []config.TargetRule) (*Matcher, error) {
	compiled := make([]compiledRule, 0, len(rules))
	nsSet := make(map[string]struct{}, len(rules))

	for i, r := range rules {
		sel := labels.Everything()
		if r.LabelSelector != "" {
			ls, err := metav1.ParseToLabelSelector(r.LabelSelector)
			if err != nil {
				return nil, fmt.Errorf("targets[%d].labelSelector: %w", i, err)
			}
			sel, err = metav1.LabelSelectorAsSelector(ls)
			if err != nil {
				return nil, fmt.Errorf("targets[%d].labelSelector: %w", i, err)
			}
		}

		kinds := make(map[model.WorkloadKind]struct{}, 3)
		if len(r.Kinds) == 0 {
			kinds[model.KindDeployment] = struct{}{}
			kinds[model.KindDaemonSet] = struct{}{}
			kinds[model.KindStatefulSet] = struct{}{}
		} else {
			for _, k := range r.Kinds {
				kinds[k] = struct{}{}
			}
		}

		nsSet[r.Namespace] = struct{}{}
		compiled = append(compiled, compiledRule{
			namespace:             r.Namespace,
			kinds:                 kinds,
			names:                 toSet(r.Names),
			excludeNames:          toSet(r.ExcludeNames),
			selector:              sel,
			containers:            toSet(r.Containers),
			excludeContainers:     toSet(r.ExcludeContainers),
			includeInitContainers: r.IncludeInitContainers,
			displayName:           r.DisplayName,
		})
	}

	namespaces := make([]string, 0, len(nsSet))
	for ns := range nsSet {
		namespaces = append(namespaces, ns)
	}
	slices.Sort(namespaces)

	return &Matcher{
		rules:      compiled,
		namespaces: namespaces,
	}, nil
}

// Namespaces returns the sorted deduplicated list of namespaces referenced by target rules.
func (m *Matcher) Namespaces() []string {
	return slices.Clone(m.namespaces)
}

// Match evaluates rules in configuration order and returns the first matching rule.
func (m *Matcher) Match(key model.WorkloadKey, workloadLabels map[string]string) (MatchedRule, bool) {
	labelSet := labels.Set(workloadLabels)
	for _, r := range m.rules {
		if r.namespace != key.Namespace {
			continue
		}
		if _, ok := r.kinds[key.Kind]; !ok {
			continue
		}
		if len(r.names) > 0 {
			if _, ok := r.names[key.Name]; !ok {
				continue
			}
		}
		if _, excluded := r.excludeNames[key.Name]; excluded {
			continue
		}
		if !r.selector.Matches(labelSet) {
			continue
		}
		return MatchedRule{
			DisplayName:           r.displayName,
			IncludeInitContainers: r.includeInitContainers,
			containers:            r.containers,
			excludeContainers:     r.excludeContainers,
		}, true
	}
	return MatchedRule{}, false
}

// CanMatchKey checks whether any rule can match the given (Namespace, Kind, Name) ignoring labelSelector.
// It is used when checking persisted workloads that no longer exist in the live cluster.
func (m *Matcher) CanMatchKey(key model.WorkloadKey) (MatchedRule, bool) {
	for _, r := range m.rules {
		if r.namespace != key.Namespace {
			continue
		}
		if _, ok := r.kinds[key.Kind]; !ok {
			continue
		}
		if len(r.names) > 0 {
			if _, ok := r.names[key.Name]; !ok {
				continue
			}
		}
		if _, excluded := r.excludeNames[key.Name]; excluded {
			continue
		}
		return MatchedRule{
			DisplayName:           r.displayName,
			IncludeInitContainers: r.includeInitContainers,
			containers:            r.containers,
			excludeContainers:     r.excludeContainers,
		}, true
	}
	return MatchedRule{}, false
}

func toSet(items []string) map[string]struct{} {
	if len(items) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(items))
	for _, item := range items {
		out[item] = struct{}{}
	}
	return out
}
