package feishu

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/dynamia-ai/kube-image-watch/internal/format"
	"github.com/dynamia-ai/kube-image-watch/internal/image"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
	"github.com/dynamia-ai/kube-image-watch/internal/notify"
)

// MaxPayloadBytes is the conservative 18 KiB budget below Feishu's 20 KB Webhook HTTP body limit.
const MaxPayloadBytes = 18 * 1024

const (
	placeholderTimestamp = "99999999999"
	placeholderSign      = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
	maxRetryFooterBudget = 9999

	cardTagMarkdown    = "markdown"
	cardTagHR          = "hr"
	cardTemplateOrange = "orange"
	cardTemplateBlue   = "blue"
	cardTemplateGreen  = "green"
	cardTemplateGrey   = "grey"
)

// WebhookEnvelope is the Feishu Custom Bot v2 top-level HTTP request body.
type WebhookEnvelope struct {
	Timestamp string `json:"timestamp,omitempty"`
	Sign      string `json:"sign,omitempty"`
	MsgType   string `json:"msg_type"`
	Card      CardV2 `json:"card"`
}

// CardV2 represents a Feishu Interactive Card JSON 2.0 payload.
type CardV2 struct {
	Schema string     `json:"schema"`
	Config CardConfig `json:"config"`
	Header CardHeader `json:"header"`
	Body   CardBody   `json:"body"`
}

// CardConfig configures card display behavior.
type CardConfig struct {
	WideScreenMode bool `json:"wide_screen_mode"`
}

// CardHeader configures card title and color template.
type CardHeader struct {
	Template string    `json:"template"`
	Title    PlainText `json:"title"`
}

// PlainText is a plain_text object in Card JSON 2.0.
type PlainText struct {
	Tag     string `json:"tag"`
	Content string `json:"content"`
}

// CardBody holds body.elements in Card JSON 2.0.
type CardBody struct {
	Elements []CardElement `json:"elements"`
}

// CardElement represents a markdown or hr element in Card JSON 2.0 body.elements.
type CardElement struct {
	Tag     string `json:"tag"`
	Content string `json:"content,omitempty"`
}

type packedChunk struct {
	displayItems []model.ChangeItem
	rawItems     []model.ChangeItem
}

// BuildChangePages packs ChangeItems into immutable pages whose serialized JSON size
// (including signature, retry footer, and continuation notice reserves) is strictly <= 18 KiB.
func BuildChangePages(batch model.ChangeBatch, titlePrefix string, maxPages int) ([]model.ChangePage, bool, error) {
	if len(batch.Items) == 0 {
		return nil, false, nil
	}

	var chunks []packedChunk
	var curDisplay []model.ChangeItem
	var curRaw []model.ChangeItem

	for _, item := range batch.Items {
		candDisplay := append(slices.Clone(curDisplay), item)
		probePage := makeProbeChangePage(batch, candDisplay)
		size, err := measureChangePageBytes(probePage, titlePrefix)
		if err != nil {
			return nil, false, err
		}
		if size <= MaxPayloadBytes {
			curDisplay = candDisplay
			curRaw = append(curRaw, item)
			continue
		}

		if len(curDisplay) > 0 {
			chunks = append(chunks, packedChunk{
				displayItems: curDisplay,
				rawItems:     curRaw,
			})
		}

		// Fit single item on its own page, compacting via the exact same RenderChangeCard path if needed.
		fitted, err := fitSingleChangeItem(item, batch, titlePrefix)
		if err != nil {
			return nil, false, err
		}
		curDisplay = []model.ChangeItem{fitted}
		curRaw = []model.ChangeItem{item}
	}
	if len(curDisplay) > 0 {
		chunks = append(chunks, packedChunk{
			displayItems: curDisplay,
			rawItems:     curRaw,
		})
	}

	fullTotal := len(chunks)
	hasMore := maxPages > 0 && fullTotal > maxPages
	roundTotal := fullTotal
	if hasMore {
		roundTotal = maxPages
	}

	pages := make([]model.ChangePage, 0, roundTotal)
	for idx := range roundTotal {
		ch := chunks[idx]
		pages = append(pages, model.ChangePage{
			BatchID:        batch.BatchID,
			ClusterName:    batch.ClusterName,
			GeneratedAt:    batch.GeneratedAt,
			Timezone:       batch.Timezone,
			PageIndex:      idx + 1,
			TotalPages:     roundTotal,
			FullTotalPages: fullTotal,
			HasMorePages:   hasMore,
			RetryCount:     0,
			Items:          ch.displayItems,
			CommitPlan:     notify.BuildCommitPlan(ch.rawItems),
		})
	}
	return pages, hasMore, nil
}

func makeProbeChangePage(batch model.ChangeBatch, items []model.ChangeItem) model.ChangePage {
	return model.ChangePage{
		BatchID:        batch.BatchID,
		ClusterName:    batch.ClusterName,
		GeneratedAt:    batch.GeneratedAt,
		Timezone:       batch.Timezone,
		PageIndex:      999,
		TotalPages:     999,
		FullTotalPages: 999,
		HasMorePages:   true,
		RetryCount:     maxRetryFooterBudget,
		Items:          items,
	}
}

func fitSingleChangeItem(item model.ChangeItem, batch model.ChangeBatch, titlePrefix string) (model.ChangeItem, error) {
	cand := item
	sz, err := measureChangePageBytes(makeProbeChangePage(batch, []model.ChangeItem{cand}), titlePrefix)
	if err != nil || sz <= MaxPayloadBytes {
		return cand, err
	}

	// Step 1: Progressively trim RuntimeGroups using the identical RenderChangeCard measurement path.
	for _, limit := range []int{5, 3, 1, 0} {
		if len(cand.RuntimeGroups) > limit {
			if limit == 0 {
				cand.RuntimeGroups = nil
			} else {
				cand.RuntimeGroups = slices.Clone(cand.RuntimeGroups[:limit])
			}
			sz, err = measureChangePageBytes(makeProbeChangePage(batch, []model.ChangeItem{cand}), titlePrefix)
			if err != nil || sz <= MaxPayloadBytes {
				return cand, err
			}
		}
	}

	// Step 2: If WorkloadRemoved has many RemovedContainers, binary-search maximum count that fits <= MaxPayloadBytes.
	if len(cand.RemovedContainers) > 0 {
		orig := cand.RemovedContainers
		low, high := 0, len(orig)
		best := cand
		best.RemovedContainers = nil
		best.OmittedRemovedContainers = len(orig)
		for low <= high {
			mid := (low + high) / 2
			trial := cand
			if mid > 0 {
				trial.RemovedContainers = slices.Clone(orig[:mid])
			} else {
				trial.RemovedContainers = nil
			}
			trial.OmittedRemovedContainers = len(orig) - mid
			trialSz, trialErr := measureChangePageBytes(makeProbeChangePage(batch, []model.ChangeItem{trial}), titlePrefix)
			if trialErr != nil {
				return cand, trialErr
			}
			if trialSz <= MaxPayloadBytes {
				best = trial
				low = mid + 1
			} else {
				high = mid - 1
			}
		}
		cand = best
		sz, err = measureChangePageBytes(makeProbeChangePage(batch, []model.ChangeItem{cand}), titlePrefix)
		if err != nil || sz <= MaxPayloadBytes {
			return cand, err
		}
	}

	// Step 3: Last-resort visual string truncation for pathological multi-kilobyte image or Helm strings.
	for _, maxStr := range []int{2048, 1024, 512, 256, 128} {
		if len(cand.OldSpecImage) > maxStr {
			cand.OldSpecImage = truncateUTF8ToBytes(cand.OldSpecImage, maxStr) + "..."
		}
		if len(cand.NewSpecImage) > maxStr {
			cand.NewSpecImage = truncateUTF8ToBytes(cand.NewSpecImage, maxStr) + "..."
		}
		if cand.Helm != nil {
			hCopy := *cand.Helm
			hCopy.OldChartName = truncateWithEllipsis(hCopy.OldChartName, maxStr)
			hCopy.OldChartVersion = truncateWithEllipsis(hCopy.OldChartVersion, maxStr)
			hCopy.OldAppVersion = truncateWithEllipsis(hCopy.OldAppVersion, maxStr)
			hCopy.NewChartName = truncateWithEllipsis(hCopy.NewChartName, maxStr)
			hCopy.NewChartVersion = truncateWithEllipsis(hCopy.NewChartVersion, maxStr)
			hCopy.NewAppVersion = truncateWithEllipsis(hCopy.NewAppVersion, maxStr)
			hCopy.DeployedChartName = truncateWithEllipsis(hCopy.DeployedChartName, maxStr)
			hCopy.DeployedChartVersion = truncateWithEllipsis(hCopy.DeployedChartVersion, maxStr)
			hCopy.DeployedAppVersion = truncateWithEllipsis(hCopy.DeployedAppVersion, maxStr)
			hCopy.Description = truncateWithEllipsis(hCopy.Description, maxStr)
			cand.Helm = &hCopy
		}
		sz, err = measureChangePageBytes(makeProbeChangePage(batch, []model.ChangeItem{cand}), titlePrefix)
		if err != nil || sz <= MaxPayloadBytes {
			return cand, err
		}
	}
	return cand, nil
}

func truncateWithEllipsis(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	return truncateUTF8ToBytes(s, maxBytes) + "..."
}

// RenderChangeCard renders a ChangePage as a CardV2 structure.
func RenderChangeCard(page model.ChangePage, titlePrefix string) CardV2 {
	loc := format.LoadLocationOrUTC(page.Timezone)
	tmpl := selectChangeTemplate(page.Items)

	hasWorkloads := false
	hasHelm := false
	hasScaleDown := false
	for _, it := range page.Items {
		if it.Kind == model.ChangeScaledToZero {
			hasScaleDown = true
		}
		if it.Kind.IsHelm() {
			hasHelm = true
		} else {
			hasWorkloads = true
		}
	}

	var title string
	switch {
	case hasScaleDown && hasHelm:
		title = fmt.Sprintf("[%s] K8s 工作负载缩容至 0 与 Helm 变更通知", page.ClusterName)
	case hasScaleDown:
		title = fmt.Sprintf("[%s] K8s 工作负载缩容至 0", page.ClusterName)
	case hasWorkloads && hasHelm:
		title = fmt.Sprintf("[%s] K8s 镜像与 Helm 变更通知", page.ClusterName)
	case hasHelm:
		title = fmt.Sprintf("[%s] Helm Release 变更通知", page.ClusterName)
	default:
		title = fmt.Sprintf("[%s] K8s 镜像变更通知", page.ClusterName)
	}
	if page.TotalPages > 1 {
		title = fmt.Sprintf("%s (%d/%d)", title, page.PageIndex, page.TotalPages)
	}
	title = applyTitlePrefix(titlePrefix, title)

	mixedSections := hasWorkloads && hasHelm
	var elements []CardElement
	var lastWorkload model.WorkloadKey
	hasPrevItem := false
	hasPrevWorkload := false
	printedWorkloadGroup := false
	printedHelmGroup := false

	for _, item := range page.Items {
		if item.Kind.IsHelm() {
			if hasPrevItem {
				elements = append(elements, CardElement{Tag: cardTagHR})
			}
			md := renderHelmChangeItemMarkdown(item)
			if mixedSections && !printedHelmGroup {
				md = "**⎈ Helm Release 变更**\n" + md
				printedHelmGroup = true
			}
			elements = append(elements, CardElement{
				Tag:     cardTagMarkdown,
				Content: md,
			})
			hasPrevItem = true
			hasPrevWorkload = false
			continue
		}

		sameWorkload := hasPrevWorkload && item.Workload.Key == lastWorkload
		if hasPrevItem && !sameWorkload {
			elements = append(elements, CardElement{Tag: cardTagHR})
		}
		md := renderChangeItemMarkdown(item, !sameWorkload)
		if mixedSections && !printedWorkloadGroup {
			heading := "**📦 工作负载镜像变更**\n"
			if hasScaleDown {
				heading = "**📦 工作负载变更**\n"
			}
			md = heading + md
			printedWorkloadGroup = true
		}
		elements = append(elements, CardElement{
			Tag:     cardTagMarkdown,
			Content: md,
		})
		lastWorkload = item.Workload.Key
		hasPrevItem = true
		hasPrevWorkload = item.Kind != model.ChangeScaledToZero
	}

	elements = append(elements, CardElement{Tag: cardTagHR})
	footer := fmt.Sprintf(
		"集群：`%s` · 时间：`%s` · 页码：`%d/%d` · Batch：`%s`",
		page.ClusterName,
		page.GeneratedAt.In(loc).Format("2006-01-02 15:04:05 MST"),
		max(1, page.PageIndex),
		max(1, page.TotalPages),
		page.BatchID,
	)
	if page.RetryCount > 0 {
		footer += fmt.Sprintf(" · 重试 #%d", page.RetryCount)
	}
	if page.HasMorePages {
		footer += formatChangeContinuationNotice(max(1, page.TotalPages), max(page.TotalPages, page.FullTotalPages))
	}
	elements = append(elements, CardElement{
		Tag:     cardTagMarkdown,
		Content: footer,
	})

	return CardV2{
		Schema: "2.0",
		Config: CardConfig{WideScreenMode: true},
		Header: CardHeader{
			Template: tmpl,
			Title:    PlainText{Tag: "plain_text", Content: title},
		},
		Body: CardBody{Elements: elements},
	}
}

func formatChangeContinuationNotice(roundPages, fullPages int) string {
	return fmt.Sprintf(
		"\n提示：当前批次共 %d 页，本轮最多发送 %d 页，其余变更将在下一轮继续发送。",
		fullPages,
		roundPages,
	)
}

func formatSummaryOmissionNotice(omittedCount, maxPages int) string {
	return fmt.Sprintf(
		"\n\n⚠️ 其余 **%d** 项超出 `maxSummaryPages=%d` 分页上限已省略，请执行 `kube-image-watch snapshot` 或请求 `/api/v1/snapshot` 查看完整清单。",
		omittedCount,
		maxPages,
	)
}

// BuildSummaryCards renders a ClusterSnapshot into at most maxPages CardV2 pages within the 18 KiB budget.
func BuildSummaryCards(snapshot model.ClusterSnapshot, timezone, titlePrefix string, maxPages int) ([]CardV2, error) {
	loc := format.LoadLocationOrUTC(timezone)
	if maxPages <= 0 {
		maxPages = 5
	}

	var sections []string
	if snapshot.SyncStatus == model.SyncStatusStale || len(snapshot.UnhealthyStreams) > 0 {
		sections = append(sections, fmt.Sprintf(
			"⚠️ **快照状态：`%s`**（API 可达：`%t`，异常资源流：`%d` 个）",
			snapshot.SyncStatus,
			snapshot.APIReachable,
			len(snapshot.UnhealthyStreams),
		))
	}
	if len(snapshot.Workloads) == 0 && len(snapshot.HelmReleases) == 0 {
		sections = append(sections, "当前未匹配到任何监控目标 Workload。")
	}
	mixedSummary := len(snapshot.Workloads) > 0 && len(snapshot.HelmReleases) > 0
	for i, w := range snapshot.Workloads {
		md := renderWorkloadSummaryMarkdown(w)
		if mixedSummary && i == 0 {
			md = "**📦 工作负载镜像总览**\n" + md
		}
		sections = append(sections, md)
	}
	for i, hr := range snapshot.HelmReleases {
		md := renderHelmSummaryMarkdown(hr)
		if mixedSummary && i == 0 {
			md = "**⎈ Helm Releases 总览**\n" + md
		}
		sections = append(sections, md)
	}

	omissionReserve := formatSummaryOmissionNotice(9999, max(999, maxPages))
	var pageChunks [][]string
	var cur []string

	for _, sec := range sections {
		cand := append(slices.Clone(cur), sec)
		card := buildSummaryCardFromSections(snapshot, loc, titlePrefix, 999, 999, cand, omissionReserve)
		sz, err := MarshalEnvelopeBytes(card, snapshot.GeneratedAt, placeholderSign, true)
		if err != nil {
			return nil, err
		}
		if len(sz) <= MaxPayloadBytes {
			cur = cand
			continue
		}
		if len(cur) > 0 {
			pageChunks = append(pageChunks, cur)
		}
		singleCard := buildSummaryCardFromSections(snapshot, loc, titlePrefix, 999, 999, []string{sec}, omissionReserve)
		singleBytes, err := MarshalEnvelopeBytes(singleCard, snapshot.GeneratedAt, placeholderSign, true)
		if err != nil {
			return nil, err
		}
		if len(singleBytes) > MaxPayloadBytes {
			sec = fitSummarySection(snapshot, loc, titlePrefix, sec, omissionReserve)
		}
		cur = []string{sec}
	}
	if len(cur) > 0 {
		pageChunks = append(pageChunks, cur)
	}

	omittedCount := 0
	if len(pageChunks) > maxPages {
		for _, dropped := range pageChunks[maxPages:] {
			omittedCount += len(dropped)
		}
		pageChunks = pageChunks[:maxPages]
	}

	totalPages := len(pageChunks)
	cards := make([]CardV2, 0, totalPages)
	for i, chunk := range pageChunks {
		extraFooter := ""
		if omittedCount > 0 && i == totalPages-1 {
			extraFooter = formatSummaryOmissionNotice(omittedCount, maxPages)
		}
		cards = append(cards, buildSummaryCardFromSections(snapshot, loc, titlePrefix, i+1, totalPages, chunk, extraFooter))
	}
	return cards, nil
}

func fitSummarySection(
	snapshot model.ClusterSnapshot,
	loc *time.Location,
	titlePrefix, sec, omissionReserve string,
) string {
	const suffix = "\n...(内容过长已精简，详见 CLI/HTTP snapshot)"
	for maxBytes := MaxPayloadBytes - 2048; maxBytes >= 512; maxBytes /= 2 {
		trimmed := truncateUTF8ToBytes(sec, maxBytes) + suffix
		card := buildSummaryCardFromSections(snapshot, loc, titlePrefix, 999, 999, []string{trimmed}, omissionReserve)
		if raw, err := MarshalEnvelopeBytes(card, snapshot.GeneratedAt, placeholderSign, true); err == nil && len(raw) <= MaxPayloadBytes {
			return trimmed
		}
	}
	return truncateUTF8ToBytes(sec, 256) + suffix
}

func buildSummaryCardFromSections(
	snapshot model.ClusterSnapshot,
	loc *time.Location,
	titlePrefix string,
	pageIdx, totalPages int,
	sections []string,
	extraNotice string,
) CardV2 {
	tmpl := cardTemplateBlue
	if snapshot.SyncStatus == model.SyncStatusStale {
		tmpl = cardTemplateOrange
	} else {
		for _, w := range snapshot.Workloads {
			if w.UpdatedReadyReplicas < w.TargetDesiredReplicas || w.TargetRevisionState == model.TargetRevisionPending {
				tmpl = cardTemplateOrange
				break
			}
		}
		if tmpl != cardTemplateOrange {
			for _, hr := range snapshot.HelmReleases {
				if hr.LatestStatus == model.HelmStatusFailed || hr.PendingRevision > 0 {
					tmpl = cardTemplateOrange
					break
				}
			}
		}
	}

	var title string
	switch {
	case len(snapshot.Workloads) > 0 && len(snapshot.HelmReleases) > 0:
		title = fmt.Sprintf("[%s] K8s 镜像与 Helm 版本总览", snapshot.ClusterName)
	case len(snapshot.HelmReleases) > 0:
		title = fmt.Sprintf("[%s] Helm Release 版本总览", snapshot.ClusterName)
	default:
		title = fmt.Sprintf("[%s] K8s 镜像版本总览", snapshot.ClusterName)
	}
	if totalPages > 1 {
		title = fmt.Sprintf("%s (%d/%d)", title, pageIdx, totalPages)
	}
	title = applyTitlePrefix(titlePrefix, title)

	elements := make([]CardElement, 0, len(sections)*2+2)
	for i, sec := range sections {
		if i > 0 {
			elements = append(elements, CardElement{Tag: cardTagHR})
		}
		elements = append(elements, CardElement{Tag: cardTagMarkdown, Content: sec})
	}
	footer := fmt.Sprintf(
		"集群：`%s` · 状态：`%s` · 时间：`%s` · 页码：`%d/%d`%s",
		snapshot.ClusterName,
		snapshot.SyncStatus,
		snapshot.GeneratedAt.In(loc).Format("2006-01-02 15:04:05 MST"),
		pageIdx,
		totalPages,
		extraNotice,
	)
	elements = append(elements,
		CardElement{Tag: cardTagHR},
		CardElement{Tag: cardTagMarkdown, Content: footer},
	)

	return CardV2{
		Schema: "2.0",
		Config: CardConfig{WideScreenMode: true},
		Header: CardHeader{
			Template: tmpl,
			Title:    PlainText{Tag: "plain_text", Content: title},
		},
		Body: CardBody{Elements: elements},
	}
}

// MarshalEnvelopeBytes serializes the full Feishu HTTP body, either using live HMAC signature or worst-case placeholders.
func MarshalEnvelopeBytes(card CardV2, now time.Time, secret string, usePlaceholder bool) ([]byte, error) {
	env := WebhookEnvelope{
		MsgType: "interactive",
		Card:    card,
	}
	if usePlaceholder {
		env.Timestamp = placeholderTimestamp
		env.Sign = placeholderSign
	} else if secret != "" {
		ts, sign := Sign(now.Unix(), secret)
		env.Timestamp = ts
		env.Sign = sign
	}
	return json.Marshal(env)
}

func measureChangePageBytes(page model.ChangePage, titlePrefix string) (int, error) {
	card := RenderChangeCard(page, titlePrefix)
	raw, err := MarshalEnvelopeBytes(card, page.GeneratedAt, placeholderSign, true)
	if err != nil {
		return 0, err
	}
	return len(raw), nil
}

func selectChangeTemplate(items []model.ChangeItem) string {
	if len(items) == 0 {
		return cardTemplateBlue
	}
	allAdded := true
	allRemoved := true
	hasOrange := false

	for _, it := range items {
		if it.Kind.IsHelm() {
			if it.Kind != model.ChangeHelmReleaseAdded {
				allAdded = false
			}
			if it.Kind != model.ChangeHelmReleaseRemoved {
				allRemoved = false
			}
			if it.Kind == model.ChangeHelmReleaseFailed || (it.Helm != nil && it.Helm.NewStatus == model.HelmStatusFailed) {
				hasOrange = true
			}
			continue
		}

		if it.Kind != model.ChangeWorkloadAdded {
			allAdded = false
		}
		if it.Kind != model.ChangeWorkloadRemoved {
			allRemoved = false
		}
		if it.Kind == model.ChangeScaledToZero || it.Kind == model.ChangeDigestUpdated || len(it.NewDigests) > 1 || len(it.RuntimeGroups) > 1 {
			hasOrange = true
		}
		if it.Kind != model.ChangeWorkloadRemoved && it.Workload.UpdatedReadyReplicas < it.Workload.TargetDesiredReplicas {
			hasOrange = true
		}
		for _, rg := range it.RuntimeGroups {
			if len(rg.WaitingReasons) > 0 {
				hasOrange = true
			}
		}
	}

	switch {
	case hasOrange:
		return cardTemplateOrange
	case allAdded:
		return cardTemplateGreen
	case allRemoved:
		return cardTemplateGrey
	default:
		return cardTemplateBlue
	}
}

func renderChangeItemMarkdown(item model.ChangeItem, includeWorkloadHeader bool) string {
	var b strings.Builder
	w := item.Workload
	title := w.Key.String()
	if w.DisplayName != "" {
		title = fmt.Sprintf("%s (`%s`)", w.DisplayName, w.Key.String())
	}

	if item.Kind == model.ChangeScaledToZero {
		fmt.Fprintf(&b, "**%s** 已缩容至 0，期望副本数 **`%d → 0`**", title, item.OldDesiredReplicas)
		if item.EarlierScaleDowns > 0 {
			fmt.Fprintf(&b, "（另有 %d 次更早的缩零）", item.EarlierScaleDowns)
		}
		if w.DesiredReplicas > 0 {
			fmt.Fprintf(&b, "，生成通知时期望副本数已恢复至 `%d`", w.DesiredReplicas)
		}
		return b.String()
	}
	if includeWorkloadHeader {
		if item.Kind == model.ChangeWorkloadRemoved {
			fmt.Fprintf(&b, "**%s** — `WorkloadRemoved`\n", title)
		} else {
			revText := "目标版本待确认"
			if w.TargetRevisionState == model.TargetRevisionResolved && w.TargetRevision != "" {
				revText = fmt.Sprintf("rev `%s`", w.TargetRevision)
			}
			fmt.Fprintf(
				&b,
				"**%s**（期望 `%d`，目标版本 Ready `%d/%d`，整体 Ready `%d/%d`，%s）",
				title,
				w.DesiredReplicas,
				w.UpdatedReadyReplicas,
				w.TargetDesiredReplicas,
				w.ReadyReplicas,
				w.DesiredReplicas,
				revText,
			)
			var metaParts []string
			if w.HelmRelease != "" {
				metaParts = append(metaParts, fmt.Sprintf("Helm: `%s`", w.HelmRelease))
			}
			if w.UpdatedByHint != "" {
				metaParts = append(metaParts, fmt.Sprintf("操作来源: `%s`", w.UpdatedByHint))
			}
			if len(metaParts) > 0 {
				fmt.Fprintf(&b, "\n%s", strings.Join(metaParts, " · "))
			}
			b.WriteString("\n")
		}
	}

	if item.Kind == model.ChangeWorkloadRemoved {
		for _, rc := range item.RemovedContainers {
			prefix := format.ContainerPrefix(rc.IsInit, false)
			fmt.Fprintf(&b, "- 容器 `%s%s`：移除前 `%s`\n", prefix, rc.Name, image.FormatDisplay(rc.SpecImage, rc.LastKnownDigests, false))
		}
		if item.OmittedRemovedContainers > 0 {
			fmt.Fprintf(&b, "- ...(其余 %d 个已移除容器已省略)\n", item.OmittedRemovedContainers)
		}
		return strings.TrimRight(b.String(), "\n")
	}

	if item.ContainerName == "" {
		fmt.Fprintf(&b, "- 变更类型：`%s`", item.Kind)
		return b.String()
	}

	ctrPrefix := format.ContainerPrefix(item.IsInit, item.IsSidecarInit)
	oldDisp, newDisp := image.FormatDiff(item.OldSpecImage, item.OldDigests, item.NewSpecImage, item.NewDigests)
	switch item.Kind {
	case model.ChangeWorkloadAdded, model.ChangeContainerAdded:
		fmt.Fprintf(&b, "- 容器 `%s%s` [`%s`]：`%s`\n", ctrPrefix, item.ContainerName, item.Kind, newDisp)
	case model.ChangeContainerRemoved:
		fmt.Fprintf(&b, "- 容器 `%s%s` [`%s`]：已移除（原 `%s`）\n", ctrPrefix, item.ContainerName, item.Kind, oldDisp)
	default:
		fmt.Fprintf(&b, "- 容器 `%s%s` [`%s`]：\n  `%s` → **`%s`**\n", ctrPrefix, item.ContainerName, item.Kind, oldDisp, newDisp)
	}

	for _, rg := range item.RuntimeGroups {
		b.WriteString("  - ")
		b.WriteString(format.RuntimeGroup(rg, item.IsInit && !item.IsSidecarInit, format.RuntimeGroupStyle{Markdown: true}))
		b.WriteString("\n")
	}
	return strings.TrimRight(b.String(), "\n")
}

func renderWorkloadSummaryMarkdown(w model.WorkloadSnapshot) string {
	var b strings.Builder
	title := w.Key.String()
	if w.DisplayName != "" {
		title = fmt.Sprintf("%s (`%s`)", w.DisplayName, w.Key.String())
	}
	revText := "目标版本待确认"
	if w.TargetRevisionState == model.TargetRevisionResolved && w.TargetRevision != "" {
		revText = fmt.Sprintf("rev `%s`", w.TargetRevision)
	}
	fmt.Fprintf(
		&b,
		"**%s**（期望 `%d`，目标 Ready `%d/%d`，整体 Ready `%d/%d`，%s）\n",
		title,
		w.DesiredReplicas,
		w.UpdatedReadyReplicas,
		w.TargetDesiredReplicas,
		w.ReadyReplicas,
		w.DesiredReplicas,
		revText,
	)
	for _, c := range w.Containers {
		prefix := format.ContainerPrefix(c.IsInit, c.IsSidecarInit)
		fmt.Fprintf(&b, "- `%s%s` 期望：`%s`\n", prefix, c.Name, image.FormatDisplay(c.SpecImage, c.TargetDigests, false))
		for _, rg := range c.RuntimeGroups {
			fmt.Fprintf(&b, "  - %s\n", format.RuntimeGroup(rg, c.IsInit && !c.IsSidecarInit, format.RuntimeGroupStyle{Markdown: true}))
		}
	}
	return strings.TrimRight(b.String(), "\n")
}

func formatChartVersion(chartName, chartVersion string) string {
	switch {
	case chartName != "" && chartVersion != "":
		return chartName + "-" + chartVersion
	case chartName != "":
		return chartName
	case chartVersion != "":
		return chartVersion
	default:
		return "unknown"
	}
}

func helmChangeLabel(item model.ChangeItem) string {
	if item.Helm != nil && item.Helm.Recovered {
		return "发布已恢复"
	}
	switch item.Kind {
	case model.ChangeHelmReleaseAdded:
		return "新增 Release"
	case model.ChangeHelmReleaseRemoved:
		return "已卸载"
	case model.ChangeHelmReleaseFailed:
		return "发布失败"
	case model.ChangeHelmChartUpdated:
		return "Chart 版本更新"
	case model.ChangeHelmRevisionUpdated:
		return "Revision 更新"
	default:
		return "版本变更"
	}
}

func renderHelmChangeItemMarkdown(item model.ChangeItem) string {
	if item.Helm == nil {
		return "- Helm Release 变更"
	}
	h := item.Helm
	heading := helmChangeLabel(item)
	title := fmt.Sprintf("`%s`", h.Key.String())
	if h.DisplayName != "" {
		title = fmt.Sprintf("%s (`%s`)", h.DisplayName, h.Key.String())
	}

	var b strings.Builder
	switch item.Kind {
	case model.ChangeHelmReleaseAdded:
		fmt.Fprintf(&b, "**Helm Release · %s** · %s\n", title, heading)
		fmt.Fprintf(
			&b,
			"- 当前版本：**`%s (rev %d)`**（状态：`%s`",
			formatChartVersion(h.NewChartName, h.NewChartVersion),
			h.NewRevision,
			h.NewStatus,
		)
		if h.NewAppVersion != "" {
			fmt.Fprintf(&b, "，AppVersion：`%s`", h.NewAppVersion)
		}
		b.WriteString("）\n")
		if h.Description != "" {
			fmt.Fprintf(&b, "- 说明：`%s`\n", h.Description)
		}

	case model.ChangeHelmReleaseRemoved:
		fmt.Fprintf(&b, "**Helm Release · %s** · %s\n", title, heading)
		fmt.Fprintf(
			&b,
			"- 卸载前版本：`%s (rev %d)`",
			formatChartVersion(h.OldChartName, h.OldChartVersion),
			h.OldRevision,
		)
		if h.OldAppVersion != "" {
			fmt.Fprintf(&b, "（AppVersion：`%s`）", h.OldAppVersion)
		}

	case model.ChangeHelmReleaseFailed:
		fmt.Fprintf(&b, "**Helm Release · %s** · ⚠️ %s\n", title, heading)
		fmt.Fprintf(
			&b,
			"- 失败尝试：**`%s (rev %d, status=%s)`**",
			formatChartVersion(h.NewChartName, h.NewChartVersion),
			h.NewRevision,
			h.NewStatus,
		)
		if h.NewAppVersion != "" {
			fmt.Fprintf(&b, "（AppVersion：`%s`）", h.NewAppVersion)
		}
		b.WriteString("\n")
		if h.DeployedRevision > 0 {
			fmt.Fprintf(
				&b,
				"- 当前生效版本：`%s (rev %d, status=deployed)`",
				formatChartVersion(h.DeployedChartName, h.DeployedChartVersion),
				h.DeployedRevision,
			)
			if h.DeployedAppVersion != "" {
				fmt.Fprintf(&b, "（AppVersion：`%s`）", h.DeployedAppVersion)
			}
			b.WriteString("\n")
		} else {
			b.WriteString("- 当前生效版本：无已成功部署版本\n")
		}
		if h.Description != "" {
			fmt.Fprintf(&b, "- 失败说明：`%s`\n", h.Description)
		}

	default:
		fmt.Fprintf(&b, "**Helm Release · %s** · %s\n", title, heading)
		oldRef := "<无>"
		if h.OldRevision > 0 || h.OldChartName != "" || h.OldChartVersion != "" {
			oldRef = fmt.Sprintf("%s (rev %d)", formatChartVersion(h.OldChartName, h.OldChartVersion), h.OldRevision)
		}
		newRef := fmt.Sprintf("%s (rev %d)", formatChartVersion(h.NewChartName, h.NewChartVersion), h.NewRevision)
		fmt.Fprintf(&b, "- 版本变更：`%s` → **`%s`**（状态：`%s`", oldRef, newRef, h.NewStatus)
		switch {
		case h.OldAppVersion != "" && h.NewAppVersion != "" && h.OldAppVersion != h.NewAppVersion:
			fmt.Fprintf(&b, "，AppVersion：`%s` → `%s`", h.OldAppVersion, h.NewAppVersion)
		case h.NewAppVersion != "":
			fmt.Fprintf(&b, "，AppVersion：`%s`", h.NewAppVersion)
		}
		b.WriteString("）\n")
		if h.Description != "" {
			fmt.Fprintf(&b, "- 说明：`%s`\n", h.Description)
		}
	}

	return strings.TrimRight(b.String(), "\n")
}

func renderHelmSummaryMarkdown(hr model.HelmReleaseSnapshot) string {
	title := hr.Key.String()
	if hr.DisplayName != "" {
		title = fmt.Sprintf("%s (`%s`)", hr.DisplayName, hr.Key.String())
	}

	var b strings.Builder
	if hr.LatestRevision == 0 && hr.PendingRevision > 0 {
		fmt.Fprintf(&b, "**Helm · %s**（进行中：`rev %d %s`）", title, hr.PendingRevision, hr.PendingStatus)
		return b.String()
	}

	chartStr := formatChartVersion(hr.LatestChartName, hr.LatestChartVersion)
	fmt.Fprintf(&b, "**Helm · %s**（最新：`rev %d · %s`）\n", title, hr.LatestRevision, hr.LatestStatus)
	fmt.Fprintf(&b, "- Chart：`%s`", chartStr)
	if hr.LatestAppVersion != "" {
		fmt.Fprintf(&b, " · AppVersion：`%s`", hr.LatestAppVersion)
	}
	b.WriteString("\n")
	if hr.LatestStatus == "failed" {
		if hr.DeployedRevision > 0 {
			fmt.Fprintf(
				&b,
				"- 当前生效版本：`%s (rev %d, deployed)`",
				formatChartVersion(hr.DeployedChartName, hr.DeployedChartVersion),
				hr.DeployedRevision,
			)
			if hr.DeployedAppVersion != "" {
				fmt.Fprintf(&b, " · AppVersion：`%s`", hr.DeployedAppVersion)
			}
			b.WriteString("\n")
		} else {
			b.WriteString("- 当前生效版本：无已成功部署版本\n")
		}
	}
	if hr.PendingRevision > 0 {
		fmt.Fprintf(&b, "- 进行中操作：`rev %d (%s)`\n", hr.PendingRevision, hr.PendingStatus)
	}
	if hr.LatestDescription != "" {
		fmt.Fprintf(&b, "- 说明：`%s`\n", hr.LatestDescription)
	}
	return strings.TrimRight(b.String(), "\n")
}

func applyTitlePrefix(prefix, title string) string {
	p := strings.TrimSpace(prefix)
	if p == "" {
		return title
	}
	return p + " " + title
}

func truncateUTF8ToBytes(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && (s[cut]&0xC0) == 0x80 {
		cut--
	}
	return s[:cut]
}
