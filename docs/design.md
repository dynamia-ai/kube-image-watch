# kube-image-watch 设计方案

## 背景与目标

在多人共用的 GPU Kubernetes 测试或生产集群（例如 `gpu-staging`，运行 Kubernetes v1.36+ / containerd 2.x）中，测试窗口紧张，成员会交替通过 `helmfile`、`helm upgrade`、`kubectl patch`、`kubectl set image`、`kubectl rollout restart` 更新各组件镜像。缺少即时的镜像变更播报与真实运行版本视角时，测试前极易误判集群正在运行的版本。

`kube-image-watch` 是一个轻量、只读的 Go 服务，目标如下：

- 监听指定集群中配置的目标 Workload（`Deployment`、`DaemonSet`、`StatefulSet`）及其指定容器的镜像变更，并支持可选监听指定命名空间的 Helm Release（Chart 版本与 Revision）变更。
- 同时支持集群外（指定 `kubeconfig` 与 `context`，例如 `gpu-staging`）和集群内（`InCluster` ServiceAccount）两种运行模式；允许单独监控镜像、单独监控 Helm Release 或同时监控两者。
- 快照同时表达 **Workload 期望声明的镜像** 与 **所属活跃 Pod 的实际运行分布**（含旧版本与分区更新中的副本），以及 **Helm Release 最新收敛版本与当前生效 `deployed` 版本**，避免在发布未完成、镜像拉取失败或 `helm upgrade` 失败时误导测试人员。
- 服务监控 Workload 的镜像引用、同 Tag 目标 revision 的运行态摘要和 Helm Release 的 Chart、Revision 与失败状态。已监控的 Deployment 或 StatefulSet 期望副本数从正数降至 0 时，默认发出告警。普通扩缩容、同摘要 Pod 重启、Helm `pending-*` 暂态和历史 revision 自动清理保持静默。
- 同一去抖窗口内观测到的缩容至 0 事件与其他净变更（例如一次 `helm upgrade` 同时更新 Chart 版本与容器镜像）自动合并为同一批次发送，通过飞书自定义机器人发送 Card JSON 2.0 卡片（支持 HMAC-SHA256 加签、20 KB 载荷上限控制与按变更项分页）。
- 提供当前监控服务镜像与 Helm Release 版本总览能力（CLI `snapshot`、只读 HTTP 接口、可选启动或每日定时总览）。

### 非目标与边界

- 不轮询外部容器镜像仓库（Registry），也不自动修改集群镜像。关注的是“集群内实际部署和正在运行的版本”，而非“镜像仓库是否推送了新镜像”。
- 全程仅需 Kubernetes 只读权限（`get`、`list`、`watch`）。集群外运行只需只读 kubeconfig 凭据；集群内运行需部署监控进程，并在目标命名空间授予只读权限。
- 不替代审计日志或人员身份系统。Workload 的 `managedFields` 仅记录操作工具名（如 `helm`、`kubectl-patch`），只能作为操作来源线索，不推断飞书用户身份。
- 不跟踪无控制器属主的临时调试 Pod（例如集群中常见的 `*-preview` 独立 Pod）。
- 单进程监控单个目标集群；多集群可通过运行多个实例解决，内部保持按集群边界隔离的抽象，便于后续扩展。

## 开源方案调研与选型

在决定自研前，对市面上常见的 Kubernetes 镜像与变更通知开源工具进行了评估：

| 开源项目 | 核心定位 | 镜像与 Pod 监控能力 | 飞书/Lark 支持 | 无法直接满足当前场景的原因 |
|---|---|---|---|---|
| **Kubewatch** (`robusta-dev/kubewatch`) | 轻量 K8s 资源变更事件转发器 | 支持监听 Deployment、DaemonSet、StatefulSet 及 Pod 的增删改事件 | 源码内置 `lark` handler（纯文本消息，无 Card 2.0 与加签分页） | 无状态事件转发器，不建立 Workload ↔ RS/ControllerRevision ↔ Pod 属主图谱，不维护运行态 `imageID` digest 基线，不区分发布失败时旧 Pod 仍在运行的分布，也无版本总览查询与可靠去抖投递 |
| **Robusta** (`robusta-dev/robusta`) | K8s 运维自动化与告警平台 | Playbook 可按 Deployment YAML diff 过滤字段 | 需自定义 Webhook Sink 适配飞书卡片与加签 | 整体偏重（Python runner 与多组件），核心侧重告警编排而非运行态 `imageID` 摘要追踪与版本分布快照 |
| **kube-deployments-notifier** (`bpineau/kube-deployments-notifier`) | 轻量 Deployment 变更通知器 | 仅支持 `Deployment` | 仅固定结构通用 Webhook | 不支持 `DaemonSet`（如 `gpu-device-plugin`、`node-exporter`）与 `StatefulSet`，不追踪运行态 `imageID` 摘要，无版本总览 |
| **kubernetes-event-exporter** (`resmoio/kubernetes-event-exporter`) | K8s Event 路由转发器 | 监听 `Pulled`、`Created` 等瞬时 Event | 支持通用 Webhook 模板，无内置飞书动态加签 | Event 为瞬时日志流，无法做“旧版本 → 新版本”状态比对；Pod 普通重启或节点驱逐会重复触发 `Pulled`，也无法给出全量版本总览 |
| **Botkube** (`kubeshop/botkube`) | K8s ChatOps 交互机器人 | 通用资源/事件通知 | 官方未原生支持飞书群自定义机器人 | 面向 Slack / Teams / Discord ChatOps，非镜像版本追踪专用 |
| **Diun** (`crazy-max/diun`) / **WUD** (`getwud/wud`) / **Keel** (`keel-hq/keel`) / **version-checker** (`jetstack/version-checker`) | Registry 侧新镜像检测 / 自动更新 | 轮询镜像仓库判断 tag/digest 是否有更新 | 无原生飞书卡片与加签（`version-checker` 仅暴露 Prometheus 指标） | 关注方向相反：检测的是“仓库是否有新镜像”，而共享测试集群经常切 PR 镜像、回滚或局部 patch，需要监控集群内实际运行版本 |
| **Argo CD Notifications** (`argoproj/argo-cd`) | GitOps CD 同步通知 | 随 Argo CD sync 状态触发 | 需配通用 Webhook 模板，无内置动态加签 | 强依赖全量 Argo CD 纳管；共享测试集群常见 `helm upgrade` + 手工 `kubectl patch/rollout` 混合操作，临时测试变更绕过 GitOps |
| **Flux Notification Controller** (`fluxcd/notification-controller`) | Flux GitOps 事件通知器 | 随 Flux 调谐事件触发 | 内置原生 `lark` 卡片 provider | 强依赖 Flux GitOps 链路，无法感知绕过 GitOps 的 `helm upgrade` 或 `kubectl patch`，也不追踪运行态 Pod 分布 |
| **kube-state-metrics + Alertmanager + `prometheus-webhook-feishu`** | 指标告警转发 | `kube_pod_container_info` 暴露 image/image_id 标签 | 借助接收器可发飞书 | PromQL 不擅长表达字符串标签 A → B 的一次性事件通知，滚动更新期易重复告警/恢复，难以表达前后对比与运行分布，且强耦合集群内监控栈 |
| **KubeDoor** (`CassInfra/KubeDoor`) | K8s 微服务管控平台 | 含事件与管控变更通知 | 支持飞书 | 重型管控平台（含准入控制与控制台），改动与运维负担远超需求 |

### 扩展 Kubewatch 与独立小型 Go 服务的取舍

在所有开源项目中，**Kubewatch** 是技术栈（Go + `client-go`）和形态最接近的候选项。但如果基于 Kubewatch 二次扩展，仍需自行开发并长期维护以下核心能力：

1. **跨资源属主与运行分布模型**：将 Deployment/DaemonSet/StatefulSet 与 ReplicaSet、ControllerRevision、Pod 按控制器 UID 和模板关联，汇总期望镜像与实际运行分布（Kubewatch 仅对单资源独立发射事件）。
2. **有状态基线与摘要状态机**：区分 Spec 变更、同 Tag 摘要变更、首摘要静默锁存、混跑安全收敛与同名重建 UID 切换（Kubewatch 无状态基线）。
3. **非阻塞可靠投递与飞书边界控制**：去抖聚合、按容器切页与按页提交、20 KB 请求体计量、双窗口限流预算与错误分类（Kubewatch 仅同步发送文本消息）。
4. **当前版本总览查询面**：CLI `snapshot`、只读 HTTP `/api/v1/snapshot`（含逐资源流新鲜度状态）以及定时总览。
5. **按命名空间最小权限与持久化防误报**：分命名空间 Informer、集群身份校验与单写者文件锁。

相比之下，Kubewatch 仅能复用少量 Informer 初始化样板代码，却引入多余的 handler 体系、旧配置模型和上游合并负担。飞书适配只是选型理由的一部分，真正决定自研的是上述有状态建模与运行视角需求。采用 Go（复用上游 `k8s.io/client-go v0.36`）实现一个边界清晰的独立轻量服务，可维护性与可控性均更优。

## 目标集群现状与关键约束

针对典型 GPU 共享集群的实际负载形态，设计必须正面处理以下约束：

- **三类 Workload 并存**：核心组件横跨 `Deployment`（如 `gpu-scheduler`、`resource-controller`、`model-api`、`web-ui`、`billing-api`）、`DaemonSet`（如 `gpu-device-plugin`、`gpu-agent`）与 `StatefulSet`（如 `postgresql`）。
- **多容器 Pod 普遍存在**：如 `gpu-scheduler` 含 `kube-scheduler` + `scheduler-extender`，`gpu-device-plugin` 含 `device-plugin` + `device-monitor`，`web-ui` 含前后端双容器。需支持按容器白名单/黑名单过滤。
- **三类镜像引用形态并存**：
  - Tag + 固定摘要：`registry.example.com/platform/gpu-scheduler:v1.2.0-rc1@sha256:aaaa1111...`
  - 可变 Tag：`registry.example.com/app/model-api:latest`、`registry.example.com/platform/gpu-agent:v0.3.0-dev`
  - 分支/提交 Tag：`registry.example.com/app/web-ui:feat-metrics-a1b2c3d`
- **containerd 运行态字段差异**：实测中 Spec 固定 `@sha256:...` 时，Pod `status.containerStatuses[].image` 可能上报为裸 `sha256:...`（丢失可读 tag），而 `status.containerStatuses[].imageID` 才包含规范仓库摘要（`repo@sha256:...`）。因此可读镜像引用以 Workload / Pod 的 `spec` 声明为准，运行态摘要必须从 `status.(init)containerStatuses[].imageID` 提取。
- **同命名空间存在独立调试 Pod**：例如 `app-system` 中存在无控制器属主的 `model-api-preview`（与 `Deployment/model-api` 同为 `:latest` 但摘要不同）。必须严格沿控制器 `ownerReferences` 链归属 Pod，禁止用 Label Selector 反查。
- **发布未完成或失败时新旧版本共存**：滚动更新拉取失败（`ImagePullBackOff`）或 StatefulSet 分区更新（`partition > 0`）期间，旧版本 Pod 仍处于 Ready 并对外提供服务。快照必须同时呈现期望版本与全部所属活跃 Pod 的实际运行分布。

## 总体架构与模块划分

服务采用单向数据流与异步投递解耦设计。状态协调循环绝不阻塞在网络 I/O 上，确保飞书故障期间快照观测与只读查询持续保持最新：

```text
Kubernetes API (kubeconfig context / InCluster)
  │  Per-Namespace Instrumented Informers + Periodic API Reachability Probe
  │  (Deployment, DaemonSet, StatefulSet, ReplicaSet, ControllerRevision, Pod)
  ▼
internal/kube (Watcher & SnapshotBuilder)
  │  按控制器 UID + 模板匹配归属目标 revision 与全部所属活跃 Pod 运行分布
  │  独立跟踪 API 可达性与每个必需 (namespace, resource) Watch 流健康状态
  ▼
internal/tracker (Single-Goroutine State Coordinator)
  │  1. 启动屏障：等待全部必需缓存同步 → 构建全量初始快照 → 恢复或静默建基线
  │  2. 更新 observed 快照（含运行分布）
  │  3. 按容器计算 notified -> observed 目标变更，执行静默首摘要锁存与安全子集收敛
  │  4. 去抖聚合 (debounce + maxWait) 生成不可变 ChangeBatch（按变更项切页，每页含独立 CommitPlan）
  │  5. 区分送达结果未知与确定未送达，仅提交成功页对应的基线和缩容事件
  ├──────────────────────────────────┐
  ▼ (异步单通道后台投递，不阻塞状态循环)    ▼
internal/notify                     internal/state
  ├─ feishu (Card 2.0 + HMAC +       ├─ JSON Atomic FileStore + Flock (可选)
  │          20KB 分页 + 双窗口限流)   └─ ReadOnly / Noop Store (纯内存 / dry-run)
  └─ stdout (Dry-Run / 本地调试)
  ▲
internal/server (可选只读 HTTP，默认 127.0.0.1:8080)
  └─ /healthz, /readyz, /api/v1/snapshot
```

### 目录与包职责

```text
kube-image-watch/
├── cmd/kube-image-watch/main.go          # CLI 入口 (watch / snapshot / validate / version)
├── internal/
│   ├── config/                           # YAML 配置加载、环境变量解析、默认值与分模式校验
│   ├── model/                            # 可直接 JSON 序列化的领域模型与持久化结构
│   ├── image/                            # 镜像引用解析、imageID 摘要提取、可读 diff 精简展示
│   ├── matcher/                          # TargetRule 规则匹配与容器过滤 (First-Match-Wins)
│   ├── kube/                             # K8s client、带流健康观测的分命名空间 Informer、属主与分布快照构建
│   ├── tracker/                          # 启动屏障、状态协调器、按容器基线提交、去抖与单层重试调度
│   ├── state/                            # 基线持久化接口、集群身份校验、原子写入与文件锁
│   ├── notify/
│   │   ├── notifier.go                   # Notifier 接口、三类投递结果（含送达不确定标记）与按页汇报模型
│   │   ├── feishu/                       # 飞书 Webhook v2 单次发送客户端、HMAC 加签、双窗口限流、Card 2.0 与 20KB 分页
│   │   └── stdout/                       # 本地调试 / dry-run 输出器
│   ├── server/                           # 轻量只读 HTTP 服务 (/healthz, /readyz, /api/v1/snapshot)
│   └── app/                              # 生命周期装配、信号优雅退出、启动/定时总览调度
├── charts/kube-image-watch/              # 通用生产级 Helm Chart（自动按 targets 渲染最小只读 RBAC）
├── configs/example.yaml                  # 通用 YAML 配置示例
├── deploy/
│   ├── Dockerfile                        # 支持跨架构构建的最小非 root 镜像
│   └── k8s/manifests.yaml                # 静态 K8s 清单示例 (最小只读 RBAC + ConfigMap + Secret + Deployment)
├── docs/design.md
├── LICENSE
├── Makefile
├── .golangci.yml
└── README.md
```

### 关键扩展接口

```go
// Notifier 定义通知渠道边界。
// BuildChangePages 按渠道载荷上限将变更拆为不可变分页，最小单位为单条容器、生命周期、缩容至 0 或 Helm 变更。
// SendChangePage 每次仅执行单页单次发送，由 tracker 统一负责按页提交、限流结果处理与重试策略。
type Notifier interface {
    Name() string
    BuildChangePages(batch model.ChangeBatch, maxPages int) ([]model.ChangePage, bool, error)
    SendChangePage(ctx context.Context, page model.ChangePage) error
    SendSnapshot(ctx context.Context, snapshot model.ClusterSnapshot) error
}

// StateStore 定义基线持久化边界。
type StateStore interface {
    Load(ctx context.Context) (model.PersistedState, bool, error)
    Save(ctx context.Context, state model.PersistedState) error
    Close() error
}

// Clock 注入时间与定时器，保证 tracker 去抖、maxWait、重试退避逻辑可完全确定性测试。
type Clock interface {
    Now() time.Time
    NewTimer(d time.Duration) Timer
}
```

## 核心数据结构与序列化约束

为保证结构体可直接用于 HTTP `/api/v1/snapshot`、CLI `--format json` 和状态文件序列化，**所有对外和持久化结构体均不使用非字符串 Go `map` 键**，统一使用确定性排序的切片（Workload 按 `Namespace/Kind/Name` 排序，容器按 `IsInit/Name` 排序，运行分布组按 `IsTargetRevision(desc)/Revision/PodSpecImage/Digest` 排序）。内存索引仅在 `tracker` / `kube` 内部私有使用 `WorkloadKey` / `ContainerKey`。

### 运行快照模型（表达“期望声明 + 实际运行分布”）

```go
type WorkloadKind string

const (
    KindDeployment  WorkloadKind = "Deployment"
    KindDaemonSet   WorkloadKind = "DaemonSet"
    KindStatefulSet WorkloadKind = "StatefulSet"
)

type TargetRevisionState string

const (
    TargetRevisionResolved TargetRevisionState = "resolved" // 已定位到匹配当前 spec.template 的目标 revision
    TargetRevisionPending  TargetRevisionState = "pending"  // 控制器尚未生成目标 revision 或缓存尚未收敛
)

type WorkloadKey struct {
    Namespace string       `json:"namespace"`
    Kind      WorkloadKind `json:"kind"`
    Name      string       `json:"name"`
}

type ContainerKey struct {
    IsInit bool   `json:"isInit,omitempty"`
    Name   string `json:"name"`
}

// ContainerRuntimeGroup 表示沿完整属主链收集的、同一 (revision, podSpecImage, digest) 的活跃 Pod 分布。
type ContainerRuntimeGroup struct {
    Revision       string   `json:"revision,omitempty"`       // RS revision / controller-revision-hash
    IsTargetRev    bool     `json:"isTargetRevision"`         // 是否属于当前目标 revision
    PodSpecImage   string   `json:"podSpecImage"`             // Pod 实际 spec 中声明的镜像
    Digest         string   `json:"digest,omitempty"`         // 从 imageID 提取的 sha256，拉取未完成时为空
    TotalPods      int32    `json:"totalPods"`                // 该组非终止 Pod 总数
    RunningPods    int32    `json:"runningPods"`              // 普通容器/sidecar 处于 Running 态的数量
    ReadyPods      int32    `json:"readyPods"`                // 普通容器/sidecar Ready=true 的数量
    CompletedPods  int32    `json:"completedPods,omitempty"`  // 非 sidecar init 容器已成功退出 (ExitCode=0) 的数量
    WaitingReasons []string `json:"waitingReasons,omitempty"` // 如 ImagePullBackOff, ErrImagePull, CrashLoopBackOff
}

type ContainerImageState struct {
    Name                     string                  `json:"name"`
    IsInit                   bool                    `json:"isInit,omitempty"`
    IsSidecarInit            bool                    `json:"isSidecarInit,omitempty"` // initContainer 且 RestartPolicy=Always
    SpecImage                string                  `json:"specImage"`               // Workload spec.template 期望镜像
    SpecDigest               string                  `json:"specDigest,omitempty"`    // SpecImage 内嵌 @sha256:...（如有）
    TargetRevState           TargetRevisionState     `json:"targetRevisionState"`
    TargetDigests            []string                `json:"targetDigests,omitempty"` // 仅目标 revision 活跃 Pod 上报的去重排序摘要
    TargetTotalPods          int32                   `json:"targetTotalPods"`         // 目标 revision 中所属活跃 Pod 数
    TargetDigestObservedPods int32                   `json:"targetDigestObservedPods"`// 目标 revision 中已取得非空 imageID 的 Pod 数
    TargetReadyPods          int32                   `json:"targetReadyPods"`         // 目标 revision 中该容器 Ready 数（普通 init 为 0）
    TargetCompletedPods      int32                   `json:"targetCompletedPods,omitempty"`
    RuntimeGroups            []ContainerRuntimeGroup `json:"runtimeGroups,omitempty"` // 全部所属活跃 Pod 的实际运行分布
}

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
    TargetDesiredReplicas int32                 `json:"targetDesiredReplicas"` // 目标 revision 期望副本数（STS 扣除 partition）
    ReadyReplicas         int32                 `json:"readyReplicas"`         // Workload 整体就绪副本（可能含旧版本）
    UpdatedReplicas       int32                 `json:"updatedReplicas"`       // 目标 revision 已创建副本数
    UpdatedReadyReplicas  int32                 `json:"updatedReadyReplicas"`  // 目标 revision 实际就绪副本数（按所属目标 Pod 计算）
    ObservedAt            time.Time             `json:"observedAt"`
    Containers            []ContainerImageState `json:"containers"`            // 按 (IsInit, Name) 稳定排序
}
```

### 集群快照与逐流新鲜度模型

```go
type SyncStatus string

const (
    SyncStatusSyncing SyncStatus = "syncing"
    SyncStatusSynced  SyncStatus = "synced"
    SyncStatusStale   SyncStatus = "stale"
)

type StreamHealth struct {
    Namespace    string    `json:"namespace"`
    Resource     string    `json:"resource"` // deployments | daemonsets | statefulsets | replicasets | controllerrevisions | pods | secrets
    Healthy      bool      `json:"healthy"`
    FailingSince time.Time `json:"failingSince,omitempty"`
    LastError    string    `json:"lastError,omitempty"`
}

type NotifierHealth struct {
    State          string    `json:"state"`                    // ok | retrying | config_error | disabled
    LastSuccessAt  time.Time `json:"lastSuccessAt,omitempty"`
    LastError      string    `json:"lastError,omitempty"`
    PendingChanges int       `json:"pendingChanges"`
    StateSaveError string    `json:"stateSaveError,omitempty"` // 磁盘落盘异常时可见告警
}

type HelmReleaseKey struct {
    Namespace string `json:"namespace"`
    Name      string `json:"name"`
}

type HelmReleaseSnapshot struct {
    Key                  HelmReleaseKey `json:"key"`
    DisplayName          string         `json:"displayName,omitempty"`
    LatestRevision       int            `json:"latestRevision"`
    LatestStatus         string         `json:"latestStatus"`
    LatestChartName      string         `json:"latestChartName"`
    LatestChartVersion   string         `json:"latestChartVersion"`
    LatestAppVersion     string         `json:"latestAppVersion,omitempty"`
    LatestDescription    string         `json:"latestDescription,omitempty"`
    LatestUpdatedAt      time.Time      `json:"latestUpdatedAt,omitempty,omitzero"`
    DeployedRevision     int            `json:"deployedRevision,omitempty"`
    DeployedChartName    string         `json:"deployedChartName,omitempty"`
    DeployedChartVersion string         `json:"deployedChartVersion,omitempty"`
    DeployedAppVersion   string         `json:"deployedAppVersion,omitempty"`
    DeployedUpdatedAt    time.Time      `json:"deployedUpdatedAt,omitempty,omitzero"`
    PendingRevision      int            `json:"pendingRevision,omitempty"`
    PendingStatus        string         `json:"pendingStatus,omitempty"`
    ObservedAt           time.Time      `json:"observedAt"`
}

type ClusterSnapshot struct {
    ClusterName       string                `json:"clusterName"`
    SyncStatus        SyncStatus            `json:"syncStatus"`
    APIReachable      bool                  `json:"apiReachable"`
    LastAPIProbeAt    time.Time             `json:"lastAPIProbeAt"`
    LastAPIProbeError string                `json:"lastAPIProbeError,omitempty"`
    UnhealthyStreams  []StreamHealth        `json:"unhealthyStreams,omitempty"` // 仅列出当前异常的必需资源流
    GeneratedAt       time.Time             `json:"generatedAt"`
    NotifierHealth    NotifierHealth        `json:"notifierHealth"`
    Workloads         []WorkloadSnapshot    `json:"workloads"`                  // 按 (Namespace, Kind, Name) 稳定排序
    HelmReleases      []HelmReleaseSnapshot `json:"helmReleases,omitempty"`     // 按 (Namespace, Name) 稳定排序
}
```

### 持久化基线模型（v1 Schema）

```go
const StateSchemaVersion = 1

type ClusterIdentity struct {
    Name          string `json:"name"`
    Context       string `json:"context,omitempty"`
    APIServer     string `json:"apiServer"`               // 规范化后的 rest.Config.Host
    KubeSystemUID string `json:"kubeSystemUID,omitempty"` // 权限允许时采集 kube-system Namespace UID 增强校验
}

type ContainerBaseline struct {
    Name                string   `json:"name"`
    IsInit              bool     `json:"isInit,omitempty"`
    SpecImage           string   `json:"specImage"`
    LastKnownDigests    []string `json:"lastKnownDigests,omitempty"`
    AwaitingFirstDigest bool     `json:"awaitingFirstDigest,omitempty"`
}

type WorkloadBaseline struct {
    DesiredReplicas int32               `json:"desiredReplicas,omitempty"`
    Key             WorkloadKey         `json:"key"`
    DisplayName     string              `json:"displayName,omitempty"`
    UID             string              `json:"uid"`
    Containers      []ContainerBaseline `json:"containers"` // 按 (IsInit, Name) 稳定排序
}

type ScaleToZero struct {
    Key              WorkloadKey `json:"key"`
    UID              string      `json:"uid"`
    Generation       int64       `json:"generation"`
    DisplayName      string      `json:"displayName,omitempty"`
    PreviousReplicas int32       `json:"previousReplicas"`
    EarlierCount     int         `json:"earlierCount,omitempty"`
}

type PersistedState struct {
    PendingScaleDowns  []ScaleToZero         `json:"pendingScaleDowns,omitempty"`
    SchemaVersion      int                   `json:"schemaVersion"`
    Cluster            ClusterIdentity       `json:"cluster"`
    TargetsFingerprint string                `json:"targetsFingerprint"` // 规范化 targets 与 helmTargets 配置的 SHA-256，用于识别规则变更
    UpdatedAt          time.Time             `json:"updatedAt"`
    Workloads          []WorkloadBaseline    `json:"workloads"`               // 按 (Namespace, Kind, Name) 稳定排序
    HelmReleases       []HelmReleaseBaseline `json:"helmReleases,omitempty"`  // 按 (Namespace, Name) 稳定排序
    HelmTargets        []HelmTargetSelection `json:"helmTargets"`
}
```

## 核心算法与状态机设计

### 目标匹配规则（`TargetRule`）

每条规则强制显式声明 `namespace`，从而按命名空间构建 Informer 并实现最小权限 Namespace Role。规则按配置顺序采用 **First-Match-Wins**，命中首条规则即确定该 Workload 的容器过滤与 `displayName`：

- `namespace`（必填）：精确命名空间名。
- `kinds`（可选）：默认 `[Deployment, DaemonSet, StatefulSet]`。
- `names`（可选）：精确 Workload 名称列表；为空表示匹配该命名空间下符合 `kinds` 与 `labelSelector` 的全部 Workload。
- `excludeNames`（可选）：精确排除列表。
- `labelSelector`（可选）：标准 Kubernetes Label Selector。
- `containers` / `excludeContainers`（可选）：容器白名单/黑名单。
- `includeInitContainers`（可选，默认 `false`）：是否纳入 `initContainers`。普通 init 容器（`RestartPolicy != Always`）完成后计入 `CompletedPods`（“已执行”），不计入 `Running/Ready`；原生 sidecar init 容器（`RestartPolicy == Always`）按常驻容器统计 `Running/Ready`。
- `displayName`（可选）：友好展示名；仅允许在 `len(names) == 1` 时配置。

### Helm Release 匹配规则、Secret 安全解码与双层状态机

配置 `helmTargets`（默认空切片 `[]`）后，服务在目标命名空间额外追踪 Helm v3/v4 Release 生命周期与版本演进，同样遵循 **First-Match-Wins**：

- **规则字段（`HelmTargetRule`）**：
  - `namespace`（必填）：精确命名空间名。`targets` 与 `helmTargets` 至少配置其一。
  - `releases` / `excludeReleases`（可选）：Release 白名单与排除列表；`releases` 为空表示匹配该命名空间下全部 Helm Release。
  - `displayName`（可选）：仅允许在 `len(releases) == 1` 时配置。
  - `notifyOn: chart`（默认）在生效的 Chart 名称或版本变化时发送 `HelmChartUpdated`。仅 `appVersion` 变化时更新快照，不发送 Chart 变更通知。`notifyOn: revision`还会在部署 revision 变化时发送 `HelmRevisionUpdated`。已告警的发布恢复部署时，两种设置都发送恢复通知。
  - `notifyFailed`（可选，默认 `true`）：当最新终态 revision 状态为 `failed` 且编号大于已确认失败 revision 时触发橙色警示 `HelmReleaseFailed`。
- **最小缓存与最小泄露边界**：
  - 若 `helmTargets` 为空，**不启动任何 `Secret` Informer**，也不注册 `secrets` 流健康检查。
  - 仅为出现在 `helmTargets` 中的命名空间启动 `Secret` Informer，在 `ListOptions` 中强制注入 `LabelSelector: "owner=helm"`，并在 Informer `SetTransform` 阶段剔除无关字段（非 `helm.sh/release.v1` 对象清空全部 `Data`）。
  - Informer 缓存保留 Helm Secret 的完整编码 `data["release"]` 字节，其中包含 `values` 和 `manifest`。解码经过 Base64，遇到 gzip 时最多解压 16 MiB。应用仅反序列化 Release 名、命名空间、revision、Chart 元数据、部署状态、时间和说明。快照、通知和持久化基线只使用这些元数据。部署说明经脱敏后最多保留 240 字符。
  - 每个 `helmTargets` 命名空间同步将 `(namespace, "secrets")` 注册至 `HealthMonitor`；缺少 `secrets` 只读权限时 `/readyz` 降级为 `503` 并在 `unhealthyStreams` 明确列出异常流。
- **暂态抑制与双层快照**：
  - 同一 Release 的多个历史 Secret 按 `version` 降序排列。`pending-install`、`pending-upgrade`、`pending-rollback`、`uninstalling` 仅写入 `PendingRevision` / `PendingStatus` 供快照展示，**不推进 `LatestRevision` 触发通知**，直至落定为 `deployed` 或 `failed`。
  - `LatestRevision` 取最高编号终态 revision（优先非 `superseded` 终态，仅含 `superseded` 时兜底取最高 `superseded`）；`DeployedRevision` 在当前安装的 revision 中取编号最高的 `deployed` revision。当最新升级尝试 `failed` 时，飞书卡片与 CLI/HTTP 快照会同时标出失败尝试版本与当前集群实际仍在生效的 `DeployedRevision`；Helm `--history-max` 清理旧 `superseded` Secret 不会改变两者，保持零误报。
  - 最新安装卸载后会从快照移除。使用 `helm uninstall --keep-history` 保留历史时，`uninstalled` revision 也触发卸载通知。同名重装使用独立的通知基线。
  - 5 类变更（`HelmReleaseAdded`、`HelmReleaseRemoved`、`HelmChartUpdated`、`HelmRevisionUpdated`、`HelmReleaseFailed`）统一纳入 `ChangeBatch`、`ChangePage` 与按页 `CommitPlan` 机制，同一去抖窗口内 `helm upgrade` 引起的 Chart 变更与 Workload 镜像变更自动合并入同一批次卡片。

### 跨资源属主归属与目标 Revision 判定

Informer 在多个资源（`Deployment`、`ReplicaSet`、`DaemonSet`、`ControllerRevision`、`StatefulSet`、`Pod`）之间没有跨资源快照一致性保证，事件可能以任意顺序到达。为保证无论事件到达顺序如何最终判断一致：

1. **反向索引与全链路重算触发**：
   - `kube.Watcher` 订阅全部 6 类资源的 `Add`、`Update`、`Delete` 事件，并在内存维护轻量的 `rsUID -> Deployment WorkloadKey` 反向索引，确保即使 ReplicaSet 先于 Pod 删除也能定位受影响的 Deployment。
   - 对 `Update(oldObj, newObj)` 同时解析旧属主与新属主，若 `ownerReferences` 变更则对双方 Workload 均触发重算；对 `Delete` 同样解析被删对象的属主触发重算。
   - 每次重算直接从各资源 Lister 重新构建受影响 Workload 的完整 `WorkloadSnapshot`。
2. **目标 Revision 模板比对（与上游 Kubernetes v1.36.1 语义一致）**：
   - **Deployment**：在同命名空间查找 `controller OwnerReference UID == deploy.UID` 的所有 `ReplicaSet`。参照上游 `deployment_util.EqualIgnoreHash` 逻辑，移除 `spec.template.metadata.labels["pod-template-hash"]` 后使用 `apiequality.Semantic.DeepEqual` 与 `deploy.Spec.Template` 比对（注意：`kubectl rollout restart` 会修改 `spec.template.metadata.annotations["kubectl.kubernetes.io/restartedAt"]`，因此同 tag `:latest` 重启时新旧模板明确不同）。若存在多个匹配 RS，严格参照上游 `FindNewReplicaSet` 按 `CreationTimestamp` 升序取**最早创建**的 RS（时间戳相同时按 `Name` 字典序决胜）；若尚无匹配 RS，标记 `TargetRevisionState = pending`。`TargetDesiredReplicas = desiredReplicas`。
   - **DaemonSet**：在同命名空间查找 `controller OwnerReference UID == ds.UID` 的所有 `ControllerRevision`。将 `cr.Data.Raw` 反序列化提取其中的 `spec.template`（剥离 `$patch` 标记与控制器注入的 `controller-revision-hash`、`pod-template-generation` 标签）与 `ds.Spec.Template` 做语义比对。匹配成功则直接读取该 `ControllerRevision` 的 `metadata.labels["controller-revision-hash"]`（缺失时回退至名称后缀）作为目标 revision；未找到匹配项时标记 `TargetRevisionState = pending`。`TargetDesiredReplicas = ds.Status.DesiredNumberScheduled`。
   - **StatefulSet**：仅当 `sts.Status.ObservedGeneration >= sts.Generation` 且 `sts.Status.UpdateRevision != ""` 时将 `sts.Status.UpdateRevision` 视为目标 revision（`resolved`）；否则标记 `TargetRevisionState = pending`（展示为“目标版本待确认”）。若 `sts.Spec.UpdateStrategy.RollingUpdate != nil && Partition != nil`，则 `TargetDesiredReplicas = max(0, desiredReplicas - *Partition)`，否则等于 `desiredReplicas`。
3. **完整属主链收集全部活跃 Pod（解决旧版本隐藏问题）**：
   - **Deployment**：收集属主为 `deploy.UID` 下**任意** `ReplicaSet` 的全部非终止 Pod（`DeletionTimestamp == nil`）；仅当 Pod 所属 RS 为已解析的目标 RS 时标记 `IsTargetRev = true`。
   - **DaemonSet**：收集 `controller OwnerReference UID == ds.UID` 的全部非终止 Pod；当目标 revision 已解析且 `pod.Labels["controller-revision-hash"] == targetHash` 时标记 `IsTargetRev = true`。
   - **StatefulSet**：收集 `controller OwnerReference UID == sts.UID` 的全部非终止 Pod；当目标 revision 已解析且 `pod.Labels["controller-revision-hash"] == sts.Status.UpdateRevision` 时标记 `IsTargetRev = true`。
   - **结果拆分为两层**：
     - `RuntimeGroups`：聚合**所有**所属活跃 Pod（包含旧 revision、分区保留副本与拉取失败的 Pending 目标副本），按 `(IsTargetRev, Revision, PodSpecImage, Digest)` 统计 `TotalPods`、`RunningPods`、`ReadyPods`、`CompletedPods` 和 `WaitingReasons`（例如 `ImagePullBackOff`、`ErrImagePull`、`CrashLoopBackOff`）。
     - `TargetDigests` 与采样计数：仅统计 `IsTargetRev == true` 的活跃 Pod，记录 `TargetTotalPods`、已取得非空规范化 `sha256:...`（优先提取 `imageID` 中 `@(sha256:[0-9a-f]{64})`，次选裸 `sha256:[0-9a-f]{64}`）的 `TargetDigestObservedPods` 与去重排序的 `TargetDigests`。当 `TargetRevisionState == pending` 时，`TargetDigests` 恒为空、`TargetTotalPods` 与 `TargetDigestObservedPods` 为 `0`。
4. **操作来源线索提取（`UpdatedByHint`）**：
   - 遍历 Workload `metadata.managedFields`，筛选 `Subresource == ""`、非 `kube-controller-manager` 且 `FieldsV1` 涉及 `f:spec` 的记录，取 `Time` 最新一条的 `Manager`（如 `helm`、`kubectl-patch`、`kubectl-rollout`）。

### 统一启动屏障（冷启动与持久化恢复）

服务启动遵循严格的四步屏障，确保无论冷启动还是从状态文件恢复都不会因缓存未齐导致误报删除或基线不一致：

1. **全量缓存同步屏障**：启动所有配置命名空间的 6 类 Informer，阻塞等待全部必需缓存完成初次 `WaitForCacheSync`。在此之前不计算任何变更、不触发任何通知，`/readyz` 返回 `503`。
2. **构建完整初始快照**：缓存全部就绪后，基于 Lister 一次性构建当前所有匹配规则 Workload 的完整初始 `observed` 快照。
3. **基线建立或恢复**：
   - **冷启动（未配置 `state.file` 或文件不存在）**：将全部初始 `observed` 静默写入 `notified` 作为基线，不触发变更通知。每个容器的初值为：`SpecImage = c.SpecImage`、`LastKnownDigests = c.TargetDigests`、**`AwaitingFirstDigest = (len(c.TargetDigests) == 0)`**（因此冷启动时正处于拉取中的容器，随后拉起首个摘要时静默锁存，不误报）。若配置了 `state.file` 且非 `--dry-run`，立即落盘该初始基线。
   - **持久化恢复（`state.file` 存在）**：校验 `schemaVersion == 1` 与 `ClusterIdentity`（不匹配则直接报错退出）。加载历史 `notified` 基线后：
     - 静默剔除不再匹配当前 `targets` 规则的旧 Workload，不报 `WorkloadRemoved`；
     - 若 `targetsFingerprint` 发生变化，对当前规则下新匹配到的未知 Workload 按冷启动规则静默建立基线（含 `AwaitingFirstDigest = (len(c.TargetDigests) == 0)`），不报 `WorkloadAdded`；
     - 恢复待发的 `pendingScaleDowns`。同一 UID 上次保存的 `desiredReplicas` 为正数、启动时为 0 时，也记一次缩容。旧版状态文件缺少副本数时，静默记录当前值。停机期间发生且已恢复的缩容无法从两次快照推断。
     - 随后将 `notified` 与步骤 2 构建的完整初始 `observed` 执行标准差异计算，通知仍可见的净差异（停机期间发生并回退的中间版本无法恢复）。
4. **开启实时监听与可选总览**：基线建立完成后，`/readyz` 转为就绪（当所有必需流健康时返回 `200`），开始消费实时 Informer 事件；若 `notifyOnStartup: true`，通过共享限流器异步发送一次当前版本总览卡片（与变更基线解耦）。

### 按容器状态基线、UID 重建与安全子集收敛规则

`tracker` 维护内存中的 `observed` 与 `notified`，全部状态读写由单个协调协程串行执行。

#### 缩容至 0 的判定

Informer 每次更新 `Deployment` 或 `StatefulSet` 时，比较新旧对象的 `spec.replicas`（缺省为 1）。两个对象须具有相同 UID，均匹配监控规则且均未进入删除流程。期望副本数从正数变为 0 即记录 `ScaledToZero`，与镜像、Helm 变更和 `notifyWorkloadLifecycle` 开关无关。首次观测即为 0、滚动升级时仅就绪数降为 0、DaemonSet 可调度节点数降为 0 均不触发此告警。

协调协程按 Workload 键、UID 和 `generation` 去重。即使缓存中的快照已显示恢复，更新回调中的新旧对象仍能证明发生过缩容。恢复后再次缩至 0 会产生新的事件。

#### 变更判定规则（逐 Workload、逐容器）

1. **Workload 生命周期**：
   - 规则下新出现 Workload：记录 `WorkloadAdded`（若 `notifyWorkloadLifecycle: true`）。
   - 规则下已追踪 Workload 从集群消失：记录 `WorkloadRemoved`（若 `notifyWorkloadLifecycle: true`）。
2. **同名 Workload UID 切换（删除重建，时机无关）**：
   - 当相同 `WorkloadKey` 观测到 `observed.UID != baseline.UID` 时，将 `baseline.UID` 更新为 `observed.UID` 并逐容器沿用既有基线做比较：
     - 若 `old.SpecImage != new.SpecImage` → 触发 **`SpecUpdated`**。
     - 若 `old.SpecImage == new.SpecImage` → **保留旧 UID 的 `LastKnownDigests` 与 `AwaitingFirstDigest` 不变**（若旧 UID 已知摘要 `[a]`，**绝不**因新 Pod 尚在拉取而清空 `[a]` 或把 `AwaitingFirstDigest` 置为 `true`）。因此无论首次观测到新 UID 时是直接看到 `[b]` 还是先看到 `[]` 再看到 `[b]`，两条路径结果完全一致：新摘要为 `[b]` 时恰好通知一次 `DigestUpdated(a -> b)`，新摘要仍为 `[a]` 时静默。
     - 新 UID 中新增或移除的容器按 `ContainerAdded` / `ContainerRemoved` 处理。
3. **容器变更判定与安全子集收敛**：
   - `old.SpecImage != new.SpecImage` → 触发 **`SpecUpdated`**。
   - `old.SpecImage == new.SpecImage` 时，检查 `new.TargetDigests`：
     - 若 `len(new.TargetDigests) == 0`（拉取中、重启中或缩容至 0），跳过 `DigestUpdated`，保留 `old.LastKnownDigests` 与 `old.AwaitingFirstDigest`。
     - 若 `old.AwaitingFirstDigest == true` 且 `len(new.TargetDigests) > 0`：**静默首摘要锁存**——直接设置 `old.LastKnownDigests = new.TargetDigests`、`old.AwaitingFirstDigest = false` 并触发落盘，**不发送通知**。
     - 若 `old.AwaitingFirstDigest == false` 且 `len(new.TargetDigests) > 0`：
       - **出现未在 `old.LastKnownDigests` 中的新摘要**（例如 `{a} -> {b}`、`{a} -> {a,b}`、`{a,b} -> {b,c}`）：触发 **`DigestUpdated`**。
       - **混跑纯子集收敛与完备性规则（统一防误报）**：定义采样完备判定 `isTargetDigestObservationComplete(w, c)`，仅当以下三个条件同时满足时为真：
         1. `w.TargetRevisionState == resolved`；
         2. `c.TargetTotalPods > 0` 且 `c.TargetDigestObservedPods == c.TargetTotalPods`（目标 revision 的每个活跃 Pod 均已取得非空 `imageID`，无正在拉取的替代副本）；
         3. `c.TargetTotalPods >= w.TargetDesiredReplicas`（不存在尚未重建补齐的缺失副本）。
         当 `new.TargetDigests` 是 `old.LastKnownDigests` 的非空真子集（例如 `{a,b} -> {b}`）时，**不触发变更通知**；并且**仅当 `isTargetDigestObservationComplete == true` 时**才静默将 `old.LastKnownDigests` 收窄为 `{b}` 并落盘。若采样不完整（例如双副本 `{a,b}` 中运行 `a` 的副本正处于重建/拉取空窗），推迟收窄、保持基线 `{a,b}` 不变，避免替代副本拉回 `a` 时产生虚假“新摘要”通知；当副本确实缩容至仅剩 1 个 `b` 且采样完整时，基线安全收窄为 `{b}`，后续再重新引入 `a` 仍可准确检出。
   - 容器增删（在匹配规则内）→ 触发 `ContainerAdded` / `ContainerRemoved`。

#### 按容器切页与按页部分提交

- 变更通知**以单条容器变更、Workload 生命周期项、缩容至 0 事件或 Helm 变更为最小切页单元**，按飞书 18 KiB 载荷上限打包为多页不可变 `ChangePage`（同一 Workload 多个容器优先同页，超长 Workload 自动跨页拆出，**绝不截断丢弃容器变更**）。每页附带仅覆盖该页可见条目的 **`CommitPlan`**（同时记录生成该条目时该容器的 `IsCompleteObservation` 标志）。
- 单轮 flush 最多连续发送 `maxChangePagesPerFlush` 页（默认 `5` 页）；超出页数的剩余变更保留未提交状态，在下一轮继续发送，确保每一条容器变更都能严格对应到一张成功投递的卡片页。
- 每页发送成功后，仅提交该页 `CommitPlan` 中的变更。
  - `ScaledToZero` 按 Workload 键、UID 和 `generation` 移除对应待发事件，容器和 Helm 基线各自独立提交。
  - 未出现在该页中的其他服务或同服务未变更容器的 `notified`（特别是 `LastKnownDigests` 与 `AwaitingFirstDigest`）**完全不动**。
  - `SpecUpdated` / `ContainerAdded` / `WorkloadAdded` 提交时写入新 `SpecImage` 与 `LastKnownDigests = sent.TargetDigests`，仅当 `len(sent.TargetDigests) == 0` 时置 `AwaitingFirstDigest = true`（Spec 已变化，旧 Spec 摘要不再适用）。
  - `DigestUpdated` 提交时遵循与静默收窄一致的**“采样完整才能移除旧摘要”统一不变式**：
    - 若 `sent.IsCompleteObservation == true`，写入 `LastKnownDigests = sent.TargetDigests`、`AwaitingFirstDigest = false`；
    - 若 `sent.IsCompleteObservation == false`（同 Spec 下部分副本缺样，例如双副本 `{a,b}` 中 `a` 副本重建缺样、`b` 副本变为 `c`，仅观测到 `{c}`），**仅并入新确认的摘要**：`LastKnownDigests = union(old.LastKnownDigests, sent.TargetDigests)`（得到 `{a,b,c}`），`AwaitingFirstDigest = false`。待缺失副本拉起并满足完整观测条件后，再由静默子集收敛规则自动收窄为实际集合（例如 `{a,c}`），避免因部分缺样发卡擦除 `a` 而在 `a` 拉起后重复播报 `a`。

#### 去抖聚合、单层重试与送达不确定性处理

- **去抖与最大等待**。出现净差异或待发缩容事件且当前无在途投递时，记录 `firstDirtyAt` 并重置 `debounceTimer`（默认 `10s`），最迟在 `firstDirtyAt + maxWait`（默认 `30s`）触发。到期重算净差异，并带上待发缩容事件。例如窗口内镜像从 `v1` 变为 `v2` 又回到 `v1` 时省略镜像变更，期望副本从 1 降至 0 又恢复到 3 时仍发送缩容告警。
- **异步后台投递（不阻塞状态循环）**：同一时刻最多 1 轮在途投递在后台 goroutine 顺序发页；投递期间协调协程持续处理 Informer 更新、刷新 `observed` 与服务 `/api/v1/snapshot`。每完成一页即回报协调协程做增量提交。
- **单层重试与四类投递结果**：
  - `feishu.Client.SendChangePage` 每次调用仅执行 **1 次 HTTP 请求**（通过共享双窗口限流器排队），内部不做退避循环，由 `tracker` 统一掌控重试（一次性 CLI 命令 `snapshot --notify` 在命令层对可重试错误最多重试 3 次）。
  - 发送结果分为四类：
    1. `Success`：立即提交该页 `CommitPlan` 并落盘。
    2. `ErrorRetryableUncertain`（**送达结果未知**：请求已发出后的网络超时、连接中断/EOF，以及所有无法证明业务拒收的 HTTP `5xx` 响应，包括 `500`/`502`/`503`/`504`）：飞书群**可能已收到该页卡片**。将该页锁定为不可变的 **`pendingUncertainPage`**（保留原 `BatchID`、`PageIndex` 与原 `CommitPlan`），按指数退避（`5s -> 15s -> 30s -> 60s -> 300s` 上限）重发**该不可变页**（页脚标 `重试 #N`，且每次 HTTP 尝试使用当前时间重新生成 `timestamp` 和 `sign`，避免长时间退避后重用已过期的签名），**不因退避期间集群回滚而丢弃该页**。**粘性保持规则**：一页一旦进入 `pendingUncertainPage`，即使后续重试遇到建连/DNS 失败或 `11232` 等 `ErrorRetryableDefinite` 错误，仍**必须继续保留**该不可变待确认页（因为首次请求仍可能已送达），仅在收到明确的 `Success`（提交基线）或 `ErrorPermanentConfig` 时退出。待该页确认送达并提交基线（如 `v2`）后，协调协程立刻基于最新 `observed`（如 `v1`）重算净差异，接着发出 `v2 -> v1` 回滚卡，确保飞书群最终收敛到真实运行版本而非停留在错误版本。
    3. `ErrorRetryableDefinite`（**确定未送达**：仅限于可明确证明飞书未入群的错误，即发出请求前的 DNS/TCP/TLS 建连失败、HTTP `429` 或飞书 JSON 业务限流码 `11232`）：若当前无 `pendingUncertainPage`，飞书确定未接收该页，按指数退避重试时基于最新 `notified -> observed` 重算净差异（若未变化则复用原 `BatchID` 并递增 `Attempt`，若已回滚至原基线且无待发缩容事件则自动取消）；若当前正在重试已锁定的 `pendingUncertainPage`，则遵守上述粘性规则继续保留该页重试。
    4. `ErrorPermanentConfig`（HTTP `4xx` 非 `429`、飞书配置/格式错误码 `19001`、`19021`、`19022`、`19024`、`9499`）：停止自动重试，输出 `ERROR` 日志并将 `NotifierHealth.State` 标记为 `config_error`（在 `/api/v1/snapshot` 可见），直到人工修复配置重启。
- **投递失败期间的重复缩容**。同一 Workload 键再次缩至 0 时，可合并的待发项保留最近一次变更，并累计更早的次数。已经排入本轮分页队列、正在发送或等待确认的条目独立保留。
- **交付语义与跨重启边界**：
  - 因飞书自定义机器人 Webhook 无幂等键，单进程运行期提供 **At-Least-Once** 投递语义，卡片页脚携带 `BatchID`（重试时带 `重试 #N`）供辨识。
  - **跨重启边界**。配置 `state.file` 后，v1 状态文件保存 Workload 和 Helm 基线、最近观测的期望副本数及待发缩容事件。`pendingUncertainPage` 和 `BatchID` 仅在内存中保留。若飞书收件后进程在提交落盘前崩溃，重启可能重复发送。若镜像已回滚至旧基线，重启时无法从快照识别此前发出的新版卡片，可通过 `notifyOnStartup` 或 `snapshot --notify` 对齐当前版本。
  - 若飞书发卡成功但本地 `state.file` 原子写入失败：内存中 `notified` 正常推进（避免常驻进程因磁盘故障持续刷屏），记录 `ERROR` 日志、在 `NotifierHealth.StateSaveError` 暴露故障，并在后续状态更新或后台周期刷盘时自动重存。

### 状态文件身份校验、规则变更与单写者策略

- **集群身份校验**：`state.file` 存在时，必须满足 `schemaVersion == 1`、`cluster.name` 一致、`cluster.apiServer`（规范化后的 `rest.Config.Host`）一致，且若双方均含 `kubeSystemUID` 则同样必须一致；任一不匹配立即报错退出，防止 `--context` 切错集群污染基线。
- **规则变更处理**：状态文件记录规范化 `targets` 配置的 SHA-256（`targetsFingerprint`）。旧状态中不再匹配当前规则的 Workload 静默移除；当 `targetsFingerprint` 变化时，新规则首次命中的未知 Workload 静默建基线，避免增配规则时刷屏。
- **`--dry-run` 状态隔离**：`watch --dry-run` 绝不写入 `state.file` 且不抢占正式实例文件锁；若 `state.file` 存在仅以只读方式加载以模拟 diff，确保正式实例尚未投递的通知不会被 dry-run 消费。
- **单写者策略**：启用 `state.file` 的正式 `watch` 实例在启动时对 `<state.file>.lock` 获取非阻塞排他文件锁（`flock`），冲突时立即失败退出；集群内挂载 PVC 时 Deployment 必须配置 `replicas: 1` 与 `strategy.type: Recreate`。

## 关键行为样例推演

### 样例一：单副本发布失败时的快照输出

场景：`app-system/Deployment/web-ui`（`replicas: 1`）从 `:v1` 更新到 `:v2-broken`。旧 RS（rev 9）的 Pod 保持 `1/1 Ready` 对外服务，新 RS（rev 10）的 Pod 陷入 `ImagePullBackOff` 未拉到镜像。

`/api/v1/snapshot` 中该 Workload 的输出如下（可直接 `json.Marshal`，不含结构体 map 键）：

```json
{
  "key": {
    "namespace": "app-system",
    "kind": "Deployment",
    "name": "web-ui"
  },
  "uid": "9a1c-...",
  "generation": 10,
  "targetRevision": "10",
  "targetRevisionState": "resolved",
  "updatedByHint": "kubectl-set",
  "desiredReplicas": 1,
  "targetDesiredReplicas": 1,
  "readyReplicas": 1,
  "updatedReplicas": 1,
  "updatedReadyReplicas": 0,
  "observedAt": "2026-11-28T09:10:05+08:00",
  "containers": [
    {
      "name": "web-ui",
      "specImage": "registry.example.com/public/example-org/web-ui:v2-broken",
      "targetRevisionState": "resolved",
      "targetTotalPods": 1,
      "targetDigestObservedPods": 0,
      "targetReadyPods": 0,
      "runtimeGroups": [
        {
          "revision": "10",
          "isTargetRevision": true,
          "podSpecImage": "registry.example.com/public/example-org/web-ui:v2-broken",
          "totalPods": 1,
          "runningPods": 0,
          "readyPods": 0,
          "waitingReasons": ["ImagePullBackOff"]
        },
        {
          "revision": "9",
          "isTargetRevision": false,
          "podSpecImage": "registry.example.com/public/example-org/web-ui:v1",
          "digest": "sha256:aaaa111122223333444455556666777788889999aaaabbbbccccddddeeeeffff",
          "totalPods": 1,
          "runningPods": 1,
          "readyPods": 1
        }
      ]
    }
  ]
}
```

CLI `snapshot` 与飞书卡片渲染效果：

> **app-system / Deployment / web-ui**（期望 1 副本，目标版本 Ready `0/1`，整体 Ready `1/1`）
> - 期望镜像：`example-org/web-ui:v2-broken`（rev 10，目标版本未就绪：`ImagePullBackOff`）
> - 当前实际运行：
>   - `[旧版本 rev 9]` `example-org/web-ui:v1 (aaaa11112222)` — **1 Ready / 1 Running**
>   - `[目标 rev 10]` `example-org/web-ui:v2-broken (未拉取)` — **0 Ready / 1 Pending (ImagePullBackOff)**

### 样例二：跨服务发送成功后的按容器基线演进

场景：服务 A（`model-api:latest`，UID `uA`）与服务 B（`gpu-scheduler:v0.1.0`，UID `uB`）均在监控范围内。

| 时刻 | 集群事件 | `observed` 关键字段 | 投递动作与 `CommitPlan` | `notified` 基线变化 |
|---|---|---|---|---|
| `t0` | 启动屏障同步完成，冷启动建基线 | A: `(:latest, target=[aaa])`<br>B: `(:v0.1.0, target=[111])` | 静默建基线 | A: `(Spec=:latest, Last=[aaa], Await=false)`<br>B: `(Spec=:v0.1.0, Last=[111], Await=false)` |
| `t1` | A 执行 `rollout restart`，新 Pod 拉取中暂无摘要 | A: `(:latest, target=[])`<br>B: `(:v0.1.0, target=[111])` | 无（同 Spec 空摘要不触发） | A **不变**：`Last=[aaa], Await=false`<br>B 不变 |
| `t2` | B 变更为 `:v0.2.0` 并拉取成功 `[222]`；去抖到期发卡成功 | A: `(:latest, target=[])`<br>B: `(:v0.2.0, target=[222])` | 发卡仅含 B；`CommitPlan` 仅含 `{B/scheduler-extender}` | A **完全不动**：仍为 `(Spec=:latest, Last=[aaa], Await=false)`<br>B 更新为 `(Spec=:v0.2.0, Last=[222], Await=false)` |
| `t3` | A 的新 Pod 拉取完成，上报新摘要 `[bbb]` | A: `(:latest, target=[bbb])`<br>B: `(:v0.2.0, target=[222])` | 比对 A：`Await=false` 且 `bbb ∉ [aaa]` → 触发 `DigestUpdated(aaa -> bbb)`；发卡成功后提交 `{A/model-api}` | A 更新为 `(Spec=:latest, Last=[bbb], Await=false)`<br>B 不变 |

## 配置模型与命令行设计

### 配置文件示例（YAML）

凭据通过显式 `*Env` 字段从环境变量读取，避免对整份 YAML 做通用 `$VAR` 展开引发误替换：

```yaml
cluster:
  name: gpu-staging                    # 必填；展示名，并参与状态文件身份校验
  kubeconfig: ""                       # 可选；为空时按 KUBECONFIG / ~/.kube/config / InCluster 顺序加载
  context: gpu-staging                 # 可选；显式指定 kubeconfig context；集群内模式留空

tracker:
  debounceWindow: 10s                  # 去抖聚合窗口，默认 10s
  maxWait: 30s                         # 最大等待上限，默认 30s
  resyncPeriod: 10m                    # Informer 定期重同步周期，默认 10m
  apiProbeInterval: 30s                # API 可达性探针周期，默认 30s
  staleThreshold: 90s                  # API 不可达或任一必需资源流持续失败超过该时长，快照标为 stale，默认 90s
  notifyOnStartup: false               # 启动完成后是否发送当前版本总览卡片，默认 false
  notifyWorkloadLifecycle: true        # 目标规则下新增/删除 Workload 是否通知，默认 true
  notifyHelmLifecycle: true            # 目标规则下新增/卸载 Helm Release 是否通知，默认 true
  timezone: Asia/Shanghai              # 卡片时间展示时区，默认 Asia/Shanghai

state:
  file: ""                             # 可选；如 /var/lib/kube-image-watch/state.json，为空表示纯内存基线

summary:
  dailyAt: ""                          # 可选；如 "09:30"，按 timezone 每天发送一次总览，为空表示关闭

server:
  enabled: true                        # 默认开启只读健康检查与快照端点
  listenAddr: "127.0.0.1:8080"         # 默认仅绑定回环地址；集群内清单显式改为 ":8080"

log:
  level: info                          # debug | info | warn | error
  format: text                         # text | json

notifier:
  feishu:
    webhookURL: ""                     # 直接配置（需 HTTPS）或使用 webhookURLEnv
    webhookURLEnv: FEISHU_WEBHOOK_URL  # 环境变量名
    secret: ""
    secretEnv: ""                      # 可选；一旦显式配置了 secretEnv，对应环境变量必须非空，禁止静默降级为无签名
    titlePrefix: ""                    # 可选；群机器人开启关键词校验时可配置
    timeout: 10s                       # 单次 HTTP 请求超时，默认 10s
    rateLimitPerSecond: 2              # 共享秒级限流上限（低于飞书 5/s），默认 2
    rateLimitPerMinute: 60             # 共享分钟级限流上限（低于飞书 100/min），默认 60
    maxChangePagesPerFlush: 5          # 变更通知单轮最多发送页数，余项下轮续发不丢弃，默认 5
    maxSummaryPages: 5                 # 版本总览最多分页数，超出在末页附查询指引，默认 5
    allowInsecureHTTP: false           # 默认仅允许 HTTPS，本地联调测试可显式开启

targets:
  - namespace: ml-system
    kinds: [Deployment]
    names: [gpu-scheduler]
    containers: [scheduler-extender]
    displayName: GPU Scheduler

  - namespace: ml-system
    kinds: [DaemonSet]
    names: [gpu-device-plugin]
    displayName: GPU Device Plugin

  - namespace: app-system
    kinds: [Deployment, StatefulSet]
    names: [model-api, web-ui, postgresql]

helmTargets:
  - namespace: ml-system
    releases: [gpu-stack]
    displayName: GPU Stack
    notifyOn: chart
    notifyFailed: true
```

### 分模式配置校验（Fail-Fast）

- **通用校验（所有子命令）**：
  - `cluster.name` 非空；`targets` 与 `helmTargets` 至少配置其一，且每条规则 `namespace` 非空；`targets[].kinds` 仅允许 `Deployment`/`DaemonSet`/`StatefulSet`；`labelSelector` 语法合法；`targets[].displayName` 仅允许 `len(names) == 1`；`helmTargets[].notifyOn` 仅允许 `""`/`"chart"`/`"revision"`；`helmTargets[].displayName` 仅允许 `len(releases) == 1`。
  - `debounceWindow >= 0`；当 `debounceWindow > 0` 时 `maxWait >= debounceWindow`；`apiProbeInterval > 0` 且 `staleThreshold >= apiProbeInterval`。
  - `rateLimitPerSecond > 0`、`rateLimitPerMinute > 0`、`maxChangePagesPerFlush > 0`、`maxSummaryPages > 0`。
  - `timezone` 合法；`summary.dailyAt` 非空时匹配 `HH:MM`。
- **需要发飞书的模式（`watch` 非 `--dry-run`、`snapshot --notify`、`validate` 默认）**：
  - 最终解析出的 `webhookURL` 非空且必须是 `https://`（除非显式设置 `allowInsecureHTTP: true`）。
  - 若显式配置了 `webhookURLEnv` 且未直接设置 `webhookURL`，对应环境变量必须非空。
  - 若显式配置了 `secretEnv`，对应环境变量**必须非空**，否则报配置错误（防止签名配置失效后静默降级为无签名发送）。
- **只读不发飞书的模式（`snapshot` 不带 `--notify`、`watch --dry-run`、`validate --skip-notifier`）**：
  - **允许不配置飞书凭据**，便于无 Webhook 密钥的成员随时查询当前集群版本或做本地 dry-run 演练。

### CLI 子命令

| 命令 | 用途 | 关键参数 |
|---|---|---|
| `kube-image-watch watch` | 常驻监听目标集群并发送变更通知 | `--config`（必填）、`--context`（覆盖配置 context）、`--dry-run`（使用 stdout 输出，禁止写状态文件且不要求飞书凭据） |
| `kube-image-watch snapshot` | 一次性拉取目标服务期望与实际运行版本分布 | `--config`（必填）、`--context`、`--format table\|json`（默认无需飞书凭据）、`--notify`（推送飞书总览卡片，需飞书凭据） |
| `kube-image-watch validate` | 校验配置文件与规则语法 | `--config`（必填）、`--skip-notifier`（仅校验集群与规则配置） |
| `kube-image-watch version` | 打印版本与构建信息 | 无 |

## 飞书通知、载荷上限与卡片设计

### Webhook v2 协议、加签与双窗口限流

- 地址：飞书自定义机器人 Webhook v2（`https://open.feishu.cn/open-apis/bot/v2/hook/<token>`）。
- 加签算法（配置 `secret` 时）：
  1. `ts := strconv.FormatInt(now.Unix(), 10)`
  2. `stringToSign := ts + "\n" + secret`
  3. `sign := base64(HMAC-SHA256(key = []byte(stringToSign), msg = []byte{}))`
  4. 写入请求顶层字段 `"timestamp": ts`、`"sign": sign`。
- 响应判定：同时校验 HTTP 状态码与响应 JSON（优先判断 `code == 0`，若响应无 `code` 字段则判断旧字段 `StatusCode == 0`）。
- 错误分类：
  - `ErrorRetryableUncertain`：请求已发出后的网络超时、连接中断/EOF，以及所有无法证明业务拒收的 HTTP `5xx` 响应（如 `500`/`502`/`503`/`504`）。
  - `ErrorRetryableDefinite`：发出请求前的建连/DNS/TLS 失败、HTTP `429`、飞书频率限制码 **`11232`**。
  - `ErrorPermanentConfig`：HTTP `4xx`（非 `429`）、飞书配置/请求错误码 `19001`（无效 token）、`19021`（验签/时间戳失败）、`19022`（IP 限制）、`19024`（关键词不匹配）、`9499`（请求体格式或超限错误）。
- **双窗口共享限流器**：飞书自定义机器人官方限制为 **5 次/秒 且 100 次/分钟**。变更通知、启动总览与每日定时总览共用同一个双窗口限流器，同时满足秒级上限（默认 `2 次/秒`）和分钟级滑动窗口上限（默认 `60 次/分钟`），并保留对 `11232` 的退避恢复。

### 20 KB 请求体预算与分页策略

飞书自定义机器人限制**整个 HTTP 请求体不超过 20 KB**（包含 `timestamp`、`sign`、`msg_type` 与 `card`）。

- 设定单请求安全上限 `MaxPayloadBytes = 18 * 1024`（18 KiB），以**包含签名占位字段在内的最终序列化 JSON 字节数**为准实时计量。
- **变更卡片分页（按变更项切页）**：以单条容器变更、Workload 生命周期项、缩容至 0 事件或 Helm 变更为最小单位贪心装箱，确保每页完整序列化载荷 `<= 18 KiB`；同一 Workload 多个容器优先放同页，超出时自然拆为多页（续页标题标明 Workload 与页码），每页携带独立 `CommitPlan`。单轮发送上限为 `maxChangePagesPerFlush` 页，余项留待下轮续发，避免丢弃任何容器变更或误标为已送达。
- **总览卡片分页（超限省略并附查询指引）**：按 `<= 18 KiB` 拆页，最多发送 `maxSummaryPages` 页；超出时在末页明确标注省略条数并提示使用 `kube-image-watch snapshot` 或 `/api/v1/snapshot` 查看完整清单。

### 镜像可读展示与 Card JSON 2.0 结构

- 镜像精简规则：同仓库下精简展示 `<shortRepo>:<tag>` + 12 位短摘要（如 `example-org/gpu-scheduler:v1.2.0-rc1 (aaaa11112222)`）；若 registry 或 repository 路径发生变化则保留完整路径。
- **变更卡片（`"schema": "2.0"` + `"body.elements"`）**：
  - `header.template`：`orange`（含缩容至 0、同 Tag 摘要变更、混跑或新版本等待异常）、`blue`（常规 Spec 变更）、`green`（仅新增服务）、`grey`（仅移除服务）。
  - `ScaledToZero` 卡片显示目标和期望副本变化（如 `1 → 0`）。生成通知时若同一 UID 的期望副本数已恢复为正数，卡片会注明该值。若合并了更早的缩容事件，还会注明次数。`watch --dry-run` 在文本中分别用 `recovered desired replicas` 和 `earlier transitions` 显示这两项。
  - 正文（`tag: "markdown"`）：逐项展示服务名、容器名、变更类型、旧版本 → 新版本、**目标版本就绪与实际运行分布**（旧版仍在 Ready 或目标版 `ImagePullBackOff` 一目了然）、Revision / Helm Release / 操作来源线索；页脚展示集群名、时间、页码与 `BatchID`（重试时标 `重试 #N`）。
- **版本总览卡片**：使用 Card JSON 2.0 `table` 组件（或在文本较长需要换行展示多组运行分布时使用紧凑 `markdown`），列出每个被监控服务容器的期望版本、当前实际运行分布与异常等待原因。

## 部署、运行与可观测性

### 两种运行方式

1. **集群外运行（本机 / 跳板机 / 宿主机 / Docker）**：
   - 使用 `cluster.kubeconfig` + `cluster.context: gpu-staging`，通过环境变量传入 `FEISHU_WEBHOOK_URL`（及可选 `FEISHU_WEBHOOK_SECRET`）。
   - HTTP 服务默认绑定 `127.0.0.1:8080`，避免向局域网/公网暴露私有镜像与版本号。
2. **集群内运行（Helm Chart / Kubernetes Deployment）**：
   - 推荐使用 `charts/kube-image-watch` Helm Chart（或静态清单 `deploy/k8s/manifests.yaml`），显式将 `server.listenAddr` 设为 `":8080"` 供 kubelet 探针访问，默认不创建对外 Service/Ingress。
   - 按监控命名空间自动渲染最小只读 `Role` + `RoleBinding`（禁止创建 `ClusterRole`）：
     - 出现在 `targets`（或 `rbac.additionalNamespaces`）中的命名空间：`apiGroups: ["apps"]`, `resources: ["deployments", "daemonsets", "statefulsets", "replicasets", "controllerrevisions"]`, `verbs: ["get", "list", "watch"]` 与 `apiGroups: [""]`, `resources: ["pods"]`, `verbs: ["get", "list", "watch"]`
     - 出现在 `helmTargets` 中的命名空间：补充 `apiGroups: [""]`, `resources: ["secrets"]`, `verbs: ["get", "list", "watch"]`（未启用 `helmTargets` 的命名空间绝不授予 `secrets` 权限；仅出现在 `helmTargets` 中的命名空间仅授予只读 `secrets` 权限）
   - 若启用 `persistence.enabled: true`（`state.file` 挂载 PVC），自动配置 `replicas: 1` 与 `strategy.type: Recreate`。

### 健康检查与逐流快照新鲜度

仅靠初始 `HasSynced()` 或单独的 `/version` 探测无法发现单个命名空间资源 Watch 权限失效或长连接持续失败。服务将**API 可达性**与**每个必需资源流的 Watch 健康状态**解耦跟踪：

- **API 可达性探针**：按 `apiProbeInterval`（默认 `30s`）执行轻量只读 `Discovery().ServerVersion()`，仅更新 `apiReachable`、`lastAPIProbeAt`、`lastAPIProbeError`，**绝不清除任何资源流的 Watch 故障标记**。
- **逐资源流 Watch 观测（防流内报错与异常短连接掩盖故障）**：对每个监控命名空间下的 6 类 Informer 包装 `cache.ListerWatcher` 与其返回的 `watch.Interface`，并配合 `SetWatchErrorHandler` 独立跟踪 `StreamHealth`：
  - **故障记录（跨重连保留首次故障时间）**：以下任一情况均将该 `(namespace, resource)` 流的 `Healthy` 置为 `false`，且**若 `FailingSince` 非零则保持原值不重置**（仅在首次从健康转故障时记为 `now`）：
    1. `List(opts)` 或 `Watch(opts)` 返回非空错误；
    2. 包装后的 `watch.Interface.ResultChan()` 收到 `watch.Error` 事件（例如流内 `429`、`410 Gone`、`500`）；
    3. 非主动停止（未调用 `Stop()`）情况下，`ResultChan()` 在打开后短于 `watchStableDuration`（默认 `min(15s, staleThreshold/3)`）即关闭（异常短连接）；
    4. `SetWatchErrorHandler` 回调触发。
  - **可信恢复判定（绝不在 `Watch()` 刚返回句柄时立即清错）**：对已处于 `Healthy == false` 的流，重新打开 `Watch()` 时仅记录该流实例的打开时刻并启动由注入 `Clock` 驱动的稳定观察计时器，**只有当该活跃流实例满足以下任一可信恢复证据时**，才将 `Healthy` 恢复为 `true` 并清除 `FailingSince` 与 `LastError`：
    1. 在未遇到 `watch.Error` 的前提下，通过 `ResultChan()` 收到任一有效非错事件（`Added` / `Modified` / `Deleted` / `Bookmark`）；或
    2. 该流实例连续保持开启、无 `watch.Error` 且未关闭达到 `watchStableDuration`（确保完全安静、长期无业务变更的健康命名空间同样可准确恢复并维持 `synced`）。
- **聚合新鲜度判定**：
  - `syncing`：初始 `WaitForCacheSync` 尚未全部完成。
  - `stale`：初始同步完成后，若 API 探针持续失败达到 `staleThreshold`，**或任一必需资源流 `Healthy == false` 且持续时长 `now - FailingSince >= staleThreshold`**。
  - `synced`：初始同步完成、API 可达且全部必需资源流均未超时失联。
- **HTTP 端点行为**：
  - `GET /healthz`：进程存活返回 `200 OK`。
  - `GET /readyz`：仅当 `syncStatus == "synced"` 时返回 `200 OK`；`syncing`、`stale` 或退出阶段返回 `503 Service Unavailable`。
  - `GET /api/v1/snapshot`：返回完整 `ClusterSnapshot` JSON（含 `syncStatus`、`apiReachable`、`lastAPIProbeAt`、`unhealthyStreams`、`notifierHealth`）；当 `syncStatus == "stale"` 时附带响应头 `X-Snapshot-Stale: true`。
- 日志使用 `log/slog`，强制脱敏 Webhook Token 与 Secret；收到 `SIGINT`/`SIGTERM` 后优雅停止 Informer、等待在途 HTTP 请求短超时结束并释放文件锁。

## 验收场景与测试策略

测试直接对齐用户可观察的真实行为与故障边界，避免对内部实现细节做简单重复断言；时间相关逻辑均通过注入 `Clock` 做确定性验证，不依赖真实时长的 `time.Sleep`。

| 验收场景 | 预期可观察结果 |
|---|---|
| **发布失败与分区更新分布可见**：单副本 Deployment 旧 Pod Ready，新镜像 `ImagePullBackOff`；或 StatefulSet 分区更新同时运行两版；以及普通 init 容器执行完毕 | CLI `snapshot`、HTTP `/api/v1/snapshot` 与飞书总览均明确展示期望版本、旧版本 Ready 数、目标版本 Ready 数及 `ImagePullBackOff` 原因；普通 init 容器显示“已执行”而非运行副本 |
| **独立调试 Pod 隔离**：同命名空间存在无属主预览 Pod（如 `model-api-preview`）且镜像摘要不同 | 对应 Deployment 的快照与变更判定完全不受该预览 Pod 影响 |
| **缩容至 0**。镜像与 Helm 版本保持不变，期望副本依次为 `1 → 0 → 3 → 0` | 分别记录 `1 → 0` 与 `3 → 0`。短时恢复保留告警，重复观测同一次缩容保持静默，仅就绪数归零保持静默 |
| **乱序事件收敛与同 tag 重启**：同 tag（`:latest`）执行 `rollout restart`，以不同到达顺序交付 Workload、RS/ControllerRevision、Pod 更新 | 最终实际摘要变化时仅通知一次；相同摘要保持静默；改变缓存到达顺序不影响最终判断 |
| **慢拉取防重复与窗口内回滚**：Spec 变更去抖期内新 Pod 未拉完，随后上报首摘要；以及去抖期内 `v1 -> v2 -> v1`；以及持续变更超过 `maxWait` | 慢拉取仅发 1 次通知，首摘要静默锁存不二次通知；窗口内回滚静默不发；持续变更在 `maxWait` 封顶发出 |
| **跨服务提交隔离与采样完备性保护**：① A 已知 `a` 且暂缺摘要，B 成功发卡，随后 A 上报 `b`；② 双副本 `{a,b}` 中 `a` 副本重建缺样后仍拉回 `a`；③ 双副本 `{a,b}` 中 `a` 副本重建缺样同时 `b` 变为 `c`，发卡后 `a` 副本仍拉回 `a`；④ 确实缩容为 1 个 `b` 后再重新引入 `a` | ① B 提交不清除 A 基线，A 准确发出 `a → b`；② 重建期间延迟收窄，拉回 `a` 零误报；③ `c` 通知一次且因采样不完整基线并入为 `{a,b,c}`，`a` 拉起后静默收窄为 `{a,c}` 不再误报 `a`；④ 缩容后安全收窄至 `{b}`，后续再引入 `a` 准确通知 |
| **同名重建时机无关性**：旧 UID 的 `:latest` 已知为 `a`，同名重建为新 UID 后分别按「直接观测到 `b`」「先观测到空再观测到 `b`」「先观测到空再观测到 `a`」三条路径交付 | 两条到 `b` 的路径均恰好通知一次 `a → b`；到 `a` 的路径静默 |
| **发送中并发变更、网关 `504`/超时后回滚、粘性待确认、限流与按容器切页**：发卡期间再变更；模拟接收端已记下 `v2` 但返回 `504`（或超时），随后集群回滚至 `v1`，第 2 次重试遇 `11232`/DNS 失败，第 3 次成功；模拟 `19024`；构造超单页的大 Workload 变更触发多页且第 2 页失败 | 发卡期间快照持续刷新；`504`/超时锁定的待确认页在遇 `11232`/DNS 失败时仍保持锁定，确认 `v2` 后自动续发 `v2 → v1` 使群内最终收敛为 `v1`；`19024` 停试并在 `notifierHealth` 可见；超单页 Workload 按容器切页且每页 `<= 18 KiB`，第 1 页提交后第 2 页重试不再重发第 1 页容器 |
| **冷启动、持久化重启、规则修改与 dry-run 隔离**：冷启动（含拉取中容器）、持久化后重启、切错 `--context`、修改 `targets` 规则、使用正式配置执行 `watch --dry-run` | 冷启动静默建基线且拉取中容器首摘要锁存；重启无变更静默、有净变更准确发出；切错 API Server 拒绝加载状态文件；新增规则不刷屏；dry-run 不写状态文件且不抢锁 |
| **单资源流 Watch 故障与流内报错新鲜度验证**：① `/version` 始终成功，某命名空间 Pod 流持续 `403` 失败；② `/version` 始终成功，Pod 流每次 `Watch()` 返回句柄后立即收到 `watch.Error(429)` 循环重连超过 `staleThreshold`，随后恢复；③ 对照健康空闲流长期无任何业务变更 | ①② 均保留首次故障时间，超 `staleThreshold` 后进入 `stale`、`/readyz` 返回 `503`、`/api/v1/snapshot` 带 `X-Snapshot-Stale: true` 并列出异常流，流连续稳定开启达 `watchStableDuration`（或收到有效非错事件）后回到 `synced` 且 `/readyz` 返回 `200`；③ 健康空闲流持续保持 `synced` |
| **真实集群只读冒烟验证**：实现后在本地对目标集群（如 `gpu-staging`）执行 `validate --skip-notifier` 与 `snapshot --format table`（全程只读不发群消息） | 输出的各目标服务期望镜像、运行摘要与实际副本分布与 `kubectl` 实查完全一致 |
