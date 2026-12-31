# kube-image-watch

`kube-image-watch` 以只读方式监控 Kubernetes 集群，通过飞书群自定义机器人推送镜像变更、缩容至 0 的告警和版本总览。服务监控指定命名空间内 `Deployment`、`DaemonSet` 和 `StatefulSet` 的镜像声明及所属活跃 Pod 的运行分布，也可监听 Helm Release 的 Chart 版本与 Revision 变更。

详细架构与状态机边界见 [设计方案](docs/design.md)。

## 核心能力

- **缩容至 0 告警**。当已监控的 `Deployment` 或 `StatefulSet` 的 `spec.replicas` 从正数变为 0 时，默认发送告警，即使镜像和 Helm 版本都没变。首次观测到 0、仅就绪副本数降为 0、正数之间的扩缩容均不触发此告警。
- 双层运行快照：同时展示 Workload `spec.template` 声明的期望镜像与沿完整控制器 `ownerReferences` 属主链聚合的活跃 Pod 运行分布，清晰区分整体 `Ready` 与目标版本 `UpdatedReady`，直观暴露 `ImagePullBackOff` 或 `StatefulSet` 分区更新中的新旧并存状态。
- 精确识别镜像变更：支持 Spec 镜像引用变更（`SpecUpdated`）与可变 Tag（如 `:latest`、`-dev`）目标 revision 运行态摘要变更（`DigestUpdated`），严格隔离无控制器属主的临时调试 Pod。
- Helm Release / Chart 版本监听（可选）：按命名空间与 `owner=helm` 标签最小化监听 `helm.sh/release.v1` Secret 元数据（严格只反序列化 Chart 名、版本、`appVersion` 与部署状态，绝不解析或打印 `values` 与 `manifest`），支持 `notifyOn: chart | revision`、暂态 `pending-*` 抑制、最新尝试 `failed` 橙色警示（同步展示上次成功 `deployed` 的生效版本），并与同一去抖窗口内的镜像变更合并为同一批次卡片。
- 防误报基线协调：内置四步启动屏障、冷启动及慢拉取首摘要静默锁存、同名 Workload 重建 UID 切换基线保留、`helm --history-max` 旧历史清理零误报，以及多副本混跑下的采样完备性统一不变式。
- 可靠异步飞书投递：支持飞书自定义机器人 Webhook v2、HMAC-SHA256 动态加签、Card JSON 2.0、按最小变更项 18 KiB 安全切页、按页增量提交基线、双窗口共享限流器，以及 `5xx`/超时后的粘性待确认页重试收敛。
- 逐资源流健康观测：解耦 `/version` API 探针与各监控命名空间必需 Informer（含启用 `helmTargets` 时的 `secrets` 流）的 Watch 流健康状态，流持续异常超过阈值自动将快照标记为 `stale` 并使 `/readyz` 返回 `503`。

## 快速开始

### 构建与检查

```bash
make build
make test
make lint
make helm-lint
```

### 校验配置

无需飞书 Webhook 凭据即可在本地或 CI 中校验集群与规则语法：

```bash
./bin/kube-image-watch validate --config configs/example.yaml --skip-notifier
```

若需同时校验飞书 Webhook 与加签环境变量配置，去掉 `--skip-notifier` 并传入对应环境变量：

```bash
export FEISHU_WEBHOOK_URL="https://open.feishu.cn/open-apis/bot/v2/hook/<token>"
export FEISHU_WEBHOOK_SECRET="<secret>"
./bin/kube-image-watch validate --config configs/example.yaml
```

### 查看当前集群镜像快照

`snapshot` 子命令默认全程只读、不要求配置飞书凭据，适合随时核查当前集群各服务实际运行镜像版本：

```bash
# 表格输出（展示期望镜像、目标版本就绪数与各组 Pod 实际运行摘要，默认同步超时 30s）
./bin/kube-image-watch snapshot --config configs/example.yaml --format table --timeout 30s

# JSON 输出（结构与 HTTP /api/v1/snapshot 完全一致）
./bin/kube-image-watch snapshot --config configs/example.yaml --format json
```

如需一次性将当前版本总览卡片推送至飞书群，可附加 `--notify`。

### 常驻监听与本地演练

`watch --dry-run` 将变更明细以文本形式写到标准输出，启用启动总览时还会输出 JSON 快照。演练无需飞书凭据，仅读取已有状态文件。

```bash
./bin/kube-image-watch watch --config configs/example.yaml --dry-run
```

例如，`apps/Deployment/api` 从 1 个副本缩至 0，随后在去抖窗口内恢复到 3 个期望副本。飞书卡片和演练输出都会保留这次缩容，并显示生成通知时的期望副本数。

```text
- apps/Deployment/api | ScaledToZero | desired replicas: 1 -> 0 | recovered desired replicas: 3
```

如果投递失败期间合并了同一目标更早的缩零事件，`earlier transitions` 会显示合并的次数。

正式常驻监听：

```bash
export FEISHU_WEBHOOK_URL="https://open.feishu.cn/open-apis/bot/v2/hook/<token>"
export FEISHU_WEBHOOK_SECRET="<secret>"
./bin/kube-image-watch watch --config configs/example.yaml
```

## HTTP 只读接口

`server.enabled: true` 时（集群外默认绑定 `127.0.0.1:8080`）：

- `GET /healthz`：进程存活检查，返回 `200 OK`。
- `GET /readyz`：就绪与新鲜度检查；仅当初始缓存同步完成且 `syncStatus == "synced"` 时返回 `200 OK`，同步中、进入 `stale` 或优雅退出期间返回 `503 Service Unavailable`。
- `GET /api/v1/snapshot`：返回完整 `ClusterSnapshot` JSON；当 `syncStatus == "stale"` 时附带响应头 `X-Snapshot-Stale: true`。

## 集群内部署

### 使用 Helm Chart 安装（推荐）

仓库内置通用 Helm Chart（[`charts/kube-image-watch`](charts/kube-image-watch)），会自动根据 `config.targets`（含 `rbac.additionalNamespaces`）与 `config.helmTargets` 按命名空间分别渲染最小只读 `Role` 与 `RoleBinding`（仅为配置在 `config.helmTargets` 中的命名空间授予只读 `secrets` 权限，未启用 `helmTargets` 的命名空间绝不授予 `secrets` 权限），不创建任何 `ClusterRole`。

准备 `values.yaml`：

```yaml
image:
  repository: ghcr.io/dynamia-ai/kube-image-watch
  tag: v0.1.0

feishu:
  webhookURL: "https://open.feishu.cn/open-apis/bot/v2/hook/<token>"
  secret: "<secret>"
  # 生产环境也可改用预先创建的 Secret：
  # existingSecret: "my-feishu-secret"
  # webhookURLKey: "webhook-url"
  # secretKey: "webhook-secret"

persistence:
  enabled: false # 若集群具备动态 ReadWriteOnce PV 且需跨重启保留基线，可设为 true

config:
  cluster:
    name: gpu-staging
  tracker:
    notifyOnStartup: false
    notifyHelmLifecycle: true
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

执行安装或升级：

```bash
helm upgrade --install kube-image-watch ./charts/kube-image-watch \
  --namespace kube-image-watch \
  --create-namespace \
  -f values.yaml
```

### 使用静态 Kubernetes 清单安装

也可参考 [`deploy/Dockerfile`](deploy/Dockerfile) 构建最小非 root 镜像（支持 `linux/amd64` 与 `linux/arm64` 跨架构编译），并使用 [`deploy/k8s/manifests.yaml`](deploy/k8s/manifests.yaml) 部署到集群内：

- 最小权限 RBAC：仅为配置的各目标命名空间授予 `apps` 组 `deployments`、`daemonsets`、`statefulsets`、`replicasets`、`controllerrevisions` 与核心组 `pods` 的 `get`、`list`、`watch` 只读权限。
- 探针地址：集群内 `ConfigMap` 显式将 `server.listenAddr` 覆盖为 `":8080"` 供 kubelet 探针访问，默认不创建对外 `Service` 或 `Ingress`。
- 状态持久化与单写者策略：启用 `state.file` 挂载 PVC 时，进程启动会对 `<state.file>.lock` 获取排他 `flock` 并校验 `ClusterIdentity`，`Deployment` 必须保持 `replicas: 1` 与 `strategy.type: Recreate`。

## 许可证

本项目基于 [Apache License 2.0](LICENSE) 开源。
