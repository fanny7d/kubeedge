# 从 ACK 用原生 kubectl 访问 KubeEdge 边缘 Pod

设计草案 · 2026-12-22 · 基线 `fanchao/ack-kubeedge-20261211` @ `c73136351`

> 进展更新（2026-12-22）　已在共享 ACK 注册单 Pod 试点，通过独立 CloudCore 和 EdgeCore 附加隧道完成原生转发、网关专用证书及日志 UID 验证。后文保留最初调研和设计，正式环境共享副本仍需单独升级。实际使用的命名空间是 `edge-stream-pre`，context 为 `ACK-Edge-Pre`。字段和验收状态以[实现说明](../../../edge-stream-gateway/README.md)和[验证记录](../../../edge-stream-gateway/native-canary.md)为准。本文保留实施前的设计与假设。

## 决策摘要

建议用独立的 **ACK-Edge 调试 context**。它与原 ACK 使用相同的 API Server、服务端 CA 和用户凭证，只在 server URL 上加一段路径。ACK 负责认证，聚合 API 网关调用 ACK 的 SubjectAccessReview（SAR）校验原始 Pod 权限，再由 CloudCore 通过现有 10004 隧道访问 Edged。无需给盒子分配公网 IP、安装 kubectl 插件或在个人电脑运行常驻代理。

**边界**　不修改托管 kube-apiserver 的启动参数、证书配置、宿主机 iptables、出口选择器或原生 `/api/v1`。需要通过标准 Kubernetes API 注册一个集群级 APIService，并部署网关、Service、RBAC 和证书。注册会扩展 API 发现面。如果连新增 APIService 也不允许，见第 8 节。原 `ACK` context 的行为不变。不能仅靠部署一个 Service 就接管原生核心 API 路由。

第一版支持按名字访问 Pod 的 logs、exec、port-forward。普通集群管理使用原 ACK context。调试入口只提供这些命令必需的发现和读取能力，避免以网关身份代理任意 Kubernetes 请求。

| 结论 | 证据等级 |
|---|---|
| URL 前缀能覆盖三种原生命令，WebSocket 和 SPDY 协议可转换 | 原版 kubectl 与本地模拟后端已测，详见第 7 节 |
| ACK 已开启聚合能力，证书身份可以留在 ACK 一侧 | 已只读核实配置，尚未在该集群注册新 APIService |
| 部署后真实 ACK 聚合链路、用户授权、跨副本和边缘 CRI 全部贯通 | 待验证，不能据此发布 |

## 1. 上游调研和现网约束

| 参考 | 可借鉴的部分和限制 |
|---|---|
| [KubeEdge 官方安装说明](https://github.com/kubeedge/website/blob/master/docs/setup/install-with-keadm.md) 和 [上游 #6754](https://github.com/kubeedge/kubeedge/issues/6754) | 标准路径依赖 API Server 一侧对隧道端口做 DNAT。上游讨论了消除该依赖的方向。本次检索未找到可直接用于本场景的合并实现。 |
| [KubeEdge v1.23.1 路由](https://github.com/kubeedge/kubeedge/blob/v1.23.1/cloud/pkg/cloudstream/streamserver.go) | 上游有日志和 exec 等接口。该版本未注册本分支新增的 `/portForward`，不能只按 KubeEdge 版本推断功能。 |
| [OAM Cluster Gateway](https://github.com/oam-dev/cluster-gateway/blob/master/docs/local-run.md) 和 [client-go URL 处理](https://github.com/kubernetes/kubernetes/blob/v1.33.3/staging/src/k8s.io/client-go/rest/url_utils.go) | 已有用聚合 API 和 kubeconfig 路径前缀保留原生命令的先例。这里仅借用路由方式，目标是同集群边缘隧道，无需多集群管理员凭证或通用 impersonate。 |
| [Kubernetes 聚合层](https://kubernetes.io/docs/tasks/extend-kubernetes/configure-aggregation-layer/) 和 [v1.33.3 聚合代理源码](https://github.com/kubernetes/kubernetes/blob/v1.33.3/staging/src/k8s.io/kube-aggregator/pkg/apiserver/handler_proxy.go) | 普通请求和 Upgrade 请求有不同的转发路径。上游两者均传递已认证身份，现场仍需验证 ACK 定制版本和中间负载均衡。 |
| [上游 Pod 子资源实现](https://github.com/kubernetes/kubernetes/blob/v1.33.3/pkg/registry/core/pod/rest/subresources.go) 和 [流协议迁移说明](https://kubernetes.io/blog/2024/08/20/websockets-transition/) | 复用 WebSocket 转 SPDY 和 SPDY 隧道实现，避免自行解释交互式终端协议。 |
| [Konnectivity](https://kubernetes.io/docs/tasks/extend-kubernetes/setup-konnectivity/) 和 [OpenYurt YurtTunnel](https://openyurt.io/docs/v1.1/core-concepts/yurttunnel/) | 前者通常要求配置 API Server 的 egress selector。后者有云边反向隧道先例，本项目已有 EdgeStream，不引入第二套边缘 Agent。 |

### 现场核对

- 客户端 `v1.33.9`，ACK Server `v1.33.3-aliyun.1`。当前 ACK 用户采用 X.509 客户端证书。外置反代终止 TLS 后不能用一个转发头复现原客户端的私钥证明。[ACK 支持吊销 kubeconfig](https://help.aliyun.com/zh/ack/ack-managed-and-ack-dedicated/security-and-compliance/security-system-overview)，因此不自行解析 CN 代替 ACK 身份验证。
- `metrics.k8s.io` 聚合服务可用。`kube-system/extension-apiserver-authentication` 包含 requestheader CA 和非空允许名称列表。该事实不能证明新服务可达、长连接不限时或所有身份字段都会传递。
- 三个 CloudCore 副本，hostNetwork 开启，`iptablesManager.enable=false`。10003 为集群内 CloudStream 服务，现有 NLB 暴露 10000、10002、10004。Deployment 未见本分支 port-forward 所需的专用客户端 CA/CN 环境变量。不能假设线上镜像已经具备本地分支的全部处理器。
- 只读快照中，298 个边缘 InternalIP 各自对应多台设备，最严重的地址对应 23 台。路由必须依赖 Pod UID、Node 名和真实会话归属。不能用边缘 IP 或用户提供的 Host 选设备。
- 业务 Pod 大量使用 hostNetwork。对这类 Pod 授予端口转发可能触达宿主机服务，必须单独评估。原生 `kubectl logs` 直连节点 `1035x` 的超时与 10004 隧道的可用性分开验收。

## 2. 入口与流量路径

```text
kubectl --context ACK-Edge
  │ HTTPS，沿用原用户凭证
  ▼
ACK API Server ── 认证、外层 RBAC、聚合代理
  │ mTLS，转交已认证的用户和组
  ▼
edge-stream-gateway（云端 Deployment，至少两个副本）
  ├── 标准 ACK API ── SAR、获取指定 Pod、校验 Node 和副本归属
  └── 专用 mTLS 调试入口 ── 持有该节点 Session 的 CloudCore
                                 │ 已有双向 WebSocket 隧道 10004
                                 ▼
                            EdgeStream → Edged → CRI
```

APIService 使用示例组 `stream.edge.nxin.com`、版本 `v1alpha1`。服务名 `edge-stream-gateway`，部署在 `edge-stream`，ClusterIP 443。使用带 Service DNS SAN 的服务端证书和正确的 `caBundle`，禁止跳过证书验证。网关的发现端点与健康检查独立于隧道状态，按[聚合 API 时延约束](https://kubernetes.io/docs/concepts/extend-kubernetes/api-extension/apiserver-aggregation/)在 5 秒内响应。只在云节点部署，跨故障域分布，先就绪再注册。

以下均为拟议接口。生成新 cluster 条目时保留原 ACK server 的 scheme、host、port、已有基础路径及 CA，复用原 user 引用，不将私钥复制给网关。保留原默认 context。

```text
P = /apis/stream.edge.nxin.com/v1alpha1/namespaces/edge-stream/edgestreamgateways/ack/proxy
ACK-Edge.cluster.server = 原 ACK server 去掉末尾斜杠 + P
```

```sh
kubectl --context ACK-Edge -n demo logs edge-demo -c app -f --tail=20
kubectl --context ACK-Edge -n demo exec -it edge-demo -c app -- sh
kubectl --context ACK-Edge -n demo port-forward pod/edge-demo 18080:8080
```

以 logs 为例，kubectl 在 P 后追加 `/api/v1/namespaces/demo/pods/edge-demo/log?container=app`。ACK 识别外层 `edgestreamgateways/ack/proxy`，请求抵达网关后才解析内层 Pod 请求。APIService 本身只注册新 API 组，不能覆盖核心 `pods/log`。

### 路由白名单

| 去掉 P 的精确路径 | 处理方式 |
|---|---|
| `GET /api`、`/apis`、`/api/v1`、`/version` | 本地返回最小的兼容发现文档和版本信息，只描述已支持的 API。真实聚合组的 discovery 另行处理，避免递归发现。 |
| `GET /api/v1/namespaces/{ns}/pods/{pod}` | 先对原用户执行 `get pods` SAR，成功后由专用只读客户端获取同一对象，返回 kubectl 可解析的 JSON。 |
| 上述 Pod 路径加 `/log`、`/exec`、`/portforward` | 按第 3 节鉴权，绑定 Pod 和节点，再走第 4 节的流协议。 |
| 其他路径、对象写操作、任意 URL、节点和服务代理、attach | 默认拒绝并返回 Kubernetes Status。禁止向原生核心路径自动重试。 |

MVP 只接管显式 Pod 名。第二阶段才支持 `logs deploy/...`、`logs -l` 和 `port-forward svc/...`。这些命令会读取 Service、工作负载和 Pod 列表，可能执行 watch。逐一实现原用户的 get/list/watch 授权、选择器约束及命名空间限制，无法表达的选择器拒绝。不要让网关以自身权限做任意列表查询。原 ACK context 继续处理其他操作。

## 3. 身份、授权与审计

### 两道独立授权

1. **ACK 授权入口**。在 `edge-stream` 用 Role 和 RoleBinding 向指定人员开放 `stream.edge.nxin.com` 组的 `edgestreamgateways/proxy`。日志用户仅给 get，交互用户额外给 create。网关硬编码允许的外层 namespace、资源名 `ack` 和 subresource。入口权限不代表任何 Pod 权限。
2. **网关核实请求来源**。使用 Kubernetes requestheader 认证器，独立验证经 `requestheader-client-ca-file` 签发的前置代理客户端证书、ClientAuth 用途及 `requestheader-allowed-names`。动态加载并轮换信任材料。仅在校验通过后读取配置指定的用户、组、UID 和 extra 头。拒绝匿名、身份缺失、异常重复用户头和直接访问。不得将普通 client CA、Stream CA 或前置代理 CA 混用。
3. **ACK 授权目标资源**。网关用自身 ServiceAccount 创建 `authorization.k8s.io/v1 SubjectAccessReview`，主体取自上一步的可信身份。保留原用户组及已提供的 UID、extra。缺失的字段不补造。如果租户授权依赖未透传的字段，拒绝为其开通。不能用网关 SA 的 SelfSubjectAccessReview 代替用户检查，也不需要网关获得 impersonate。
4. **处理授权结果**。只有 `allowed=true`、`denied=false` 且无 evaluationError 才继续。无权限返回 403，身份缺失返回 401 或在 TLS 层拒绝，SAR 超时、错误、结果不确定时返回 503 并拒绝访问。每次新请求重新授权，第一版不缓存允许结果。

| 用户请求 | 对核心 API 的 SAR，均包含目标 namespace 和 Pod name |
|---|---|
| Pod 元数据 | `get pods` |
| GET log | `get pods/log` |
| GET WebSocket exec | `get pods/exec` 和 `create pods/exec` |
| POST SPDY exec | `create pods/exec` |
| GET WebSocket port-forward | `get pods/portforward` 和 `create pods/portforward` |
| POST SPDY port-forward | `create pods/portforward` |

**外层 get 也覆盖 WebSocket 握手。** 因此在两个 WebSocket GET 上，网关还要为原用户补查外层 `create edgestreamgateways/proxy`（namespace 为 `edge-stream`，name 为 `ack`）。这样仅开放日志入口时，即使用户原本在目标空间有交互权限，也不能从这个入口建立终端或端口转发。POST 的外层 create 由 ACK 检查。组版本发现 `GET /apis/stream.edge.nxin.com/v1alpha1` 单独按非资源 URL 检查，只返回 API 描述，不能进入数据路由。

这是明确的保守策略。WebSocket 的额外 create 检查比部分旧版 API Server 更严格，不允许仅有只读 get 的用户取得交互权限。标准 kubectl 通常先 GET Pod，单独授权该步骤。对于流请求先做子资源授权，再为路由读取 Pod，避免向无权用户泄露对象是否存在。每个回退 POST 都重新走完整授权。对照 [Kubernetes RBAC 子资源和 resourceNames](https://kubernetes.io/docs/reference/access-authn-authz/rbac/) 以及 [SAR 字段](https://kubernetes.io/docs/reference/kubernetes-api/authorization-resources/subject-access-review-v1/)。

以 `POST .../pods/edge-demo/exec` 为例，网关发给 ACK 的授权请求形如

```yaml
apiVersion: authorization.k8s.io/v1
kind: SubjectAccessReview
spec:
  user: example-user
  groups: [example-team, system:authenticated]
  resourceAttributes:
    group: ""
    version: v1
    namespace: demo
    resource: pods
    subresource: exec
    name: edge-demo
    verb: create
```

示例身份只说明结构。运行时身份由认证器生成。网关必须从同一个经过验证的请求结构生成 SAR 和后端请求，保留 `resourceNames` 的语义。拒绝多重解码、编码斜杠、点段、重复的单值参数和未知流协议。只允许 `command` 等明确支持的多值字段。禁止依赖客户端声明的节点、URL、用户头或代理跳数。

### 权限和安全边界

- 网关 SA 的集群权限限于创建 SAR、按需读取 Node 或经裁剪的节点映射，以及必要的 API 发现。用命名空间 Role 精确授予目标空间的 `get pods`、`kube-system` 中认证 ConfigMap 的读取及轮换、`kubeedge` 中 tunnelport 与 CloudCore 就绪端点查询。需要 watch 时按资源名限制并使用匹配的 fieldSelector。禁止给它 `cluster-admin`、读取所有 Secret、`nodes/proxy` 或核心 `pods/exec` 等执行权限。
- 终端用户不获得 `services/proxy` 或 CloudStream 证书。网关与 CloudCore 使用独立的服务身份。不要向 EdgeCore 发送 Authorization、Cookie、X-Remote、Impersonate、X-Forwarded、代理证书或原始客户端头。仅重建业务参数和必要的 Upgrade 协商头。
- SAR 检查授权，无法重放原生 CONNECT 准入链。ACK 审计记录的是外层路径。上线前需核验现有准入、审计和日志脱敏策略，有强制 CONNECT 限制却无法等效执行的租户，禁用该动作。网关另记请求 ID、原用户、namespace、Pod UID、节点、动作、判定、会话时长和字节数。网关不记录命令参数、令牌、终端内容或日志正文。原始 URI 可能进入 ACK 审计，必须在试点前核对留存策略。
- 默认拒绝对 hostNetwork Pod 做 port-forward，单独审批后才可按目标放行。SPDY 远端端口在每条数据流内，URL 未必带端口。若要求端口白名单，必须在处理各条流的边缘端逐条执行并绑定 Pod UID，旧版本缺能力时拒绝。只改查询参数不能限制端口。
- 既有长连接不会随 RoleBinding 删除自动收回。试点设置空闲和最长会话时间，提供按用户、Pod UID 或节点关闭连接的开关。需要即时撤权时执行定期 SAR 复核，授权失效或复核失败就中断。长连接不持有无限队列。

## 4. 三类协议与多副本

### 先定对象，再定隧道

1. 授权通过后由网关在原集群读取目标 Pod，拒绝未调度、删除中、非试点节点和不符合该动作的状态。核实容器属于目标 Pod，按 Kubernetes 的默认容器和多容器规则解析，支持 init 和临时容器的合法访问。绑定 namespace、Pod name、Pod UID、Node name、Node UID 和容器名。
2. 利用 Node 的 `status.daemonEndpoints.kubeletEndpoint.Port` 在 `kubeedge/tunnelport` 反查归属副本。仅允许连接当前 Ready CloudCore 端点并校验证书。记录缺失、重复、过期或不在预期端点集合中时拒绝。固定后端端口和服务身份，禁止从请求中指定拨号地址或遍历所有副本。
3. 在接收请求的 CloudCore 复核 Pod UID、Node 归属和本机活跃 Session。隧道证书身份应与注册节点绑定。网关到 CloudCore 的连接只允许受信网关身份，内部目标信息由网关生成。避免用跨副本请求头本身作为认证。节点重连切换副本时，以当前有效 Session 为准，旧连接清理不得删除新会话。
4. 归属变化时，只允许在明确尚未派发操作且没有提交响应的情况下刷新映射一次。已经进入执行或结果不明时不重放 exec。升级后的隧道中断关闭两端并明确失败，不透明重建旧终端。用户重新发起会话时重新授权。日志提交后不切换来源，防止丢失或重复。

### 路径和协议转换

| 核心子资源 | CloudStream 到 Edged 的目标 | 关键语义 |
|---|---|---|
| `GET pods/{pod}/log` | `GET /containerLogs/{ns}/{pod}/{container}` | 解析 PodLogOptions，保留 follow、previous、timestamps、tailLines、sinceSeconds、sinceTime 和 limitBytes。校验互斥参数。禁用代理缓冲，收到实际状态再提交，允许合法空日志，客户端取消时关闭上游。 |
| `GET / POST pods/{pod}/exec` | `POST /exec/{ns}/{pod}/{uid}/{container}` | 按顺序保留多个 command，逐项映射 stdin、stdout、stderr 到 input、output、error 的 1 值，tty 使用 1。TTY 合并 stderr。传递终端尺寸、stdin 半关闭和结构化退出状态。 |
| `GET / POST pods/{pod}/portforward` | `POST /portForward/{ns}/{pod}/{uid}` | 端口转发走 CRI sandbox，保留每个请求的数据流、错误流、requestID、并发连接、背压和关闭语义。只支持 TCP。 |

- 外层 exec 的 WebSocket 子协议是 `v5.channel.k8s.io`。复用 [NewStreamTranslatorHandler](https://github.com/kubernetes/kubernetes/blob/v1.33.3/staging/src/k8s.io/apiserver/pkg/util/proxy/streamtranslator.go) 将其转为后端 SPDY。Argus 既有 WebSocket v4 交互路径不能直接证明 v5 兼容。
- 外层 port-forward 在当前客户端使用 `SPDY/3.1+portforward.k8s.io`。复用 [NewTunnelingHandler](https://github.com/kubernetes/kubernetes/blob/v1.33.3/staging/src/k8s.io/apiserver/pkg/util/proxy/streamtunnel.go) 解封为 SPDY，后端协商 `portforward.k8s.io`。GET 可能没有端口参数。
- 客户端直接发 SPDY POST 时，使用 UpgradeAwareHandler，保留重复协议协商头。每一跳都要支持 HTTP/1.1 Upgrade、101、双向复制和主动取消。禁止把未脱敏的入口请求直接交给通用反向代理。
- 在拨后端前完成身份、权限、路由和能力检查。WebSocket exec 翻译器会先升级前端，再连后端。此后的错误经状态通道返回。SPDY 和端口转发要核实后端升级结果，禁止吞掉错误伪造成功。日志首包等待和安静的 follow 要分别处理。
- 使用 Kubernetes Status 返回明确的 400、401、403、404、409、429、501、502、503 或 504。拒绝升级、无权限、后端不支持、路由失效、隧道中断分开计数。代理自身不将失败的 GET 变成 POST。kubectl 可能自行重试，因此不能依赖首个 GET 的结果给 POST 放行。

## 5. 代码落点与发布前置条件

建议把 API 网关放在独立可执行文件和独立 Deployment，独立 ServiceAccount、证书、资源限制及开关。可在此仓库单独建 Go 模块与 ACK 的 Kubernetes minor 版本对齐。当前仓库依赖 KubeEdge 的 Kubernetes 1.32.10 分支，现有 vendor 未包含实验用的完整 apiserver 翻译包。不要为此整体替换 CloudCore 的 Kubernetes 依赖。

| 仓库位置 | 已有行为 | 需要补齐 |
|---|---|---|
| [streamserver.go](../../../cloud/pkg/cloudstream/streamserver.go) 和 [peer.go](../../../cloud/pkg/cloudstream/peer.go) | 按 Pod 查节点，日志可转到归属副本。现有 exec 直接查当前副本。 | 网关优先直达唯一归属副本，CloudCore 严格校验会话和目标。防止前端和 CloudCore 各重试一次。 |
| [tunnelserver.go](../../../cloud/pkg/cloudstream/tunnelserver.go) | 10004 要求客户端证书。注册时从请求头读取节点名，维护会话和端口。 | 核实当前签发链与节点名的绑定方式，确认注册使用的节点身份经过服务端验证。敏感功能不得只信任注册头或 IP 备用键。 |
| [containerlog_connection.go](../../../cloud/pkg/cloudstream/containerlog_connection.go) 和 [edgedlogconnection.go](../../../pkg/stream/edgedlogconnection.go) | 可报告真实 HTTP 状态，传统日志路径只带 Pod 名。 | 仅传允许的头。将期望 UID 通过内部协议传递并在 Edged 获取目标日志容器时核对。仅在云端再查一次不能消除同名 Pod 重建的时间差。旧端无法保证 UID 时显式标注能力并在严格模式拒绝。 |
| [containerexec_connection.go](../../../cloud/pkg/cloudstream/containerexec_connection.go) 和 [edgedexecconnection.go](../../../pkg/stream/edgedexecconnection.go) | 已能传输 exec 请求和双向字节。 | 构造受限请求，处理无 Session、提前 Hijack、错误状态和取消。CloudCore 的阻塞读、EOF 后退出和慢读阻塞共享隧道需补回归。断线不能产生重复命令。 |
| [portforward.go](../../../cloud/pkg/cloudstream/portforward.go) 和 [边缘端实现](../../../pkg/stream/portforward.go) | 已有证书检查、能力协商、跨副本升级、固定 Edged 目标和双向流。 | 区分网关、API Server、对等副本三类证书身份。不能伪造 system:apiserver 或复制控制面私钥。核验线上镜像、入口授权和每条 Session 的能力位。 |
| [已有集成测试](../../../cloud/pkg/cloudstream/streamserver_test.go)、[端口转发测试](../../../cloud/pkg/cloudstream/portforward_test.go) 和 [OrbStack 记录](../../operations/orbstack-portforward.md) | 有局部日志、跨副本和本地端口转发证据。 | 增加真正的聚合入口、RBAC、网关证书和 ACK 多副本组合测试。K3s 特有的 egress 接法不用于 ACK。 |

**必须一起处理旧入口。** 当前分支 10003 监听器使用 `tls.RequestClientCert`。port-forward 有额外方法级验证，日志和 exec 不能据此假定同样受保护。ACK 的 CloudCore 使用 hostNetwork。仅依靠 ClusterIP 或普通 Pod NetworkPolicy 无法证明旧入口不可直达。部署前应清点 Argus、指标和对等副本调用方，配发独立证书并按身份限制方法。可在同端口增加仅接受网关 mTLS 的专用路由，逐步收紧原路径。检查节点网络访问范围和 service proxy 授权，在未授权客户端的直连测试通过前，不启用交互功能。现有调用方迁移和证书轮换都要有回退验证。

## 6. 上线顺序与验收

| 阶段 | 工作 | 通过条件 |
|---|---|---|
| 0　离线 | 原版 kubectl、模拟聚合转发、固定响应后端。分开跑仓库流测试。 | 第 7 节记录已获得。 |
| 1　预生产聚合验证 | 先在独立测试环境注册仅处理固定响应的 APIService。测试用户名、组、伪造头拒绝、证书轮换、SAR、discovery、长连接与两种 Upgrade。 | 原 ACK 入口和其他 APIService 无回归。普通用户权限与预期一致。静默 follow 和交互会话跨越 1 分钟及 10 分钟。不能用仅有 metrics API 可用替代验收。 |
| 2　单节点日志 | 用专用命名空间、独立测试 Pod 和一个明确允许的节点。固定日志内容、空日志、404、previous、follow、断线和同名替换。 | 与真实容器内容一致。未授权请求没有产生 EdgeStream 连接。 |
| 3　exec | 使用非特权测试容器。执行固定的无害命令，覆盖非零退出、TTY、stdin EOF、resize、并发、取消、跨副本重连。 | 输出和退出码正确，命令计数恰好一次，流关闭后资源回收。 |
| 4　port-forward | 首先选非 hostNetwork 测试 Pod，对固定测试服务执行多次 TCP 往返。检查多端口、多连接、断开后重试、旧端能力不足。 | 首次握手和后续数据都成功，跨租户、过期 UID、未授权端口策略均拒绝。真实 ACK 的 GET 和 POST 路径分别验证。 |

每一步都保留原 ACK 和 Argus 验收通道。灰度按节点、命名空间、用户组和动作独立开关。先部署支持新协议且默认关闭的 CloudCore，再启用网关试点。没有必要为验证 URL 前缀升级全量节点。

### 最小负向测试矩阵

| 场景 | 预期结果 |
|---|---|
| 无外层权限 | ACK 拒绝，网关无数据请求 |
| 外层仅 get，内层具有交互权限 | WebSocket GET 被网关补查的外层 create 拒绝，回退 POST 被 ACK 拒绝 |
| 有入口且只有 get pods | Pod GET 成功，三类流均拒绝 |
| 只具备 get pods 和 get pods/log | 只能读取授权 Pod 日志，exec 和端口转发的 GET、POST 都失败 |
| 仅有 get pods/exec，没有 create | 即使客户端回退 POST 也拒绝 |
| 仅有 create pods/exec 和 Pod 读取 | WebSocket GET 不通过，SPDY POST 可按 create 策略单独获准。不能由 GET 的失败推断最终命令结果 |
| 跨命名空间、resourceNames 不匹配、未授权组 | 始终拒绝，不能通过直接访问聚合 URL 提权 |
| 身份头伪造、普通用户证书直接访问网关或 CloudStream | TLS 或身份检查失败 |
| 同一 IP 的两个节点、陈旧隧道、同名 Pod UID 变化 | 只命中绑定目标，无法确认时明确失败 |
| SAR 超时、证书过期、不可用副本、队列过载 | 失败关闭，服务端不重放命令，不回退旧入口 |
| 既有 Argus、监控、云节点和原 ACK context | 不因启用、停用网关或证书轮换而中断 |

**回退顺序**　关闭新入口并撤销入口 RoleBinding，停止新会话，排空或关闭存量流。客户端切回 ACK。若需卸载，先移除对应 APIService，再下线 Service 和 Deployment，避免留下不可用的聚合发现记录。只回滚本次启用的 CloudCore 变更，保留旧调用方依赖。复测发现、普通 ACK 操作和 Argus。

## 7. 已完成的验证及缺口

本地实验使用 kubectl v1.33.9、上游 Kubernetes Go 模块 v0.33.3、独立临时 kubeconfig 和回环地址。模拟服务器只返回固定数据，未连接 ACK 或执行容器命令。用上游 UpgradeAwareHandler 模拟前置代理的普通与升级分支，固定测试身份。执行 3 轮常规测试及 1 轮竞态测试均通过。

| 用例 | 实测 |
|---|---|
| kubeconfig URL 加 P | 发现、获取 Pod 和三个子资源均保留前缀 |
| 上游 [RequestInfoFactory](https://github.com/kubernetes/kubernetes/blob/v1.33.3/staging/src/k8s.io/apiserver/pkg/endpoints/request/requestinfo.go) | 9 种带前缀的请求都解析为外层 `edgestreamgateways/proxy`，GET 对应 get，POST 对应 create。组版本发现为非资源 GET。只验证了请求属性，未运行 ACK 授权器 |
| logs -f | 收到两行固定日志 |
| exec | WebSocket v5 和强制 SPDY 均保留含空格的参数边界、stdout、stderr 及退出码 7 |
| port-forward | 默认 WebSocket 和强制 SPDY 每种模式在同一会话中先后完成两条本地 TCP 连接的数据往返 |
| 模拟统一拒绝 403 | 客户端尝试从 GET 回退 POST，两次均被拒绝，模拟执行和 TCP 连接次数没有增加 |
| 断开 | 结束模拟客户端时出现 closed connection 和 WebSocket 1006 日志，尚未证明所有断开路径都无泄漏 |

现有仓库在 Linux 隔离环境运行下列命令通过，和上述模拟实验相互独立。

```sh
GOWORK=off go test -mod=vendor -count=1 -gcflags=all=-l -timeout=110s \
  ./cloud/pkg/cloudstream ./edge/pkg/edgestream ./pkg/stream/...
```

**尚未验证**　真实 ACK 注册、前置代理 mTLS、真实低权限用户和 SAR 拒绝、CONNECT 准入等效性、长连接超时、三副本切换、真实容器交互及端口转发。本次没有变更 ACK 资源、客户端配置、CloudCore 或 EdgeCore。

## 8. 如果禁止注册任何 APIService

保持相同的核心路径白名单、SAR、CloudCore 适配器和 RBAC 测试矩阵，独立部署 HTTPS 网关，专用 context 指向受控的网关域名。只接受经过安全评审且 ACK 能验证的短期**用户**令牌。由网关用专有 SA 创建 [TokenReview](https://kubernetes.io/docs/reference/access-authn-authz/authentication/#webhook-token-authentication)，明确校验认证结果和目标 audience，再把返回的真实用户信息用于 SAR。凭证不得落盘或向边缘转发。需要单独评估令牌签发、受众、网络可达性及吊销策略。

当前使用的是 X.509。TokenReview 不能验证客户端证书，也不能把原 kubeconfig 证书直接转换为等价用户令牌。因此备选方案取决于 ACK 是否能提供满足条件的用户身份源。严禁用共享管理员令牌替代用户授权。如果必须保留原证书、原入口和原始路径，且不能注册新 API 或改动控制面，当前没有验证过的透明接管方案。
