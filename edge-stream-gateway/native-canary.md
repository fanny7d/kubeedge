# ACK 独立 CloudCore 单节点灰度

2026-12-22，北京时间。分支 `fanchao/ack-kubeedge-20261211`，基线 `c73136351` 加工作区变更。只在 `pro-771760055696` 和 `edge-stream-pre/stream-probe` 验收。共享 CloudCore 的 3 个副本、ACK 控制面、原 6 个 Envoy 监听规则和业务 Pod 均保留。没有扩批。

## 从当前 Mac 复验

以下命令只在当前子进程中合并读取 kubeconfig。原凭据继续由 ACK 认证。

```sh
(
  export KUBECONFIG="$HOME/.kube/edge-stream-pre/context.json:$HOME/.kube/config"
  kubectl --context ACK-Edge-Pre logs stream-probe --tail=2 --timestamps
  kubectl --context ACK-Edge-Pre exec -it stream-probe -- /app check
  kubectl --context ACK-Edge-Pre port-forward --address=127.0.0.1 pod/stream-probe 18080:8080
)
```

在另一个终端执行 `curl --noproxy '*' http://127.0.0.1:18080/`。期望 HTTP 200 和 `forward-ok 0a2895f3-50d3-42af-8d1b-031e17fcea09`。首个终端按 Ctrl+C 结束。可以用 [integration/forward.py](integration/forward.py) 验证两个协议，每种协议两次独立请求。原 `ACK` context 的默认 kubelet 路由不变。

## 版本及连接

| 对象 | 标识 |
|---|---|
| CloudCore，独立 1/1 | `v1.23.1-nxin.9-rc.9.stream.3`，`cloudcore@sha256:22d10ba6dfa5809fb979ab52762ffd9de16931bf32f183670fc7fc1875a42def` |
| 网关，2/2 | `edge-stream-gateway@sha256:f92c7cfe22419102a3f063bd335d7498eed9ad321cef4159447d85d54b7dcb88` |
| EdgeCore，linux/arm64 | `v1.23.1-nxin.9-rc.9.stream.2`，二进制 SHA-256 为 `7c2b7c9c8c23791f4107e27bd79ef239cd326a9faa7e3ac4247a4f10c8f12f8a` |
| 原测试 Pod | `edge-stream-gateway@sha256:b79e8b64e098f673af8f98bbdd6856a3bf0702b52dae73d28bf88f10da2ec429` |
| 共享 CloudCore，3/3 | 原 Deployment generation 474，`cloudcore@sha256:4f088dd84f2170eaa24048e6744586942b4e35535650159a5cd17b29bbcf30fc` |

镜像位于 `nxin-acr-registry.cn-beijing.cr.aliyuncs.com/kubeedge`。云端与网关使用 amd64。EdgeCore 只切换此机的二进制，未发布全量升级任务。

- 客户端用 APIService `v1alpha1.stream.edge.nxin.com` 和独立路径前缀。网关校验聚合前置代理证书，按 ACK 提供的用户和组做 SubjectAccessReview。访问名单已恢复为原 ACK 用户。
- 网关只连接 `cloudcore-stream-pre.edge-stream-pre.svc:10003`，双向 TLS 要求专用签发链及客户端 CN `edge-stream-pre-gateway`。独立 CloudCore 只启用 CloudStream，其服务账号仅获指定 Pod 的 get 权限。
- 节点保留原 10000 和 10004，另经 `cc-stream-pre-771760055696.web.nxin.com:443` 进入独立实例 10004。Envoy 精确匹配 SNI 并透传，CloudCore 校验客户端证书链、节点 CN、组织、证书指纹和会话能力。无新增负载均衡、DNS 记录或公网端口。
- 首批服务和客户端证书在 **2027-03-22 20:10（北京时间）** 起到期，独立 CloudCore 服务证书在同日 20:42 到期。到期前需轮换或退出试点。节点证书重签后需核对身份并更新指纹。服务重建及节点更换证书后应重验隧道。

## 实测

| 检查 | 结果 |
|---|---|
| 身份与发现 | 最终 7 次已授权的原用户请求，用户名和组与 ACK whoami 匹配。69/69 个 APIService 可用。5 组临时 SA、Role、RoleBinding 和本机测试令牌文件已删除 |
| 日志和 UID | tail、timestamps 和 follow 正常，连续三条 tick 间隔约 10 秒。节点端正确 UID 返回 200，错误或重复 UID 返回 409。云端缺失及重复 UID、同名替换和容器选择前身份变化有回归测试。未重建现场 Pod 来模拟替换 |
| exec | WebSocket GET 与 SPDY POST 均取得正确 UID、标准输出、标准错误，退出码 7 透传。伪终端 check 通过。直接调用旧 relay 命令被拒 |
| 原生 port-forward | 两种协议各两次 HTTP 往返，均返回预期 UID。只具备入口、Pod get 和 pods/portforward 权限的账号可用，读取日志和 exec 均被拒。仅有 exec 的账号不能转发。8081 在实际建立数据流时被拒 |
| 动态撤权 | 首条 TCP 连接返回 200。删除临时账号的 pods/portforward 权限后，同一个 kubectl 监听上的下一条 TCP 连接被拒 |
| 证书 | 443 无证书握手失败。节点持有效证书但缺少会话声明时返回 403。独立 10003 对无证书以及同一受信 CA 签发但 CN 错误的客户端都在 TLS 层拒绝 |
| 回连及回收 | 独立 CloudCore 重建时，443 从 20:54:53.854 到 20:54:57.448 自动回连。10000、10004 仍在线。最终实例观察到 30 条连接创建、30 条删除，其中 13 条走原生 portForward。网关按连接记录传给客户端的字节数，客户端主动关闭与超时分开记录 |
| 业务 | 20:44:01 至 20:57:39 共 126 次 ACK 采样。全部 Ready、TaskManager=true，无资源压力，5 个 Pod UID、就绪数和重启次数保持一致。主业务 16/16，其余原有 3 个容器及测试容器均 Ready。前后 20 个 CRI 容器 ID 相同，7 个 /infer 挂载与宿主目录设备号 45826、inode 910369、链接数 3 一致。EdgeCore 与 containerd 均 active，EdgeCore 只重启一次。未测试实际摄像机录像或推理结果 |

### 共享隧道端口冲突

20:44:21 原共享 CloudCore 的 10352 副本更新 Node 状态遇到 resourceVersion 冲突。旧代码等待 20 秒再试，期间未进入 WebSocket 读取循环。EdgeCore 等待 15 秒后超时，20:44:37 重连到 10354 副本。旧副本 20:44:41 才读到 EOF，节点记录仍为 10352。根据两边日志、活动连接及副本映射，使用节点 UID、resourceVersion 和原值作为前提，仅修正该节点 `status.daemonEndpoints.kubeletEndpoint.Port` 至 10354，复查保持一致。未改共享 tunnelport ConfigMap。

新代码在发布端口时即处理心跳，端口发布前不接收转发，连接断开会取消 API 重试。遇到冲突时重新读取资源，若节点 UID 或归属端口已变就停止旧写入。真实 WebSocket 配合阻塞及冲突模拟的节点 API 验证通过。**本次独立模式跳过共享端口登记，未在共享三副本部署该修复。** 后续共享入口重连仍有复发可能。

## 部署和回退要点

1. 基础授权和 APIService 见 [README](README.md)。记录节点和测试 Pod UID、镜像摘要、EdgeCore 配置及二进制哈希、容器 ID、挂载和现有路由。严格限定独立的非 hostNetwork 探针。
2. 用独立服务 CA 签发两个 serverAuth 叶证书，SAN 分别为精确 SNI 和内部 Service 名。Secret `cloudcore-stream-pre-tls` 中使用 `edge.crt`、`edge.key`、`gateway.crt`、`gateway.key`、节点公开 CA `edge-ca.crt` 和网关专用公开 CA `gateway-ca.crt`。ConfigMap `native-stream-ca` 的 `ca.crt` 为独立服务 CA 公钥证书。CA 私钥不入集群或 Git。
3. 设置 CLOUD_ARCH、CLOUD_IMAGE、TARGET_NODE、TARGET_UID、PROBE_IMAGE 和节点证书 DER 的小写 SHA-256 值 NODE_CERT_SHA256，展开 [isolated.yaml](deploy/isolated.yaml)。检查 /readyz，等待附加隧道后再检验 /connected。云端只启动 `--isolated-stream`。
4. 在 `envoy-gateway-system/eg` 的监听列表末尾增设唯一的 `cc-stream-pre-771`，协议 TLS，443，模式 Passthrough，只匹配 TUNNEL_SNI，allowedRoutes 仅限标签 `kubernetes.io/metadata.name=edge-stream-pre` 的命名空间和 TLSRoute。[tunnel.yaml](deploy/tunnel.yaml) 使用同一精确主机名。要求 Gateway Programmed 及 TLSRoute Accepted、ResolvedRefs。比对原监听规则及各自绑定数。
5. 边缘本机用 `KUBEEDGE_STREAM_CANARY` 指向只读 JSON。字段为 Server（精确域名加 :443）、CAFile（服务 CA 公钥证书路径）、Node、Namespace、Pod、UID、Container。附加隧道只接受目标 Pod 的日志、两条固定命令和原生转发路径。网关用 GATEWAY_IMAGE 与 ALLOWED_USERS 展开 [isolated-gateway-patch.yaml](deploy/isolated-gateway-patch.yaml)，按 strategic merge 更新已有 Deployment。只在该网关逐流限制 8080，签发私钥和网关客户端密钥必须受到保护。
6. 回退时先停止灰度新请求，撤回网关独立模式及相应投影卷，恢复切换前保存的网关镜像和授权。若恢复旧兼容模式，需要同时具备 exec 和 portforward 权限。原网关镜像摘要和旧路径见[切换前记录](validation.md)。彻底撤出试点时先移除该 APIService 并验证全局发现。
7. 如需回退该机，核实主机名、备份哈希和配置差异。备份为 `/usr/local/bin/edgecore.before-native-stream-02` 和同路径附加 `.yaml` 的文件。旧二进制 SHA-256 为 `44b2ac45811bec3d33045065f13bfeba0416506472a3c12529972ad7cf6af579`。本次原 YAML 仅 edgecoreVersion 自动更新。撤销本次 `/etc/systemd/system/edgecore.service.d/85-native-stream.conf` 后重新加载 systemd，原子恢复原二进制并重启 EdgeCore。复核 Ready、端口归属、原容器和挂载。只撤除本次 TLSRoute 和新增的单一监听，禁止用旧快照整体覆盖共享 Gateway。再清理独立实例、服务和其专用凭据。

## 回归测试

Linux 下运行以下测试。仓库中既有 gomonkey 测试需要关闭内联。网关是独立模块。

```sh
GOWORK=off go test -mod=vendor -race -gcflags=all=-l -count=3 ./cloud/pkg/cloudstream ./pkg/stream/... ./edge/pkg/edgestream
(cd edge-stream-gateway && GOWORK=off go test -race -count=3 ./... && GOWORK=off go vet ./...)
```

三轮竞态检查通过。覆盖 exec EOF 和取消、端口归属变化、阻塞期间心跳、日志 UID、证书绑定、SPDY 数据流和错误流。未做多租户开放、共享 CloudCore 滚动发布、长时间负载测试或真实业务命令执行。SAR 检查不重放原生 CONNECT 准入链。
