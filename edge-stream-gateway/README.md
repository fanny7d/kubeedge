# edge-stream-gateway 预生产灰度

通过独立的聚合 API 和 kubeconfig 路径前缀，用原版 kubectl 调试一个固定的非 hostNetwork 测试 Pod。网关使用 ACK 认证的用户身份逐项检查权限。[共享模式](shared.md)通过节点端口选择对应共享副本，独立模式固定使用该节点的第二条隧道。代码只实现了[设计草案](../docs/proposals/sig-networking/ack-edge-kubectl.md)的单 Pod 试点范围。

## 客户端

以下示例将一份额外的配置和原 kubeconfig 合并读取，不覆盖当前 context。已有的客户端证书和私钥留在原 kubeconfig。脚本输出只有集群 CA、服务器设置、上下文及原用户的引用。示例要求原配置中的用户已经被允许访问试点。

```sh
umask 077
mkdir -p "$HOME/.kube/edge-stream-pre"
deploy/context.sh ACK ACK-Edge-Pre > "$HOME/.kube/edge-stream-pre/context.json"
export KUBECONFIG="$HOME/.kube/edge-stream-pre/context.json:$HOME/.kube/config"
kubectl --context ACK-Edge-Pre logs stream-probe --timestamps --tail=3
kubectl --context ACK-Edge-Pre logs stream-probe -f --tail=1
kubectl --context ACK-Edge-Pre exec -it stream-probe -- /app check
kubectl --context ACK-Edge-Pre exec stream-probe -- /app exit7
```

最后一个命令预期以 7 退出。测试容器是一个无 shell 的 Go 程序。业务 Pod、其他命名空间、资源列表、控制器、Service、attach 和任意代理请求都不在许可范围。普通运维仍用原 context。

**当前 ACK 灰度使用原生 CloudStream。** 试点启用 `SHARED_CLOUDSTREAM` 或 `ISOLATED_CLOUDSTREAM` 之一，同时启用 `ENABLE_PORT_FORWARD` 和 `ENABLE_EXEC`，关闭 `ENABLE_PROBE_RELAY`。网关终止客户端的 WebSocket 或 SPDY 复用协议，逐条检查目标端口和 RBAC，再通过 CloudCore 的 `/portForward` 连接 Edged 和容器运行时。每条数据流仅允许 TCP 8080，最长 35 秒，每个网关副本最多并行 4 条。客户端可以为其他端口建立本地监听，真正的拒绝发生在发起数据连接时。原生转发不要求 exec。测试 Pod 的 exec 仅允许 `/app check` 和 `/app exit7`。

[原生灰度记录及回退](native-canary.md)给出当前版本、证书、实际连接验证和授权范围。[早期兼容模式验证](validation.md)记录旧后端缺少 `/portForward` 时使用的固定辅助命令。两种模式互斥。失败或拒绝均不会自动切换。两个试点开关都关闭时的普通透传模式没有逐端口限制，不适用于仅批准 8080 的环境。

```sh
kubectl --context ACK-Edge-Pre port-forward --address 127.0.0.1 pod/stream-probe 18080:8080
curl --noproxy '*' http://127.0.0.1:18080/
```

## 身份与授权

- [Kubernetes 聚合认证](https://kubernetes.io/docs/tasks/extend-kubernetes/configure-aggregation-layer/)先在原 API Server 认证用户并检查外层权限。网关按 kube-system 中的 requestheader 专用 CA、允许的代理证书 CN、用户名、组及可用的 UID 和 extra 配置认证转发请求。每 30 秒加载一次信任与服务证书，连续 5 分钟不能刷新就拒绝请求。TLS 监听端口 8443，8081 只提供 readiness，不接收数据请求。
- 仅允许 ALLOWED_USERS 中逐个列出的身份。网关用 [SubjectAccessReview](https://kubernetes.io/docs/reference/kubernetes-api/authorization-resources/subject-access-review-v1/) 复核每个核心子资源。缺失权限、授权器错误、身份不可信、节点或 Pod UID 变化、归属不明确均停止。WebSocket GET 补查外层 create 和目标的 get、create。SPDY POST 独立校验 create。已有会话不随 RoleBinding 删除立即中断。
- 试点启用交互功能前核对目标环境的 CONNECT 准入控制。SAR 不会执行原生 CONNECT 准入链。网关记录用户、组、动词、目标 UID、授权结果、耗时，不在审计行打印命令或日志正文。authorized 仅表示请求获准，验收仍需检查客户端输出、退出状态和响应 UID。
- 仅允许单一受控的非宿主机网络 Pod。目标命名空间、Pod 和节点信息只由受信配置提供。独立入口要求网关专用证书。网关重建日志 UID 头，CloudCore 复查 Pod，EdgeStream 校验本地目标，Edged 在接收请求和最终选择容器时核对 UID。共享旧入口的日志和 exec 认证不在本次切换范围。
- 不给网关 SA 读取 Secret、执行命令、节点代理或用户模拟权限。网关只能读取一个 Pod、一个节点、两个指定 ConfigMap 和一个 Endpoints，并创建 SAR。独立模式只连接固定 Service 并检查节点 UID 和 Ready。共享模式和兼容模式查询 Endpoints 与 tunnelport。未开启全局 Pod 查询。节点重连时新请求重新解析，避免自动重放旧执行。
- ENABLE_EXEC、ENABLE_PORT_FORWARD 和 ENABLE_PROBE_RELAY 默认关闭。开启试点兼容模式必须显式同时启用三个开关，PROBE_IMAGE 必须为 digest 引用，镜像引用和运行时 imageID 都必须匹配。每副本最多 16 个并发请求，目标会话上限 15 分钟，显式 timeout 可以缩短时限。升级协议自身也会调整连接的期限，长时间空闲和撤权时的主动回收仍应专项测试。

## 构建与隔离测试

本目录是独立模块，使用 Kubernetes v0.33.3。保留根仓库现有 vendor 和 go.work。

```sh
export GOWORK=off
go test -count=1 ./...
go test -race -count=2 ./...
go vet ./...
integration/kind.sh
```

隔离测试依赖 Go、Docker、kind、kubectl、openssl、jq、envsubst 及 Python 3。在临时 kind 集群内编译当前分支的 CloudStream 与 EdgeStream，注册独立的 APIService，使用仅获 port-forward 权限的短期服务账号。先拒绝 exec，然后分别用 WebSocket 和 SPDY 建立转发，每个会话发两次 HTTP 请求并对比真实 Pod UID。脚本为 kind 显式指定临时 kubeconfig，退出时清理。默认镜像使用本次 ARM64 实验的 kind 节点摘要，其他平台可设置 KIND_IMAGE 和 CLOUD_ARCH。

[测试适配器](integration/cloudstream_test.go.in)通过 Go overlay 编译，仅进入临时集群。云边 WebSocket 在同一测试容器内，CloudStream 使用测试用内存节点映射。Edged 回环端点通过固定路由接到 kind 自身的 kubelet 和测试 Pod，最后一跳未在真实盒子的 Edged 上运行。此适配器不应进入 ACK。两条升级链的客户端、网关、聚合层、CloudStream、EdgeStream、TCP 请求及真实测试 Pod 都参与测试。

## 基础部署与回退

独立灰度还需要[独立实例和入口](native-canary.md)中的步骤。此处的基础清单默认关闭交互功能。

清单分阶段使用。以下命令中的镜像、UID 等环境变量应从当前候选环境重新取得。禁止将客户端密钥、发行 CA 私钥、临时令牌或展开后的配置放进代码库。

1. 为云端和探针分别设置 GOARCH，指定 GOOS=linux、CGO_ENABLED=0，用 `go build -trimpath -ldflags='-s -w' -o <构建目录>/binary .` 编译网关。把最后一个参数改为 `./cmd/probe` 编译探针。使用各自独立的目录和本目录 Dockerfile 构建，推送到受控镜像库并记录 digest。
2. 确认控制面共享范围和目标节点，检查 APIService、命名空间及角色名无冲突。创建 deploy/namespace.yaml。设置 TARGET_NODE、PROBE_IMAGE，展开 deploy/probe.yaml。等待 Pod Ready，核对独立 IP 和镜像摘要。设置 TARGET_UID、TARGET_NODE_UID、CLOUD_ARCH、GATEWAY_IMAGE 及 JSON 数组 ALLOWED_USERS，展开 deploy/access.yaml。示例角色限定 stream-probe。
3. 在受保护的目录调用 `deploy/certs.sh <新目录>` 生成两条独立的测试签发链。gateway-serving TLS Secret 使用 serving.crt 和 serving.key。gateway-upstream Secret 只包含现有 CloudStream 的公开 CA（ca.crt）、本试点的 client.crt（tls.crt）和 client.key（tls.key）。原生转发要求 CloudCore 另行信任 client-ca.crt 并限定 CN 为 edge-stream-pre-gateway。无需复制任何控制面私钥。服务器叶证书为 90 天，CA 为 100 天。到期前应更新信任并轮换证书，或者按下方顺序卸载。
4. 通过 envsubst 展开 deploy/gateway.yaml，先等两个副本就绪。将 serving-ca.crt 的单行 base64 值设为 SERVING_CA_BASE64，最后展开 deploy/registration.yaml。创建后检查 APIService Available 和全局 API 发现，失败应先移除这一个新注册。网关上游证书在启动时加载，轮换后需逐个替换网关副本。
5. `python3 deploy/test-rbac.py` 生成五组临时 ServiceAccount、Role 和 RoleBinding。测试时将这些 SA 的完整用户名临时加入 ALLOWED_USERS，使用短期 TokenRequest 验证元数据、日志、exec、转发和联合权限。逐项开启功能，验收后撤销临时绑定并移除临时用户。脚本生成的对象不包含令牌。
6. 回退时先关闭新会话并移除入口授权，排空连接后删除 v1alpha1.stream.edge.nxin.com。确认其他 APIService 正常，再删除本试点的 Deployment、Service、Secret、Pod 和独立 RBAC。deploy/access.yaml 包括 kube-system、kubeedge 和集群级的授权，删除命名空间不能覆盖这些对象。不要改动共享 CloudCore 或已有业务。
