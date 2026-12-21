# OrbStack 的原生 kubectl port-forward

本地验证范围为单副本 CloudCore 和一个边缘节点 `asset-880215681553`。
客户端直接使用 kubectl。CloudStream 按 Pod 所属节点找到 EdgeStream 隧道，
由 Edged 在回环地址交给 CRI 处理。云边复用已有隧道，设备只运行 EdgeCore。

## 构建和启用

CloudCore 和 EdgeCore 都需要包含本次协议扩展。旧 EdgeCore 未声明能力时，
CloudCore 返回 501 并保留原隧道。节点没有可用隧道时返回 503。
普通 CloudCore 构建包含转发处理器，仅在指定 API Server 客户端 CA 和证书 CN 后授权。
K3s 的 agent egress 模式还需要一个节点会话，本地 CloudCore 用 `k3s` 构建标签接入。
该会话仅允许协商出的 kubelet 回环端口，端口随 CloudCore 重建可能变化。

从仓库根目录构建本地 ARM64 CloudCore，使用已有镜像作为运行时基础镜像。
EdgeCore 沿用 Linux ARM64 构建方式，启用 CGO 和 SQLite。

```sh
GOWORK=off GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -mod=vendor -tags k3s -o /tmp/cloudcore ./cloud/cmd/cloudcore
GOWORK=off go test -mod=vendor -tags k3s -gcflags='all=-l' ./pkg/stream ./edge/pkg/edgestream ./cloud/pkg/cloudstream
```

在 OrbStack 已有的 hostNetwork、单副本 CloudCore Helm 配置上合并以下值，镜像选用带该标签的本地构建。
不要将这份覆盖配置用于 ACK。

```yaml
cloudCore:
  portForward:
    existingSecret: cloudcore-orbstack-egress
    clientName: system:apiserver
    k3sSupervisor: wss://127.0.0.1:26443/v1-k3s/connect
```

Secret 位于 `kubeedge` 命名空间，包含以下文件。节点私钥仅用于这个节点，限制 Secret 读取权限。

- `client-ca.crt` 来自本地集群的 `extension-apiserver-authentication` ConfigMap 中的 `client-ca-file`。
- `server-ca.crt` 来自本地集群的 `kube-root-ca.crt` ConfigMap 中的 `ca.crt`。
- `node.crt` 和 `node.key` 使用本地集群的 `kubernetes.io/kube-apiserver-client-kubelet` 签名，客户端用途。
- `serving.crt` 和 `serving.key` 使用 `kubernetes.io/kubelet-serving` 签名，服务端用途，SAN 包含节点名和 InternalIP。

两份证书的主体均为 `O=system:nodes,CN=system:node:asset-880215681553`。
到期或更换集群 CA 前，重新签发对应 CSR，核对主体、用途和 SAN，更新 Secret 后重启本地 CloudCore。
节点身份和服务证书在启动时读取。避免把私钥或 Secret 清单写进仓库。

## 验收

```sh
kubectl --context orbstack -n argus get pod -o wide
kubectl --context orbstack -n argus port-forward svc/nginx 18080:80
```

另开终端检查 HTTP、容器日志和转发连接，完成后在原终端按 Ctrl+C。

```sh
curl --noproxy '*' -fsSi 'http://127.0.0.1:18080/?kubeedge-check'
kubectl --context orbstack -n argus logs deploy/nginx --tail=20 | grep kubeedge-check
kubectl --context orbstack -n kubeedge logs deploy/cloudcore --since=5m | grep -E 'K3s egress|APIServer_PortForward'
```

临时验证版 EdgeCore 通过 `edgecore.service.d/80-orbstack-portforward.conf` 指定二进制。
切回标准版本或恢复 OTA 前先移除此覆盖项，执行 systemd daemon-reload 后重启 EdgeCore。
如需同时恢复旧 CloudCore，先用 `helm --kube-context orbstack -n kubeedge history cloudcore`
核实目标版本。回退至不支持转发的版本会失去该功能。

ACK 灰度前需独立核对 kube-apiserver 到 CloudStream 的路由、客户端 CA 和实际 CN，
以及多副本间 CloudCore 证书的客户端认证用途和服务 DNS。先在单节点验证跨副本转发及断线恢复。
