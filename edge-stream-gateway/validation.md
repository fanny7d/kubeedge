# ACK 早期兼容模式验证记录

> 此处保留切换前的实测结果。后续验证见[独立 CloudCore 原生灰度](native-canary.md)。

2026-12-22，北京时间。代码基线 `fanchao/ack-kubeedge-20261211`，提交 `c73136351`，新增独立模块位于工作区。当前验证限定预生产分组的 `pro-771760055696`，节点 UID 为 `84c1976b-0e12-4364-90dc-b69e8467febd`。

## 当时的部署

| 项目 | 结果 |
|---|---|
| ACK 版本 | v1.33.3-aliyun.1，kubectl v1.33.9 |
| APIService | v1alpha1.stream.edge.nxin.com，Available=True，使用 caBundle |
| 网关 | edge-stream-pre/edge-stream-gateway，两个副本在不同云节点，均 Ready，重启次数为 0 |
| 测试 Pod | edge-stream-pre/stream-probe，容器 probe，独立网络，未挂载 SA 令牌或宿主机目录 |
| 测试 Pod UID | `0a2895f3-50d3-42af-8d1b-031e17fcea09` |
| 访问范围 | 仅原 ACK 证书用户和上述 Pod。临时测试用的 5 个 SA、Role、RoleBinding 已删除 |
| 服务证书 | 2027-03-22 20:10:52 北京时间到期。到期前需轮换或移除 APIService，避免影响共享 API 发现 |

两个镜像都以摘要部署在 `nxin-acr-registry.cn-beijing.cr.aliyuncs.com/kubeedge/edge-stream-gateway`。

| 平台 | 镜像摘要 |
|---|---|
| 网关 linux/amd64 | `sha256:b6f8340b5d3007fa949805b38ec4f93fbb13d03fb809b6cba430bcea07ef9610` |
| 探针 linux/arm64 | `sha256:b79e8b64e098f673af8f98bbdd6856a3bf0702b52dae73d28bf88f10da2ec429` |

## 真实 ACK 和边缘节点

| 场景 | 实测结果 |
|---|---|
| 用户身份 | 网关的用户名和组与原 context 的 auth whoami 匹配。分别验证个人 X.509 和短期 ServiceAccount 令牌。没有使用共享管理员身份转发 |
| 前置代理身份伪造 | 直接连网关的测试使用缺失证书及其他 CA 的证书，均在 TLS 层被拒绝 |
| 子资源权限 | 只有 Pod 查看权限的账号不能读日志。日志账号不能 exec。只有 exec 或只有 portforward 的账号都不能开启兼容转发。两种协议均验证 |
| 权限撤销 | 去掉测试用户的 pods/log 后下一次查询被拒，恢复后可读。另在同一转发会话中移除 pods/exec，下一条 TCP 连接被拒 |
| 同名 Pod 替换 | 首版隔离探针经授权重建后，原 UID 绑定返回 409。重新核对镜像、节点和 UID 后切换新绑定 |
| 日志 | tail、timestamps、请求超时时间及 follow 可用，连续两行 tick 间隔约 10 秒，UID 匹配 |
| 执行 | WebSocket GET 和 SPDY POST 均可用。标准输出、标准错误、退出码 7 和带伪终端的 check 通过。未开放 shell、其他命令或直接发起 relay |
| 兼容端口转发 | WebSocket 与强制 SPDY 各一条隧道，每条隧道两次独立 HTTP 请求，均从容器自身 127.0.0.1:8080 收到匹配 UID。8081 在数据流建立时被拒 |
| 清理后复核 | 原 ACK 用户通过独立 context 重新执行 logs -f、exec -it 和上述四次 HTTP 请求。69 个 APIService 全部可用，CloudCore 原镜像 3/3，节点 Ready，原 yunhe-pro-pre-ack 业务 16/16，其他原有 3 个 Pod 均 Ready |

## 两条端口转发链的差异

共享 ACK 的原 CloudCore 对 `/portForward` 返回 HTTP 404。未替换原 CloudCore、EdgeCore 或业务。试点通过显式开关启用固定的 `/app relay-8080`，每次握手及每条数据流复核两组授权，禁止选择其他主机、端口或命令。每条连接最长 30 秒。在验证过程中发现 WebSocket 可能自动回退到 SPDY，已修正 101 与 Hijack 的顺序，加入无回退客户端的单独回归测试，并检查真实网关的 GET 和 POST 记录。

独立 kind 集群使用当前分支 CloudStream 和 EdgeStream 的原生转发，真实聚合 API、仅有端口权限的用户、双向 TLS、WebSocket 隧道、kind kubelet 和测试容器参与，exec 被拒，转发四次 HTTP 往返均通过。测试使用内存节点映射和 Edged 回环适配器，详情见[隔离测试说明](README.md)。测试集群均已移除。

## 使用限制

- 共享 ACK 的真实 Edged 原生端口转发还需支持该路由及专用客户端证书的 CloudCore 版本。当前试点不支持任意业务 Pod 或任意端口。
- 旧 CloudCore 的日志接口只接受 Pod 名称，仍需补足端到端 UID 校验和旧入口身份校验。SAR 无法重放 CONNECT 准入。未进行集群级流量压测、长时间空闲、网关故障切换或永久授权等效性测试。
- 上游库在部分客户端主动退出时会记录 closed network connection。已核对响应及退出码，尚未进行长期连接泄漏测试。
- go test、go vet、三轮 race、独立 kind 集成脚本均通过。本次未推送 Git 分支或创建 PR。
