# 共享 CloudCore 试点

共享模式沿用 [独立灰度](native-canary.md) 的单个 Pod、用户列表、命令和 TCP 8080 限制。独立实例保留用于回退。客户端仍使用 ACK-Edge-Pre。普通 ACK context 不会被改写。

1. 对现有 ACK 定制 Helm Chart 应用 [模板增量](deploy/ack-shared-chart.patch)。生产镜像保留原发行镜像中的工具、文件布局和入口，只替换 /usr/local/bin/cloudcore。不要把独立实例的 scratch 镜像或 --isolated-stream 参数用于共享部署。
2. cloudCore.streamProbe.clientCA 使用网关专用公开 CA 的 PEM。cloudCore.streamProbe.binding 是 [独立实例](deploy/isolated.yaml) 中七个绑定变量的名称和值，包括 TARGET_NODE、TARGET_NAMESPACE、TARGET_POD、TARGET_UID、TARGET_CONTAINER、TARGET_IMAGE、NODE_CERT_SHA256，另加 GATEWAY_CLIENT_CN。不要放入任何私钥。证书或绑定变化后需要重新滚动。CloudCore 将于原 10003 上逐请求验证专用证书和目标，其他工作负载的原有入口保持原样。
3. 在 10004 端校验目标节点的客户端证书、节点名、指纹、协议能力。发布端口期间继续收发心跳。共享模式只允许已通过验证的目标会话，若处理期间会话更换则中止本次请求。查验各副本 Tunnel published / Tunnel ended 记录，并与 Ready 节点的 kubeletEndpoint、tunnelport 映射和 CloudCore 就绪地址交叉检查。
4. 按 [共享网关补丁](deploy/shared-gateway-patch.yaml) 更新现有网关。gateway-upstream 需提供共享 CloudStream 的服务 CA 和网关专用客户端证书、私钥。网关通过 Node、tunnelport 和 Endpoints 解析归属副本并核对 cloudcore.kubeedge.svc。所有请求按原用户做权限复核。不能将未授权请求回落到旧 relay。
5. 用 logs、exec、[两种协议的真实转发](integration/forward.py) 及权限拒绝测试验收。要求真实请求出现在共享副本日志，独立实例的对应计数不变。需要回退时先用[独立模式补丁](deploy/isolated-gateway-patch.yaml)和之前的网关摘要恢复原入口，确认可用后再将共享发行版回滚到变更前 revision。禁止整体覆盖共享端口表。
