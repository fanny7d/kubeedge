package stream

const (
	SessionKeyHostNameOverride = "SessionHostNameOverride"
	SessionKeyInternalIP       = "SessionInternalIP"
	SessionKeyPortForward      = "X-KubeEdge-Port-Forward"
	SessionKeyHTTPStatus       = "X-KubeEdge-HTTP-Status"
)

const (
	MessageTypeLogsConnect MessageType = iota
	MessageTypeExecConnect
	MessageTypeMetricConnect
	MessageTypeData
	MessageTypeRemoveConnect
	MessageTypeCloseConnect
	MessageTypeAttachConnect
	// 仅在云边双方协商后使用，保持原消息编号不变。
	MessageTypeHTTPStatus
	MessageTypePortForwardConnect
)
