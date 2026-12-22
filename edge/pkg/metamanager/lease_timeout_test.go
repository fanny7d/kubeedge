package metamanager

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kubeedge/beehive/pkg/common"
	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/edge/pkg/common/modules"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/config"
)

// A remote request uses a different ID. A lost response must wake the original
// Edged caller before its one-minute timeout so it can renew on the new socket.
func TestLeaseTimeoutNotifiesOriginalCaller(t *testing.T) {
	const upstream = "lease-timeout-test"
	beehiveContext.AddModule(&common.ModuleInfo{ModuleName: upstream, ModuleType: common.MsgCtxTypeChannel})
	defer beehiveContext.Cleanup(upstream)
	previous := config.Config
	defer func() { config.Config = previous }()
	config.Config.ContextSendModule = upstream
	config.Config.RemoteQueryTimeout = 1
	m := &metaManager{}
	req := model.NewMessage("").BuildRouter(modules.EdgedModuleName, modules.MetaGroup, "kube-node-lease/lease/test", model.UpdateOperation)
	go func() {
		msg, err := beehiveContext.Receive(modules.MetaManagerModuleName)
		if err == nil {
			m.processRemote(msg)
		}
	}()
	response, err := beehiveContext.SendSync(modules.MetaManagerModuleName, *req, 3*time.Second)
	require.NoError(t, err)
	require.Equal(t, req.GetID(), response.GetParentID())
	require.Equal(t, model.ResponseErrorOperation, response.GetOperation())
	require.Contains(t, response.GetContent(), "timeout")
}

func TestNodeLeaseTimeoutScope(t *testing.T) {
	const node = "kube-node-lease/lease/test"
	require.Equal(t, 10*time.Second, remoteQueryTimeout(node, time.Minute))
	require.Equal(t, 10*time.Second, remoteQueryTimeout(node, 0))
	require.Equal(t, time.Second, remoteQueryTimeout(node, time.Second))
	for _, other := range []string{"apps/lease/leader", "kube-node-lease/configmap/settings", "default/secret/token"} {
		require.Equal(t, time.Minute, remoteQueryTimeout(other, time.Minute))
	}
}
