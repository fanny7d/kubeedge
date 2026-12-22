package edgehub

import (
	"math/rand"
	"time"

	"k8s.io/client-go/util/flowcontrol"
	"k8s.io/klog/v2"

	"github.com/kubeedge/api/apis/componentconfig/edgecore/v1alpha2"
	"github.com/kubeedge/beehive/pkg/core"
	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/edge/pkg/common/modules"
	"github.com/kubeedge/kubeedge/edge/pkg/edgehub/certificate"
	"github.com/kubeedge/kubeedge/edge/pkg/edgehub/clients"
	"github.com/kubeedge/kubeedge/edge/pkg/edgehub/config"
	msghandler "github.com/kubeedge/kubeedge/edge/pkg/edgehub/messagehandler"
	"github.com/kubeedge/kubeedge/pkg/features"
)

// EdgeHub defines edgehub object structure
type EdgeHub struct {
	certManager certificate.CertManager
	rateLimiter flowcontrol.RateLimiter
	enable      bool
}

var _ core.Module = (*EdgeHub)(nil)

var certSync map[string]chan bool

func GetCertSyncChannel() map[string]chan bool {
	return certSync
}

func NewCertSyncChannel() map[string]chan bool {
	certSync = make(map[string]chan bool, 1)
	certSync[modules.EdgeStreamModuleName] = make(chan bool, 1)
	return certSync
}

func newEdgeHub(enable bool) *EdgeHub {
	NewCertSyncChannel()
	return &EdgeHub{
		enable: enable,
		rateLimiter: flowcontrol.NewTokenBucketRateLimiter(
			float32(config.Config.EdgeHub.MessageQPS),
			int(config.Config.EdgeHub.MessageBurst)),
	}
}

// Register register edgehub
func Register(eh *v1alpha2.EdgeHub, nodeName string) {
	// Initialize the hub configuration
	config.InitConfigure(eh, nodeName)
	// Initialize the message handler
	msghandler.RegisterHandlers()
	// Register self to beehive modules
	core.Register(newEdgeHub(eh.Enable))
}

// Name returns the name of EdgeHub module
func (eh *EdgeHub) Name() string {
	return modules.EdgeHubModuleName
}

// Group returns EdgeHub group
func (eh *EdgeHub) Group() string {
	return modules.HubGroup
}

// Enable indicates whether this module is enabled
func (eh *EdgeHub) Enable() bool {
	return eh.enable
}

func (eh *EdgeHub) RestartPolicy() *core.ModuleRestartPolicy {
	if !features.DefaultFeatureGate.Enabled(features.ModuleRestart) {
		return nil
	}
	return &core.ModuleRestartPolicy{
		RestartType:            core.RestartTypeOnFailure,
		IntervalTimeGrowthRate: 2.0,
	}
}

// Start sets context and starts the controller
func (eh *EdgeHub) Start() {
	eh.certManager = certificate.NewCertManager(config.Config.EdgeHub, config.Config.NodeName)
	eh.certManager.Start()
	for _, v := range GetCertSyncChannel() {
		v <- true
		close(v)
	}

	// Beehive Receive cannot be cancelled. Keep one consumer for the lifetime
	// of the module, so a reconnect cannot leave an old writer waiting for work.
	outgoing := make(chan model.Message)
	go eh.receiveFromEdge(outgoing)
	var rotated <-chan struct{}
	if eh.certManager.RotateCertificates {
		rotated = eh.certManager.Done
	}
	interval := time.Duration(config.Config.Heartbeat) * time.Second
	if interval <= 0 {
		interval = 15 * time.Second
	}
	var backoff time.Duration
	for beehiveContext.GetContext().Err() == nil {
		client, err := clients.GetClient()
		if err != nil {
			klog.Exitf("failed to init controller: %v", err)
			return
		}
		if err = client.Init(); err != nil {
			klog.Errorf("connection failed: %v", err)
		} else {
			started := time.Now()
			eh.pubConnectInfo(true)
			session := hubSession{chClient: client, disconnected: make(chan struct{})}
			go session.routeToEdge()
			session.routeToCloud(outgoing, rotated, interval)
			client.UnInit()
			eh.pubConnectInfo(false)
			if time.Since(started) >= 30*time.Second {
				backoff = 0
			}
		}
		backoff = nextBackoff(backoff)
		// Jitter reconnects after a shared outage.
		delay := backoff/2 + time.Duration(rand.Int63n(int64(backoff/2)))
		klog.Warningf("EdgeHub will reconnect after %s", delay)
		select {
		case <-beehiveContext.Done():
			return
		case <-time.After(delay):
		}
	}
}

func nextBackoff(previous time.Duration) time.Duration {
	return min(30*time.Second, max(time.Second, 2*previous))
}
