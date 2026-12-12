/*
Copyright 2024 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package certificate

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	certificates "k8s.io/api/certificates/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/util/wait"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/cert"
	"k8s.io/client-go/util/certificate"
	"k8s.io/klog/v2"

	beehivecontext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/edge/pkg/common/cloudconnection"
	"github.com/kubeedge/kubeedge/edge/pkg/common/message"
	"github.com/kubeedge/kubeedge/edge/pkg/common/modules"
)

const (
	pairNamePrefix = "metaserver"
	caFileName     = "ca.crt"
	pollInterval   = 5 * time.Second

	// CertificatesDir defines default certificate directory
	CertificatesDir = "/etc/kubeedge/pki/metaserver"
)

type ServerCertificateManager struct {
	certificate.Manager
	managerMu sync.RWMutex
	config    certificate.Config
	stopped   bool

	nodeName      types.NodeName
	ips           []net.IP
	certDirectory string
	servingCAFile string
	now           func() time.Time

	cloudConnected func() bool
	fetchCA        func() ([]byte, error)
	retryInterval  time.Duration
	remoteCASynced atomic.Bool
	verified       atomic.Pointer[verifiedCredentials]
	renewalRoots   atomic.Pointer[x509.CertPool]
}

type verifiedCredentials struct {
	roots   *x509.CertPool
	serving *tls.Certificate
}

func NewServerCertificateManager(
	kubeClient clientset.Interface,
	nodeName types.NodeName,
	ips []net.IP,
	certDirectory string, servingCAFile string) (*ServerCertificateManager, error) {
	var clientsetFn certificate.ClientsetFunc
	if kubeClient != nil {
		clientsetFn = func(current *tls.Certificate) (clientset.Interface, error) {
			return kubeClient, nil
		}
	}

	certificateStore, err := certificate.NewFileStore(pairNamePrefix, certDirectory, certDirectory, "", "")
	if err != nil {
		return nil, fmt.Errorf("failed to initialize server certificate store: %v", err)
	}

	getTemplate := func() *x509.CertificateRequest {
		if len(ips) == 0 {
			return nil
		}
		return &x509.CertificateRequest{
			Subject: pkix.Name{
				CommonName:   fmt.Sprintf("system:node:%s", nodeName),
				Organization: []string{"system:nodes"},
			},
			IPAddresses: ips,
		}
	}

	config := certificate.Config{
		Name:        fmt.Sprintf("metaserver-csr-%s", nodeName),
		ClientsetFn: clientsetFn,
		GetTemplate: getTemplate,
		SignerName:  certificates.KubeletServingSignerName,
		Usages: []certificates.KeyUsage{
			certificates.UsageDigitalSignature,
			certificates.UsageKeyEncipherment,
			certificates.UsageServerAuth,
		},
		CertificateStore: certificateStore,
	}
	m, err := certificate.NewManager(&config)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize server certificate manager: %v", err)
	}

	scm := &ServerCertificateManager{
		Manager:        m,
		config:         config,
		nodeName:       nodeName,
		ips:            append([]net.IP(nil), ips...),
		certDirectory:  certDirectory,
		servingCAFile:  servingCAFile,
		now:            time.Now,
		cloudConnected: cloudconnection.IsConnected,
		retryInterval:  pollInterval,
	}
	scm.fetchCA = scm.getKubeAPIServerCA
	return scm, nil
}

// A CA change does not change the CSR template. Hide the stale pair from
// client-go at bootstrap to request a new one without deleting the old files.
type renewalStore struct {
	certificate.Store
	manager *ServerCertificateManager
}

func (s renewalStore) Current() (*tls.Certificate, error) {
	err := certificate.NoCertKeyError("MetaServer serving CA changed")
	return nil, &err
}

func (s renewalStore) Update(certPEM, keyPEM []byte) (*tls.Certificate, error) {
	if roots := s.manager.renewalRoots.Load(); roots != nil {
		pair, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return nil, err
		}
		if err := s.manager.validateServingCertificateWithRoots(&pair, roots); err != nil {
			return nil, err
		}
	}
	return s.Store.Update(certPEM, keyPEM)
}

func (scm *ServerCertificateManager) renewForCA(current *tls.Certificate, roots *x509.CertPool) {
	scm.managerMu.Lock()
	defer scm.managerMu.Unlock()
	if scm.stopped || scm.config.ClientsetFn == nil || scm.Manager.Current() != current {
		return
	}
	config := scm.config
	// The previous CSR may still exist and belongs to a different private key.
	config.Name = "metaserver-csr-" + string(uuid.NewUUID())
	config.CertificateStore = renewalStore{Store: config.CertificateStore, manager: scm}
	next, err := certificate.NewManager(&config)
	if err != nil {
		klog.Errorf("initialize MetaServer certificate renewal: %v", err)
		return
	}
	scm.renewalRoots.Store(roots)
	scm.Manager.Stop()
	scm.Manager = next
	next.Start()
}

func (scm *ServerCertificateManager) Start() {
	scm.managerMu.RLock()
	defer scm.managerMu.RUnlock()
	if !scm.stopped {
		scm.Manager.Start()
	}
}

func (scm *ServerCertificateManager) ServerHealthy() bool {
	scm.managerMu.RLock()
	defer scm.managerMu.RUnlock()
	return scm.Manager.ServerHealthy()
}

func (scm *ServerCertificateManager) Stop() {
	scm.managerMu.Lock()
	defer scm.managerMu.Unlock()
	scm.stopped = true
	scm.Manager.Stop()
}

func (scm *ServerCertificateManager) Current() *tls.Certificate {
	scm.managerMu.RLock()
	defer scm.managerMu.RUnlock()
	return scm.Manager.Current()
}

// ServingCertificate keeps the last verified pair available during renewal.
// Never serve an expired fallback or publish a new leaf before verification.
func (scm *ServerCertificateManager) ServingCertificate() *tls.Certificate {
	current := scm.Current()
	credentials := scm.verified.Load()
	if credentials == nil {
		return nil
	}
	if current != nil && current != credentials.serving && scm.validateServingCertificateWithRoots(current, credentials.roots) == nil {
		return current
	}
	if leaf := credentials.serving.Leaf; leaf != nil && scm.now().Before(leaf.NotAfter) {
		return credentials.serving
	}
	return nil
}

func (scm *ServerCertificateManager) caPath() string {
	return filepath.Join(scm.certDirectory, caFileName)
}

func (scm *ServerCertificateManager) validateCAFile() (*x509.CertPool, error) {
	content, err := os.ReadFile(scm.caPath())
	if err != nil {
		return nil, fmt.Errorf("load cached Kubernetes CA: %w", err)
	}
	return newVerifiedCAPool(content)
}

func newVerifiedCAPool(content []byte) (*x509.CertPool, error) {
	certificates, err := cert.ParseCertsPEM(content)
	if err != nil {
		return nil, fmt.Errorf("parse Kubernetes CA bundle: %w", err)
	}
	if len(certificates) == 0 {
		return nil, fmt.Errorf("Kubernetes CA bundle contains no certificates")
	}
	pool := x509.NewCertPool()
	for _, certificate := range certificates {
		if !certificate.IsCA {
			return nil, fmt.Errorf("Kubernetes CA bundle contains a non-CA certificate with subject %q", certificate.Subject.String())
		}
		if certificate.KeyUsage != 0 && certificate.KeyUsage&x509.KeyUsageCertSign == 0 {
			return nil, fmt.Errorf("Kubernetes CA certificate %q cannot sign certificates", certificate.Subject.String())
		}
		pool.AddCert(certificate)
	}
	return pool, nil
}

func (scm *ServerCertificateManager) validateCurrentServingCertificate() error {
	roots, err := scm.validateCAFile()
	if err != nil {
		return err
	}
	current := scm.Current()
	if err := scm.validateServingCertificateWithRoots(current, roots); err != nil {
		return err
	}
	scm.publish(current, roots)
	return nil
}

// ClientCAPool returns the current published client trust pool. Callers must not modify it.
func (scm *ServerCertificateManager) ClientCAPool() *x509.CertPool {
	if credentials := scm.verified.Load(); credentials != nil {
		return credentials.roots
	}
	return nil
}

func (scm *ServerCertificateManager) publish(current *tls.Certificate, roots *x509.CertPool) {
	scm.verified.Store(&verifiedCredentials{roots: roots, serving: current})
	scm.renewalRoots.Store(nil)
}

func (scm *ServerCertificateManager) validateServingCertificateWithRoots(current *tls.Certificate, roots *x509.CertPool) error {
	if scm.servingCAFile != "" {
		bundle, err := os.ReadFile(scm.servingCAFile)
		if err != nil {
			return fmt.Errorf("read MetaServer serving CA: %w", err)
		}
		roots, err = newVerifiedCAPool(bundle)
		if err != nil {
			return fmt.Errorf("validate MetaServer serving CA: %w", err)
		}
	}
	if current == nil {
		return fmt.Errorf("cached MetaServer serving certificate is missing or expired")
	}

	leaf := current.Leaf
	if leaf == nil {
		if len(current.Certificate) == 0 {
			return fmt.Errorf("cached MetaServer serving certificate has no leaf")
		}
		parsed, err := x509.ParseCertificate(current.Certificate[0])
		if err != nil {
			return fmt.Errorf("parse cached MetaServer serving certificate: %w", err)
		}
		leaf = parsed
	}

	now := scm.now()
	if now.Before(leaf.NotBefore) {
		return fmt.Errorf("cached MetaServer serving certificate is not valid before %s", leaf.NotBefore.Format(time.RFC3339))
	}
	if !now.Before(leaf.NotAfter) {
		return fmt.Errorf("cached MetaServer serving certificate expired at %s", leaf.NotAfter.Format(time.RFC3339))
	}

	expectedCommonName := fmt.Sprintf("system:node:%s", scm.nodeName)
	if leaf.Subject.CommonName != expectedCommonName {
		return fmt.Errorf("cached MetaServer serving certificate common name %q does not match %q", leaf.Subject.CommonName, expectedCommonName)
	}
	if !containsString(leaf.Subject.Organization, "system:nodes") {
		return fmt.Errorf("cached MetaServer serving certificate is not in system:nodes")
	}
	for _, ip := range scm.ips {
		if ip == nil {
			return fmt.Errorf("MetaServer serving certificate requires an invalid IP")
		}
		if err := leaf.VerifyHostname(ip.String()); err != nil {
			return fmt.Errorf("cached MetaServer serving certificate does not cover IP %s: %w", ip, err)
		}
	}

	intermediates := x509.NewCertPool()
	for _, raw := range current.Certificate[1:] {
		intermediate, err := x509.ParseCertificate(raw)
		if err != nil {
			return fmt.Errorf("parse cached MetaServer intermediate certificate: %w", err)
		}
		intermediates.AddCert(intermediate)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: intermediates,
		CurrentTime:   now,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		return fmt.Errorf("verify cached MetaServer serving certificate: %w", err)
	}
	return nil
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

// WaitForCertReady waits until a valid serving certificate for this node and
// the configured MetaServer IPs is available. It is intentionally bounded by
// the EdgeCore lifecycle context rather than a startup timeout: losing cloud
// connectivity must not terminate EdgeCore.
func (scm *ServerCertificateManager) WaitForCertReady(ctx context.Context) error {
	return wait.PollUntilContextCancel(ctx, scm.retryInterval, true, func(context.Context) (bool, error) {
		if err := scm.validateCurrentServingCertificate(); err != nil {
			klog.V(4).Infof("MetaServer serving certificate is not ready: %v", err)
			return scm.refreshCA() != nil, nil
		}
		return true, nil
	})
}

// WaitForCAReady uses a valid cached CA and serving certificate immediately,
// allowing an already-provisioned edge node to start while offline. A node
// without trustworthy cached credentials waits for CloudCore without making
// the rest of EdgeCore exit or restart.
func (scm *ServerCertificateManager) WaitForCAReady(ctx context.Context) error {
	if err := scm.validateCurrentServingCertificate(); err == nil {
		klog.Infof("Using valid cached Kubernetes CA and MetaServer serving certificate for offline startup")
		return nil
	} else {
		klog.Infof("Cached MetaServer credentials cannot be used for offline startup: %v", err)
	}

	return wait.PollUntilContextCancel(ctx, scm.retryInterval, true, func(context.Context) (bool, error) {
		if !scm.cloudConnected() {
			return false, nil
		}
		content, err := scm.fetchCA()
		if err != nil {
			klog.Errorf("get k8s CA failed, %v", err)
			return false, nil
		}
		// When replacing an existing pair, defer publishing the new CA
		// until refreshCA has verified a matching serving certificate.
		if current := scm.Current(); current != nil {
			roots, err := newVerifiedCAPool(content)
			if err != nil {
				klog.Errorf("downloaded k8s CA is invalid, %v", err)
				return false, nil
			}
			if scm.validateServingCertificateWithRoots(current, roots) != nil {
				return true, nil
			}
		}
		if err := scm.writeCAAtomically(content); err != nil {
			klog.Errorf("downloaded k8s CA is invalid, %v", err)
			return false, nil
		}
		return true, nil
	})
}

// RefreshCAWhenConnected retries until CloudCore provides a CA bundle that verifies
// the current serving certificate. Offline startup does not wait for this refresh.
func (scm *ServerCertificateManager) RefreshCAWhenConnected(ctx context.Context) error {
	if scm.remoteCASynced.Load() {
		return nil
	}
	return wait.PollUntilContextCancel(ctx, scm.retryInterval, true, func(context.Context) (bool, error) {
		return scm.refreshCA() != nil, nil
	})
}

// WatchCA refreshes trust on reconnect and after the serving certificate changes.
func (scm *ServerCertificateManager) WatchCA(ctx context.Context) {
	if err := scm.RefreshCAWhenConnected(ctx); err != nil {
		return
	}
	syncedCertificate := scm.Current()
	roots := scm.ClientCAPool()
	if roots == nil || scm.validateServingCertificateWithRoots(syncedCertificate, roots) != nil {
		syncedCertificate = nil
	}
	wait.UntilWithContext(ctx, func(context.Context) {
		if !scm.cloudConnected() {
			syncedCertificate = nil
			return
		}
		current := scm.Current()
		if current != nil && current == syncedCertificate && scm.servingCAFile != "" {
			if err := scm.validateServingCertificateWithRoots(current, scm.ClientCAPool()); err != nil {
				syncedCertificate = nil
			}
		}
		if current != syncedCertificate || scm.renewalRoots.Load() != nil {
			if verified := scm.refreshCA(); verified != nil {
				syncedCertificate = verified
			}
		}
	}, scm.retryInterval)
}

func (scm *ServerCertificateManager) refreshCA() *tls.Certificate {
	current := scm.Current()
	if !scm.cloudConnected() || (current == nil && scm.renewalRoots.Load() == nil) {
		return nil
	}
	content, err := scm.fetchCA()
	if err != nil {
		klog.Errorf("refresh k8s CA failed: %v", err)
		return nil
	}
	roots, err := newVerifiedCAPool(content)
	if err != nil {
		klog.Errorf("refreshed k8s CA is invalid: %v", err)
		return nil
	}
	if current == nil {
		// The signer may change again while the CSR is pending.
		scm.renewalRoots.Store(roots)
		return nil
	}
	if err := scm.validateServingCertificateWithRoots(current, roots); err != nil {
		var unknownCA x509.UnknownAuthorityError
		if errors.As(err, &unknownCA) {
			scm.renewForCA(current, roots)
		}
		klog.V(2).Infof("Waiting for a MetaServer serving certificate that verifies with the refreshed CA: %v", err)
		return nil
	}
	if err := scm.writeCAAtomically(content); err != nil {
		klog.Errorf("store refreshed k8s CA failed: %v", err)
		return nil
	}
	scm.publish(current, roots)
	scm.remoteCASynced.Store(true)
	return current
}

func (scm *ServerCertificateManager) writeCAAtomically(content []byte) error {
	if _, err := newVerifiedCAPool(content); err != nil {
		return fmt.Errorf("validate k8s CA certificate: %w", err)
	}
	if err := os.MkdirAll(scm.certDirectory, 0o755); err != nil {
		return fmt.Errorf("create certificate directory: %w", err)
	}

	temporary, err := os.CreateTemp(scm.certDirectory, ".ca.crt-*")
	if err != nil {
		return fmt.Errorf("create temporary k8s CA file: %w", err)
	}
	temporaryPath := temporary.Name()
	defer os.Remove(temporaryPath)
	defer temporary.Close()

	if err := temporary.Chmod(0o644); err != nil {
		return fmt.Errorf("set temporary k8s CA permissions: %w", err)
	}
	if _, err := temporary.Write(content); err != nil {
		return fmt.Errorf("write temporary k8s CA file: %w", err)
	}
	if err := temporary.Sync(); err != nil {
		return fmt.Errorf("sync temporary k8s CA file: %w", err)
	}
	if err := temporary.Close(); err != nil {
		return fmt.Errorf("close temporary k8s CA file: %w", err)
	}
	if err := os.Rename(temporaryPath, scm.caPath()); err != nil {
		return fmt.Errorf("replace cached k8s CA file: %w", err)
	}
	return nil
}

func (scm *ServerCertificateManager) getKubeAPIServerCA() ([]byte, error) {
	msg := message.BuildMsg(modules.MetaGroup, "", modules.MetaManagerModuleName, model.ResourceTypeK8sCA, model.QueryOperation, nil)
	resp, err := beehivecontext.SendSync(modules.EdgeHubModuleName, *msg, 1*time.Minute)
	if err != nil {
		return nil, fmt.Errorf("send sync message %s failed: %v", msg.GetResource(), err)
	}

	content, err := resp.GetContentData()
	if err != nil || content == nil {
		return nil, fmt.Errorf("parse message %s failed, err: %v", msg.GetResource(), err)
	}
	return content, nil
}
