package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/rest"
)

type gateway struct {
	api                                    cluster
	trust                                  atomic.Pointer[trust]
	pod, uid, node, nodeUID                string
	users                                  []string
	transport                              *http.Transport
	slots                                  chan struct{}
	exec, forward, relay, isolated, shared bool
	probeImage                             string
	relaySlots                             chan struct{}
}

func required(name string) string {
	s := os.Getenv(name)
	if s == "" || len(validation.IsDNS1123Subdomain(s)) != 0 {
		log.Fatal("invalid ", name)
	}
	return s
}
func (g *gateway) refresh(ctx context.Context) error {
	var cm core.ConfigMap
	if err := g.api.call(ctx, "/api/v1/namespaces/kube-system/configmaps/extension-apiserver-authentication", nil, &cm); err != nil {
		return err
	}
	cert, err := tls.LoadX509KeyPair("/tls/tls.crt", "/tls/tls.key")
	if err != nil {
		return err
	}
	t, err := loadTrust(cm, cert)
	if err != nil {
		return err
	}
	g.trust.Store(t)
	return nil
}
func upstream(forward bool) (*http.Transport, error) {
	pem, err := os.ReadFile("/stream/ca.crt")
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("missing CloudStream CA")
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: "cloudcore.kubeedge.svc", RootCAs: roots}
	if _, err := os.Stat("/stream/tls.crt"); err == nil || forward {
		client, err := tls.LoadX509KeyPair("/stream/tls.crt", "/stream/tls.key")
		if err != nil {
			return nil, err
		}
		cfg.Certificates = []tls.Certificate{client}
	}
	return &http.Transport{TLSClientConfig: cfg, DialContext: (&net.Dialer{Timeout: 4 * time.Second}).DialContext,
		DisableCompression: true, TLSHandshakeTimeout: 4 * time.Second, ResponseHeaderTimeout: 18 * time.Second, IdleConnTimeout: 30 * time.Second}, nil
}
func main() {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		log.Fatal(err)
	}
	client, err := rest.HTTPClientFor(cfg)
	if err != nil {
		log.Fatal(err)
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	g := &gateway{api: cluster{cfg.Host, client}, pod: required("POD_NAME"), uid: required("POD_UID"), node: required("NODE_NAME"), nodeUID: required("NODE_UID"),
		slots: make(chan struct{}, 16), exec: os.Getenv("ENABLE_EXEC") == "true", forward: os.Getenv("ENABLE_PORT_FORWARD") == "true"}
	g.relay = os.Getenv("ENABLE_PROBE_RELAY") == "true"
	g.probeImage = os.Getenv("PROBE_IMAGE")
	g.isolated = os.Getenv("ISOLATED_CLOUDSTREAM") == "true"
	g.shared = os.Getenv("SHARED_CLOUDSTREAM") == "true"
	if (g.isolated && g.shared) || (g.nativeProbe() && g.relay) {
		log.Fatal("only one probe mode can be enabled")
	}
	if g.relay || g.nativeProbe() {
		if (g.relay && !g.exec) || !g.forward || g.pod != "stream-probe" || !regexp.MustCompile(`^[a-z0-9./:-]+@sha256:[0-9a-f]{64}$`).MatchString(g.probeImage) {
			log.Fatal("invalid probe configuration: check port forwarding, relay exec and pinned image")
		}
		g.relaySlots = make(chan struct{}, 4)
	}
	if json.Unmarshal([]byte(os.Getenv("ALLOWED_USERS")), &g.users) != nil || len(g.users) == 0 {
		log.Fatal("invalid user list")
	}
	for _, name := range g.users {
		if strings.TrimSpace(name) == "" || name == "*" {
			log.Fatal("empty or wildcard user")
		}
	}
	g.transport, err = upstream(g.forward)
	if err != nil {
		log.Fatal(err)
	}
	if g.isolated {
		g.transport.TLSClientConfig.ServerName = isolatedHost
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := g.refresh(ctx); err != nil {
		log.Fatal(err)
	}
	go func() {
		tick := time.NewTicker(30 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if err := g.refresh(ctx); err != nil {
					log.Printf("trust refresh: %v", err)
				}
			}
		}
	}()
	health := &http.Server{Addr: ":8081", ReadHeaderTimeout: 3 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/readyz" || r.Method != "GET" {
			http.NotFound(w, r)
			return
		}
		if time.Now().After(g.trust.Load().expires) || ctx.Err() != nil {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
	})}
	go func() {
		if err := health.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	srv := &http.Server{Addr: ":8443", Handler: g, ReadHeaderTimeout: 8 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 64 << 10,
		TLSConfig: &tls.Config{MinVersion: tls.VersionTLS12, GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			t := g.trust.Load()
			if time.Now().After(t.expires) {
				return nil, errors.New("expired trust configuration")
			}
			return t.config, nil
		}}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		c, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		_ = health.Close()
		_ = srv.Shutdown(c)
	}()
	log.Printf("ready namespace=%s pod=%s uid=%s node=%s exec=%t portforward=%t relay=%t isolated=%t shared=%t", namespace, g.pod, g.uid, g.node, g.exec, g.forward, g.relay, g.isolated, g.shared)
	if err := srv.ListenAndServeTLS("", ""); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
	<-done
}
