package wsclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/gorilla/websocket"
	"k8s.io/klog/v2"

	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/edge/pkg/edgehub/config"
	"github.com/kubeedge/kubeedge/pkg/viaduct/pkg/api"
	wsclient "github.com/kubeedge/kubeedge/pkg/viaduct/pkg/client"
	"github.com/kubeedge/kubeedge/pkg/viaduct/pkg/conn"
)

// WebSocketClient a websocket client
type WebSocketClient struct {
	config     *WebSocketConfig
	connection conn.Connection
	stopProbe  context.CancelFunc
}

// WebSocketConfig config for websocket
type WebSocketConfig struct {
	URL              string
	CertFilePath     string
	KeyFilePath      string
	HandshakeTimeout time.Duration
	ReadDeadline     time.Duration
	WriteDeadline    time.Duration
	NodeID           string
	ProjectID        string
}

// NewWebSocketClient initializes a new websocket client instance
func NewWebSocketClient(conf *WebSocketConfig) *WebSocketClient {
	return &WebSocketClient{config: conf}
}

// Init initializes websocket client
func (wsc *WebSocketClient) Init() error {
	klog.Infof("Websocket start to connect Access")
	cert, err := tls.LoadX509KeyPair(wsc.config.CertFilePath, wsc.config.KeyFilePath)
	if err != nil {
		klog.Errorf("Failed to load x509 key pair: %v", err)
		return fmt.Errorf("failed to load x509 key pair, error: %v", err)
	}

	caCert, err := os.ReadFile(config.Config.TLSCAFile)
	if err != nil {
		return err
	}

	pool := x509.NewCertPool()
	if ok := pool.AppendCertsFromPEM(caCert); !ok {
		return fmt.Errorf("cannot parse the certificates")
	}

	tlsConfig := &tls.Config{
		RootCAs:            pool,
		Certificates:       []tls.Certificate{cert},
		InsecureSkipVerify: false,
	}

	option := wsclient.Options{
		HandshakeTimeout: wsc.config.HandshakeTimeout,
		TLSConfig:        tlsConfig,
		Type:             api.ProtocolTypeWS,
		Addr:             wsc.config.URL,
		AutoRoute:        false,
		ConnUse:          api.UseTypeMessage,
	}
	exOpts := api.WSClientOption{Header: make(http.Header)}
	exOpts.Header.Set("node_id", wsc.config.NodeID)
	exOpts.Header.Set("project_id", wsc.config.ProjectID)
	return wsc.connect(option, exOpts, 5*time.Second)
}

func (wsc *WebSocketClient) connect(option wsclient.Options, exOpts api.WSClientOption, interval time.Duration) error {
	// Install the pong handler before Viaduct starts its only reader.
	exOpts.Callback = func(ws *websocket.Conn, _ *http.Response) {
		timeout := wsc.config.ReadDeadline
		if timeout <= 0 || timeout > 10*time.Second {
			timeout = 10 * time.Second
		}
		wsc.stopProbe = watchPongs(ws, interval, timeout)
	}
	client := &wsclient.Client{Options: option, ExOpts: exOpts}
	connection, err := client.Connect()
	if err != nil {
		return err // EdgeHub owns the retry policy.
	}
	wsc.connection = connection
	klog.Infof("Websocket connect to cloud access successful")
	return nil
}

// UnInit closes the websocket connection
func (wsc *WebSocketClient) UnInit() {
	if wsc.stopProbe != nil {
		wsc.stopProbe()
	}
	wsc.connection.Close()
}

// Send sends the message as JSON object through the connection
func (wsc *WebSocketClient) Send(message model.Message) error {
	if wsc.connection == nil {
		return fmt.Errorf("web socket connection is closed and message %v will not be sent", message.GetID())
	}
	err := wsc.connection.SetWriteDeadline(time.Now().Add(wsc.config.WriteDeadline))
	if err != nil {
		return err
	}
	return wsc.connection.WriteMessageAsync(&message)
}

// Receive reads the binary message through the connection
func (wsc *WebSocketClient) Receive() (model.Message, error) {
	message := model.Message{}
	err := wsc.connection.ReadMessage(&message)
	return message, err
}

// Notify logs info
func (wsc *WebSocketClient) Notify(map[string]string) {
	klog.Infof("no op")
}
