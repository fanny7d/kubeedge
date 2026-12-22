package metamanager

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	cloudmodules "github.com/kubeedge/kubeedge/cloud/pkg/common/modules"
	"github.com/kubeedge/kubeedge/common/constants"
	connect "github.com/kubeedge/kubeedge/edge/pkg/common/cloudconnection"
	"github.com/kubeedge/kubeedge/edge/pkg/common/modules"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/client"
	metaManagerConfig "github.com/kubeedge/kubeedge/edge/pkg/metamanager/config"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/dbclient"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/models"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator"
)

// Constants to check metamanager processes
const (
	OK                   = "OK"
	GroupResource        = "resource"
	CloudControllerModel = "edgecontroller"
	errNotConnected      = "not connected"
)

func feedbackError(err error, request model.Message) {
	errResponse := model.NewErrorMessage(&request, err.Error()).SetRoute(modules.MetaManagerModuleName, request.GetGroup())
	if request.GetSource() == modules.EdgedModuleName {
		sendToEdged(errResponse, request.IsSync())
	} else {
		sendToCloud(errResponse)
	}
}

func feedbackResponse(message, resp *model.Message) {
	resp.BuildHeader(resp.GetID(), message.GetID(), resp.GetTimestamp())
	sendToEdged(resp, message.IsSync())
	respToCloud := message.NewRespByMessage(resp, OK)
	sendToCloud(respToCloud)
}

func sendToEdged(message *model.Message, sync bool) {
	if sync {
		beehiveContext.SendResp(*message)
	} else {
		beehiveContext.Send(modules.EdgedModuleName, *message)
	}
}

func sendToCloud(message *model.Message) {
	beehiveContext.SendToGroup(string(metaManagerConfig.Config.ContextSendGroup), *message)
}

func sendToTwin(message *model.Message) {
	beehiveContext.Send(modules.DeviceTwinModuleName, *message)
}

func sentToMetamanager(message *model.Message, sync bool) {
	if sync {
		beehiveContext.SendResp(*message)
	} else {
		beehiveContext.Send(modules.MetaManagerModuleName, *message)
	}
}

// Resource format: <namespace>/<restype>[/resid]
// return <reskey, restype, resid>
func parseResource(message *model.Message) (string, string, string) {
	resource := message.GetResource()
	tokens := strings.Split(resource, constants.ResourceSep)
	resType := ""
	resID := ""
	switch len(tokens) {
	case 2:
		resType = tokens[len(tokens)-1]
	case 3:
		resType = tokens[len(tokens)-2]
		resID = tokens[len(tokens)-1]
	default:
	}
	if resType != model.ResourceTypeServiceAccountToken {
		return resource, resType, resID
	}
	var tokenReq authenticationv1.TokenRequest
	content, err := message.GetContentData()
	if err != nil {
		klog.Errorf("failed to get token request from message %s, error %s", message.GetID(), err)
		return "", "", ""
	}
	if err = json.Unmarshal(content, &tokenReq); err != nil {
		klog.Errorf("failed to unmarshal token request from message %s, error %s", message.GetID(), err)
		return "", "", ""
	}

	trTokens := strings.Split(resource, constants.ResourceSep)
	if len(trTokens) != 3 {
		klog.Errorf("failed to get resource %s name and namespace", resource)
		return "", "", ""
	}
	// Keep the original resource name as resID so an offline query uses the
	// exact token cache key above instead of returning every cached token of
	// this type. Multiple projected-token users are normal on an edge node.
	return client.KeyFunc(trTokens[2], trTokens[0], &tokenReq), resType, trTokens[2]
}

// is resource type require remote query
func requireRemoteQuery(resType string) bool {
	return resType == model.ResourceTypeConfigmap ||
		resType == model.ResourceTypeSecret ||
		resType == constants.ResourceTypePersistentVolume ||
		resType == constants.ResourceTypePersistentVolumeClaim ||
		resType == constants.ResourceTypeVolumeAttachment ||
		resType == model.ResourceTypeServiceAccountToken ||
		resType == model.ResourceTypeLease ||
		resType == model.ResourceTypeCSR ||
		resType == model.ResourceTypeK8sCA
}

func isMetaManagerOnlyResource(resType string) bool {
	return resType == model.ResourceTypeSaAccess
}

func msgDebugInfo(message *model.Message) string {
	return fmt.Sprintf("msgID[%s] resource[%s]", message.GetID(), message.GetResource())
}

func (m *metaManager) handleMessage(message *model.Message) error {
	resKey, resType, _ := parseResource(message)
	switch message.GetOperation() {
	case model.InsertOperation, model.UpdateOperation, model.PatchOperation, model.ResponseOperation:
		content, err := message.GetContentData()
		if err != nil {
			klog.Errorf("get message content data failed, message: %s, error: %s", msgDebugInfo(message), err)
			return fmt.Errorf("get message content data failed, error: %s", err)
		}
		meta := &models.Meta{
			Key:   resKey,
			Type:  resType,
			Value: string(content)}
		err = m.metaService.InsertOrUpdate(meta)
		if err != nil {
			klog.Errorf("insert or update meta failed, message: %s, error: %v", msgDebugInfo(message), err)
			return fmt.Errorf("insert or update meta failed, %s", err)
		}
	case model.DeleteOperation:
		if resType == model.ResourceTypeSaAccess {
			content, err := message.GetContentData()
			if err != nil {
				return err
			}
			var snapshot metav1.PartialObjectMetadata
			if err := json.Unmarshal(content, &snapshot); err != nil {
				return fmt.Errorf("decode ServiceAccountAccess deletion metadata: %w", err)
			}
			version := message.GetResourceVersion()
			if version == "" {
				version = snapshot.ResourceVersion
			}
			return m.metaService.DeleteServiceAccountAccess(resKey, string(snapshot.UID), version)
		}
		if resType == model.ResourceTypePod {
			err := processDeletePodDB(*message, m.metaService)
			if err != nil {
				klog.Errorf("delete pod meta failed, message %s, err: %v", msgDebugInfo(message), err)
				return fmt.Errorf("failed to delete pod meta to DB: %s", err)
			}
		} else {
			err := m.metaService.DeleteMetaByKey(resKey)
			if err != nil {
				klog.Errorf("delete meta failed, %s", msgDebugInfo(message))
				return fmt.Errorf("delete meta failed, %s", err)
			}
		}
	}
	return nil
}

func processDeletePodDB(message model.Message, ms *dbclient.MetaService) error {
	var msgPod corev1.Pod
	msgContent, err := message.GetContentData()
	if err != nil {
		return err
	}

	err = json.Unmarshal(msgContent, &msgPod)
	if err != nil {
		return err
	}

	num, err := ms.DeleteMetaByKeyAndPodUID(message.GetResource(), string(msgPod.UID))
	if err != nil {
		return err
	}
	if num == 0 {
		klog.V(2).Infof("don't need to delete pod DB")
		return nil
	}

	podPatchKey := strings.Replace(message.GetResource(),
		constants.ResourceSep+model.ResourceTypePod+constants.ResourceSep,
		constants.ResourceSep+model.ResourceTypePodPatch+constants.ResourceSep, 1)
	err = ms.DeleteMetaByKey(podPatchKey)
	if err != nil {
		return err
	}

	return nil
}

func (m *metaManager) processInsert(message model.Message) {
	_, resType, _ := parseResource(&message)
	if resType == model.ResourceTypeEvent {
		sendToCloud(&message)
		return
	}
	imitator.DefaultV2Client.Inject(message)

	msgSource := message.GetSource()
	if msgSource == modules.EdgedModuleName {
		if !connect.IsConnected() {
			klog.Warningf("process remote failed, req[%s], err: %v", msgDebugInfo(&message), errNotConnected)
			feedbackError(fmt.Errorf("failed to process remote: %s", errNotConnected), message)
			return
		}
		m.processRemote(message)
		return
	}
	if err := m.handleMessage(&message); err != nil {
		feedbackError(err, message)
		return
	}
	if msgSource == cloudmodules.DeviceControllerModuleName {
		message.SetRoute(modules.MetaGroup, modules.DeviceTwinModuleName)
		beehiveContext.Send(modules.DeviceTwinModuleName, message)
	} else if msgSource != cloudmodules.PolicyControllerModuleName && !isMetaManagerOnlyResource(resType) {
		// Notify edged
		sendToEdged(&message, false)
	}

	resp := message.NewRespByMessage(&message, OK)
	sendToCloud(resp)
}

func (m *metaManager) processUpdate(message model.Message) {
	_, resType, _ := parseResource(&message)
	if resType == model.ResourceTypeEvent {
		sendToCloud(&message)
		return
	}
	imitator.DefaultV2Client.Inject(message)

	msgSource := message.GetSource()
	if msgSource == modules.EdgedModuleName && resType == model.ResourceTypeLease {
		if !connect.IsConnected() {
			klog.Warningf("process remote failed, req[%s], err: %v", msgDebugInfo(&message), errNotConnected)
			feedbackError(fmt.Errorf("failed to process remote: %s", errNotConnected), message)
			return
		}
		m.processRemote(message)
		return
	}
	if err := m.handleMessage(&message); err != nil {
		feedbackError(err, message)
		return
	}
	switch msgSource {
	case modules.EdgedModuleName:
		// For pod status update message, we need to wait for the response message
		// to ensure that the pod status is correctly reported to the kube-apiserver
		sendToCloud(&message)
		resp := message.NewRespByMessage(&message, OK)
		sendToEdged(resp, message.IsSync())
	case cloudmodules.EdgeControllerModuleName, cloudmodules.DynamicControllerModuleName:
		if resType != model.ResourceTypeNode && !isMetaManagerOnlyResource(resType) {
			sendToEdged(&message, message.IsSync())
		}
		resp := message.NewRespByMessage(&message, OK)
		sendToCloud(resp)
	case cloudmodules.DeviceControllerModuleName:
		resp := message.NewRespByMessage(&message, OK)
		sendToCloud(resp)
		message.SetRoute(modules.MetaGroup, modules.DeviceTwinModuleName)
		beehiveContext.Send(modules.DeviceTwinModuleName, message)
	case cloudmodules.PolicyControllerModuleName:
		resp := message.NewRespByMessage(&message, OK)
		sendToCloud(resp)
	case modules.MetaManagerModuleName:
		// Process the update message from MetaManager(MetaServer)
		// which is used to update the device in edge node.
		sendToTwin(&message)
		resp := message.NewRespByMessage(&message, OK)
		sentToMetamanager(resp, message.IsSync())
	default:
		klog.Errorf("unsupported message source, %s", msgSource)
	}
}

func (m *metaManager) processPatch(message model.Message) {
	if _, resType, _ := parseResource(&message); resType == model.ResourceTypeEvent {
		sendToCloud(&message)
		return
	}
	if err := m.handleMessage(&message); err != nil {
		feedbackError(err, message)
		return
	}

	if connect.IsConnected() {
		sendToCloud(&message)
	} else {
		feedbackError(connect.ErrConnectionLost, message)
	}
}

func (m *metaManager) processResponse(message model.Message) {
	if err := m.handleMessage(&message); err != nil {
		feedbackError(err, message)
		return
	}
	// Notify edged if the data is coming from cloud
	if message.GetSource() == CloudControllerModel {
		sendToEdged(&message, message.IsSync())
	} else {
		// Send to cloud if the update request is coming from edged
		sendToCloud(&message)
	}
}

func (m *metaManager) processDelete(message model.Message) {
	imitator.DefaultV2Client.Inject(message)
	_, resType, _ := parseResource(&message)
	if resType == model.ResourceTypePod && message.GetSource() == modules.EdgedModuleName {
		// if pod is deleted in K8s, then a new delete message will be sent to edge
		sendToCloud(&message)
		return
	}

	if err := m.handleMessage(&message); err != nil {
		feedbackError(err, message)
		return
	}
	msgSource := message.GetSource()
	if msgSource == cloudmodules.DeviceControllerModuleName {
		message.SetRoute(modules.MetaGroup, modules.DeviceTwinModuleName)
		beehiveContext.Send(modules.DeviceTwinModuleName, message)
	}

	if msgSource != cloudmodules.PolicyControllerModuleName && !isMetaManagerOnlyResource(resType) {
		// Notify edged
		sendToEdged(&message, false)
	}
	resp := message.NewRespByMessage(&message, OK)
	sendToCloud(resp)
}

func (m *metaManager) processQuery(message model.Message) {
	resKey, resType, resID := parseResource(&message)
	var metas *[]string
	var err error
	if requireRemoteQuery(resType) && connect.IsConnected() {
		m.processRemote(message)
		return
	}

	if resID == "" {
		// Get specific type resources
		metas, err = m.metaService.QueryMeta("type", resType)
	} else {
		metas, err = m.metaService.QueryMeta("key", resKey)
	}
	if err != nil {
		klog.Errorf("query meta failed, %s", msgDebugInfo(&message))
		feedbackError(fmt.Errorf("failed to query meta in DB: %s", err), message)
	} else {
		resp := message.NewRespByMessage(&message, *metas)
		resp.SetRoute(modules.MetaManagerModuleName, resp.GetGroup())
		sendToEdged(resp, message.IsSync())
	}
}

// Keep a lost node heartbeat from blocking renewal across a reconnect. The
// default 60s remote query timeout exceeds the default 40s node lease.
func remoteQueryTimeout(resource string, configured time.Duration) time.Duration {
	const leasePrefix = corev1.NamespaceNodeLease + "/" + model.ResourceTypeLease + "/"
	if strings.HasPrefix(resource, leasePrefix) && (configured <= 0 || configured > 10*time.Second) {
		return 10 * time.Second
	}
	return configured
}

func (m *metaManager) processRemote(message model.Message) {
	go func() {
		// Only the upstream hop gets a new ID. Local errors must reach the
		// original synchronous caller, whose response channel uses message.ID.
		upstream := message
		upstream.UpdateID()
		timeout := remoteQueryTimeout(message.GetResource(), time.Duration(metaManagerConfig.Config.RemoteQueryTimeout)*time.Second)
		resp, err := beehiveContext.SendSync(
			string(metaManagerConfig.Config.ContextSendModule),
			upstream, timeout)
		if err != nil {
			klog.Errorf("process remote failed, req[%s], err: %v", msgDebugInfo(&message), err)
			feedbackError(fmt.Errorf("failed to process remote: %s", err), message)
			return
		}
		klog.V(4).Infof("process remote: req[%s], resp[%s]", msgDebugInfo(&message), msgDebugInfo(&resp))
		content, ok := resp.GetContent().(string)
		if ok && content == constants.MessageSuccessfulContent {
			klog.V(4).Infof("process remote successfully")
			feedbackResponse(&message, &resp)
			return
		}
		errContent, ok := resp.GetContent().(error)
		if ok {
			klog.V(4).Infof("process remote err: %v", errContent)
			feedbackResponse(&message, &resp)
			return
		}
		mapContent, ok := resp.GetContent().(map[string]interface{})
		respDB := resp
		if ok && isObjectResp(mapContent) {
			if mapContent["Err"] != nil {
				klog.V(4).Infof("process remote objResp err: %v", mapContent["Err"])
				feedbackResponse(&message, &resp)
				return
			}
			klog.V(4).Infof("process remote objResp: %+v", mapContent["Object"])
			respDB.Content = mapContent["Object"]
		}
		if err := m.cacheRemoteResponse(&message, &respDB); err != nil {
			feedbackError(err, message)
			return
		}
		feedbackResponse(&message, &resp)
	}()
}

func (m *metaManager) cacheRemoteResponse(request, response *model.Message) error {
	requestKey, requestType, _ := parseResource(request)
	if requestType != model.ResourceTypeServiceAccountToken {
		return m.handleMessage(response)
	}
	responseKey, responseType, _ := parseResource(response)
	if responseType != requestType || response.GetResource() != request.GetResource() {
		return fmt.Errorf("invalid ServiceAccount token response resource")
	}
	requestData, err := request.GetContentData()
	if err != nil {
		return err
	}
	responseData, err := response.GetContentData()
	if err != nil {
		return err
	}
	var requested, issued authenticationv1.TokenRequest
	if err := json.Unmarshal(requestData, &requested); err != nil {
		return err
	}
	if err := json.Unmarshal(responseData, &issued); err != nil {
		return err
	}
	if len(issued.Spec.Audiences) == 0 || issued.Status.Token == "" {
		return nil
	}
	// Retain the actual response under its own key, and remember which token
	// the Cloud API server issued for the original request. The response
	// remains intact, so refresh logic sees the actual expiration.
	entry := &models.Meta{Key: responseKey, Type: responseType, Value: string(responseData)}
	if err := m.metaService.InsertOrUpdate(entry); err != nil {
		return err
	}
	if requestKey == responseKey ||
		!reflect.DeepEqual(requested.Spec.BoundObjectRef, issued.Spec.BoundObjectRef) ||
		(len(requested.Spec.Audiences) > 0 && !reflect.DeepEqual(requested.Spec.Audiences, issued.Spec.Audiences)) {
		return nil
	}
	entry.Key = requestKey
	return m.metaService.InsertOrUpdate(entry)
}

func isObjectResp(data map[string]interface{}) bool {
	_, ok := data["Object"]
	if !ok {
		return false
	}
	_, ok = data["Err"]
	return ok
}

func (m *metaManager) processVolume(message model.Message) {
	klog.Info("process volume started")
	back, err := beehiveContext.SendSync(modules.EdgedModuleName, message, constants.CSISyncMsgRespTimeout)
	klog.Infof("process volume get: req[%+v], back[%+v], err[%+v]", message, back, err)
	if err != nil {
		klog.Errorf("process volume send to edged failed: %v", err)
	}

	resp := message.NewRespByMessage(&message, back.GetContent())
	sendToCloud(resp)
	klog.Infof("process volume send to cloud resp[%+v]", resp)
}

func (m *metaManager) process(message model.Message) {
	operation := message.GetOperation()

	switch operation {
	case model.InsertOperation:
		m.processInsert(message)
	case model.UpdateOperation:
		m.processUpdate(message)
	case model.PatchOperation:
		m.processPatch(message)
	case model.DeleteOperation:
		m.processDelete(message)
	case model.QueryOperation:
		m.processQuery(message)
	case model.ResponseOperation:
		m.processResponse(message)
	case constants.CSIOperationTypeCreateVolume,
		constants.CSIOperationTypeDeleteVolume,
		constants.CSIOperationTypeControllerPublishVolume,
		constants.CSIOperationTypeControllerUnpublishVolume:
		m.processVolume(message)
	default:
		klog.Errorf("metamanager not supported operation: %v", operation)
	}
}

func (m *metaManager) runMetaManager() {
	for {
		select {
		case <-beehiveContext.Done():
			klog.Warning("MetaManager main loop stop")
			return
		default:
		}
		msg, err := beehiveContext.Receive(m.Name())
		if err != nil {
			klog.Errorf("get a message %+v: %v", msg, err)
			continue
		}
		klog.V(2).Infof("get a message %+v", msg)
		m.process(msg)
	}
}
