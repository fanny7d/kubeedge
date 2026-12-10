package synccontroller

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"

	devicesv1beta1 "github.com/kubeedge/api/apis/devices/v1beta1"
	policyv1alpha1 "github.com/kubeedge/api/apis/policy/v1alpha1"
	"github.com/kubeedge/api/apis/reliablesyncs/v1alpha1"
	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/messagelayer"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/modules"
	edgectrconst "github.com/kubeedge/kubeedge/cloud/pkg/edgecontroller/constants"
	commonconst "github.com/kubeedge/kubeedge/common/constants"
	"github.com/kubeedge/kubeedge/pkg/metaserver/util"
)

// ServiceAccountAccessRevocationRevision fences acknowledgements from older
// revocations against a delivery record reserved for a newer membership change.
const ServiceAccountAccessRevocationRevision = "policy.kubeedge.io/revocation-revision"

func (sctl *SyncController) reconcileObjectSync(sync *v1alpha1.ObjectSync) {
	var object metav1.Object

	gv, err := schema.ParseGroupVersion(sync.Spec.ObjectAPIVersion)
	if err != nil {
		return
	}
	resource := util.UnsafeKindToResource(sync.Spec.ObjectKind)
	gvr := gv.WithResource(resource)
	nodeName := getNodeName(sync.Name)
	resourceType := strings.ToLower(sync.Spec.ObjectKind)
	isAccess := gv == policyv1alpha1.SchemeGroupVersion && resourceType == model.ResourceTypeSaAccess

	lister, err := sctl.informerManager.GetLister(gvr)
	if err != nil {
		return
	}

	ret, err := lister.ByNamespace(sync.Namespace).Get(sync.Spec.ObjectName)

	if apierrors.IsNotFound(err) {
		if isAccess {
			sctl.reconcileServiceAccountAccessDeletion(sync, nodeName)
		} else {
			sctl.gcOrphanedObjectSync(sync)
		}
		return
	} else if err != nil || ret == nil {
		klog.Errorf("failed to get obj(gvr:%v,namespace:%v,name:%v), %v", gvr, sync.Namespace, sync.Spec.ObjectName, err)
		return
	}

	object, err = meta.Accessor(ret)
	if err != nil {
		return
	}

	syncObjUID := getObjectUID(sync.Name)
	if syncObjUID != string(object.GetUID()) {
		if isAccess {
			sctl.reconcileServiceAccountAccessDeletion(sync, nodeName)
		} else {
			sctl.gcOrphanedObjectSync(sync)
		}
		return
	}

	if isAccess {
		nodes, err := serviceAccountAccessNodes(object)
		if err != nil {
			klog.ErrorS(err, "Could not read authorization snapshot membership", "namespace", sync.Namespace, "name", sync.Spec.ObjectName)
			return
		}
		if object.GetDeletionTimestamp() != nil || !slices.Contains(nodes, nodeName) {
			sctl.reconcileServiceAccountAccessDeletion(sync, nodeName)
			return
		}
	}

	sendEvents(nodeName, sync, object.GetResourceVersion(), ret)
}

func (sctl *SyncController) reconcileServiceAccountAccessDeletion(sync *v1alpha1.ObjectSync, nodeName string) {
	// Verify the removal against the API server. A delayed informer snapshot
	// can still omit a node that has since been granted access again.
	access, err := sctl.crdclient.PolicyV1alpha1().ServiceAccountAccesses(sync.Namespace).
		Get(context.Background(), sync.Spec.ObjectName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) || (err == nil && string(access.UID) != getObjectUID(sync.Name)) {
		sctl.gcOrphanedObjectSync(sync)
		return
	}
	if err != nil {
		klog.ErrorS(err, "Could not confirm authorization snapshot removal", "namespace", sync.Namespace, "name", sync.Spec.ObjectName)
		return
	}
	if access.DeletionTimestamp == nil && slices.Contains(access.Status.NodeList, nodeName) {
		sendEvents(nodeName, sync, access.ResourceVersion, access)
		return
	}
	sctl.sendObjectSyncDelete(sync, access.ResourceVersion)
}

func serviceAccountAccessNodes(object metav1.Object) ([]string, error) {
	switch access := object.(type) {
	case *policyv1alpha1.ServiceAccountAccess:
		return access.Status.NodeList, nil
	case *unstructured.Unstructured:
		nodes, _, err := unstructured.NestedStringSlice(access.Object, "status", "nodeList")
		return nodes, err
	default:
		return nil, fmt.Errorf("unexpected ServiceAccountAccess lister object %T", object)
	}
}

// gcOrphanedObjectSync try to send delete message to the edge node
// to make sure that the resource is deleted in the edge node. After the
// message ACK is received by `cloudHub`, the objectSync will be deleted
// directly in the `cloudHub`. But if message build failed, the objectSync
// will be deleted directly in the `syncController`.
func (sctl *SyncController) gcOrphanedObjectSync(sync *v1alpha1.ObjectSync) {
	sctl.sendObjectSyncDelete(sync, "")
}

func (sctl *SyncController) sendObjectSyncDelete(sync *v1alpha1.ObjectSync, resourceVersion string) {
	resourceType := strings.ToLower(sync.Spec.ObjectKind)
	nodeName := getNodeName(sync.Name)
	klog.V(4).InfoS("Deleting resource from edge in sync loop", "kind", resourceType, "name", sync.Spec.ObjectName, "node", nodeName)

	object := &unstructured.Unstructured{}
	object.SetAPIVersion(sync.Spec.ObjectAPIVersion)
	object.SetKind(sync.Spec.ObjectKind)
	object.SetNamespace(sync.Namespace)
	object.SetName(sync.Spec.ObjectName)
	object.SetUID(types.UID(getObjectUID(sync.Name)))
	object.SetResourceVersion(resourceVersion)
	if msg := buildEdgeControllerMessage(nodeName, sync.Namespace, resourceType, sync.Spec.ObjectName, model.DeleteOperation, object); msg != nil {
		beehiveContext.Send(commonconst.DefaultContextSendModuleName, *msg)
	} else {
		if err := sctl.crdclient.ReliablesyncsV1alpha1().ObjectSyncs(sync.Namespace).Delete(context.Background(), sync.Name, *metav1.NewDeleteOptions(0)); err != nil {
			klog.Errorf("Failed to delete objectsync %s: %v", sync.Name, err)
		}
	}
}

func sendEvents(nodeName string, sync *v1alpha1.ObjectSync, objectResourceVersion string, obj runtime.Object) {
	syncedResourceVersion := sync.Status.ObjectResourceVersion
	if syncedResourceVersion == "" {
		klog.Warningf("The ObjectResourceVersion is empty in status of objectsync: %s, treat it as 0", sync.Name)
		syncedResourceVersion = "0"
	}

	if CompareResourceVersion(objectResourceVersion, syncedResourceVersion) > 0 {
		// trigger the update event
		klog.V(4).Infof("The resourceVersion: %s of %s in K8s is greater than in edgenode: %s, send the update event", objectResourceVersion, sync.Spec.ObjectKind, syncedResourceVersion)
		if msg := buildObjectSyncUpdate(nodeName, sync, obj); msg != nil {
			beehiveContext.Send(commonconst.DefaultContextSendModuleName, *msg)
		}
	}
}

// Replay device and policy updates through the same EdgeCore handlers as their
// ordinary downstream events. Orphan deletes still use the generic source:
// their UID can belong to an older object than the one now at that name.
func buildObjectSyncUpdate(nodeName string, sync *v1alpha1.ObjectSync, obj runtime.Object) *model.Message {
	gvk := schema.FromAPIVersionAndKind(sync.Spec.ObjectAPIVersion, sync.Spec.ObjectKind)
	source := modules.EdgeControllerModuleName
	switch gvk {
	case devicesv1beta1.SchemeGroupVersion.WithKind("Device"):
		if nodeName == "" || deviceNodeName(obj) != nodeName {
			return nil
		}
		source = modules.DeviceControllerModuleName
	case devicesv1beta1.SchemeGroupVersion.WithKind("DeviceModel"):
		source = modules.DeviceControllerModuleName
	case policyv1alpha1.SchemeGroupVersion.WithKind("ServiceAccountAccess"):
		// An empty list also means PolicyController has not approved this
		// target yet. Replay must respect revocation and initial approval.
		if nodeName == "" || !slices.Contains(serviceAccountAccessNodes(obj), nodeName) {
			return nil
		}
		source = modules.PolicyControllerModuleName
	}

	// Typed informer objects can lack TypeMeta. Project it onto a copy, and
	// omit the fleet membership just as PolicyController does for its updates.
	cachedGVK := obj.GetObjectKind().GroupVersionKind()
	if cachedGVK.Kind == "" || cachedGVK.Version == "" || source == modules.PolicyControllerModuleName {
		obj = obj.DeepCopyObject()
		obj.GetObjectKind().SetGroupVersionKind(gvk)
		if source == modules.PolicyControllerModuleName {
			switch access := obj.(type) {
			case *policyv1alpha1.ServiceAccountAccess:
				access.Status.NodeList = nil
			case *unstructured.Unstructured:
				unstructured.RemoveNestedField(access.Object, "status", "nodeList")
			}
		}
	}

	resourceType := strings.ToLower(sync.Spec.ObjectKind)
	msg := buildEdgeControllerMessage(nodeName, sync.Namespace, resourceType, sync.Spec.ObjectName, model.UpdateOperation, obj)
	if msg != nil {
		msg.SetRoute(source, edgectrconst.GroupResource)
	}
	return msg
}

func deviceNodeName(obj runtime.Object) string {
	switch device := obj.(type) {
	case *devicesv1beta1.Device:
		return device.Spec.NodeName
	case *unstructured.Unstructured:
		nodeName, _, _ := unstructured.NestedString(device.Object, "spec", "nodeName")
		return nodeName
	}
	return ""
}

func serviceAccountAccessNodes(obj runtime.Object) []string {
	switch access := obj.(type) {
	case *policyv1alpha1.ServiceAccountAccess:
		return access.Status.NodeList
	case *unstructured.Unstructured:
		nodes, _, _ := unstructured.NestedStringSlice(access.Object, "status", "nodeList")
		return nodes
	}
	return nil
}

func buildEdgeControllerMessage(nodeName, namespace, resourceType, resourceName, operationType string, obj interface{}) *model.Message {
	resource, err := messagelayer.BuildResource(nodeName, namespace, resourceType, resourceName)
	if err != nil {
		klog.Warningf("build message resource failed with error: %s", err)
		return nil
	}

	resourceVersion := GetObjectResourceVersion(obj)

	msg := model.NewMessage("").
		BuildRouter(modules.EdgeControllerModuleName, edgectrconst.GroupResource, resource, operationType).
		FillBody(obj).
		SetResourceVersion(resourceVersion)

	return msg
}

// GetObjectResourceVersion returns the resourceVersion of the object in message
func GetObjectResourceVersion(obj interface{}) string {
	if obj == nil {
		klog.Error("object is nil")
		return ""
	}

	accessor, err := meta.Accessor(obj)
	if err != nil {
		klog.Errorf("Failed to get resourceVersion of the object: %v", obj)
		return ""
	}

	return accessor.GetResourceVersion()
}

// CompareResourceVersion compares resourceversions, resource versions are actually
// ints, so we can easily compare them.
// If rva>rvb, return 1; rva=rvb, return 0; rva<rvb, return -1
func CompareResourceVersion(rva, rvb string) int {
	a, err := strconv.ParseUint(rva, 10, 64)
	if err != nil {
		// coder error
		panic(err)
	}
	b, err := strconv.ParseUint(rvb, 10, 64)
	if err != nil {
		// coder error
		panic(err)
	}

	if a > b {
		return 1
	}
	if a == b {
		return 0
	}
	return -1
}
