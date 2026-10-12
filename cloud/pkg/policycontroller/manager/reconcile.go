package controller

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"golang.org/x/time/rate"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	controllerconfig "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	policyv1alpha1 "github.com/kubeedge/api/apis/policy/v1alpha1"
	reliablesyncsv1alpha1 "github.com/kubeedge/api/apis/reliablesyncs/v1alpha1"
	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/messagelayer"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/modules"
	"github.com/kubeedge/kubeedge/cloud/pkg/edgecontroller/constants"
	"github.com/kubeedge/kubeedge/cloud/pkg/synccontroller"
	commonconstants "github.com/kubeedge/kubeedge/common/constants"
)

const (
	podServiceAccountNameField     = "spec.serviceAccountName"
	podNodeNameField               = "spec.nodeName"
	serviceAccountAccessKind       = "ServiceAccountAccess"
	objectSyncRepairInitialBackoff = 5 * time.Second
	objectSyncRepairMaximumBackoff = 5 * time.Minute
	policyControllerRetryQPS       = 10
	policyControllerRetryBurst     = 100
	rbacResyncRequestName          = "__policycontroller_rbac_resync__"
	nodeRetryRequestPrefix         = "__policycontroller_node__/"
	legacySyncRetryRequestPrefix   = "__policycontroller_legacy_sync__/"
)

func newPolicyControllerRateLimiter() workqueue.TypedRateLimiter[controllerruntime.Request] {
	return workqueue.NewTypedMaxOfRateLimiter(
		workqueue.NewTypedItemExponentialFailureRateLimiter[controllerruntime.Request](
			objectSyncRepairInitialBackoff,
			objectSyncRepairMaximumBackoff,
		),
		&workqueue.TypedBucketRateLimiter[controllerruntime.Request]{
			Limiter: rate.NewLimiter(policyControllerRetryQPS, policyControllerRetryBurst),
		},
	)
}

type Controller struct {
	client.Client
	client.Reader
	MessageLayer messagelayer.MessageLayer
}

func (c *Controller) Reconcile(ctx context.Context, request controllerruntime.Request) (controllerruntime.Result, error) {
	if request.Namespace == "" && request.Name == rbacResyncRequestName {
		return c.reconcileRBAC(ctx)
	}
	if nodeName, ok := nodeNameFromRetryRequest(request); ok {
		return c.reconcileNodeEvent(ctx, nodeName)
	}
	if objectName, objectUID, ok := legacyObjectSyncFromRetryRequest(request); ok {
		return c.reconcileLegacyObjectSyncDelete(ctx, request.Namespace, objectName, objectUID)
	}
	return c.reconcileServiceAccountAccess(ctx, request)
}

func (c *Controller) reconcileServiceAccountAccess(ctx context.Context, request controllerruntime.Request) (controllerruntime.Result, error) {
	acc := &policyv1alpha1.ServiceAccountAccess{}
	if err := c.Reader.Get(ctx, request.NamespacedName, acc); err != nil {
		if apierrors.IsNotFound(err) {
			return c.ensureServiceAccountAccess(ctx, request)
		}
		klog.Errorf("failed to get serviceaccountaccess %s/%s, %v", request.Namespace, request.Name, err)
		return controllerruntime.Result{}, err
	}
	if !acc.GetDeletionTimestamp().IsZero() {
		return controllerruntime.Result{}, nil
	}
	return c.syncRules(ctx, acc)
}

func encodeRetryRequestComponent(value string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(value))
}

func decodeRetryRequestComponent(value string) (string, error) {
	decoded, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return "", err
	}
	return string(decoded), nil
}

func newNodeRetryRequest(nodeName string) controllerruntime.Request {
	return controllerruntime.Request{NamespacedName: client.ObjectKey{
		Name: nodeRetryRequestPrefix + encodeRetryRequestComponent(nodeName),
	}}
}

func nodeNameFromRetryRequest(request controllerruntime.Request) (string, bool) {
	if request.Namespace != "" || !strings.HasPrefix(request.Name, nodeRetryRequestPrefix) {
		return "", false
	}
	nodeName, err := decodeRetryRequestComponent(strings.TrimPrefix(request.Name, nodeRetryRequestPrefix))
	return nodeName, err == nil && nodeName != ""
}

func newLegacyObjectSyncRetryRequest(namespace, objectName, objectUID string) controllerruntime.Request {
	return controllerruntime.Request{NamespacedName: client.ObjectKey{
		Namespace: namespace,
		Name: legacySyncRetryRequestPrefix + encodeRetryRequestComponent(objectName) + "." +
			encodeRetryRequestComponent(objectUID),
	}}
}

func legacyObjectSyncFromRetryRequest(request controllerruntime.Request) (string, string, bool) {
	if !strings.HasPrefix(request.Name, legacySyncRetryRequestPrefix) {
		return "", "", false
	}
	encoded := strings.TrimPrefix(request.Name, legacySyncRetryRequestPrefix)
	parts := strings.Split(encoded, ".")
	if len(parts) != 2 {
		return "", "", false
	}
	objectName, err := decodeRetryRequestComponent(parts[0])
	if err != nil || objectName == "" {
		return "", "", false
	}
	objectUID, err := decodeRetryRequestComponent(parts[1])
	if err != nil || objectUID == "" {
		return "", "", false
	}
	return objectName, objectUID, true
}

func objectSyncObjectUID(name string) string {
	separator := strings.LastIndex(name, ".")
	if separator < 0 || separator == len(name)-1 {
		return ""
	}
	return name[separator+1:]
}

// RBAC events share one queue key. API reads happen here, where failures are
// retried, instead of in event predicates/mappers that can silently lose events.
func (c *Controller) reconcileRBAC(ctx context.Context) (controllerruntime.Result, error) {
	accesses := &policyv1alpha1.ServiceAccountAccessList{}
	if err := c.Reader.List(ctx, accesses); err != nil {
		return controllerruntime.Result{}, fmt.Errorf("failed to list serviceaccountaccess for RBAC resync: %w", err)
	}
	var failures []error
	requeue := false
	for i := range accesses.Items {
		acc := &accesses.Items[i]
		if acc.DeletionTimestamp != nil {
			continue
		}
		result, err := c.syncRules(ctx, acc)
		if err != nil {
			failures = append(failures, fmt.Errorf("failed to sync RBAC for %s/%s: %w", acc.Namespace, acc.Name, err))
		}
		requeue = requeue || result.Requeue || result.RequeueAfter > 0
	}
	return controllerruntime.Result{Requeue: requeue}, errors.Join(failures...)
}

func mapRBACEvent(context.Context, client.Object) []controllerruntime.Request {
	return []controllerruntime.Request{{NamespacedName: client.ObjectKey{Name: rbacResyncRequestName}}}
}

// Controller-owned access objects use the ServiceAccount name. Enqueue without
// API calls: Reconcile validates live SA/Pod/Node membership and retries errors.
func mapPodEvent(_ context.Context, object client.Object) []controllerruntime.Request {
	pod, ok := object.(*corev1.Pod)
	if !ok || pod == nil || pod.Spec.NodeName == "" || pod.Spec.ServiceAccountName == "" {
		return nil
	}
	return []controllerruntime.Request{{NamespacedName: client.ObjectKey{Namespace: pod.Namespace, Name: pod.Spec.ServiceAccountName}}}
}

func mapServiceAccountEvent(_ context.Context, object client.Object) []controllerruntime.Request {
	sa, ok := object.(*corev1.ServiceAccount)
	if !ok || sa == nil {
		return nil
	}
	return []controllerruntime.Request{{NamespacedName: client.ObjectKeyFromObject(sa)}}
}

func podEventPredicate() predicate.Funcs {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, oldOK := e.ObjectOld.(*corev1.Pod)
			newPod, newOK := e.ObjectNew.(*corev1.Pod)
			if !oldOK || !newOK || oldPod == nil || newPod == nil {
				return false
			}
			return oldPod.UID != newPod.UID ||
				oldPod.Spec.NodeName != newPod.Spec.NodeName ||
				oldPod.Spec.ServiceAccountName != newPod.Spec.ServiceAccountName ||
				(oldPod.DeletionTimestamp == nil) != (newPod.DeletionTimestamp == nil)
		},
	}
}

// ensureServiceAccountAccess restores a controller-owned access object when a
// Node is recreated without producing a new Pod event. This is deliberately
// handled in Reconcile, rather than in an event mapper, so transient API errors
// remain retryable.
func (c *Controller) ensureServiceAccountAccess(ctx context.Context, request controllerruntime.Request) (controllerruntime.Result, error) {
	serviceAccount := &corev1.ServiceAccount{}
	if err := c.Reader.Get(ctx, request.NamespacedName, serviceAccount); err != nil {
		if apierrors.IsNotFound(err) {
			return controllerruntime.Result{}, nil
		}
		return controllerruntime.Result{}, fmt.Errorf("failed to get serviceaccount %s/%s while restoring access: %w",
			request.Namespace, request.Name, err)
	}
	if serviceAccount.DeletionTimestamp != nil {
		return controllerruntime.Result{}, nil
	}

	access := newSaAccessObject(*serviceAccount)
	nodes, err := getNodeListOfServiceAccountAccess(ctx, c.Reader, access)
	if err != nil {
		return controllerruntime.Result{}, err
	}
	if len(nodes) == 0 {
		return controllerruntime.Result{}, nil
	}
	if err := c.Client.Create(ctx, access); err != nil && !apierrors.IsAlreadyExists(err) {
		return controllerruntime.Result{}, fmt.Errorf("failed to restore serviceaccountaccess %s/%s: %w",
			access.Namespace, access.Name, err)
	}
	klog.Infof("restored serviceaccountaccess %s/%s for %d live edge nodes", access.Namespace, access.Name, len(nodes))
	return controllerruntime.Result{Requeue: true}, nil
}

func (c *Controller) filterResource(ctx context.Context, object client.Object) bool {
	var p = &PolicyMatcher{}
	matchTarget(ctx, c.Reader, object, p.isMatchServiceAccount)
	klog.V(4).Infof("filter resource %s/%s, %v", object.GetNamespace(), object.GetName(), p.match)
	return p.match
}

func isMatchedRoleRef(roleRef rbacv1.RoleRef, bindingNamespace string, object client.Object) bool {
	if reflect.TypeOf(object).Elem().Name() != roleRef.Kind {
		return false
	}
	if roleRef.Kind == "ClusterRole" {
		return object.GetName() == roleRef.Name
	} else if roleRef.Kind == "Role" {
		return object.GetName() == roleRef.Name && bindingNamespace == object.GetNamespace()
	}
	return false
}

type PolicyMatcher struct {
	match bool
}

func (pm *PolicyMatcher) isMatchServiceAccount(*policyv1alpha1.ServiceAccountAccess) bool {
	pm.match = true
	return false
}

type PolicyRequestVisitor struct {
	AuthPolicy []controllerruntime.Request
}

func (p *PolicyRequestVisitor) matchRuntimeRequest(acc *policyv1alpha1.ServiceAccountAccess) bool {
	p.AuthPolicy = append(p.AuthPolicy, controllerruntime.Request{NamespacedName: client.ObjectKey{Namespace: acc.Namespace, Name: acc.Name}})
	return true
}

func matchTarget(ctx context.Context, reader client.Reader, object client.Object, visitor func(*policyv1alpha1.ServiceAccountAccess) bool) {
	accList := &policyv1alpha1.ServiceAccountAccessList{}
	if err := reader.List(ctx, accList); err != nil {
		klog.Errorf("failed to list serviceaccountaccess, %v", err)
		return
	}

	crbl := &rbacv1.ClusterRoleBindingList{}
	if err := reader.List(ctx, crbl); err != nil {
		klog.Errorf("failed to list clusterrolebindings, %v", err)
		return
	}

	for _, am := range accList.Items {
		userInfo := serviceaccount.UserInfo(am.Spec.ServiceAccount.Namespace, am.Spec.ServiceAccount.Name, string(am.Spec.ServiceAccount.UID))
		switch obj := object.(type) {
		case *rbacv1.ClusterRoleBinding:
			_, applies := appliesTo(userInfo, obj.Subjects, "")
			if applies && !visitor(&am) {
				return
			}
		case *rbacv1.RoleBinding:
			_, applies := appliesTo(userInfo, obj.Subjects, obj.Namespace)
			if applies && !visitor(&am) {
				return
			}
		case *rbacv1.ClusterRole:
			for _, crb := range crbl.Items {
				if !isMatchedRoleRef(crb.RoleRef, "", obj) {
					continue
				}
				_, applies := appliesTo(userInfo, crb.Subjects, "")
				if applies && !visitor(&am) {
					return
				}
			}
			var roleBindingList = &rbacv1.RoleBindingList{}
			if err := reader.List(ctx, roleBindingList, &client.ListOptions{Namespace: am.Spec.ServiceAccount.Namespace}); err != nil {
				klog.Errorf("failed to list rolebindings, %v", err)
				return
			}
			for _, rb := range roleBindingList.Items {
				if !isMatchedRoleRef(rb.RoleRef, rb.Namespace, obj) {
					continue
				}
				_, applies := appliesTo(userInfo, rb.Subjects, rb.Namespace)
				if applies && !visitor(&am) {
					return
				}
			}
		case *rbacv1.Role:
			var roleBindingList = &rbacv1.RoleBindingList{}
			if err := reader.List(ctx, roleBindingList, &client.ListOptions{Namespace: am.Spec.ServiceAccount.Namespace}); err != nil {
				klog.Errorf("failed to list rolebindings, %v", err)
				return
			}
			for _, rb := range roleBindingList.Items {
				if !isMatchedRoleRef(rb.RoleRef, rb.Namespace, obj) {
					continue
				}
				_, applies := appliesTo(userInfo, rb.Subjects, rb.Namespace)
				if applies && !visitor(&am) {
					return
				}
			}
		}
	}
}

func (c *Controller) mapRolesFunc(_ context.Context, object client.Object) []controllerruntime.Request {
	var p = PolicyRequestVisitor{}
	matchTarget(context.Background(), c.Reader, object, p.matchRuntimeRequest)
	klog.V(4).Infof("filter resource %s/%s, %v", object.GetNamespace(), object.GetName(), p.AuthPolicy)
	return p.AuthPolicy
}

func newSaAccessObject(sa corev1.ServiceAccount) *policyv1alpha1.ServiceAccountAccess {
	return &policyv1alpha1.ServiceAccountAccess{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sa.GetName(),
			Namespace: sa.GetNamespace(),
		},
		Spec: policyv1alpha1.AccessSpec{
			ServiceAccount: sa,
		},
	}
}

func (c *Controller) mapObjectFunc(_ context.Context, object client.Object) []controllerruntime.Request {
	accList := &policyv1alpha1.ServiceAccountAccessList{}
	if err := c.Reader.List(context.Background(), accList, &client.ListOptions{Namespace: object.GetNamespace()}); err != nil {
		klog.Errorf("failed to list serviceaccountaccess, %v", err)
		return nil
	}
	switch obj := object.(type) {
	case *corev1.Pod:
		sa := obj.Spec.ServiceAccountName
		for _, am := range accList.Items {
			if am.Spec.ServiceAccount.Name == sa && am.Spec.ServiceAccount.Namespace == object.GetNamespace() {
				op := "delete"
				if obj.GetDeletionTimestamp() == nil {
					op = "update"
				}
				klog.V(4).Infof("reconcile pod %s %s/%s", op, obj.Namespace, obj.Name)
				return []controllerruntime.Request{{NamespacedName: client.ObjectKey{Namespace: am.Namespace, Name: am.Name}}}
			}
		}
		// already deleted serviceaccountaccess
		if obj.GetDeletionTimestamp() != nil {
			return []controllerruntime.Request{}
		}
		// create serviceaccountaccess if not exist when pod event triggered
		newSaa := newSaAccessObject(corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      sa,
				Namespace: object.GetNamespace(),
			},
		})
		klog.V(4).Infof("create serviceaccountaccess %s/%s for pod %s/%s", newSaa.Namespace, newSaa.Name, obj.Namespace, obj.Name)
		if err := c.Client.Create(context.Background(), newSaa); err != nil {
			klog.Errorf("failed to create serviceaccountaccess, %v", err)
			return nil
		}
		// return empty request to avoid reconcile conflict with serviceaccountaccess resource
		return []controllerruntime.Request{}
	case *corev1.ServiceAccount:
		return []controllerruntime.Request{{NamespacedName: client.ObjectKey{Namespace: object.GetNamespace(), Name: object.GetName()}}}
	}

	return []controllerruntime.Request{}
}

func (c *Controller) mapObjectSyncFunc(ctx context.Context, object client.Object) []controllerruntime.Request {
	objectSync, ok := object.(*reliablesyncsv1alpha1.ObjectSync)
	if !ok || !isServiceAccountAccessObjectSync(objectSync) {
		return nil
	}
	if objectSync.Spec.ObjectKind == "" {
		objectUID := objectSyncObjectUID(objectSync.Name)
		acc := &policyv1alpha1.ServiceAccountAccess{}
		reader := client.Reader(c.Client)
		if reader == nil {
			reader = c.Reader
		}
		if reader == nil {
			return []controllerruntime.Request{newLegacyObjectSyncRetryRequest(
				objectSync.Namespace, objectSync.Spec.ObjectName, objectUID)}
		}
		err := reader.Get(ctx, client.ObjectKey{Namespace: objectSync.Namespace, Name: objectSync.Spec.ObjectName}, acc)
		if apierrors.IsNotFound(err) || (err == nil && string(acc.UID) != objectUID) {
			return nil
		}
		if err != nil {
			klog.Errorf("failed to classify legacy ObjectSync delete %s/%s, %v", objectSync.Namespace, objectSync.Name, err)
			return []controllerruntime.Request{newLegacyObjectSyncRetryRequest(
				objectSync.Namespace, objectSync.Spec.ObjectName, objectUID)}
		}
	}
	return []controllerruntime.Request{{NamespacedName: client.ObjectKey{
		Namespace: objectSync.Namespace,
		Name:      objectSync.Spec.ObjectName,
	}}}
}

func isServiceAccountAccessObjectSync(objectSync *reliablesyncsv1alpha1.ObjectSync) bool {
	if objectSync == nil || objectSync.Spec.ObjectName == "" {
		return false
	}
	if objectSync.Spec.ObjectKind == serviceAccountAccessKind {
		return true
	}
	return objectSync.Spec.ObjectKind == "" && objectSyncObjectUID(objectSync.Name) != ""
}

func (c *Controller) mapNodeFunc(ctx context.Context, object client.Object) []controllerruntime.Request {
	node, ok := object.(*corev1.Node)
	if !ok {
		return nil
	}
	reader := client.Reader(c.Client)
	if reader == nil {
		reader = c.Reader
	}
	requests, err := serviceAccountAccessRequestsForNode(ctx, reader, node.Name)
	if err != nil {
		klog.Errorf("failed to list pods on edge node %s, %v", node.Name, err)
		return []controllerruntime.Request{newNodeRetryRequest(node.Name)}
	}
	return requests
}

func serviceAccountAccessRequestsForNode(ctx context.Context, reader client.Reader, nodeName string) ([]controllerruntime.Request, error) {
	if reader == nil {
		return nil, fmt.Errorf("reader is nil")
	}
	podList := &corev1.PodList{}
	if err := reader.List(ctx, podList, client.MatchingFields{podNodeNameField: nodeName}); err != nil {
		return nil, err
	}

	requestSet := make(map[client.ObjectKey]struct{})
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.Spec.ServiceAccountName == "" {
			continue
		}
		requestSet[client.ObjectKey{Namespace: pod.Namespace, Name: pod.Spec.ServiceAccountName}] = struct{}{}
	}

	requests := make([]controllerruntime.Request, 0, len(requestSet))
	for key := range requestSet {
		requests = append(requests, controllerruntime.Request{NamespacedName: key})
	}
	sort.Slice(requests, func(i, j int) bool {
		if requests[i].Namespace == requests[j].Namespace {
			return requests[i].Name < requests[j].Name
		}
		return requests[i].Namespace < requests[j].Namespace
	})
	return requests, nil
}

func (c *Controller) reconcileNodeEvent(ctx context.Context, nodeName string) (controllerruntime.Result, error) {
	requests, err := serviceAccountAccessRequestsForNode(ctx, c.Reader, nodeName)
	if err != nil {
		return controllerruntime.Result{}, fmt.Errorf("failed to retry pods on edge node %s: %w", nodeName, err)
	}

	var reconcileErrors []error
	requeue := false
	for _, request := range requests {
		result, reconcileErr := c.reconcileServiceAccountAccess(ctx, request)
		if reconcileErr != nil {
			reconcileErrors = append(reconcileErrors, fmt.Errorf("failed to reconcile %s/%s for edge node %s: %w",
				request.Namespace, request.Name, nodeName, reconcileErr))
			continue
		}
		requeue = requeue || result.Requeue || result.RequeueAfter > 0
	}
	if err := errors.Join(reconcileErrors...); err != nil {
		return controllerruntime.Result{}, err
	}
	return controllerruntime.Result{Requeue: requeue}, nil
}

func (c *Controller) reconcileLegacyObjectSyncDelete(ctx context.Context, namespace, objectName, objectUID string) (controllerruntime.Result, error) {
	acc := &policyv1alpha1.ServiceAccountAccess{}
	if err := c.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: objectName}, acc); err != nil {
		if apierrors.IsNotFound(err) {
			return controllerruntime.Result{}, nil
		}
		return controllerruntime.Result{}, fmt.Errorf("failed to classify legacy ObjectSync for %s/%s: %w", namespace, objectName, err)
	}
	if string(acc.UID) != objectUID || !acc.GetDeletionTimestamp().IsZero() {
		return controllerruntime.Result{}, nil
	}
	return c.syncRules(ctx, acc)
}

func isEdgeNodeObject(object client.Object) bool {
	node, ok := object.(*corev1.Node)
	if !ok {
		return false
	}
	value, exists := node.Labels[commonconstants.EdgeNodeRoleKey]
	return exists && value == commonconstants.EdgeNodeRoleValue
}

func objectSyncDeletePredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		UpdateFunc: func(event.UpdateEvent) bool { return false },
		DeleteFunc: func(e event.DeleteEvent) bool {
			objectSync, ok := e.Object.(*reliablesyncsv1alpha1.ObjectSync)
			return ok && isServiceAccountAccessObjectSync(objectSync)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func edgeNodeCreatePredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return e.Object != nil && isEdgeNodeObject(e.Object)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld != nil && e.ObjectNew != nil &&
				isEdgeNodeObject(e.ObjectOld) != isEdgeNodeObject(e.ObjectNew)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func (c *Controller) podEventPredicate(ctx context.Context) predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return e.Object != nil && c.filterObject(ctx, e.Object)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, oldOK := e.ObjectOld.(*corev1.Pod)
			newPod, newOK := e.ObjectNew.(*corev1.Pod)
			if !oldOK || !newOK {
				return false
			}
			if oldPod.Spec.NodeName == newPod.Spec.NodeName &&
				oldPod.Spec.ServiceAccountName == newPod.Spec.ServiceAccountName &&
				(oldPod.DeletionTimestamp == nil) == (newPod.DeletionTimestamp == nil) {
				return false
			}
			return c.filterObject(ctx, newPod)
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			return e.Object != nil && c.filterObject(ctx, e.Object)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func (c *Controller) filterObject(ctx context.Context, object client.Object) bool {
	switch obj := object.(type) {
	case *corev1.Pod:
		node := obj.Spec.NodeName
		if obj.Spec.ServiceAccountName == "" || node == "" || !isEdgeNode(ctx, c.Reader, node) {
			return false
		}
		return true
	case *corev1.ServiceAccount:
		accList := &policyv1alpha1.ServiceAccountAccessList{}
		if err := c.Reader.List(ctx, accList, &client.ListOptions{Namespace: object.GetNamespace()}); err != nil {
			klog.Errorf("failed to list serviceaccountaccess, %v", err)
			return false
		}
		for _, am := range accList.Items {
			if am.Spec.ServiceAccount.Name == object.GetName() && am.Spec.ServiceAccount.Namespace == object.GetNamespace() {
				return true
			}
		}
	}
	return false
}

// SetupWithManager creates a controller and register to controller manager.
func (c *Controller) SetupWithManager(ctx context.Context, mgr controllerruntime.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(ctx, &corev1.Pod{}, podServiceAccountNameField, func(o client.Object) []string {
		pod := o.(*corev1.Pod)
		return []string{pod.Spec.ServiceAccountName}
	}); err != nil {
		return fmt.Errorf("failed to set ServiceAccountName field selector for manager, %v", err)
	}
	if err := mgr.GetFieldIndexer().IndexField(ctx, &corev1.Pod{}, podNodeNameField, func(o client.Object) []string {
		pod := o.(*corev1.Pod)
		return []string{pod.Spec.NodeName}
	}); err != nil {
		return fmt.Errorf("failed to set NodeName field selector for manager, %v", err)
	}
	return controllerruntime.NewControllerManagedBy(mgr).
		WithOptions(controllerconfig.Options{RateLimiter: newPolicyControllerRateLimiter()}).
		For(&policyv1alpha1.ServiceAccountAccess{}).
		Watches(&reliablesyncsv1alpha1.ObjectSync{}, handler.EnqueueRequestsFromMapFunc(c.mapObjectSyncFunc), builder.WithPredicates(objectSyncDeletePredicate())).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(c.mapNodeFunc), builder.WithPredicates(edgeNodeCreatePredicate())).
		Watches(&rbacv1.ClusterRoleBinding{}, handler.EnqueueRequestsFromMapFunc(mapRBACEvent)).
		Watches(&rbacv1.RoleBinding{}, handler.EnqueueRequestsFromMapFunc(mapRBACEvent)).
		Watches(&rbacv1.ClusterRole{}, handler.EnqueueRequestsFromMapFunc(mapRBACEvent)).
		Watches(&rbacv1.Role{}, handler.EnqueueRequestsFromMapFunc(mapRBACEvent)).
		Watches(&corev1.ServiceAccount{}, handler.EnqueueRequestsFromMapFunc(mapServiceAccountEvent)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(mapPodEvent), builder.WithPredicates(podEventPredicate())).
		Complete(c)
}

func isEdgeNode(ctx context.Context, reader client.Reader, name string) bool {
	set := labels.Set{commonconstants.EdgeNodeRoleKey: commonconstants.EdgeNodeRoleValue}
	selector := labels.SelectorFromSet(set)
	var edgeNodeList = &corev1.NodeList{}
	if err := reader.List(ctx, edgeNodeList, &client.ListOptions{LabelSelector: selector}); err != nil {
		klog.Errorf("failed to list edge nodes, %v", err)
		return false
	}
	for _, node := range edgeNodeList.Items {
		if node.Name == name {
			return true
		}
	}
	return false
}

func getNodeListOfServiceAccountAccess(ctx context.Context, reader client.Reader, acc *policyv1alpha1.ServiceAccountAccess) ([]string, error) {
	var nodeList []string
	podList := &corev1.PodList{}
	saNameSelector := fields.OneTermEqualSelector(podServiceAccountNameField, acc.Spec.ServiceAccount.Name)
	if err := reader.List(ctx, podList, client.MatchingFieldsSelector{Selector: saNameSelector}, &client.ListOptions{Namespace: acc.Namespace}); err != nil {
		klog.Errorf("failed to list pods through field selector serviceAccountName, %v", err)
		return nil, err
	}

	var nodeMap = make(map[string]bool)
	// Reuse one API snapshot for this reconciliation. Listing all edge nodes for
	// every Pod's node makes this path quadratic in the fleet size.
	var edgeNodes map[string]struct{}
	for _, pod := range podList.Items {
		if pod.Spec.NodeName == "" {
			continue
		}
		if nodeMap[pod.Spec.NodeName] {
			continue
		}
		if edgeNodes == nil {
			edgeNodeList := &corev1.NodeList{}
			selector := labels.SelectorFromSet(labels.Set{
				commonconstants.EdgeNodeRoleKey: commonconstants.EdgeNodeRoleValue,
			})
			if err := reader.List(ctx, edgeNodeList, &client.ListOptions{LabelSelector: selector}); err != nil {
				return nil, fmt.Errorf("failed to list edge nodes for serviceaccountaccess %s/%s: %w", acc.Namespace, acc.Name, err)
			}
			edgeNodes = make(map[string]struct{}, len(edgeNodeList.Items))
			for i := range edgeNodeList.Items {
				edgeNodes[edgeNodeList.Items[i].Name] = struct{}{}
			}
		}
		if _, exists := edgeNodes[pod.Spec.NodeName]; !exists {
			continue
		}
		nodeMap[pod.Spec.NodeName] = true
		nodeList = append(nodeList, pod.Spec.NodeName)
	}
	return nodeList, nil
}

type objectSyncRepairTargets struct {
	nodes               []string
	missingNodes        []string
	incompleteSpecNodes []string
}

func objectSyncSpecNeedsBackfill(objectSync *reliablesyncsv1alpha1.ObjectSync) bool {
	// A new snapshot lets CloudHub fill these legacy fields and then hand the
	// resource-version retry back to SyncController. A complete ObjectSync with
	// an empty or stale status is deliberately not retried from PolicyController.
	return objectSync != nil &&
		(objectSync.Spec.ObjectAPIVersion == "" ||
			objectSync.Spec.ObjectKind == "" ||
			objectSync.Spec.ObjectName == "")
}

func (c *Controller) getObjectSync(ctx context.Context, key client.ObjectKey, objectSync *reliablesyncsv1alpha1.ObjectSync) error {
	if c.Client == nil {
		return c.Reader.Get(ctx, key, objectSync)
	}
	err := c.Client.Get(ctx, key, objectSync)
	if !apierrors.IsNotFound(err) || c.Reader == nil {
		return err
	}
	// A cache miss is confirmed against the API server before a repair message is
	// sent. Existing ObjectSyncs stay on the cache-backed hot path.
	return c.Reader.Get(ctx, key, objectSync)
}

func (c *Controller) getObjectSyncRepairTargets(ctx context.Context, acc *policyv1alpha1.ServiceAccountAccess, nodes []string) (objectSyncRepairTargets, error) {
	targets := objectSyncRepairTargets{}
	if len(nodes) == 0 {
		return targets, nil
	}
	if acc.UID == "" {
		return targets, fmt.Errorf("serviceaccountaccess %s/%s has an empty UID", acc.Namespace, acc.Name)
	}

	for _, node := range nodes {
		name := synccontroller.BuildObjectSyncName(node, string(acc.UID))
		objectSync := &reliablesyncsv1alpha1.ObjectSync{}
		err := c.getObjectSync(ctx, client.ObjectKey{Namespace: acc.Namespace, Name: name}, objectSync)
		if apierrors.IsNotFound(err) {
			targets.nodes = append(targets.nodes, node)
			targets.missingNodes = append(targets.missingNodes, node)
			continue
		}
		if err != nil {
			return targets, fmt.Errorf("failed to get ObjectSync %s/%s: %w", acc.Namespace, name, err)
		}
		if objectSync.DeletionTimestamp != nil {
			targets.nodes = append(targets.nodes, node)
			targets.missingNodes = append(targets.missingNodes, node)
			continue
		}
		if objectSyncSpecNeedsBackfill(objectSync) {
			targets.nodes = append(targets.nodes, node)
			targets.incompleteSpecNodes = append(targets.incompleteSpecNodes, node)
		}
	}
	return targets, nil
}

// prepareRevocations persists a delivery record before the node disappears from
// the snapshot. SyncController can then replay the deletion on the session owner.
func (c *Controller) prepareRevocations(ctx context.Context, acc *policyv1alpha1.ServiceAccountAccess, nodes []string) error {
	if len(nodes) == 0 {
		return nil
	}
	if acc.UID == "" {
		return fmt.Errorf("serviceaccountaccess %s/%s has an empty UID", acc.Namespace, acc.Name)
	}
	var revision uint64
	if acc.ResourceVersion != "" {
		var err error
		revision, err = strconv.ParseUint(acc.ResourceVersion, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid ServiceAccountAccess resourceVersion: %w", err)
		}
	}
	spec := reliablesyncsv1alpha1.ObjectSyncSpec{
		ObjectAPIVersion: policyv1alpha1.SchemeGroupVersion.String(),
		ObjectKind:       serviceAccountAccessKind,
		ObjectName:       acc.Name,
	}
	reader := c.Reader
	if reader == nil {
		reader = c.Client
	}
	for _, node := range nodes {
		key := client.ObjectKey{Namespace: acc.Namespace, Name: synccontroller.BuildObjectSyncName(node, string(acc.UID))}
		record := &reliablesyncsv1alpha1.ObjectSync{}
		err := reader.Get(ctx, key, record)
		missing := apierrors.IsNotFound(err)
		if missing {
			record = &reliablesyncsv1alpha1.ObjectSync{
				ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
			}
		} else if err != nil {
			return fmt.Errorf("get revocation ObjectSync %s: %w", key, err)
		} else if record.DeletionTimestamp != nil {
			return fmt.Errorf("revocation ObjectSync %s is being deleted", key)
		}
		changed := record.Spec != spec
		record.Spec = spec
		existing, parseErr := strconv.ParseUint(record.Annotations[synccontroller.ServiceAccountAccessRevocationRevision], 10, 64)
		if revision != 0 && (parseErr != nil || existing < revision) {
			if record.Annotations == nil {
				record.Annotations = make(map[string]string)
			}
			record.Annotations[synccontroller.ServiceAccountAccessRevocationRevision] = acc.ResourceVersion
			changed = true
		}
		if missing {
			err = c.Client.Create(ctx, record)
		} else if changed {
			err = c.Client.Update(ctx, record)
		}
		if err != nil {
			return fmt.Errorf("prepare revocation ObjectSync %s: %w", key, err)
		}
	}
	return nil
}

func intersectSlice(old, new []string) []string {
	var intersect = []string{}
	var oldMap = make(map[string]bool)
	for _, oldItem := range old {
		oldMap[oldItem] = true
	}
	for _, newItem := range new {
		if oldMap[newItem] {
			intersect = append(intersect, newItem)
		}
	}
	return intersect
}

func subtractSlice(source, subTarget []string) []string {
	var subtract = []string{}
	var oldMap = make(map[string]bool)
	for _, oldItem := range source {
		oldMap[oldItem] = true
	}
	for _, newItem := range subTarget {
		if !oldMap[newItem] {
			subtract = append(subtract, newItem)
		}
	}
	return subtract
}

func (c *Controller) send2Edge(acc *policyv1alpha1.ServiceAccountAccess, targets []string, opr string) {
	klog.V(4).Infof("send2Edge for serviceaccount %s/%s: %v (%s)",
		acc.Namespace, acc.Spec.ServiceAccount.Name, targets, opr)
	sendObj := acc.DeepCopy()
	for _, node := range targets {
		resource, err := messagelayer.BuildResource(node, sendObj.Namespace, model.ResourceTypeSaAccess, sendObj.Name)
		if err != nil {
			klog.Warningf("built message resource failed with error: %s", err)
			continue
		}
		// filter out the node list data
		sendObj.Status.NodeList = []string{}
		msg := model.NewMessage("").
			SetResourceVersion(sendObj.ResourceVersion).
			FillBody(sendObj).BuildRouter(modules.PolicyControllerModuleName, constants.GroupResource, resource, opr)
		if err := c.MessageLayer.Send(*msg); err != nil {
			klog.Warningf("send message %s failed with error: %s", resource, err)
			continue
		}
	}
}

func (c *Controller) syncRules(ctx context.Context, acc *policyv1alpha1.ServiceAccountAccess) (controllerruntime.Result, error) {
	var newSA = &corev1.ServiceAccount{}
	err := c.Reader.Get(ctx, types.NamespacedName{Namespace: acc.Namespace, Name: acc.Spec.ServiceAccount.Name}, newSA)
	if (err != nil && apierrors.IsNotFound(err)) || (err == nil && newSA.DeletionTimestamp != nil) {
		klog.V(4).Infof("serviceaccount %s/%s is removed and delete the policy resource", acc.Namespace, acc.Spec.ServiceAccount.Name)
		copyObj := acc.DeepCopy()
		if err := c.prepareRevocations(ctx, copyObj, copyObj.Status.NodeList); err != nil {
			return controllerruntime.Result{}, err
		}
		if err := c.Client.Delete(ctx, copyObj); err != nil {
			klog.Errorf("failed to delete serviceaccountaccess %s/%s, %v", copyObj.Namespace, copyObj.Name, err)
			return controllerruntime.Result{}, err
		}
		c.send2Edge(copyObj, copyObj.Status.NodeList, model.DeleteOperation)
		return controllerruntime.Result{}, nil
	} else if err != nil {
		klog.Errorf("failed to get serviceaccount %s/%s, %v", acc.Namespace, acc.Spec.ServiceAccount.Name, err)
		return controllerruntime.Result{}, err
	}
	userInfo := serviceaccount.UserInfo(newSA.Namespace, newSA.Name, string(newSA.UID))
	var currentAcc = &policyv1alpha1.ServiceAccountAccess{}
	if err := c.VisitRulesFor(ctx, userInfo, acc.Namespace, currentAcc); err != nil {
		return controllerruntime.Result{}, fmt.Errorf("failed to resolve authorization rules for serviceaccountaccess %s/%s: %w",
			acc.Namespace, acc.Name, err)
	}
	nodes, err := getNodeListOfServiceAccountAccess(ctx, c.Reader, acc)
	if err != nil {
		klog.Errorf("failed to get node list of serviceaccountaccess %s/%s, %v", acc.Namespace, acc.Name, err)
		return controllerruntime.Result{}, err
	}
	currentAcc.Spec.ServiceAccount = *newSA
	currentAcc.Spec.ServiceAccountUID = newSA.UID
	if len(nodes) == 0 && len(acc.Status.NodeList) == 0 {
		klog.Warningf("no nodes found for serviceaccountaccess %s/%s", acc.Namespace, acc.Name)
		return controllerruntime.Result{}, nil
	}
	deleteNodes := subtractSlice(nodes, acc.Status.NodeList)
	if err := c.prepareRevocations(ctx, acc, deleteNodes); err != nil {
		return controllerruntime.Result{}, err
	}
	if len(nodes) == 0 {
		if err = c.Client.Delete(ctx, acc); err != nil {
			klog.Errorf("failed to delete serviceaccountaccess %s/%s, %v", acc.Namespace, acc.Name, err)
			return controllerruntime.Result{}, err
		}
		klog.V(4).Infof("delete serviceaccountaccess %s/%s", acc.Namespace, acc.Name)
		c.send2Edge(acc, deleteNodes, model.DeleteOperation)
		return controllerruntime.Result{}, nil
	}
	sort.Slice(currentAcc.Spec.AccessRoleBinding, func(i, j int) bool {
		return currentAcc.Spec.AccessRoleBinding[i].RoleBinding.Name < currentAcc.Spec.AccessRoleBinding[j].RoleBinding.Name
	})
	sort.Slice(currentAcc.Spec.AccessClusterRoleBinding, func(i, j int) bool {
		return currentAcc.Spec.AccessClusterRoleBinding[i].ClusterRoleBinding.Name < currentAcc.Spec.AccessClusterRoleBinding[j].ClusterRoleBinding.Name
	})
	sort.Slice(nodes, func(i, j int) bool {
		return nodes[i] < nodes[j]
	})
	if !equalAccessBindingSlice(acc.Spec.AccessClusterRoleBinding, currentAcc.Spec.AccessClusterRoleBinding) ||
		!equalAccessBindingSlice(acc.Spec.AccessRoleBinding, currentAcc.Spec.AccessRoleBinding) ||
		!equalServiceAccount(&acc.Spec.ServiceAccount, &currentAcc.Spec.ServiceAccount) ||
		acc.Spec.ServiceAccountUID != currentAcc.Spec.ServiceAccountUID {
		acc.Spec = *currentAcc.Spec.DeepCopy()
		if err := c.Client.Update(ctx, acc); err != nil {
			klog.Errorf("failed to update serviceaccountaccess %s/%s, %v", acc.Namespace, acc.Name, err)
			return controllerruntime.Result{}, err
		}
		if !equality.Semantic.DeepEqual(acc.Status.NodeList, nodes) {
			acc.Status.NodeList = append([]string{}, nodes...)
			if err := c.Client.Status().Update(ctx, acc); err != nil {
				klog.Errorf("failed to update serviceaccountaccess status %s/%s, %v", acc.Namespace, acc.Name, err)
				return controllerruntime.Result{}, err
			}
		}
		if len(deleteNodes) != 0 {
			c.send2Edge(acc, deleteNodes, model.DeleteOperation)
		}
		c.send2Edge(acc, nodes, model.UpdateOperation)
	} else {
		addNodes := subtractSlice(acc.Status.NodeList, nodes)
		retainedNodes := intersectSlice(acc.Status.NodeList, nodes)
		klog.V(4).Infof("serviceaccountaccess spec %s/%s is up to date", acc.Namespace, acc.Name)
		if !equality.Semantic.DeepEqual(acc.Status.NodeList, nodes) {
			acc.Status.NodeList = append([]string{}, nodes...)
			if err := c.Client.Status().Update(ctx, acc); err != nil {
				klog.Errorf("failed to update serviceaccountaccess status %s/%s, %v", acc.Namespace, acc.Name, err)
				return controllerruntime.Result{}, err
			}
		}
		if len(deleteNodes) != 0 {
			c.send2Edge(acc, deleteNodes, model.DeleteOperation)
		}
		if len(addNodes) != 0 {
			c.send2Edge(acc, addNodes, model.InsertOperation)
		}

		repairTargets, err := c.getObjectSyncRepairTargets(ctx, acc, retainedNodes)
		if err != nil {
			klog.Errorf("failed to check ObjectSync delivery state for serviceaccountaccess %s/%s, %v", acc.Namespace, acc.Name, err)
			return controllerruntime.Result{}, err
		}
		if len(repairTargets.missingNodes) != 0 {
			klog.Infof("repairing %d missing ObjectSync records for serviceaccountaccess %s/%s",
				len(repairTargets.missingNodes), acc.Namespace, acc.Name)
			klog.V(4).Infof("missing ObjectSync targets for serviceaccountaccess %s/%s: %v",
				acc.Namespace, acc.Name, repairTargets.missingNodes)
		}
		if len(repairTargets.incompleteSpecNodes) != 0 {
			klog.Infof("backfilling %d incomplete ObjectSync specs for serviceaccountaccess %s/%s",
				len(repairTargets.incompleteSpecNodes), acc.Namespace, acc.Name)
			klog.V(4).Infof("incomplete ObjectSync spec targets for serviceaccountaccess %s/%s: %v",
				acc.Namespace, acc.Name, repairTargets.incompleteSpecNodes)
		}
		if len(repairTargets.nodes) != 0 {
			c.send2Edge(acc, repairTargets.nodes, model.InsertOperation)
		}
		if len(addNodes) != 0 || len(repairTargets.nodes) != 0 {
			return controllerruntime.Result{Requeue: true}, nil
		}
	}
	return controllerruntime.Result{}, nil
}

func equalAccessBindingSlice(a, b interface{}) bool {
	aBindings, aOk := a.([]policyv1alpha1.AccessRoleBinding)
	bBindings, bOk := b.([]policyv1alpha1.AccessRoleBinding)
	if !aOk || !bOk {
		aClusterBindings, aClusterOk := a.([]policyv1alpha1.AccessClusterRoleBinding)
		bClusterBindings, bClusterOk := b.([]policyv1alpha1.AccessClusterRoleBinding)
		if !aClusterOk || !bClusterOk {
			return false
		}
		if len(aClusterBindings) != len(bClusterBindings) {
			return false
		}
		for i := range aClusterBindings {
			if aClusterBindings[i].ClusterRoleBinding.Name != bClusterBindings[i].ClusterRoleBinding.Name ||
				!equality.Semantic.DeepEqual(aClusterBindings[i].Rules, bClusterBindings[i].Rules) ||
				!equality.Semantic.DeepEqual(aClusterBindings[i].ClusterRoleBinding.Labels, bClusterBindings[i].ClusterRoleBinding.Labels) ||
				!equality.Semantic.DeepEqual(aClusterBindings[i].ClusterRoleBinding.Annotations, bClusterBindings[i].ClusterRoleBinding.Annotations) ||
				!equality.Semantic.DeepEqual(aClusterBindings[i].ClusterRoleBinding.Subjects, bClusterBindings[i].ClusterRoleBinding.Subjects) ||
				!equality.Semantic.DeepEqual(aClusterBindings[i].ClusterRoleBinding.RoleRef, bClusterBindings[i].ClusterRoleBinding.RoleRef) {
				return false
			}
		}
	} else {
		if len(aBindings) != len(bBindings) {
			return false
		}
		for i := range aBindings {
			if aBindings[i].RoleBinding.Name != bBindings[i].RoleBinding.Name ||
				aBindings[i].RoleBinding.Namespace != bBindings[i].RoleBinding.Namespace ||
				!equality.Semantic.DeepEqual(aBindings[i].Rules, bBindings[i].Rules) ||
				!equality.Semantic.DeepEqual(aBindings[i].RoleBinding.Labels, bBindings[i].RoleBinding.Labels) ||
				!equality.Semantic.DeepEqual(aBindings[i].RoleBinding.Annotations, bBindings[i].RoleBinding.Annotations) ||
				!equality.Semantic.DeepEqual(aBindings[i].RoleBinding.RoleRef, bBindings[i].RoleBinding.RoleRef) ||
				!equality.Semantic.DeepEqual(aBindings[i].RoleBinding.Subjects, bBindings[i].RoleBinding.Subjects) {
				return false
			}
		}
	}
	return true
}

func equalServiceAccount(a, b *corev1.ServiceAccount) bool {
	if a == nil || b == nil {
		return false
	}
	aCopy := a.DeepCopy()
	bCopy := b.DeepCopy()
	// ignore metadata because it is not be allowed to update in crd
	aCopy.ObjectMeta = bCopy.ObjectMeta
	return equality.Semantic.DeepEqual(aCopy, bCopy)
}

func appliesToUser(user user.Info, subject rbacv1.Subject, namespace string) bool {
	switch subject.Kind {
	case rbacv1.UserKind:
		return user.GetName() == subject.Name

	case rbacv1.GroupKind:
		return has(user.GetGroups(), subject.Name)

	case rbacv1.ServiceAccountKind:
		// default the namespace to namespace we're working in if its available.  This allows rolebindings that reference
		// SAs in th local namespace to avoid having to qualify them.
		saNamespace := namespace
		if len(subject.Namespace) > 0 {
			saNamespace = subject.Namespace
		}
		if len(saNamespace) == 0 {
			return false
		}
		// use a more efficient comparison for RBAC checking
		return serviceaccount.MatchesUsername(saNamespace, subject.Name, user.GetName())
	default:
		return false
	}
}

// appliesTo returns whether any of the bindingSubjects applies to the specified subject,
// and if true, the index of the first subject that applies
func appliesTo(user user.Info, bindingSubjects []rbacv1.Subject, namespace string) (int, bool) {
	for i, bindingSubject := range bindingSubjects {
		if appliesToUser(user, bindingSubject, namespace) {
			return i, true
		}
	}
	return 0, false
}

func has(set []string, ele string) bool {
	for _, s := range set {
		if s == ele {
			return true
		}
	}
	return false
}

// GetRoleReferenceRules attempts to resolve the RoleBinding or ClusterRoleBinding.
func (c *Controller) GetRoleReferenceRules(ctx context.Context, roleRef rbacv1.RoleRef, bindingNamespace string) ([]rbacv1.PolicyRule, error) {
	switch roleRef.Kind {
	case "Role":
		var role = &rbacv1.Role{}
		err := c.Reader.Get(ctx, types.NamespacedName{Namespace: bindingNamespace, Name: roleRef.Name}, role)
		if err != nil {
			return nil, err
		}
		return role.Rules, nil

	case "ClusterRole":
		var clusterRole = &rbacv1.ClusterRole{}
		err := c.Reader.Get(ctx, types.NamespacedName{Name: roleRef.Name}, clusterRole)
		if err != nil {
			return nil, err
		}
		return clusterRole.Rules, nil

	default:
		return nil, fmt.Errorf("unsupported role reference kind: %q", roleRef.Kind)
	}
}

func (c *Controller) VisitRulesFor(ctx context.Context, user user.Info, namespace string, acc *policyv1alpha1.ServiceAccountAccess) error {
	crbl := &rbacv1.ClusterRoleBindingList{}
	if err := c.Reader.List(ctx, crbl); err != nil {
		return fmt.Errorf("failed to list clusterrolebindings: %w", err)
	}
	for _, crb := range crbl.Items {
		_, applies := appliesTo(user, crb.Subjects, "")
		if !applies {
			continue
		}
		rules, err := c.GetRoleReferenceRules(ctx, crb.RoleRef, "")
		if apierrors.IsNotFound(err) {
			// A binding to a deleted role grants no permissions.
			continue
		}
		if err != nil {
			return fmt.Errorf("failed to get rules for clusterrolebinding %s: %w", crb.Name, err)
		}
		var accessClusterRoleBinding = policyv1alpha1.AccessClusterRoleBinding{
			ClusterRoleBinding: crb,
			Rules:              rules,
		}
		acc.Spec.AccessClusterRoleBinding = append(acc.Spec.AccessClusterRoleBinding, accessClusterRoleBinding)
	}

	if len(namespace) > 0 {
		var roleBindingList = &rbacv1.RoleBindingList{}
		if err := c.Reader.List(ctx, roleBindingList, &client.ListOptions{Namespace: namespace}); err != nil {
			return fmt.Errorf("failed to list rolebindings in namespace %s: %w", namespace, err)
		}
		for _, roleBinding := range roleBindingList.Items {
			_, applies := appliesTo(user, roleBinding.Subjects, namespace)
			if !applies {
				continue
			}
			rules, err := c.GetRoleReferenceRules(ctx, roleBinding.RoleRef, namespace)
			if apierrors.IsNotFound(err) {
				continue
			}
			if err != nil {
				return fmt.Errorf("failed to get rules for rolebinding %s/%s: %w", namespace, roleBinding.Name, err)
			}
			var accessRoleBinding = policyv1alpha1.AccessRoleBinding{
				RoleBinding: roleBinding,
				Rules:       rules,
			}
			acc.Spec.AccessRoleBinding = append(acc.Spec.AccessRoleBinding, accessRoleBinding)
		}
	}
	return nil
}
