/*
Copyright 2026.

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

package controller

import (
	"context"
	"fmt"
	"slices"
	"sync"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
)

// Fence in-flight secondary reconciles before cleanup/acknowledgment. Their
// post-cleanup checks use the API reader so a stale ConfigMap cache cannot
// restore access grants after the cleanup sweep has completed.
var capabilityCleanupFence sync.RWMutex

const (
	capabilityStateManaged        = "Managed"
	capabilityStateRemoved        = "Removed"
	capabilityManagementState     = "capability.managementState"
	capabilityCleanupRequest      = "dataconnecthub.opendatahub.io/cleanup-request"
	capabilityCleanupAcknowledged = "dataconnecthub.opendatahub.io/cleanup-acknowledged"
	capabilityCleanupFinalizer    = "dataconnecthub.opendatahub.io/capability-cleanup"
)

func capabilityConfigs(ctx context.Context, reader client.Reader) ([]corev1.ConfigMap, bool, error) {
	var list corev1.ConfigMapList
	if err := reader.List(ctx, &list); err != nil {
		return nil, false, err
	}
	var configs []corev1.ConfigMap
	disabled := false
	for i := range list.Items {
		cm := &list.Items[i]
		if !isPlatformManagedConfig(cm) {
			continue
		}
		switch cm.Data[capabilityManagementState] {
		case "", capabilityStateManaged:
		case capabilityStateRemoved:
			if cm.Annotations[capabilityCleanupRequest] == "" {
				return nil, false, fmt.Errorf("DCH cleanup request token is missing in %s/%s", cm.Namespace, cm.Name)
			}
			disabled = true
		default:
			return nil, false, fmt.Errorf("invalid DCH capability management state in %s/%s", cm.Namespace, cm.Name)
		}
		configs = append(configs, *cm)
	}
	return configs, disabled, nil
}

func capabilityDisabled(ctx context.Context, reader client.Reader) (bool, error) {
	_, disabled, err := capabilityConfigs(ctx, reader)
	return disabled, err
}

// Runs for configuration events even when no application exists. Absence of
// configuration and manual deletion without Removed intent never trigger cleanup.
func (r *DataConnectServiceReconciler) reconcileCapability(ctx context.Context) (bool, ctrl.Result, error) {
	capabilityCleanupFence.Lock()
	defer capabilityCleanupFence.Unlock()
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	configs, disabled, err := capabilityConfigs(ctx, reader)
	if err != nil {
		return true, ctrl.Result{}, err
	}
	if !disabled {
		for i := range configs {
			cm := &configs[i]
			before := cm.DeepCopy()
			if cm.DeletionTimestamp.IsZero() {
				controllerutil.AddFinalizer(cm, capabilityCleanupFinalizer)
			} else {
				controllerutil.RemoveFinalizer(cm, capabilityCleanupFinalizer)
			}
			if len(before.Finalizers) != len(cm.Finalizers) {
				if err := r.Update(ctx, cm); err != nil {
					return true, ctrl.Result{}, err
				}
			}
		}
		return false, ctrl.Result{}, nil
	}
	var services dchv1alpha1.DataConnectServiceList
	if err := reader.List(ctx, &services); err != nil {
		return true, ctrl.Result{}, err
	}
	// Migration grants must outlive annotation cleanup. Tenant reconciles are
	// fenced and preserve those grants while the capability is being removed.
	if err := r.clearSyncedAnnotations(ctx); err != nil {
		return true, ctrl.Result{}, err
	}
	if waiting, err := r.cleanupCapabilityBindings(ctx, reader); err != nil {
		return true, ctrl.Result{}, err
	} else if waiting {
		return true, ctrl.Result{RequeueAfter: requeueWaitingForReady}, nil
	}
	pending := false
	for i := range services.Items {
		cr := &services.Items[i]
		waiting, err := r.cleanupDisabledApplication(ctx, cr, reader)
		if err != nil {
			cfg := r.readPlatformConfig(ctx, cr.Namespace)
			_, statusErr := r.rejectApplication(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cr)}, &cfg, cr.Generation, "CleanupFailed", err.Error())
			if statusErr != nil && !apierrors.IsNotFound(statusErr) {
				return true, ctrl.Result{}, statusErr
			}
			return true, ctrl.Result{}, err
		}
		pending = pending || waiting
	}
	if pending {
		return true, ctrl.Result{RequeueAfter: requeueWaitingForReady}, nil
	}
	var remaining appsv1.DeploymentList
	if err := reader.List(ctx, &remaining, client.MatchingLabels{labelManagedBy: managedByDCHService}); err != nil {
		return true, ctrl.Result{}, err
	}
	if len(remaining.Items) > 0 {
		return true, ctrl.Result{RequeueAfter: requeueWaitingForReady}, nil
	}
	var claim rbacv1.ClusterRole
	if err := reader.Get(ctx, client.ObjectKey{Name: applicationClaimName}, &claim); err == nil {
		return true, ctrl.Result{}, fmt.Errorf("DCH singleton claim still has cleanup obligations")
	} else if !apierrors.IsNotFound(err) {
		return true, ctrl.Result{}, err
	}
	for i := range configs {
		cm := &configs[i]
		if cm.Data[capabilityManagementState] != capabilityStateRemoved {
			continue
		}
		request := cm.Annotations[capabilityCleanupRequest]
		if request == "" {
			return true, ctrl.Result{}, fmt.Errorf("DCH cleanup request token is missing in %s/%s", cm.Namespace, cm.Name)
		}
		if cm.Annotations[capabilityCleanupAcknowledged] == request && !controllerutil.ContainsFinalizer(cm, capabilityCleanupFinalizer) {
			continue
		}
		if cm.Annotations == nil {
			cm.Annotations = map[string]string{}
		}
		cm.Annotations[capabilityCleanupAcknowledged] = request
		controllerutil.RemoveFinalizer(cm, capabilityCleanupFinalizer)
		if err := r.Update(ctx, cm); err != nil {
			return true, ctrl.Result{}, err
		}
	}
	return true, ctrl.Result{RequeueAfter: requeueWhenReady}, nil
}

// Cross-namespace grants cannot be DCS-owned. Wait for known managed bindings
// to disappear before releasing application or coordination finalizers.
func (r *DataConnectServiceReconciler) cleanupCapabilityBindings(ctx context.Context, reader client.Reader) (bool, error) {
	for _, name := range []string{migrationRoleName, infrastructureRoleName} {
		if err := r.deleteControllerSecretAccess(ctx, name); err != nil {
			return true, err
		}
	}
	if err := r.deleteTenantRoleBindings(ctx); err != nil {
		return true, err
	}
	global := &GlobalNamespaceReconciler{Client: r.Client, RoleBindings: reader}
	if err := global.deleteManagedRoleBindings(ctx, nil); err != nil {
		return true, err
	}
	var bindings rbacv1.RoleBindingList
	if err := reader.List(ctx, &bindings); err != nil {
		return true, err
	}
	for i := range bindings.Items {
		rb := &bindings.Items[i]
		if (rb.Name == tenantSecretAccessRoleBindingName() && rb.Labels[labelManagedBy] == managedByDCHService) ||
			((rb.Name == migrationRoleName || rb.Name == infrastructureRoleName) && rb.Labels[labelManagedBy] == managedByDCHService) ||
			(rb.Labels[labelGlobalNamespace] == valueTrue && slices.Contains(managedGlobalRoleBindings, rb.Name)) {
			return true, nil
		}
	}
	var roles rbacv1.RoleList
	if err := reader.List(ctx, &roles, client.MatchingLabels{labelManagedBy: managedByDCHService}); err != nil {
		return true, err
	}
	for _, role := range roles.Items {
		if role.Name == migrationRoleName || role.Name == infrastructureRoleName {
			return true, nil
		}
	}
	return false, nil
}

func (r *DataConnectServiceReconciler) cleanupDisabledApplication(ctx context.Context, cr *dchv1alpha1.DataConnectService, reader client.Reader) (bool, error) {
	if cr.DeletionTimestamp.IsZero() {
		cfg := r.readPlatformConfig(ctx, cr.Namespace)
		if _, err := r.updateStatus(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cr)}, &cfg, "Removing", cr.Generation, func(obj *dchv1alpha1.DataConnectService) {
			r.setCondition(obj, conditionTypeReady, metav1.ConditionFalse, "CapabilityRemoving", "Removing application resources while preserving this DataConnectService")
		}); err != nil {
			return true, err
		}
	}
	pending, err := r.deleteApplicationOperands(ctx, cr, reader)
	if err != nil {
		return true, err
	}
	if err := r.deleteInitDataConnectionTypes(ctx, cr.Namespace); err != nil {
		return true, err
	}
	if pending {
		return true, nil
	}
	if err := r.releaseApplicationClaim(ctx, cr); err != nil {
		return true, err
	}
	// Re-fetch before removing only our finalizer; never overwrite user spec.
	fresh := &dchv1alpha1.DataConnectService{}
	if err := reader.Get(ctx, client.ObjectKeyFromObject(cr), fresh); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if controllerutil.ContainsFinalizer(fresh, finalizerName) {
		controllerutil.RemoveFinalizer(fresh, finalizerName)
		if err := r.Update(ctx, fresh); err != nil {
			return true, err
		}
	}
	if !fresh.DeletionTimestamp.IsZero() {
		return false, nil
	}
	cfg := r.readPlatformConfig(ctx, cr.Namespace)
	_, err = r.updateStatus(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cr)}, &cfg, "Disabled", cr.Generation, func(obj *dchv1alpha1.DataConnectService) {
		r.setCondition(obj, conditionTypeReady, metav1.ConditionFalse, "CapabilityDisabled", "Data Connect Hub capability is disabled")
		r.setCondition(obj, conditionTypeProvisioningSucceeded, metav1.ConditionFalse, "CapabilityDisabled", "Application resources have been removed")
		r.setCondition(obj, conditionTypeDegraded, metav1.ConditionFalse, "CapabilityDisabled", "Application cleanup completed")
	})
	return false, err
}

func (r *DataConnectServiceReconciler) deleteApplicationOperands(ctx context.Context, cr *dchv1alpha1.DataConnectService, reader client.Reader) (bool, error) {
	kinds := []schema.GroupVersionKind{
		appsv1.SchemeGroupVersion.WithKind("Deployment"),
		corev1.SchemeGroupVersion.WithKind("Service"), corev1.SchemeGroupVersion.WithKind("ConfigMap"), corev1.SchemeGroupVersion.WithKind("ServiceAccount"),
		{Group: "networking.k8s.io", Version: "v1", Kind: "NetworkPolicy"},
		rbacv1.SchemeGroupVersion.WithKind("ClusterRole"), rbacv1.SchemeGroupVersion.WithKind("ClusterRoleBinding"),
		httpRouteGVK, referenceGrantGVK, {Group: "monitoring.coreos.com", Version: "v1", Kind: "ServiceMonitor"},
	}
	pending := false
	for _, gvk := range kinds {
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(gvk.GroupVersion().WithKind(gvk.Kind + "List"))
		if err := reader.List(ctx, list, client.MatchingLabels{labelManagedBy: managedByDCHService}); err != nil {
			if meta.IsNoMatchError(err) || apierrors.IsNotFound(err) {
				continue
			}
			return true, fmt.Errorf("listing %s for application cleanup: %w", gvk.Kind, err)
		}
		for i := range list.Items {
			obj := &list.Items[i]
			owned := hasControllerOwner(obj, cr.UID) || (gvk == httpRouteGVK && obj.GetLabels()[labelGatewayOwnerUID] == string(cr.UID))
			if !owned {
				continue
			}
			pending = true
			uid := obj.GetUID()
			if obj.GetDeletionTimestamp().IsZero() {
				policy := metav1.DeletePropagationBackground
				if gvk.Kind == "Deployment" {
					policy = metav1.DeletePropagationForeground
				}
				if err := r.Delete(ctx, obj, client.PropagationPolicy(policy), &client.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); client.IgnoreNotFound(err) != nil {
					return true, err
				}
			}
		}
	}
	return pending, nil
}
