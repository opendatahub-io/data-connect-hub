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
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestCapabilityCleanupPreservesApplicationAndCredentials(t *testing.T) {
	const tenant = "tenant"
	ctx := t.Context()
	service := applicationTestService("infra", "instance")
	service.Finalizers = []string{finalizerName, "user.example/keep"}
	cm := applicationTestPlatformConfig(service.Namespace)
	cm.Data = map[string]string{capabilityManagementState: capabilityStateRemoved}
	cm.Annotations = map[string]string{capabilityCleanupRequest: "request-1"}
	cm.Finalizers = []string{capabilityCleanupFinalizer, "module.example/keep"}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "tenant-connection", Namespace: tenant, UID: "original-secret",
		Labels: map[string]string{labelODHDashboard: valueSyncedTrue}, Annotations: map[string]string{annotationDCHSynced: valueSyncedTrue}},
		Data: map[string][]byte{testCredentialKey: []byte("test-value")}}
	db := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: nameDatabaseConfig, Namespace: service.Namespace, UID: "original-database"}, Data: map[string][]byte{nameSecretConfigTOML: []byte("test-db-config")}}
	workload := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: testRestDeploymentName, Namespace: service.Namespace, UID: "workload",
		Labels: map[string]string{labelManagedBy: managedByDCHService}, OwnerReferences: []metav1.OwnerReference{{UID: service.UID, Controller: ptr.To(true)}}}}
	migrationBinding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: migrationRoleName, Namespace: tenant, Labels: map[string]string{labelManagedBy: managedByDCHService}}}
	kube := applicationTestClient(t, service, cm, secret, db, workload, migrationBinding)
	r := &DataConnectServiceReconciler{Client: kube, APIReader: kube}
	claimed, err := r.claimApplication(ctx, service)
	require.NoError(t, err)
	require.True(t, claimed)
	stop, result, err := r.reconcileCapability(ctx)
	require.NoError(t, err)
	require.True(t, stop)
	require.Positive(t, result.RequeueAfter)
	require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(cm), cm))
	require.Empty(t, cm.Annotations[capabilityCleanupAcknowledged], "a delete request is not cleanup completion")
	_, _, err = r.reconcileCapability(ctx)
	require.NoError(t, err)
	require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(cm), cm))
	require.Equal(t, "request-1", cm.Annotations[capabilityCleanupAcknowledged])
	require.Equal(t, []string{"module.example/keep"}, cm.Finalizers)
	require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(service), service))
	require.Equal(t, "infra/instance", string(service.UID))
	require.True(t, service.DeletionTimestamp.IsZero())
	require.Equal(t, []string{"user.example/keep"}, service.Finalizers)
	require.Equal(t, "Disabled", service.Status.Phase)
	require.Equal(t, "CapabilityDisabled", meta.FindStatusCondition(service.Status.Conditions, conditionTypeReady).Reason)
	require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(secret), secret))
	require.Equal(t, "original-secret", string(secret.UID))
	require.Equal(t, []byte("test-value"), secret.Data[testCredentialKey])
	require.Empty(t, secret.Annotations[annotationDCHSynced])
	require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(db), db))
	require.Equal(t, "original-database", string(db.UID))
	require.Equal(t, []byte("test-db-config"), db.Data[nameSecretConfigTOML])
	require.True(t, apierrors.IsNotFound(kube.Get(ctx, client.ObjectKey{Name: applicationClaimName}, &rbacv1.ClusterRole{})))
	_, active, err := firstDataConnectService(ctx, kube)
	require.NoError(t, err)
	require.False(t, active, "secondary controllers must not restore disabled access grants")
	_, err = NewRestServiceURLResolver(kube)()
	require.ErrorContains(t, err, "capability is disabled")
	cm.Data[capabilityManagementState] = capabilityStateManaged
	require.NoError(t, kube.Update(ctx, cm))
	stop, _, err = r.reconcileCapability(ctx)
	require.NoError(t, err)
	require.False(t, stop)
	require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(cm), cm))
	require.True(t, controllerutil.ContainsFinalizer(cm, capabilityCleanupFinalizer))
	_, active, err = firstDataConnectService(ctx, kube)
	require.NoError(t, err)
	require.True(t, active)
}

func TestCapabilityCleanupAcknowledgesWithoutApplications(t *testing.T) {
	cm := applicationTestPlatformConfig("infra")
	cm.Data = map[string]string{capabilityManagementState: capabilityStateRemoved}
	cm.Annotations = map[string]string{capabilityCleanupRequest: "new-request", capabilityCleanupAcknowledged: "stale"}
	kube := applicationTestClient(t, cm)
	r := &DataConnectServiceReconciler{Client: kube, APIReader: kube}
	stop, _, err := r.reconcileCapability(t.Context())
	require.NoError(t, err)
	require.True(t, stop)
	require.NoError(t, kube.Get(t.Context(), client.ObjectKeyFromObject(cm), cm))
	require.Equal(t, "new-request", cm.Annotations[capabilityCleanupAcknowledged])
}

func TestCapabilityCleanupWaitsForWorkloadFinalizers(t *testing.T) {
	service := applicationTestService("infra", "instance")
	service.Finalizers = []string{finalizerName}
	cm := applicationTestPlatformConfig(service.Namespace)
	cm.Data = map[string]string{capabilityManagementState: capabilityStateRemoved}
	cm.Annotations = map[string]string{capabilityCleanupRequest: "request"}
	cm.Finalizers = []string{capabilityCleanupFinalizer}
	workload := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: testRestDeploymentName, Namespace: service.Namespace,
		Labels: map[string]string{labelManagedBy: managedByDCHService}, Finalizers: []string{testHoldFinalizer},
		OwnerReferences: []metav1.OwnerReference{{UID: service.UID, Controller: ptr.To(true)}}}}
	kube := applicationTestClient(t, service, cm, workload)
	r := &DataConnectServiceReconciler{Client: kube, APIReader: kube}
	for range 2 {
		_, _, err := r.reconcileCapability(t.Context())
		require.NoError(t, err)
	}
	require.NoError(t, kube.Get(t.Context(), client.ObjectKeyFromObject(cm), cm))
	require.Empty(t, cm.Annotations[capabilityCleanupAcknowledged])
	require.True(t, controllerutil.ContainsFinalizer(cm, capabilityCleanupFinalizer))
	require.NoError(t, kube.Get(t.Context(), client.ObjectKeyFromObject(service), service))
	require.True(t, controllerutil.ContainsFinalizer(service, finalizerName))
	require.Equal(t, "Removing", service.Status.Phase)
}

func TestCapabilityManualConfigDeletionDoesNotDisable(t *testing.T) {
	cm := applicationTestPlatformConfig("infra")
	cm.Finalizers = []string{capabilityCleanupFinalizer}
	kube := applicationTestClient(t, cm)
	require.NoError(t, kube.Delete(t.Context(), cm))
	r := &DataConnectServiceReconciler{Client: kube, APIReader: kube}
	stop, _, err := r.reconcileCapability(t.Context())
	require.NoError(t, err)
	require.False(t, stop)
	require.True(t, apierrors.IsNotFound(kube.Get(t.Context(), client.ObjectKeyFromObject(cm), cm)))
}

func TestCapabilityInvalidIntentDoesNotDeleteAndDoesNotBlockUserDeletion(t *testing.T) {
	for _, state := range []string{"invalid-state", capabilityStateRemoved} {
		t.Run(state, func(t *testing.T) {
			service := applicationTestService("infra", "instance")
			service.Finalizers = []string{finalizerName}
			cm := applicationTestPlatformConfig(service.Namespace)
			cm.Data = map[string]string{capabilityManagementState: state}
			kube := applicationTestClient(t, service, cm)
			r := &DataConnectServiceReconciler{Client: kube, APIReader: kube}
			_, _, err := r.reconcileCapability(t.Context())
			require.Error(t, err, "invalid state or missing request must fail before cleanup")
			require.NoError(t, kube.Get(t.Context(), client.ObjectKeyFromObject(service), service))
			require.True(t, controllerutil.ContainsFinalizer(service, finalizerName))
			require.NoError(t, kube.Delete(t.Context(), service))
			_, err = r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(service)})
			require.NoError(t, err)
			require.True(t, apierrors.IsNotFound(kube.Get(t.Context(), client.ObjectKeyFromObject(service), service)))
		})
	}
}
