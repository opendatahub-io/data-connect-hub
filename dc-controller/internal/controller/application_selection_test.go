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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
)

const testRestDeploymentName = "dch-rest-service"

// testBrokenCustomDeployment is the deployment name a customConnectors entry
// named "broken" on an instance named "instance" renders to.
const testBrokenCustomDeployment = "dch-instance-broken"

func applicationTestClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, dchv1alpha1.AddToScheme(scheme))
	for _, gvk := range []schema.GroupVersionKind{httpRouteGVK, referenceGrantGVK, {Group: "monitoring.coreos.com", Version: "v1", Kind: "ServiceMonitor"}} {
		scheme.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		scheme.AddKnownTypeWithName(gvk.GroupVersion().WithKind(gvk.Kind+"List"), &unstructured.UnstructuredList{})
	}
	return fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&dchv1alpha1.DataConnectService{}, &appsv1.Deployment{}).
		WithInterceptorFuncs(interceptor.Funcs{Patch: func(ctx context.Context, kube client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			// The fake client cannot apply typed Roles. Emulate only missing
			// Role creation; envtest covers real SSA and named escalation.
			if _, isRole := obj.(*rbacv1.Role); isRole && patch.Type() == types.ApplyPatchType {
				var existing rbacv1.Role
				if err := kube.Get(ctx, client.ObjectKeyFromObject(obj), &existing); apierrors.IsNotFound(err) {
					require.Equal(t, rbacv1.SchemeGroupVersion.String(), obj.GetObjectKind().GroupVersionKind().GroupVersion().String())
					require.Equal(t, kindRole, obj.GetObjectKind().GroupVersionKind().Kind)
					options := (&client.PatchOptions{}).ApplyOptions(opts)
					require.NotEmpty(t, options.FieldManager)
					require.True(t, options.Force == nil || !*options.Force, "bootstrap must not force ownership")
					return kube.Create(ctx, obj)
				}
			}
			return kube.Patch(ctx, obj, patch, opts...)
		}}).
		WithObjects(objects...).Build()
}

func applicationTestService(namespace, name string) *dchv1alpha1.DataConnectService {
	return &dchv1alpha1.DataConnectService{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: namespace, UID: types.UID(namespace + "/" + name),
		CreationTimestamp: metav1.NewTime(time.Unix(100, 0)),
	}}
}

func applicationTestPlatformConfig(namespace string) *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name: platformConfigName, Namespace: namespace,
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "components.platform.opendatahub.io/v1alpha1", Kind: "FeastOperator",
			Name: "default", UID: "module-uid", Controller: ptr.To(true),
		}},
	}}
}

func TestApplicationSelection(t *testing.T) {
	ctx := context.Background()
	t.Run("deterministic creation ordering", func(t *testing.T) {
		a, b := applicationTestService("infra", "a"), applicationTestService("infra", "b")
		kube := applicationTestClient(t, b, a)
		selection, err := selectDataConnectService(ctx, kube)
		require.NoError(t, err)
		require.Equal(t, a.UID, selection.Service.UID)
	})
	t.Run("existing workload owner survives earlier competing CR", func(t *testing.T) {
		a, b := applicationTestService("infra", "a"), applicationTestService("infra", "b")
		deployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
			Name: testRestDeploymentName, Namespace: b.Namespace,
			Labels:          map[string]string{labelManagedBy: managedByDCHService},
			OwnerReferences: []metav1.OwnerReference{{UID: b.UID, Controller: ptr.To(true)}},
		}}
		kube := applicationTestClient(t, a, b, deployment)
		selection, err := selectDataConnectService(ctx, kube)
		require.NoError(t, err)
		require.Equal(t, b.UID, selection.Service.UID)
		url, err := NewRestServiceURLResolver(kube)()
		require.NoError(t, err)
		require.Contains(t, url, ".infra.svc.")
	})
	t.Run("platform namespace wins over older misplaced CR", func(t *testing.T) {
		invalid, valid := applicationTestService("aaa-other", "a"), applicationTestService("custom-infra", "b")
		kube := applicationTestClient(t, invalid, valid, applicationTestPlatformConfig(valid.Namespace))
		selection, err := selectDataConnectService(ctx, kube)
		require.NoError(t, err)
		require.Equal(t, valid.Namespace, selection.Namespace)
		require.Equal(t, valid.UID, selection.Service.UID)
		url, err := NewRestServiceURLResolver(kube)()
		require.NoError(t, err)
		require.Contains(t, url, ".custom-infra.svc.")
	})
	t.Run("standalone configuration does not establish a boundary", func(t *testing.T) {
		cm := applicationTestPlatformConfig("config-namespace")
		cm.OwnerReferences = nil
		service := applicationTestService("standalone", "instance")
		selection, err := selectDataConnectService(ctx, applicationTestClient(t, cm, service))
		require.NoError(t, err)
		require.Empty(t, selection.Namespace)
		require.Equal(t, service.UID, selection.Service.UID)
	})
	t.Run("ambiguous platform placement fails closed", func(t *testing.T) {
		_, err := selectDataConnectService(ctx, applicationTestClient(t,
			applicationTestPlatformConfig("infra-a"), applicationTestPlatformConfig("infra-b")))
		require.ErrorContains(t, err, "multiple platform-managed")
	})
	t.Run("terminating incumbent blocks replacement", func(t *testing.T) {
		old, other := applicationTestService("infra", "old"), applicationTestService("infra", "other")
		old.Finalizers = []string{finalizerName}
		old.DeletionTimestamp = ptr.To(metav1.Now())
		kube := applicationTestClient(t, old, other)
		selection, err := selectDataConnectService(ctx, kube)
		require.NoError(t, err)
		require.Equal(t, old.UID, selection.Service.UID)
		_, err = NewRestServiceURLResolver(kube)()
		require.ErrorContains(t, err, "no DataConnectService")
	})
}

func TestApplicationClaim(t *testing.T) {
	ctx := context.Background()
	a, b := applicationTestService("infra", "a"), applicationTestService("other", "b")
	kube := applicationTestClient(t, a, b)
	r := &DataConnectServiceReconciler{Client: kube, APIReader: kube}
	var winners [2]bool
	var errors [2]error
	var wg sync.WaitGroup
	for i, service := range []*dchv1alpha1.DataConnectService{a, b} {
		wg.Go(func() {
			winners[i], errors[i] = r.claimApplication(ctx, service)
		})
	}
	wg.Wait()
	require.NoError(t, errors[0])
	require.NoError(t, errors[1])
	require.NotEqual(t, winners[0], winners[1], "exactly one atomic claim must succeed")
	owner, rejected := a, b
	if winners[1] {
		owner, rejected = b, a
	}
	selection, err := selectDataConnectService(ctx, kube)
	require.NoError(t, err)
	require.Equal(t, owner.UID, selection.Service.UID)
	require.NoError(t, r.releaseApplicationClaim(ctx, rejected))
	claimed, err := r.claimApplication(ctx, rejected)
	require.NoError(t, err)
	require.False(t, claimed)
	require.NoError(t, r.releaseApplicationClaim(ctx, owner))
	claimed, err = r.claimApplication(ctx, rejected)
	require.NoError(t, err)
	require.True(t, claimed)
	// Recreating a CR at the same name must not acquire a previous UID's claim.
	rejected.UID = "replacement-uid"
	claimed, err = r.claimApplication(ctx, rejected)
	require.NoError(t, err)
	require.False(t, claimed)
	var claim rbacv1.ClusterRole
	require.NoError(t, kube.Get(ctx, client.ObjectKey{Name: applicationClaimName}, &claim))
	require.Empty(t, claim.Rules)
	require.Empty(t, claim.OwnerReferences)
}

func TestUnsupportedApplicationStatus(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		platform     bool
	}{
		{name: "misplaced", reason: "UnsupportedNamespace", platform: true},
		{name: "duplicate", reason: "MultipleInstancesNotSupported"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			active := applicationTestService("infra", "active")
			active.Finalizers = []string{finalizerName}
			other := applicationTestService("other", "rejected")
			objects := []client.Object{active, other}
			if tc.platform {
				objects = append(objects, applicationTestPlatformConfig(active.Namespace))
			}
			kube := applicationTestClient(t, objects...)
			reader := &scopedSecretReader{Reader: kube, allowed: other.Namespace}
			r := &DataConnectServiceReconciler{Client: kube, APIReader: reader, ControllerNamespace: testAccessControllerNamespace, ControllerServiceAccount: testControllerAccount}
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(other)})
			require.NoError(t, err)
			require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(other), other))
			require.Empty(t, other.Finalizers)
			ready := meta.FindStatusCondition(other.Status.Conditions, conditionTypeReady)
			require.NotNil(t, ready)
			require.Equal(t, metav1.ConditionFalse, ready.Status)
			require.Equal(t, tc.reason, ready.Reason)
			require.True(t, meta.IsStatusConditionTrue(other.Status.Conditions, conditionTypeDegraded))
			var deployments appsv1.DeploymentList
			require.NoError(t, kube.List(ctx, &deployments))
			require.Empty(t, deployments.Items)
			require.Zero(t, reader.requests, "placement/singleton rejection must precede all Secret reads")
			var roles rbacv1.RoleList
			require.NoError(t, kube.List(ctx, &roles))
			require.Empty(t, roles.Items, "rejected applications must not receive infrastructure Secret access")
			var bindings rbacv1.RoleBindingList
			require.NoError(t, kube.List(ctx, &bindings))
			require.Empty(t, bindings.Items)
		})
	}
}

func TestDeploymentHealthPredicate(t *testing.T) {
	old := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Generation: 1}}
	for _, tc := range []struct {
		name   string
		mutate func(*appsv1.Deployment)
		want   bool
	}{
		{"readiness lost", func(d *appsv1.Deployment) { d.Status.ReadyReplicas = 1 }, true},
		{"availability changed", func(d *appsv1.Deployment) { d.Status.AvailableReplicas = 1 }, true},
		{"generation observed", func(d *appsv1.Deployment) { d.Status.ObservedGeneration = 1 }, true},
		{"spec changed", func(d *appsv1.Deployment) { d.Generation++ }, true},
		{"metadata only", func(d *appsv1.Deployment) { d.ResourceVersion = "new" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			updated := old.DeepCopy()
			tc.mutate(updated)
			require.Equal(t, tc.want, deploymentHealthPredicate().Update(event.UpdateEvent{ObjectOld: old, ObjectNew: updated}))
		})
	}
}

func TestPendingDeployments(t *testing.T) {
	ctx := context.Background()
	service := applicationTestService("infra", "instance")
	for _, tc := range []struct {
		name                             string
		mutate                           func(*appsv1.Deployment)
		missing, wantPending, wantFailed bool
	}{
		{name: "healthy"},
		{name: "default replica count", mutate: func(d *appsv1.Deployment) { d.Spec.Replicas = nil }},
		{name: "zero status counters", mutate: func(d *appsv1.Deployment) { d.Status = appsv1.DeploymentStatus{ObservedGeneration: 1} }, wantPending: true},
		{name: "missing", missing: true, wantPending: true},
		{name: "stale generation", mutate: func(d *appsv1.Deployment) { d.Generation++ }, wantPending: true},
		{name: "insufficient ready replicas", mutate: func(d *appsv1.Deployment) { d.Spec.Replicas = ptr.To(int32(2)) }, wantPending: true},
		{name: "unavailable", mutate: func(d *appsv1.Deployment) { d.Status.AvailableReplicas = 0 }, wantPending: true},
		{name: "old replicas still serving", mutate: func(d *appsv1.Deployment) { d.Status.UpdatedReplicas = 0 }, wantPending: true},
		{name: "surge hides unready updated replica", mutate: func(d *appsv1.Deployment) { d.Status.Replicas = 2 }, wantPending: true},
		{name: "wrong owner", mutate: func(d *appsv1.Deployment) { d.OwnerReferences = nil }, wantPending: true},
		{name: "scaled to zero", mutate: func(d *appsv1.Deployment) { d.Spec.Replicas = ptr.To(int32(0)) }, wantPending: true},
		{name: "progress deadline exceeded", mutate: func(d *appsv1.Deployment) {
			d.Status.ReadyReplicas = 0
			d.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionFalse, Reason: "ProgressDeadlineExceeded"}}
		}, wantPending: true, wantFailed: true},
		{name: "replica failure", mutate: func(d *appsv1.Deployment) {
			d.Status.ReadyReplicas = 0
			d.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentReplicaFailure, Status: corev1.ConditionTrue}}
		}, wantPending: true, wantFailed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var objects []client.Object
			for _, name := range []string{testRestDeploymentName, "dch-instance-flight"} {
				d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
					Name: name, Namespace: service.Namespace, Generation: 1,
					OwnerReferences: []metav1.OwnerReference{{UID: service.UID, Controller: ptr.To(true)}},
				}, Spec: appsv1.DeploymentSpec{Replicas: ptr.To(int32(1))}, Status: appsv1.DeploymentStatus{
					ObservedGeneration: 1, Replicas: 1, ReadyReplicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1,
				}}
				if name == testRestDeploymentName {
					if tc.missing {
						continue
					}
					if tc.mutate != nil {
						tc.mutate(d)
					}
				}
				objects = append(objects, d)
			}
			r := &DataConnectServiceReconciler{Client: applicationTestClient(t, objects...)}
			pending, failed, err := r.pendingBuiltinDeployments(ctx, service)
			require.NoError(t, err)
			require.Equal(t, tc.wantPending, len(pending) > 0)
			require.Equal(t, tc.wantFailed, len(failed) > 0)
		})
	}
}

func TestCustomConnectorDeploymentReadiness(t *testing.T) {
	ctx := context.Background()
	service := applicationTestService("infra", "instance")
	service.Spec.CustomConnectors = []dchv1alpha1.CustomConnector{
		{Name: "broken", Image: "example.com/broken:1"},
		{Name: "healthy", Image: "example.com/healthy:1"},
	}
	deployment := func(name string) *appsv1.Deployment {
		return &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: service.Namespace, Generation: 1,
			OwnerReferences: []metav1.OwnerReference{{UID: service.UID, Controller: ptr.To(true)}},
		}, Spec: appsv1.DeploymentSpec{Replicas: ptr.To(int32(1))}, Status: appsv1.DeploymentStatus{
			ObservedGeneration: 1, Replicas: 1, ReadyReplicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1,
		}}
	}
	healthy := deployment("dch-instance-healthy")

	t.Run("pending and failed entries are reported and gate registration", func(t *testing.T) {
		r := &DataConnectServiceReconciler{Client: applicationTestClient(t, healthy)}
		ready, pending, failed, err := r.customConnectorDeploymentReadiness(ctx, service)
		require.NoError(t, err)
		require.False(t, ready["broken"], "missing deployment must not be ready")
		require.True(t, ready["healthy"])
		require.Equal(t, []string{testBrokenCustomDeployment}, pending)
		require.Empty(t, failed)
	})

	t.Run("failed deployment conditions mark the entry failed", func(t *testing.T) {
		broken := deployment(testBrokenCustomDeployment)
		broken.Status.ReadyReplicas = 0
		broken.Status.AvailableReplicas = 0
		broken.Status.Conditions = []appsv1.DeploymentCondition{{
			Type: appsv1.DeploymentReplicaFailure, Status: corev1.ConditionTrue,
		}}
		r := &DataConnectServiceReconciler{Client: applicationTestClient(t, healthy, broken)}
		ready, pending, failed, err := r.customConnectorDeploymentReadiness(ctx, service)
		require.NoError(t, err)
		require.False(t, ready["broken"])
		require.Equal(t, []string{testBrokenCustomDeployment}, pending)
		require.Equal(t, []string{testBrokenCustomDeployment}, failed)
	})
}

func TestSetCustomConnectorDegradedCondition(t *testing.T) {
	r := &DataConnectServiceReconciler{}
	degraded := func(t *testing.T, custom customConnectorState, builtinReady bool) *metav1.Condition {
		t.Helper()
		cr := applicationTestService("infra", "instance")
		r.setCondition(cr, conditionTypeDegraded, metav1.ConditionFalse, "WaitingForDeployments", "Deployments are starting")
		r.setCustomConnectorDegradedCondition(cr, custom, builtinReady)
		return meta.FindStatusCondition(cr.Status.Conditions, conditionTypeDegraded)
	}

	for _, tc := range []struct {
		name          string
		custom        customConnectorState
		builtinReady  bool
		wantStatus    metav1.ConditionStatus
		wantReason    string
		wantSubstring string
	}{
		{
			name:       "healthy while built-ins start",
			custom:     customConnectorState{pending: []string{testBrokenCustomDeployment}},
			wantStatus: metav1.ConditionFalse,
			wantReason: "WaitingForDeployments",
		},
		{
			name:         "pending once built-ins are ready",
			custom:       customConnectorState{pending: []string{testBrokenCustomDeployment}},
			builtinReady: true,
			wantStatus:   metav1.ConditionTrue,
			wantReason:   "CustomConnectorUnavailable",
		},
		{
			name:       "failed deployment degrades even while built-ins start",
			custom:     customConnectorState{failed: []string{testBrokenCustomDeployment}},
			wantStatus: metav1.ConditionTrue,
			wantReason: "CustomConnectorUnavailable",
		},
		{
			name:          "reconcile error",
			custom:        customConnectorState{reconcileErr: fmt.Errorf("rendering custom connector broken: boom")},
			wantStatus:    metav1.ConditionTrue,
			wantReason:    "CustomConnectorError",
			wantSubstring: "boom",
		},
		{
			name:          "registration error",
			custom:        customConnectorState{registrationErr: fmt.Errorf("registering custom connector flight service: boom")},
			wantStatus:    metav1.ConditionTrue,
			wantReason:    "FlightRegistrationError",
			wantSubstring: "boom",
		},
		{
			name:       "no error leaves condition untouched",
			custom:     customConnectorState{},
			wantStatus: metav1.ConditionFalse,
			wantReason: "WaitingForDeployments",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cond := degraded(t, tc.custom, tc.builtinReady)
			require.NotNil(t, cond)
			require.Equal(t, tc.wantStatus, cond.Status)
			require.Equal(t, tc.wantReason, cond.Reason)
			if tc.wantSubstring != "" {
				require.Contains(t, cond.Message, tc.wantSubstring)
			}
		})
	}
}

func TestDeploymentsDegraded(t *testing.T) {
	r := &DataConnectServiceReconciler{}
	withDegraded := func(reason string) *dchv1alpha1.DataConnectService {
		cr := applicationTestService("infra", "instance")
		r.setCondition(cr, conditionTypeDegraded, metav1.ConditionTrue, reason, "message")
		return cr
	}
	previouslyReady := func() *dchv1alpha1.DataConnectService {
		cr := applicationTestService("infra", "instance")
		r.setCondition(cr, conditionTypeReady, metav1.ConditionTrue, "Ready", "All resources reconciled and ready")
		return cr
	}

	for _, tc := range []struct {
		name   string
		cr     *dchv1alpha1.DataConnectService
		failed []string
		want   bool
	}{
		{name: "failed deployments", cr: applicationTestService("infra", "instance"), failed: []string{testRestDeploymentName}, want: true},
		{name: "previously ready", cr: previouslyReady(), want: true},
		{name: "sticky built-in outage", cr: withDegraded("DeploymentsUnavailable"), want: true},
		{name: "custom connector unavailable does not count", cr: withDegraded("CustomConnectorUnavailable"), want: false},
		{name: "custom connector error does not count", cr: withDegraded("CustomConnectorError"), want: false},
		{name: "flight registration error does not count", cr: withDegraded("FlightRegistrationError"), want: false},
		{name: "cleared degradation", cr: func() *dchv1alpha1.DataConnectService {
			cr := applicationTestService("infra", "instance")
			r.setCondition(cr, conditionTypeDegraded, metav1.ConditionFalse, "Reconciled", "No errors")
			return cr
		}(), want: false},
		{name: "clean", cr: applicationTestService("infra", "instance"), want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, deploymentsDegraded(tc.cr, tc.failed))
		})
	}
}
