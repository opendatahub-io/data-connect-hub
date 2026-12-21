package controller

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	testAccessNamespace           = "access-tenant"
	testControllerAccount         = "controller"
	testAccessControllerNamespace = "controllers"
	testCredentialKey             = "password"
	testSecretResource            = "secrets"
	testHoldFinalizer             = "test.example/hold"
	testLegacySecretName          = "legacy"
	testCredentialsSecretName     = "credentials"
)

func TestControllerSecretAccessNamespaceRoles(t *testing.T) {
	ctx := t.Context()
	kube := applicationTestClient(t)
	access := controllerSecretAccess{Client: kube, Reader: kube, Namespace: testAccessControllerNamespace, ServiceAccount: testControllerAccount}
	require.NoError(t, access.ensure(ctx, "tenant-a", migrationRoleName, []string{verbGet, verbList, verbPatch}))
	var role rbacv1.Role
	require.NoError(t, kube.Get(ctx, client.ObjectKey{Namespace: "tenant-a", Name: migrationRoleName}, &role))
	require.Equal(t, []string{verbGet, verbList, verbPatch}, role.Rules[0].Verbs)
	var binding rbacv1.RoleBinding
	require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(&role), &binding))
	require.Equal(t, kindRole, binding.RoleRef.Kind)
	require.Equal(t, testAccessControllerNamespace, binding.Subjects[0].Namespace)
	require.Equal(t, testControllerAccount, binding.Subjects[0].Name)
	require.Empty(t, binding.OwnerReferences)
	require.True(t, apierrors.IsNotFound(kube.Get(ctx, client.ObjectKey{Namespace: "tenant-b", Name: migrationRoleName}, &rbacv1.Role{})))
	role.Rules[0].Verbs = []string{"*"}
	require.NoError(t, kube.Update(ctx, &role))
	require.NoError(t, access.ensure(ctx, "tenant-a", migrationRoleName, []string{verbGet, verbList, verbPatch}))
	require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(&role), &role))
	require.Equal(t, []string{verbGet, verbList, verbPatch}, role.Rules[0].Verbs)
	require.NoError(t, access.remove(ctx, "tenant-a", migrationRoleName))
	require.True(t, apierrors.IsNotFound(kube.Get(ctx, client.ObjectKeyFromObject(&role), &rbacv1.Role{})))
	require.True(t, apierrors.IsNotFound(kube.Get(ctx, client.ObjectKeyFromObject(&role), &rbacv1.RoleBinding{})))
}

func TestControllerSecretAccessRejectsUnmanagedObjects(t *testing.T) {
	for _, object := range []client.Object{
		&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: migrationRoleName, Namespace: testAccessNamespace}},
		&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: migrationRoleName, Namespace: testAccessNamespace}},
	} {
		t.Run(fmt.Sprintf("%T", object), func(t *testing.T) {
			kube := applicationTestClient(t, object)
			access := controllerSecretAccess{Client: kube, Reader: kube, Namespace: testAccessControllerNamespace, ServiceAccount: testControllerAccount}
			require.ErrorContains(t, access.ensure(t.Context(), testAccessNamespace, migrationRoleName, []string{verbGet, verbList, verbPatch}), "unmanaged")
			if _, isBinding := object.(*rbacv1.RoleBinding); isBinding {
				require.True(t, apierrors.IsNotFound(kube.Get(t.Context(), client.ObjectKeyFromObject(object), &rbacv1.Role{})), "an unmanaged binding must not acquire a newly created Role")
			}
			require.NoError(t, access.remove(t.Context(), testAccessNamespace, migrationRoleName))
			require.NoError(t, kube.Get(t.Context(), client.ObjectKeyFromObject(object), object))
		})
	}
}

func TestControllerSecretAccessRepairsSubjectsAndPreservesMetadata(t *testing.T) {
	ctx := t.Context()
	kube := applicationTestClient(t)
	access := controllerSecretAccess{Client: kube, Reader: kube, Namespace: testAccessControllerNamespace, ServiceAccount: testControllerAccount}
	require.NoError(t, access.ensure(ctx, testAccessNamespace, migrationRoleName, migrationSecretVerbs()))
	key := client.ObjectKey{Namespace: testAccessNamespace, Name: migrationRoleName}
	var binding rbacv1.RoleBinding
	require.NoError(t, kube.Get(ctx, key, &binding))
	binding.Labels["admin.example/keep"] = valueTrue
	binding.Annotations = map[string]string{"admin.example/note": "preserved"}
	binding.Subjects = []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: restServiceAccountName(), Namespace: testAccessNamespace}, {Kind: rbacv1.GroupKind, Name: "unrelated"}}
	require.NoError(t, kube.Update(ctx, &binding))
	require.NoError(t, access.ensure(ctx, testAccessNamespace, migrationRoleName, migrationSecretVerbs()))
	require.NoError(t, kube.Get(ctx, key, &binding))
	require.Equal(t, []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: testControllerAccount, Namespace: testAccessControllerNamespace}}, binding.Subjects)
	require.Equal(t, valueTrue, binding.Labels["admin.example/keep"])
	require.Equal(t, "preserved", binding.Annotations["admin.example/note"])
	require.Empty(t, binding.OwnerReferences)
}

func TestControllerSecretAccessRequiresCompleteIdentity(t *testing.T) {
	for _, field := range []string{"tenant", "controller namespace", "service account"} {
		t.Run(field, func(t *testing.T) {
			kube := applicationTestClient(t)
			access := controllerSecretAccess{Client: kube, Reader: kube, Namespace: testAccessControllerNamespace, ServiceAccount: testControllerAccount}
			namespace := testAccessNamespace
			switch field {
			case "tenant":
				namespace = ""
			case "controller namespace":
				access.Namespace = ""
			case "service account":
				access.ServiceAccount = ""
			}
			require.ErrorContains(t, access.ensure(t.Context(), namespace, migrationRoleName, migrationSecretVerbs()), "identity")
			var roles rbacv1.RoleList
			require.NoError(t, kube.List(t.Context(), &roles))
			require.Empty(t, roles.Items)
		})
	}
}

type infrastructureAccessReader struct {
	client.Reader
	t     *testing.T
	reads int
}

func (r *infrastructureAccessReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, secret := obj.(*corev1.Secret); secret {
		r.reads++
		var role rbacv1.Role
		grantKey := client.ObjectKey{Namespace: key.Namespace, Name: infrastructureRoleName}
		require.NoError(r.t, r.Reader.Get(ctx, grantKey, &role), "infrastructure grant must precede database validation")
		require.Equal(r.t, []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{testSecretResource}, Verbs: []string{verbGet}}}, role.Rules)
		var binding rbacv1.RoleBinding
		require.NoError(r.t, r.Reader.Get(ctx, grantKey, &binding))
		require.Equal(r.t, []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: testAccessControllerNamespace, Name: testControllerAccount}}, binding.Subjects)
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestInfrastructureSecretAccessPrecedesDatabaseValidationWithoutTenantOptIn(t *testing.T) {
	ctx := t.Context()
	service := applicationTestService("unlabelled-infrastructure", "instance")
	kube := applicationTestClient(t, service, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: service.Namespace}})
	reader := &infrastructureAccessReader{Reader: kube, t: t}
	r := &DataConnectServiceReconciler{Client: kube, APIReader: reader, ControllerNamespace: testAccessControllerNamespace, ControllerServiceAccount: testControllerAccount}
	_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(service)})
	require.NoError(t, err)
	require.Positive(t, reader.reads)
	require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(service), service))
	require.Equal(t, "Error", service.Status.Phase, "a missing database must not prevent grant bootstrap")
	require.True(t, apierrors.IsNotFound(kube.Get(ctx, client.ObjectKey{Namespace: service.Namespace, Name: migrationRoleName}, &rbacv1.Role{})), "infrastructure access must not opt the namespace into migration")
}

var _ = ginkgo.Describe("Controller tenant Secret authorization", func() {
	ginkgo.It("automatically imports only after tenant opt-in and repairs migration grants", func(ctx ginkgo.SpecContext) {
		const namespace = "migration-onboarding-tenant"
		const infrastructure = "migration-onboarding-infra"
		for _, name := range []string{namespace, infrastructure} {
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
			gomega.Expect(k8sClient.Create(ctx, ns)).To(gomega.Succeed())
			ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(context.Background(), ns) })
		}
		service := &dchv1alpha1.DataConnectService{ObjectMeta: metav1.ObjectMeta{Name: "migration-onboarding", Namespace: infrastructure}}
		gomega.Expect(k8sClient.Create(ctx, service)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(context.Background(), service) })
		secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: testLegacySecretName, Namespace: namespace, Labels: map[string]string{labelODHDashboard: valueTrue}, Annotations: map[string]string{annotationConnectionTypeRef: "s3"}}}
		gomega.Expect(k8sClient.Create(ctx, secret)).To(gomega.Succeed())
		mock := &mockMigrationClient{}
		reader := &scopedSecretReader{Reader: k8sClient, allowed: namespace}
		r := &TenantNamespaceReconciler{Client: k8sClient, APIReader: k8sClient, ControllerNamespace: infrastructure, ControllerServiceAccount: testControllerAccount,
			Migration: &SecretWatcherReconciler{Client: k8sClient, APIReader: reader, RestClient: mock}}
		request := reconcile.Request{NamespacedName: client.ObjectKey{Name: namespace}}
		_, err := r.Reconcile(ctx, request)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(reader.requests).To(gomega.BeZero())
		var ns corev1.Namespace
		gomega.Expect(k8sClient.Get(ctx, request.NamespacedName, &ns)).To(gomega.Succeed())
		ns.Labels = map[string]string{labelTenantNamespace: valueTrue}
		gomega.Expect(k8sClient.Update(ctx, &ns)).To(gomega.Succeed())
		result, err := r.Reconcile(ctx, request)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(result.RequeueAfter).To(gomega.Equal(migrationScanInterval))
		gomega.Expect(mock.createCalls).To(gomega.Equal(1))
		var binding rbacv1.RoleBinding
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: migrationRoleName, Namespace: namespace}, &binding)).To(gomega.Succeed())
		gomega.Expect(binding.Subjects[0].Name).To(gomega.Equal(testControllerAccount))
		gomega.Expect(binding.RoleRef.Kind).To(gomega.Equal(kindRole))
		gomega.Expect(k8sClient.Delete(ctx, &binding)).To(gomega.Succeed())
		_, err = r.Reconcile(ctx, request)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: migrationRoleName, Namespace: namespace}, &binding)).To(gomega.Succeed())
		gomega.Expect(mock.createCalls).To(gomega.Equal(1), "synced annotation survives grant repair")
	}, ginkgo.SpecTimeout(30*time.Second))

	ginkgo.It("bootstraps named namespace Roles without cluster-wide Secret permissions", func(ctx ginkgo.SpecContext) {
		const controllerNS = "rbac-migration-controller"
		const tenantA = "rbac-migration-a"
		const tenantB = "rbac-migration-b"
		for _, name := range []string{controllerNS, tenantA, tenantB} {
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
			gomega.Expect(k8sClient.Create(ctx, ns)).To(gomega.Succeed())
			ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(context.Background(), ns) })
		}
		manager := loadManagerClusterRole(ginkgo.GinkgoT(), "../../config/rbac/role.yaml")
		manager.Name = "test-migration-controller-role"
		gomega.Expect(k8sClient.Create(ctx, manager)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(context.Background(), manager) })
		binding := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "test-migration-controller-binding"},
			RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: kindClusterRole, Name: manager.Name},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: controllerNS, Name: testControllerAccount}}}
		gomega.Expect(k8sClient.Create(ctx, binding)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(context.Background(), binding) })
		actorConfig := rest.CopyConfig(cfg)
		actorConfig.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:" + controllerNS + ":controller"}
		actor, err := client.NewWithWatch(actorConfig, client.Options{Scheme: k8sClient.Scheme()})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		access := controllerSecretAccess{Client: actor, Reader: actor, Namespace: controllerNS, ServiceAccount: testControllerAccount}
		gomega.Eventually(func() error {
			return access.ensure(ctx, tenantA, migrationRoleName, []string{verbGet, verbList, verbPatch})
		}, 10*time.Second, 100*time.Millisecond).Should(gomega.Succeed())
		for _, namespace := range []string{tenantA, tenantB} {
			secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: testCredentialsSecretName, Namespace: namespace}}
			gomega.Expect(k8sClient.Create(ctx, secret)).To(gomega.Succeed())
		}
		key := client.ObjectKey{Name: testCredentialsSecretName, Namespace: tenantA}
		var secret corev1.Secret
		gomega.Eventually(func() error { return actor.Get(ctx, key, &secret) }, 10*time.Second, 100*time.Millisecond).Should(gomega.Succeed())
		patch := client.MergeFrom(secret.DeepCopy())
		secret.Annotations = map[string]string{annotationDCHSynced: valueTrue}
		gomega.Expect(actor.Patch(ctx, &secret, patch)).To(gomega.Succeed())
		gomega.Expect(actor.List(ctx, &corev1.SecretList{}, client.InNamespace(tenantA))).To(gomega.Succeed())
		gomega.Expect(apierrors.IsForbidden(actor.List(ctx, &corev1.SecretList{}))).To(gomega.BeTrue())
		gomega.Expect(apierrors.IsForbidden(actor.Get(ctx, client.ObjectKey{Name: key.Name, Namespace: tenantB}, &corev1.Secret{}))).To(gomega.BeTrue())
		gomega.Expect(apierrors.IsForbidden(actor.List(ctx, &corev1.SecretList{}, client.InNamespace(tenantB)))).To(gomega.BeTrue())
		denied := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: tenantB}}
		gomega.Expect(apierrors.IsForbidden(actor.Patch(ctx, denied, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"denied":"true"}}}`))))).To(gomega.BeTrue())
		gomega.Expect(apierrors.IsForbidden(actor.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "denied", Namespace: tenantA}}))).To(gomega.BeTrue())
		gomega.Expect(apierrors.IsForbidden(actor.Update(ctx, &secret))).To(gomega.BeTrue())
		gomega.Expect(apierrors.IsForbidden(actor.Delete(ctx, &secret))).To(gomega.BeTrue())
		watch, err := actor.Watch(ctx, &corev1.SecretList{}, client.InNamespace(tenantA))
		if watch != nil {
			watch.Stop()
		}
		gomega.Expect(apierrors.IsForbidden(err)).To(gomega.BeTrue())
		clusterWatch, err := actor.Watch(ctx, &corev1.SecretList{})
		if clusterWatch != nil {
			clusterWatch.Stop()
		}
		gomega.Expect(apierrors.IsForbidden(err)).To(gomega.BeTrue(), "cluster-wide Secret watch must be denied")
		unrelated := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "unrelated-secret-role", Namespace: tenantB}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{testSecretResource}, Verbs: []string{verbGet}}}}
		gomega.Expect(apierrors.IsForbidden(actor.Create(ctx, unrelated))).To(gomega.BeTrue(), "named escalate must not authorize other Role names")
		unrelated.APIVersion, unrelated.Kind = rbacv1.SchemeGroupVersion.String(), kindRole
		gomega.Expect(apierrors.IsForbidden(actor.Patch(ctx, unrelated, client.Apply, client.FieldOwner("test-unrelated")))).To(gomega.BeTrue(), "named SSA must not bootstrap unrelated Roles") //nolint:staticcheck // Exercise the production named SSA authorization path.
		unrelatedClusterRole := &rbacv1.ClusterRole{TypeMeta: metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: kindClusterRole},
			ObjectMeta: metav1.ObjectMeta{Name: "unrelated-secret-clusterrole"}, Rules: unrelated.Rules}
		gomega.Expect(apierrors.IsForbidden(actor.Patch(ctx, unrelatedClusterRole, client.Apply, client.FieldOwner("test-unrelated")))).To(gomega.BeTrue(), "named SSA must not bootstrap unrelated ClusterRoles") //nolint:staticcheck // Exercise the production named SSA authorization path.
		// Operand Secret-access ClusterRoles need the same named-URL bootstrap:
		// collection POST cannot use resourceNames-restricted escalation.
		service := &dchv1alpha1.DataConnectService{ObjectMeta: metav1.ObjectMeta{Name: "rbac-operands", Namespace: controllerNS}}
		gomega.Expect(k8sClient.Create(ctx, service)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(context.Background(), service) })
		operands := &DataConnectServiceReconciler{Client: actor, Scheme: k8sClient.Scheme()}
		for _, name := range []string{tenantSecretAccessClusterRoleName(), "dch-flight-service-secret-access", "dch-secret-export"} {
			operand := &rbacv1.ClusterRole{TypeMeta: metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: kindClusterRole},
				ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{testSecretResource}, Verbs: []string{verbGet, verbList, verbPatch}}}}
			object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(operand)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(operands.applyResources(ctx, service, controllerNS, []*unstructured.Unstructured{{Object: object}})).To(gomega.Succeed(), "named operand escalation must bootstrap %s", name)
			ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(context.Background(), operand) })
		}
		gomega.Expect(access.ensure(ctx, controllerNS, infrastructureRoleName, []string{verbGet})).To(gomega.Succeed())
		infraSecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "database", Namespace: controllerNS}}
		gomega.Expect(k8sClient.Create(ctx, infraSecret)).To(gomega.Succeed())
		gomega.Eventually(func() error { return actor.Get(ctx, client.ObjectKeyFromObject(infraSecret), &corev1.Secret{}) }, 10*time.Second, 100*time.Millisecond).Should(gomega.Succeed())
		gomega.Expect(apierrors.IsForbidden(actor.List(ctx, &corev1.SecretList{}, client.InNamespace(controllerNS)))).To(gomega.BeTrue())
		gomega.Expect(apierrors.IsForbidden(actor.Patch(ctx, infraSecret, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"denied":"true"}}}`))))).To(gomega.BeTrue())

		// Opt in B before starting the actual controller. Its initial namespace
		// informer events must bootstrap access and import existing credentials,
		// without a Secret informer or a post-start namespace update.
		var startupNamespace corev1.Namespace
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: tenantB}, &startupNamespace)).To(gomega.Succeed())
		startupNamespace.Labels[labelTenantNamespace] = valueTrue
		gomega.Expect(k8sClient.Update(ctx, &startupNamespace)).To(gomega.Succeed())
		var startupSecret corev1.Secret
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: tenantB, Name: key.Name}, &startupSecret)).To(gomega.Succeed())
		startupSecret.Labels = map[string]string{labelODHDashboard: valueTrue}
		startupSecret.Annotations = map[string]string{annotationConnectionTypeRef: "s3"}
		gomega.Expect(k8sClient.Update(ctx, &startupSecret)).To(gomega.Succeed())
		mgr, err := ctrl.NewManager(actorConfig, ctrl.Options{Scheme: k8sClient.Scheme(), Metrics: metricsserver.Options{BindAddress: "0"}, HealthProbeBindAddress: "0",
			Client: client.Options{Cache: &client.CacheOptions{DisableFor: []client.Object{&corev1.Secret{}}}}})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		tenantController := &TenantNamespaceReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme(), APIReader: mgr.GetAPIReader(), Recorder: mgr.GetEventRecorder("test-migration"),
			ControllerNamespace: controllerNS, ControllerServiceAccount: testControllerAccount,
			Migration: &SecretWatcherReconciler{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), RestClient: &mockMigrationClient{}}}
		gomega.Expect(tenantController.SetupWithManager(mgr)).To(gomega.Succeed())
		managerContext, stop := context.WithCancel(ctx)
		managerDone := make(chan error, 1)
		go func() { managerDone <- mgr.Start(managerContext) }()
		ginkgo.DeferCleanup(func() {
			stop()
			gomega.Eventually(managerDone, 10*time.Second).Should(gomega.Receive(gomega.Succeed()))
		})
		gomega.Eventually(func() string {
			var imported corev1.Secret
			if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(&startupSecret), &imported); err != nil {
				return ""
			}
			return imported.Annotations[annotationDCHSynced]
		}, 10*time.Second, 100*time.Millisecond).Should(gomega.Equal(valueTrue))
	}, ginkgo.SpecTimeout(30*time.Second))

	ginkgo.It("waits for a drifted migration binding finalizer before recreating it", func(ctx ginkgo.SpecContext) {
		const namespace = "migration-binding-finalizer"
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}
		gomega.Expect(k8sClient.Create(ctx, ns)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(context.Background(), ns) })
		access := controllerSecretAccess{Client: k8sClient, Reader: k8sClient, Namespace: testAccessControllerNamespace, ServiceAccount: testControllerAccount}
		gomega.Expect(access.ensure(ctx, namespace, migrationRoleName, migrationSecretVerbs())).To(gomega.Succeed())
		var binding rbacv1.RoleBinding
		key := client.ObjectKey{Namespace: namespace, Name: migrationRoleName}
		gomega.Expect(k8sClient.Get(ctx, key, &binding)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Delete(ctx, &binding)).To(gomega.Succeed())
		binding.ResourceVersion, binding.UID = "", ""
		binding.RoleRef.Name = "drifted-role"
		binding.Finalizers = []string{testHoldFinalizer}
		gomega.Expect(k8sClient.Create(ctx, &binding)).To(gomega.Succeed())
		originalUID := binding.UID
		gomega.Expect(access.ensure(ctx, namespace, migrationRoleName, migrationSecretVerbs())).NotTo(gomega.Succeed())
		gomega.Expect(k8sClient.Get(ctx, key, &binding)).To(gomega.Succeed())
		gomega.Expect(binding.DeletionTimestamp.IsZero()).To(gomega.BeFalse())
		gomega.Expect(binding.UID).To(gomega.Equal(originalUID))
		gomega.Expect(access.ensure(ctx, namespace, migrationRoleName, migrationSecretVerbs())).To(gomega.MatchError(gomega.ContainSubstring("still terminating")))
		binding.Finalizers = nil
		gomega.Expect(k8sClient.Update(ctx, &binding)).To(gomega.Succeed())
		gomega.Expect(access.ensure(ctx, namespace, migrationRoleName, migrationSecretVerbs())).To(gomega.Succeed())
		gomega.Expect(k8sClient.Get(ctx, key, &binding)).To(gomega.Succeed())
		gomega.Expect(binding.UID).NotTo(gomega.Equal(originalUID))
		gomega.Expect(binding.RoleRef.Name).To(gomega.Equal(migrationRoleName))
		gomega.Expect(binding.Subjects).To(gomega.Equal([]rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: testAccessControllerNamespace, Name: testControllerAccount}}))
	}, ginkgo.SpecTimeout(30*time.Second))
})

type scopedSecretReader struct {
	client.Reader
	allowed  string
	requests int
}

func (r *scopedSecretReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Secret); ok {
		r.requests++
		if key.Namespace != r.allowed {
			return fmt.Errorf("Secret get outside opted-in namespace: %s", key.Namespace)
		}
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func (r *scopedSecretReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.SecretList); ok {
		r.requests++
		options := (&client.ListOptions{}).ApplyOptions(opts)
		if options.Namespace != r.allowed {
			return fmt.Errorf("Secret list outside opted-in namespace: %q", options.Namespace)
		}
	}
	return r.Reader.List(ctx, list, opts...)
}

func TestNamespaceMigrationScanIsScopedAndRepeats(t *testing.T) {
	ctx := t.Context()
	a := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-a", Labels: map[string]string{labelTenantNamespace: valueTrue}}}
	b := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-b"}}
	secret := func(namespace, name string) *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace,
			Labels: map[string]string{labelODHDashboard: valueTrue}, Annotations: map[string]string{annotationConnectionTypeRef: "s3"}},
			Data: map[string][]byte{testCredentialKey: []byte("unchanged")}}
	}
	first, untouched := secret(a.Name, "first"), secret(b.Name, "untouched")
	kube := applicationTestClient(t, a, b, first, untouched)
	reader := &scopedSecretReader{Reader: kube, allowed: a.Name}
	mock := &mockMigrationClient{}
	r := &SecretWatcherReconciler{Client: kube, APIReader: reader, RestClient: mock}
	require.NoError(t, r.Scan(ctx, b.Name))
	require.Zero(t, reader.requests, "unlabelled namespaces must not even issue a Secret request")
	require.ErrorContains(t, r.Scan(ctx, ""), "explicit tenant namespace")
	require.NoError(t, r.Scan(ctx, a.Name))
	require.Equal(t, 1, mock.createCalls)
	require.NoError(t, r.Scan(ctx, a.Name))
	require.Equal(t, 1, mock.createCalls)
	require.NoError(t, kube.Create(ctx, secret(a.Name, "later")))
	require.NoError(t, r.Scan(ctx, a.Name))
	require.Equal(t, 2, mock.createCalls)
	require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(first), first))
	require.Equal(t, valueTrue, first.Annotations[annotationDCHSynced])
	require.Equal(t, []byte("unchanged"), first.Data[testCredentialKey])
	require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(untouched), untouched))
	require.Empty(t, untouched.Annotations[annotationDCHSynced])
}

func TestNamedControllerRoleDelegation(t *testing.T) {
	role := loadManagerClusterRole(t, "../../config/rbac/role.yaml")
	for _, name := range []string{migrationRoleName, infrastructureRoleName} {
		for _, verb := range []string{"bind", verbEscalate} {
			found := false
			for _, rule := range role.Rules {
				if len(rule.APIGroups) != 1 || rule.APIGroups[0] != rbacv1.GroupName {
					continue
				}
				for _, resource := range rule.Resources {
					for _, grantedVerb := range rule.Verbs {
						if resource != "roles" || grantedVerb != verb {
							continue
						}
						require.NotEmpty(t, rule.ResourceNames, "delegation must be name-restricted")
						for _, grantedName := range rule.ResourceNames {
							found = found || grantedName == name
						}
					}
				}
			}
			require.True(t, found, "%s on Role %s", verb, name)
		}
	}
}

func TestMigrationCleanupOnlyReadsProvisionedNamespaces(t *testing.T) {
	ctx := t.Context()
	secret := func(namespace string) *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: testLegacySecretName, Namespace: namespace,
			Labels: map[string]string{labelODHDashboard: valueTrue}, Annotations: map[string]string{annotationDCHSynced: valueTrue}},
			Data: map[string][]byte{testCredentialKey: []byte("preserved")}}
	}
	a, b := secret("tenant-a"), secret("tenant-b")
	kube := applicationTestClient(t, a, b)
	access := controllerSecretAccess{Client: kube, Reader: kube, Namespace: testAccessControllerNamespace, ServiceAccount: testControllerAccount}
	require.NoError(t, access.ensure(ctx, a.Namespace, migrationRoleName, []string{verbGet, verbList, verbPatch}))
	reader := &scopedSecretReader{Reader: kube, allowed: a.Namespace}
	r := &DataConnectServiceReconciler{Client: kube, APIReader: reader}
	require.NoError(t, r.clearSyncedAnnotations(ctx))
	require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(a), a))
	require.Empty(t, a.Annotations[annotationDCHSynced])
	require.Equal(t, []byte("preserved"), a.Data[testCredentialKey])
	require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(b), b))
	require.Equal(t, valueTrue, b.Annotations[annotationDCHSynced], "out-of-scope historical annotations are not swept cluster-wide")
	require.NoError(t, r.deleteControllerSecretAccess(ctx, migrationRoleName))
	require.NoError(t, r.clearSyncedAnnotations(ctx), "cleanup retries must not rescan revoked namespaces")
}

func TestMigrationCleanupRepairsOnlyExistingGrantDrift(t *testing.T) {
	const administratorRole = "administrator Role"
	for _, drift := range []string{"missing Role", "missing binding", "broad Role", "wrong subject", administratorRole} {
		t.Run(drift, func(t *testing.T) {
			ctx := t.Context()
			secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: testAccessNamespace, Name: testLegacySecretName,
				Labels: map[string]string{labelODHDashboard: valueTrue}, Annotations: map[string]string{annotationDCHSynced: valueTrue}}}
			kube := applicationTestClient(t, secret)
			access := controllerSecretAccess{Client: kube, Reader: kube, Namespace: testAccessControllerNamespace, ServiceAccount: testControllerAccount}
			require.NoError(t, access.ensure(ctx, secret.Namespace, migrationRoleName, migrationSecretVerbs()))
			key := client.ObjectKey{Namespace: secret.Namespace, Name: migrationRoleName}
			var role rbacv1.Role
			require.NoError(t, kube.Get(ctx, key, &role))
			switch drift {
			case "missing Role":
				require.NoError(t, kube.Delete(ctx, &role))
			case "missing binding":
				var binding rbacv1.RoleBinding
				require.NoError(t, kube.Get(ctx, key, &binding))
				require.NoError(t, kube.Delete(ctx, &binding))
			case "broad Role":
				role.Rules[0].Verbs = []string{"*"}
				require.NoError(t, kube.Update(ctx, &role))
			case "wrong subject":
				var binding rbacv1.RoleBinding
				require.NoError(t, kube.Get(ctx, key, &binding))
				binding.Subjects[0].Name = "unrelated"
				require.NoError(t, kube.Update(ctx, &binding))
			case administratorRole:
				role.Labels = nil
				require.NoError(t, kube.Update(ctx, &role))
			}
			reader := &scopedSecretReader{Reader: kube, allowed: secret.Namespace}
			r := &DataConnectServiceReconciler{Client: kube, APIReader: reader, ControllerNamespace: testAccessControllerNamespace, ControllerServiceAccount: testControllerAccount}
			err := r.clearSyncedAnnotations(ctx)
			if drift == administratorRole {
				require.ErrorContains(t, err, "unmanaged")
				require.Zero(t, reader.requests, "cleanup must not read credentials through an administrator-owned grant")
				require.NoError(t, kube.Get(ctx, key, &role))
				require.NotContains(t, role.Labels, labelManagedBy)
				return
			}
			require.NoError(t, err)
			require.NoError(t, kube.Get(ctx, key, &role))
			require.Equal(t, migrationSecretVerbs(), role.Rules[0].Verbs)
			var binding rbacv1.RoleBinding
			require.NoError(t, kube.Get(ctx, key, &binding))
			require.Equal(t, testControllerAccount, binding.Subjects[0].Name)
			require.Equal(t, testAccessControllerNamespace, binding.Subjects[0].Namespace)
			require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(secret), secret))
			require.Empty(t, secret.Annotations[annotationDCHSynced])
		})
	}
}

// Require a live migration grant for every annotation patch and refuse to
// revoke either object until the original Secret's annotation has been cleared.
type migrationCleanupGuardClient struct {
	client.Client
	secretKey client.ObjectKey
	failPatch bool
	patches   int
}

func (c *migrationCleanupGuardClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := obj.(*corev1.Secret); ok {
		c.patches++
		key := client.ObjectKey{Namespace: obj.GetNamespace(), Name: migrationRoleName}
		for _, grant := range []client.Object{&rbacv1.Role{}, &rbacv1.RoleBinding{}} {
			if err := c.Get(ctx, key, grant); err != nil {
				return fmt.Errorf("migration grant removed before annotation cleanup: %w", err)
			}
		}
		if c.failPatch {
			return fmt.Errorf("injected annotation patch failure")
		}
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func (c *migrationCleanupGuardClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if obj.GetName() == migrationRoleName {
		var secret corev1.Secret
		if err := c.Get(ctx, c.secretKey, &secret); err != nil {
			return err
		}
		if secret.Annotations[annotationDCHSynced] != "" {
			return fmt.Errorf("migration grant revoked before annotation cleanup")
		}
	}
	return c.Client.Delete(ctx, obj, opts...)
}

func TestMigrationCleanupOrdersPatchesAndWaitsForHeldBindings(t *testing.T) {
	for _, capability := range []bool{false, true} {
		t.Run(fmt.Sprintf("capability=%t", capability), func(t *testing.T) {
			ctx := t.Context()
			service := applicationTestService("infra", "instance")
			service.Finalizers = []string{finalizerName}
			cm := applicationTestPlatformConfig(service.Namespace)
			cm.Data = map[string]string{capabilityManagementState: capabilityStateRemoved}
			cm.Annotations = map[string]string{capabilityCleanupRequest: "cleanup"}
			cm.Finalizers = []string{capabilityCleanupFinalizer}
			secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: testAccessNamespace, Name: testLegacySecretName,
				Labels: map[string]string{labelODHDashboard: valueTrue}, Annotations: map[string]string{annotationDCHSynced: valueTrue}},
				Data: map[string][]byte{testCredentialKey: []byte("preserved")}}
			kube := applicationTestClient(t, service, cm, secret)
			access := controllerSecretAccess{Client: kube, Reader: kube, Namespace: testAccessControllerNamespace, ServiceAccount: testControllerAccount}
			require.NoError(t, access.ensure(ctx, secret.Namespace, migrationRoleName, migrationSecretVerbs()))
			key := client.ObjectKey{Namespace: secret.Namespace, Name: migrationRoleName}
			var binding rbacv1.RoleBinding
			require.NoError(t, kube.Get(ctx, key, &binding))
			binding.Finalizers = []string{testHoldFinalizer}
			require.NoError(t, kube.Update(ctx, &binding))
			guard := &migrationCleanupGuardClient{Client: kube, secretKey: client.ObjectKeyFromObject(secret), failPatch: true}
			reader := &scopedSecretReader{Reader: kube, allowed: secret.Namespace}
			r := &DataConnectServiceReconciler{Client: guard, APIReader: reader, ControllerNamespace: testAccessControllerNamespace, ControllerServiceAccount: testControllerAccount}
			cleanup := func() error {
				if capability {
					_, _, err := r.reconcileCapability(ctx)
					return err
				}
				return r.finalizeApplication(ctx, service, true)
			}
			require.ErrorContains(t, cleanup(), "injected annotation patch failure")
			require.NoError(t, kube.Get(ctx, key, &binding))
			require.True(t, binding.DeletionTimestamp.IsZero(), "failed patch must retain the cleanup grant")
			require.NoError(t, kube.Get(ctx, key, &rbacv1.Role{}))
			guard.failPatch = false
			require.ErrorContains(t, cleanup(), "cleanup")
			require.NoError(t, kube.Get(ctx, key, &binding))
			require.False(t, binding.DeletionTimestamp.IsZero())
			require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(secret), secret))
			require.Empty(t, secret.Annotations[annotationDCHSynced])
			require.Equal(t, []byte("preserved"), secret.Data[testCredentialKey])
			require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(service), service))
			require.True(t, controllerutil.ContainsFinalizer(service, finalizerName))
			require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(cm), cm))
			require.Empty(t, cm.Annotations[capabilityCleanupAcknowledged])
			require.ErrorContains(t, cleanup(), "still terminating")
			binding.Finalizers = nil
			require.NoError(t, kube.Update(ctx, &binding))
			readsBeforeRetry := reader.requests
			require.NoError(t, cleanup())
			require.Equal(t, readsBeforeRetry, reader.requests, "revoked namespaces must not be rescanned")
			require.Equal(t, 2, guard.patches)
			if capability {
				require.NoError(t, kube.Get(ctx, client.ObjectKeyFromObject(cm), cm))
				require.Equal(t, "cleanup", cm.Annotations[capabilityCleanupAcknowledged])
			}
		})
	}
}

func TestTenantReconcilePreservesMigrationGrantsDuringCleanup(t *testing.T) {
	for _, capability := range []bool{false, true} {
		t.Run(fmt.Sprintf("capability=%t", capability), func(t *testing.T) {
			ctx := t.Context()
			service := applicationTestService("infra", "instance")
			service.Finalizers = []string{finalizerName}
			cm := applicationTestPlatformConfig(service.Namespace)
			if capability {
				cm.Data = map[string]string{capabilityManagementState: capabilityStateRemoved}
				cm.Annotations = map[string]string{capabilityCleanupRequest: "cleanup"}
			}
			namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: testAccessNamespace}}
			kube := applicationTestClient(t, namespace, service, cm)
			if !capability {
				require.NoError(t, kube.Delete(ctx, service))
			}
			access := controllerSecretAccess{Client: kube, Reader: kube, Namespace: testAccessControllerNamespace, ServiceAccount: testControllerAccount}
			require.NoError(t, access.ensure(ctx, namespace.Name, migrationRoleName, migrationSecretVerbs()))
			reader := &scopedSecretReader{Reader: kube, allowed: namespace.Name}
			r := &TenantNamespaceReconciler{Client: kube, APIReader: reader, ControllerNamespace: testAccessControllerNamespace, ControllerServiceAccount: testControllerAccount,
				Migration: &SecretWatcherReconciler{Client: kube, APIReader: reader, RestClient: &mockMigrationClient{}}}
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: namespace.Name}})
			require.NoError(t, err)
			require.Zero(t, reader.requests, "removing applications must never import credentials")
			key := client.ObjectKey{Namespace: namespace.Name, Name: migrationRoleName}
			require.NoError(t, kube.Get(ctx, key, &rbacv1.Role{}))
			require.NoError(t, kube.Get(ctx, key, &rbacv1.RoleBinding{}))
		})
	}
}
